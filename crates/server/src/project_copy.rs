//! Copying a project as a new one: the pure parts and the reading phase of
//! `POST /api/projects/{project}/copy` ([`crate::routes::project_copy`]).
//!
//! - **What is copied.** The folders (the same tree, new ids) and every live document: its content
//!   as the store holds it durably ([`load_head_doc`], never a room, so it is the same on every
//!   node), written as one new snapshot at seq 0, epoch 0, with a fresh conflict index. History,
//!   named versions, locks, presence and member rows are not copied.
//! - **Blobs** are stored per organisation and the copy stays in the source's organisation, so it
//!   shares them by hash: nothing is duplicated, and deleting the source never removes them.
//! - **Pins.** A component's `ref` `{document, seq}` that names a source document at exactly the
//!   seq that was copied becomes `{document: <its copy>, seq: 0}` ([`repin`]); every other pin
//!   (an older state, a document of another project, a deleted document) is left as it was, with
//!   one exception: a pin whose part is a document of a project the caller cannot open (not the
//!   source's, which the caller opens) is dropped, i.e. the component keeps everything but its
//!   `ref` ([`without_refs`]), which openswx shows as "Not available" and which has no
//!   `assembly_refs` row, so the copy does not tie that project down; those are counted as
//!   `pins_dropped`. Pins left into the source's project, deleted documents included, are counted
//!   as `pins_to_source`. Each document is copied as it was when it was read, not all at one
//!   instant; that rule keeps every pin right anyway. No assembly walk is made: the trees are the
//!   source's, renamed one to one.
//! - **Atomicity.** Everything that can fail (reading, re-pinning, encoding, writing the snapshot
//!   files) happens here, before the route's one transaction; a failure removes the files
//!   written so far ([`forget`]).
//! - **Bounds.** At most [`MAX_COPY_DOCUMENTS`] documents, [`MAX_COPY_FOLDERS`] folders and
//!   [`MAX_COPY_BYTES`] of encoded snapshots; at most [`COPIES_AT_ONCE`] copies run on a server, and one per organisation.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::StreamExt as _;
use oswx_core::{Index, Seq, Value};

use crate::assemblies::{self, Access};
use crate::error::ApiError;
use crate::snapshot::{self, load_head_doc, snapshot_key};
use crate::state::AppState;
use crate::store::{AssemblyRefRow, Document, Folder, Id, PartRow, SnapshotRow, new_id};

/// The most live documents a copy takes.
pub const MAX_COPY_DOCUMENTS: usize = 1000;
/// The most folders a copy takes.
pub const MAX_COPY_FOLDERS: usize = 1000;
/// The most encoded snapshot bytes a copy writes: 512 MiB.
pub const MAX_COPY_BYTES: u64 = 512 << 20;
/// How many copies run on a server at once.
pub const COPIES_AT_ONCE: usize = 2;

/// The one copy an organisation may run at a time, so that one tenant cannot hold every
/// [`COPIES_AT_ONCE`] permit: released when dropped, on every path (an answer, an error, a
/// dropped or cancelled request).
#[derive(Debug)]
pub struct OrgCopy {
    orgs: Arc<std::sync::Mutex<HashSet<String>>>,
    org: String,
}

impl OrgCopy {
    /// The organisation's copy slot, or `None` while a copy of its own runs.
    pub fn take(state: &AppState, org: &str) -> Option<Self> {
        let mut orgs = state.copying_orgs.lock().unwrap_or_else(|e| e.into_inner());
        orgs.insert(org.to_owned()).then(|| Self {
            orgs: Arc::clone(&state.copying_orgs),
            org: org.to_owned(),
        })
    }
}

impl Drop for OrgCopy {
    fn drop(&mut self) {
        self.orgs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.org);
    }
}

/// What a copy over a cap is told (422).
pub const TOO_LARGE: &str =
    "the project is too large to copy (at most 1000 documents, 1000 folders and 512 MiB)";
/// What a copy asked for while [`COPIES_AT_ONCE`] run is told (429).
pub const COPIES_BUSY: &str = "too many copies are running; try again in a moment";

/// 422 [`TOO_LARGE`] when either count is over its cap.
pub fn copy_fits(documents: usize, folders: usize) -> Result<(), ApiError> {
    if documents > MAX_COPY_DOCUMENTS || folders > MAX_COPY_FOLDERS {
        return Err(ApiError::Unprocessable(TOO_LARGE.into()));
    }
    Ok(())
}

/// Folders ordered so that a parent comes before its children (siblings keep their order); a
/// parent that is not among them, or a cycle, is an error.
pub fn parents_first(folders: Vec<Folder>) -> anyhow::Result<Vec<Folder>> {
    let known: HashSet<&str> = folders.iter().map(|f| f.id.as_str()).collect();
    let mut children: HashMap<&str, Vec<usize>> = HashMap::new();
    let mut roots = Vec::new();
    for (i, f) in folders.iter().enumerate() {
        match f.parent_id.as_deref() {
            None => roots.push(i),
            Some(parent) if known.contains(parent) => {
                children.entry(parent).or_default().push(i);
            }
            Some(_) => anyhow::bail!("a folder has a parent that is not in the project"),
        }
    }
    let mut order = Vec::with_capacity(folders.len());
    let mut queue: std::collections::VecDeque<usize> = roots.into();
    while let Some(i) = queue.pop_front() {
        order.push(i);
        if let Some(kids) = children.get(folders[i].id.as_str()) {
            queue.extend(kids.iter().copied());
        }
    }
    anyhow::ensure!(order.len() == folders.len(), "the folders form a cycle");
    let mut slots: Vec<Option<Folder>> = folders.into_iter().map(Some).collect();
    Ok(order.into_iter().filter_map(|i| slots[i].take()).collect())
}

/// New ids for the copy: source id to new id, for folders and for documents (with the seq of the
/// source document that was copied, once it is known).
#[derive(Debug, Default)]
pub struct IdMap {
    pub folders: HashMap<Id, Id>,
    pub documents: HashMap<Id, (Id, Seq)>,
}

/// The document with every component whose `ref` is exactly `(d, s)` for `d -> (d', s)` in `map`
/// rewritten to `{document: d', seq: 0}` (the ref's other keys, such as `version`, kept; so is
/// everything else of the component). Answers the new document and how many refs into `source`
/// (the ids of the source's documents) it left as they were.
pub fn repin(doc: &Value, map: &HashMap<Id, (Id, Seq)>, source: &HashSet<Id>) -> (Value, usize) {
    let (Value::Map(top), Some(Value::Keyed(components))) = (doc, doc.at(&["components"])) else {
        return (doc.clone(), 0);
    };
    let mut left = 0;
    let mut out = components.clone();
    for (id, _, component) in components.iter() {
        let Value::Map(c) = component else { continue };
        let Some(Value::Map(r)) = c.get("ref") else {
            continue;
        };
        let (Some(Value::Str(d)), Some(Value::Int(s))) = (r.get("document"), r.get("seq")) else {
            continue;
        };
        match map.get(&**d) {
            Some((copy, seq)) if u64::try_from(*s).is_ok_and(|s| s == *seq) => {
                let r = r
                    .update("document".into(), Value::Str(copy.as_str().into()))
                    .update("seq".into(), Value::Int(0));
                let c = c.update("ref".into(), Value::Map(r));
                if let Some(next) = out.updated(id, Value::Map(c)) {
                    out = next;
                }
            }
            _ if source.contains(&**d) => left += 1,
            _ => {}
        }
    }
    (
        Value::Map(top.update("components".into(), Value::Keyed(out))),
        left,
    )
}

/// What [`prepare`] made: the rows the route inserts, and the files already written.
#[derive(Debug)]
pub struct Prepared {
    /// The new folders, parents first.
    pub folders: Vec<Folder>,
    /// The new documents with their snapshot rows.
    pub documents: Vec<(Document, SnapshotRow)>,
    /// The `assembly_refs` rows of each new assembly.
    pub refs: Vec<(Id, Vec<AssemblyRefRow>)>,
    /// The source's documents that were copied, in ascending id order: each must still be live
    /// when the copy is inserted.
    pub sources: Vec<Id>,
    /// Documents outside the copy that a pin kept names, in ascending id order.
    pub outside: Vec<Id>,
    /// How many pins into the source's project were kept, deleted documents included (so the
    /// copy uses it: the project's deletion counts them too).
    pub pins_to_source: usize,
    /// How many pins were dropped because their part is in a project the caller cannot open.
    pub pins_dropped: usize,
    /// The storage keys of the snapshots written.
    pub keys: Vec<String>,
}

/// How many documents are read, encoded and written at once.
pub const READ_AT_ONCE: usize = 8;
/// What a copy is told when the source changed under it (409).
pub const CHANGED: &str = "the project changed while it was being copied; try again";

/// The storage keys of the snapshots a copy has written (shared with the tasks writing them).
pub type Keys = Arc<Mutex<Vec<String>>>;

/// Removes the snapshots written for a copy unless it was disarmed: also when the request is
/// dropped (a time limit, a closed connection) before its commit, which no `?` would catch. Disarm
/// it right before the commit is made: from then on the rows may exist, and their files must stay.
pub struct WrittenGuard {
    state: AppState,
    keys: Keys,
    armed: bool,
}

impl WrittenGuard {
    pub fn new(state: &AppState) -> Self {
        Self {
            state: state.clone(),
            keys: Keys::default(),
            armed: true,
        }
    }

    /// Where [`prepare`] records what it writes.
    pub fn keys(&self) -> Keys {
        self.keys.clone()
    }

    /// The keys written so far.
    pub fn written(&self) -> Vec<String> {
        lock(&self.keys).clone()
    }

    /// Nothing is removed any more.
    pub fn disarm(&mut self) {
        self.armed = false;
    }

    /// Removes what was written now (awaited), and disarms.
    ///
    /// The list is cleared only once the files are gone, so a drop during the removal still
    /// removes them all (through `Drop`).
    pub async fn forget_now(&mut self) {
        let keys = lock(&self.keys).clone();
        forget(&self.state, &keys).await;
        lock(&self.keys).clear();
        self.armed = false;
    }
}

impl Drop for WrittenGuard {
    fn drop(&mut self) {
        let keys = std::mem::take(&mut *lock(&self.keys));
        if !self.armed || keys.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (state, running) = (self.state.clone(), self.state.after_commits.start());
        runtime.spawn(async move {
            let _running = running;
            forget(&state, &keys).await;
        });
    }
}

fn lock(keys: &Keys) -> std::sync::MutexGuard<'_, Vec<String>> {
    keys.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The bytes written so far, against [`MAX_COPY_BYTES`], and the keys.
struct Budget {
    bytes: AtomicU64,
    keys: Keys,
}

/// The new folder for a document's folder (404-free: a folder the listing did not have means the
/// project changed meanwhile, 409).
fn folder_for(map: &HashMap<Id, Id>, d: &Document) -> Result<Option<Id>, ApiError> {
    match &d.folder_id {
        None => Ok(None),
        Some(f) => map
            .get(f)
            .cloned()
            .map(Some)
            .ok_or_else(|| ApiError::Conflict(CHANGED.into())),
    }
}

/// Encodes `content`, counts it against the cap (the key is recorded before the write, so a write
/// cut short is cleaned up too) and writes it as the new document's one snapshot.
async fn write_snapshot(
    state: &AppState,
    budget: &Budget,
    document: Document,
    content: Value,
) -> Result<(Document, SnapshotRow), ApiError> {
    let encoded =
        tokio::task::spawn_blocking(move || snapshot::encode(&content, &Index::default(), 0))
            .await?;
    let total = budget
        .bytes
        .fetch_add(encoded.len() as u64, Ordering::SeqCst)
        + encoded.len() as u64;
    if total > MAX_COPY_BYTES {
        return Err(ApiError::Unprocessable(TOO_LARGE.into()));
    }
    let key = snapshot_key(&document.id, 0, 0);
    lock(&budget.keys).push(key.clone());
    let row = SnapshotRow {
        document_id: document.id.clone(),
        epoch: 0,
        seq: 0,
        key: key.clone(),
        size: i64::try_from(encoded.len()).map_err(anyhow::Error::from)?,
        created_at: document.created_at,
    };
    state.blobs.put(&key, encoded).await?;
    Ok((document, row))
}

/// The reading phase. For each live document of `docs`: its durable head from the store (never a
/// room), re-pinned and encoded, written to storage under its new key ([`READ_AT_ONCE`] at a
/// time), counting bytes against [`MAX_COPY_BYTES`]. `folders` are the source's folders (a
/// document in one that is not among them: 409 [`CHANGED`]). The new rows belong to the project
/// `project`, and the caller `by` made them. The keys written go to `keys` as they are. On an
/// error the writes still in flight are let finish first (so none lands after a removal); removing
/// what was written is the caller's ([`WrittenGuard::forget_now`], or its `Drop`).
pub async fn prepare(
    state: &AppState,
    project: &str,
    by: &Id,
    from: Source<'_>,
    folders: Vec<Folder>,
    docs: Vec<Document>,
    keys: &Keys,
) -> Result<Prepared, ApiError> {
    let budget = Budget {
        bytes: AtomicU64::new(0),
        keys: keys.clone(),
    };
    let mut prepared = read_and_write(state, project, by, from, folders, docs, &budget).await?;
    prepared.keys = lock(keys).clone();
    Ok(prepared)
}

/// The project being copied: its organisation and id.
#[derive(Debug, Clone, Copy)]
pub struct Source<'a> {
    pub org: &'a str,
    pub project: &'a str,
}

/// A copied assembly, re-pinned: its row, content, and (component, part) of each pin outside the
/// copy.
type Repinned = (Document, Value, Vec<(Arc<str>, Id)>);

/// What reading one document came to.
enum Read {
    Done(Document, SnapshotRow),
    /// An assembly, to be re-pinned once every copied seq is known.
    Waiting(Document, Value),
}

async fn read_and_write(
    state: &AppState,
    project: &str,
    by: &Id,
    from: Source<'_>,
    folders: Vec<Folder>,
    docs: Vec<Document>,
    budget: &Budget,
) -> Result<Prepared, ApiError> {
    let now = state.clock.now();
    let mut folder_ids: HashMap<Id, Id> = HashMap::new();
    for f in &folders {
        folder_ids.insert(f.id.clone(), new_id());
    }
    let new_ids: HashMap<Id, Id> = docs.iter().map(|d| (d.id.clone(), new_id())).collect();
    let source: HashSet<Id> = docs.iter().map(|d| d.id.clone()).collect();

    let folders = parents_first(folders)?
        .into_iter()
        .map(|f| Folder {
            id: folder_ids[&f.id].clone(),
            project_id: project.to_owned(),
            parent_id: f.parent_id.as_ref().map(|p| folder_ids[p].clone()),
            name: f.name,
            created_at: now,
        })
        .collect();

    let mut documents: HashMap<Id, (Id, Seq)> = HashMap::new();
    let mut out: Vec<(Document, SnapshotRow)> = Vec::with_capacity(docs.len());
    // Assemblies wait until every seq that was copied is known (their pins depend on them).
    let mut waiting: Vec<(Document, Value)> = Vec::new();
    let (folder_ids, new_ids) = (&folder_ids, &new_ids);
    // After the first error nothing new is started; what is in flight is drained.
    let failed = AtomicBool::new(false);
    let failed = &failed;
    let mut failure: Option<ApiError> = None;
    let mut reads = futures_util::stream::iter(docs)
        .take_while(|_| std::future::ready(!failed.load(Ordering::SeqCst)))
        .map(|d| async move {
            let result = async {
                let (content, _, seq) =
                    load_head_doc(state.store.as_ref(), state.blobs.as_ref(), &d.id)
                        .await
                        .map_err(|e| match e.downcast_ref::<snapshot::LoadError>() {
                            // (gone, and its rows purged, since the listing)
                            Some(snapshot::LoadError::NoDocument) => {
                                ApiError::Conflict(CHANGED.into())
                            }
                            _ => ApiError::Internal(
                                e.context(format!("could not read document {} to copy it", d.id)),
                            ),
                        })?;
                let copy = Document {
                    id: new_ids[&d.id].clone(),
                    project_id: project.to_owned(),
                    folder_id: folder_for(folder_ids, &d)?,
                    name: d.name,
                    kind: d.kind,
                    format_version: d.format_version,
                    head_seq: 0,
                    created_by: by.clone(),
                    created_at: now,
                    updated_at: now,
                    deleted_at: None,
                };
                let read = if copy.kind == "assembly" {
                    Read::Waiting(copy, content)
                } else {
                    let (document, row) = write_snapshot(state, budget, copy, content).await?;
                    Read::Done(document, row)
                };
                Ok::<_, ApiError>((d.id, seq, read))
            }
            .await;
            if result.is_err() {
                failed.store(true, Ordering::SeqCst);
            }
            result
        })
        .buffer_unordered(READ_AT_ONCE);
    while let Some(read) = reads.next().await {
        let (source_id, seq, read) = match read {
            Ok(read) => read,
            Err(err) => {
                failure.get_or_insert(err);
                continue;
            }
        };
        match read {
            Read::Done(document, row) => {
                documents.insert(source_id, (document.id.clone(), seq));
                out.push((document, row));
            }
            Read::Waiting(document, content) => {
                documents.insert(source_id, (document.id.clone(), seq));
                waiting.push((document, content));
            }
        }
    }
    drop(reads);
    if let Some(err) = failure {
        return Err(err);
    }

    let mut sources: Vec<Id> = documents.keys().cloned().collect();
    sources.sort();
    let map = Arc::new(documents);
    let source = Arc::new(source);
    let map_ref = &map;
    let source_ref = &source;

    // First every assembly is re-pinned (CPU work, off the task) and its pins listed.
    let mut pending: Vec<Repinned> = Vec::new();
    let mut repinned = futures_util::stream::iter(waiting)
        .map(|(copy, content)| async move {
            let (map, source) = (map_ref.clone(), source_ref.clone());
            tokio::task::spawn_blocking(move || {
                let (content, _) = repin(&content, &map, &source);
                let copies: HashSet<&str> = map.values().map(|(id, _)| id.as_str()).collect();
                let pinned = assemblies::pins(&content)
                    .into_iter()
                    .filter(|(_, p)| !copies.contains(&*p.part))
                    .map(|(id, p)| (id, p.part.to_string()))
                    .collect();
                (copy, content, pinned)
            })
            .await
        })
        .buffer_unordered(READ_AT_ONCE);
    while let Some(done) = repinned.next().await {
        pending.push(done?);
    }
    drop(repinned);

    // Then the parts they still pin outside the copy are looked up in one batch: a pin into the
    // source's project is counted; a pin into a project the caller cannot open is dropped.
    let outside_ids: Vec<Id> = pending
        .iter()
        .flat_map(|(_, _, pinned)| pinned.iter().map(|(_, part)| part.clone()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let found: HashMap<Id, PartRow> = if outside_ids.is_empty() {
        HashMap::new()
    } else {
        state
            .store
            .parts_by_ids(&outside_ids)
            .await?
            .into_iter()
            .map(|p| (p.id.clone(), p))
            .collect()
    };
    let access = if found.values().any(|p| p.project_id != from.project) {
        Some(Access::of(state.store.as_ref(), by, from.org).await?)
    } else {
        None
    };
    let unopenable = |part: &Id| {
        found.get(part).is_some_and(|p| {
            p.project_id != from.project
                && access
                    .as_ref()
                    .is_some_and(|a| !a.opens(&p.org_id, &p.project_id))
        })
    };

    let mut staged: Vec<(Document, Value)> = Vec::with_capacity(pending.len());
    let mut refs: Vec<(Id, Vec<AssemblyRefRow>)> = Vec::new();
    let mut to_source = 0;
    let mut dropped = 0;
    let mut outside = BTreeSet::new();
    for (copy, content, pinned) in pending {
        let mut cut: HashSet<Arc<str>> = HashSet::new();
        for (component, part) in &pinned {
            if unopenable(part) {
                cut.insert(component.clone());
            } else if found
                .get(part)
                .is_some_and(|p| p.project_id == from.project)
            {
                to_source += 1;
            }
        }
        let content = if cut.is_empty() {
            content
        } else {
            dropped += cut.len();
            without_refs(&content, &cut)
        };
        let rows: Vec<AssemblyRefRow> = assemblies::rows(&content)
            .into_iter()
            .map(|r| AssemblyRefRow {
                assembly_id: copy.id.clone(),
                component_id: r.component_id,
                part_id: r.part_id,
                seq: i64::try_from(r.seq).unwrap_or(i64::MAX),
            })
            .collect();
        outside.extend(
            pinned
                .into_iter()
                .filter(|(component, _)| !cut.contains(component))
                .map(|(_, part)| part),
        );
        if !rows.is_empty() {
            refs.push((copy.id.clone(), rows));
        }
        staged.push((copy, content));
    }

    // Last the assemblies are encoded and written.
    let mut written = futures_util::stream::iter(staged)
        .take_while(|_| std::future::ready(!failed.load(Ordering::SeqCst)))
        .map(|(copy, content)| async move {
            let result = write_snapshot(state, budget, copy, content).await;
            if result.is_err() {
                failed.store(true, Ordering::SeqCst);
            }
            result
        })
        .buffer_unordered(READ_AT_ONCE);
    let mut failure: Option<ApiError> = None;
    while let Some(done) = written.next().await {
        match done {
            Ok(pair) => out.push(pair),
            Err(err) => {
                failure.get_or_insert(err);
            }
        }
    }
    drop(written);
    if let Some(err) = failure {
        return Err(err);
    }
    Ok(Prepared {
        folders,
        documents: out,
        sources,
        refs,
        outside: outside.into_iter().collect(),
        pins_to_source: to_source,
        pins_dropped: dropped,
        keys: Vec::new(),
    })
}

/// The document with the `ref` removed from each of the components `ids`: a component with no
/// pin is one openswx shows as "Not available" (it never fetches a part for it), and the server
/// holds no row for it. Everything else is kept.
pub fn without_refs(doc: &Value, ids: &HashSet<Arc<str>>) -> Value {
    let (Value::Map(top), Some(Value::Keyed(components))) = (doc, doc.at(&["components"])) else {
        return doc.clone();
    };
    let mut out = components.clone();
    for id in ids {
        let Some(Value::Map(c)) = components.get(id) else {
            continue;
        };
        if let Some(next) = out.updated(id, Value::Map(c.without("ref"))) {
            out = next;
        }
    }
    Value::Map(top.update("components".into(), Value::Keyed(out)))
}

/// Best-effort removal of written snapshots (an orphan file is harmless).
pub async fn forget(state: &AppState, keys: &[String]) {
    for key in keys {
        if let Err(e) = state.blobs.delete(key).await {
            tracing::warn!("could not remove the unused snapshot {key}: {e:#}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oswx_core::Plain;

    fn folder(id: &str, parent: Option<&str>) -> Folder {
        Folder {
            id: id.into(),
            project_id: "p".into(),
            parent_id: parent.map(Into::into),
            name: id.into(),
            created_at: 0.0,
        }
    }

    #[test]
    fn a_document_in_a_folder_the_listing_lacks_is_a_conflict() {
        let doc = |folder: Option<&str>| Document {
            id: "d".into(),
            project_id: "p".into(),
            folder_id: folder.map(Into::into),
            name: "d".into(),
            kind: "part".into(),
            format_version: None,
            head_seq: 0,
            created_by: "u".into(),
            created_at: 0.0,
            updated_at: 0.0,
            deleted_at: None,
        };
        let map = HashMap::from([("f".to_owned(), "f2".to_owned())]);
        assert_eq!(folder_for(&map, &doc(None)).unwrap(), None);
        assert_eq!(
            folder_for(&map, &doc(Some("f"))).unwrap(),
            Some("f2".into())
        );
        match folder_for(&map, &doc(Some("gone"))) {
            Err(ApiError::Conflict(m)) => assert_eq!(m, CHANGED),
            other => panic!("expected a conflict, got {other:?}"),
        }
    }

    #[test]
    fn copy_fits_at_the_caps() {
        assert!(copy_fits(1000, 1000).is_ok());
        for (d, f) in [(1001, 0), (0, 1001)] {
            match copy_fits(d, f) {
                Err(ApiError::Unprocessable(m)) => assert_eq!(m, TOO_LARGE),
                other => panic!("expected TOO_LARGE, got {other:?}"),
            }
        }
    }

    #[test]
    fn parents_first_orders_a_deep_tree() {
        // f0 is the top; f(i) is in f(i-1). Given deepest first.
        let mut chain: Vec<Folder> = (0..50)
            .map(|i| {
                let parent = (i > 0).then(|| format!("f{}", i - 1));
                folder(&format!("f{i}"), parent.as_deref())
            })
            .collect();
        chain.reverse();
        let ordered = parents_first(chain).unwrap();
        let names: Vec<_> = ordered.iter().map(|f| f.id.clone()).collect();
        let expected: Vec<_> = (0..50).map(|i| format!("f{i}")).collect();
        assert_eq!(names, expected);
        let unknown = vec![folder("a", Some("ghost"))];
        assert!(parents_first(unknown).is_err());
        let cycle = vec![folder("a", Some("b")), folder("b", Some("a"))];
        assert!(parents_first(cycle).is_err());
    }

    fn json(j: serde_json::Value) -> Value {
        fn plain(j: &serde_json::Value) -> Plain {
            match j {
                serde_json::Value::Null => Plain::Nil,
                serde_json::Value::Bool(b) => Plain::from(*b),
                serde_json::Value::Number(n) => match n.as_i64() {
                    Some(i) => Plain::from(i),
                    None => Plain::from(n.as_f64().unwrap()),
                },
                serde_json::Value::String(s) => Plain::from(s.as_str()),
                serde_json::Value::Array(a) => Plain::Array(a.iter().map(plain).collect()),
                serde_json::Value::Object(o) => Plain::Map(
                    o.iter()
                        .map(|(k, v)| (Plain::from(k.as_str()), plain(v)))
                        .collect(),
                ),
            }
        }
        Value::from_plain(&plain(&j)).unwrap()
    }

    fn component(id: &str, part: &str, seq: i64) -> serde_json::Value {
        serde_json::json!({"id": id, "name": format!("C-{id}"), "x": [1, 2, 3], "fixed": false,
            "ref": {"document": part, "seq": seq, "version": "v1"}})
    }

    fn assembly(components: Vec<serde_json::Value>) -> Value {
        json(
            serde_json::json!({"components": components, "mates": [{"id": "m1", "a": "c1"}],
            "features": []}),
        )
    }

    fn ids() -> (HashMap<Id, (Id, Seq)>, HashSet<Id>) {
        let map = HashMap::from([("P".to_owned(), ("P2".to_owned(), 3))]);
        let source = HashSet::from(["P".to_owned()]);
        (map, source)
    }

    fn ref_of(doc: &Value, component: &str) -> (String, i64, Option<String>) {
        let Some(Value::Map(r)) = doc.at(&["components", component, "ref"]) else {
            panic!("no ref");
        };
        let (Some(Value::Str(d)), Some(Value::Int(s))) = (r.get("document"), r.get("seq")) else {
            panic!("a malformed ref");
        };
        let version = match r.get("version") {
            Some(Value::Str(v)) => Some(v.to_string()),
            _ => None,
        };
        (d.to_string(), *s, version)
    }

    #[test]
    fn repin_maps_only_the_copied_state() {
        let (map, source) = ids();
        let doc = assembly(vec![
            component("c1", "P", 3),
            component("c2", "P", 1),
            component("c3", "X", 5),
        ]);
        let (out, left) = repin(&doc, &map, &source);
        assert_eq!(ref_of(&out, "c1"), ("P2".into(), 0, Some("v1".into())));
        assert_eq!(ref_of(&out, "c2"), ("P".into(), 1, Some("v1".into())));
        assert_eq!(ref_of(&out, "c3"), ("X".into(), 5, Some("v1".into())));
        assert_eq!(left, 1, "only P@1 is a pin kept into the source");
        let part = json(serde_json::json!({"features": []}));
        let (same, left) = repin(&part, &map, &source);
        assert_eq!(same, part);
        assert_eq!(left, 0);
    }

    #[test]
    fn repin_keeps_everything_but_the_ref() {
        let (map, source) = ids();
        let doc = assembly(vec![component("c1", "P", 3), component("c2", "X", 2)]);
        let (out, _) = repin(&doc, &map, &source);
        for key in ["id", "name", "x", "fixed"] {
            assert_eq!(
                out.at(&["components", "c1", key]),
                doc.at(&["components", "c1", key]),
                "{key}"
            );
        }
        assert_eq!(out.at(&["mates"]), doc.at(&["mates"]));
        assert_eq!(out.at(&["features"]), doc.at(&["features"]));
        assert_eq!(out.at(&["components", "c2"]), doc.at(&["components", "c2"]));
        assert_eq!(
            out.at(&["components"]).map(|c| match c {
                Value::Keyed(k) => k.len(),
                _ => 0,
            }),
            Some(2)
        );
    }
}
