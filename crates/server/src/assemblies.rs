//! Assemblies: documents whose components use parts by reference.
//!
//! A cloud assembly carries no copies of its parts. Each component says which part document it
//! uses and at which state of that part's history:
//!
//! ```json
//! {"id": "c1", "x": [0, 0, 0, 0, 0, 0], "ref": {"document": "<part id>", "seq": 42, "version": "Rev A"}}
//! ```
//!
//! `seq` is what counts (a state of a document never changes); `version` is the label the person
//! picked, kept for display and never checked against the part's versions (as the Python server:
//! a version is a label on a seq, and deleting or renaming one must not break assemblies). So
//! editing a part never changes an assembly; its users learn that something newer exists (`GET
//! .../references`, and `reference.update` when the part gets a named version) and move a
//! component to it by changing its `ref` like any other edit.
//!
//! # What is checked
//!
//! A component points at a part or at another assembly (a subassembly), the same way. Choosing a
//! document, or another state of one, needs that document: when a change gives a component a
//! `(document, seq)` it did not have (a new component, or another pin), the document must exist,
//! not be deleted, be a `part` or an `assembly`, be in the assembly's organisation, be one the
//! acting user can open (any role in its project), and have that state. Every failure says the
//! same ([`no_part`]), so that a document one cannot open is told apart from nothing. When those
//! pass, the trees of the assembly states chosen are walked (see "Nesting"). Moving, renaming or
//! removing a component, or relabelling it (same document and seq), needs nothing of the document;
//! nor does a revert or restore that brings back a component as it was (it may even point at a
//! document deleted since), nor an undo that brings it back exactly as the undone change's kept
//! inverse holds it (a client sends its undo's operations itself): these bring back components
//! without a walk, as their states were once accepted. Such a change that re-pins a component that
//! stays is checked like any other.
//!
//! The checks read the store, so the room runs them off its task ([`check_choices`]); the
//! documents chosen travel with the journal record ([`crate::record::Extra::AssemblyRefs`]), which
//! locks each of them and refuses the record if one was deleted meanwhile. The journal does not
//! walk again.
//!
//! # Nesting
//!
//! A state of a document never changes, so neither does the tree under an assembly state: the
//! components it held then, at their pinned states, and theirs, down to parts. That tree is read
//! from `assembly_ref_history` ([`Store::nested_states`]), which keeps the range of the
//! assembly's states in which each component pointed at each `(document, seq)`. Choosing the
//! assembly state `Y@s` in the assembly `X` is refused:
//!
//! - when `Y` is `X`, or `Y@s`'s tree holds any state of `X` ([`uses_this`]): a cycle. An older
//!   state of `X` may well be in another assembly's tree; `X` just cannot use that assembly now;
//! - when `Y@s`'s tree is more than `MAX_NESTING - 1` levels deep, counting `Y@s` as the first, so
//!   that `X` is at most [`MAX_NESTING`] levels (an assembly holding only parts is one level)
//!   ([`nested_too_deeply`]);
//! - when the walk meets more than [`MAX_WALK_STATES`] distinct assembly states
//!   ([`too_large_to_check`]).
//!
//! These come only after the access checks passed. The walk ([`Walk`]) goes breadth-first, one
//! batched read per level (at most `MAX_WALK_STATES / 128` = 32 statements, so up to 480 in all
//! over `MAX_NESTING - 1` levels), all the assembly states a change chooses together, each tagged with
//! the first component (in the order given) choosing it; a state below carries the tag of the
//! first state (in level order) reaching it, and a refusal names the tag of the state causing
//! it. A state is expanded at most once **per level**, not once in all: a state met first at
//! level 2 may be met again at level 9, and the deeper path must count. The bound on distinct
//! states counts across the whole walk.
//!
//! The `assembly_refs` table keeps, per assembly, `(component, part, seq)` for every component. It
//! is rewritten (whole) with the record of a change that alters that set, and only then.
//!
//! # Lock order
//!
//! **Part rows are always locked in ascending id order**, each once: by the journal's check of the
//! parts a record chose, by assembly creation (both through [`chosen_parts`], which sorts), and by
//! a project's deletion ([`crate::store::Tx::mark_project_documents_deleted`]). So two transactions
//! locking some of the same part rows (on PostgreSQL) never wait for each other in a cycle. The
//! same holds for every document row, an assembly's own included: the journal locks the rows of
//! all the documents and chosen parts of a batch in id order before it writes, and a deletion the
//! rows of everything it removes ([`crate::store`], "Lock order").

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use oswx_core::{Op, Seq, Value, Write};

use crate::access::parse_role;
use crate::record::{AssemblyRef, ChosenPart};
use crate::security::OrgRole;
use crate::store::{Id, NestedRef, PartRow, Store};

/// The most distinct parts one change (or one new assembly) may newly choose.
pub const MAX_CHOSEN_PARTS: usize = 1024;
/// The most levels of assemblies: an assembly holding only parts is one level, so a chosen
/// assembly state's tree may be at most `MAX_NESTING - 1` levels deep.
pub const MAX_NESTING: usize = 16;
/// The most distinct assembly states one walk may visit.
pub const MAX_WALK_STATES: usize = 4096;
/// The longest `ref.version` label.
pub const MAX_VERSION_LABEL: usize = 200;
/// The longest `ref.document` (a document id).
const MAX_PART_ID: usize = 32;
/// What a part (not an assembly) is told when a change touches `components` or `mates`.
pub const ONLY_ASSEMBLIES: &str = "only assemblies have components and mates";
/// The lists only an assembly has.
const ASSEMBLY_LISTS: [&str; 2] = ["components", "mates"];

/// What every failed reference check says: the same for a document that does not exist, one in
/// another organisation, one the user cannot open, one deleted, and a state the document does not
/// have.
pub fn no_part(component: &str) -> String {
    format!("component {component}: there is no part or assembly you can use at that state")
}

/// What a component is told whose chosen assembly is this one, or holds a state of it.
pub fn uses_this(component: &str) -> String {
    format!("component {component}: that assembly uses this one")
}

/// What a component is told whose chosen assembly state's tree is more than `MAX_NESTING - 1`
/// levels deep.
pub fn nested_too_deeply(component: &str) -> String {
    format!("component {component}: that assembly is nested too deeply to use here")
}

/// What a component is told whose chosen assembly state's tree takes the walk past
/// [`MAX_WALK_STATES`] states.
pub fn too_large_to_check(component: &str) -> String {
    format!("component {component}: that assembly is too large to check")
}

fn needs_ref(component: &str) -> String {
    format!(
        "component {component} needs ref: {{document: <part or assembly document id>, seq: \
         <number>}}"
    )
}

/// What a component points at: a part and a state of it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pin {
    pub part: Arc<str>,
    pub seq: i64,
}

/// The pin of the component `id`, or why it has none (a message for the client, about the
/// component's shape only).
pub fn pin_of(id: &str, component: &Value) -> Result<Pin, String> {
    let Value::Map(c) = component else {
        return Err(needs_ref(id));
    };
    if c.contains_key("part") {
        return Err(format!(
            "component {id}: a cloud assembly refers to its parts ('ref'); it does not carry copies"
        ));
    }
    let Some(Value::Map(r)) = c.get("ref") else {
        return Err(needs_ref(id));
    };
    let (Some(Value::Str(part)), Some(Value::Int(seq))) = (r.get("document"), r.get("seq")) else {
        return Err(needs_ref(id));
    };
    if part.is_empty() || *seq < 0 {
        return Err(needs_ref(id));
    }
    match r.get("version") {
        None | Some(Value::Null) => {}
        Some(Value::Str(v)) if v.chars().count() <= MAX_VERSION_LABEL => {}
        Some(_) => {
            return Err(format!(
                "component {id}: ref.version is a version name of at most {MAX_VERSION_LABEL} \
                 characters"
            ));
        }
    }
    if part.chars().count() > MAX_PART_ID || part.contains('\0') {
        // (No document has such an id.)
        return Err(no_part(id));
    }
    Ok(Pin {
        part: part.clone(),
        seq: *seq,
    })
}

/// The components of a document, by id (none if it has no keyed `components` list).
fn components(doc: &Value) -> Vec<(&Arc<str>, &Value)> {
    match doc.at(&["components"]) {
        Some(Value::Keyed(k)) => k.iter().map(|(id, _, v)| (id, v)).collect(),
        _ => Vec::new(),
    }
}

/// Every component's pin, by component id; a component without a valid one (which the checks
/// never let in) is left out.
pub fn pins(doc: &Value) -> BTreeMap<Arc<str>, Pin> {
    components(doc)
        .into_iter()
        .filter_map(|(id, c)| pin_of(id, c).ok().map(|p| (id.clone(), p)))
        .collect()
}

/// Every component's pin, by component id, for a new assembly (whose every component is chosen):
/// `Err` for a component without a valid one, or more than [`MAX_CHOSEN_PARTS`] distinct parts.
pub fn chosen_in(doc: &Value) -> Result<Vec<(Arc<str>, Pin)>, String> {
    let mut out = Vec::new();
    let mut parts = HashSet::new();
    for (id, c) in components(doc) {
        let pin = pin_of(id, c)?;
        parts.insert(pin.part.clone());
        if parts.len() > MAX_CHOSEN_PARTS {
            return Err(format!(
                "an assembly may use parts from at most {MAX_CHOSEN_PARTS} documents"
            ));
        }
        out.push((id.clone(), pin));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// The `assembly_refs` rows of a whole assembly, by component id.
pub fn rows(doc: &Value) -> Vec<AssemblyRef> {
    pins(doc)
        .into_iter()
        .map(|(id, p)| AssemblyRef {
            component_id: id.to_string(),
            part_id: p.part.to_string(),
            seq: Seq::try_from(p.seq).unwrap_or_default(),
        })
        .collect()
}

/// Whether a change writes anything in `components` or `mates` (a part must not).
pub fn touches_assembly_lists(writes: &BTreeSet<Write>) -> bool {
    writes.iter().any(|w| {
        let first = match w {
            Write::At(p) | Write::Position(p, _) => p.first(),
        };
        first.is_some_and(|s| ASSEMBLY_LISTS.contains(&&**s))
    })
}

/// What a change does to an assembly's references.
#[derive(Debug, Clone, Default)]
pub struct RefChange {
    /// The components given a pin they did not have, which must be checked
    /// ([`check_choices`]), by component id.
    pub chosen: Vec<(Arc<str>, Pin)>,
    /// The assembly's rows after the change, when it alters them (`None`: unchanged).
    pub rows: Option<Vec<AssemblyRef>>,
}

impl RefChange {
    /// Whether there is anything to check or write.
    pub fn is_empty(&self) -> bool {
        self.chosen.is_empty() && self.rows.is_none()
    }

    /// The distinct parts chosen, each with the first component choosing it.
    pub fn chosen_parts(&self) -> Vec<ChosenPart> {
        chosen_parts(&self.chosen)
    }
}

/// The distinct parts of `chosen`, each with the first component choosing it, **in ascending part
/// id order**: the order part rows are locked in (see the module's "Lock order").
pub fn chosen_parts(chosen: &[(Arc<str>, Pin)]) -> Vec<ChosenPart> {
    let mut seen = HashSet::new();
    let mut out: Vec<ChosenPart> = chosen
        .iter()
        .filter(|(_, p)| seen.insert(p.part.clone()))
        .map(|(id, p)| ChosenPart {
            part_id: p.part.to_string(),
            component_id: id.to_string(),
        })
        .collect();
    out.sort_by(|a, b| a.part_id.cmp(&b.part_id));
    out
}

/// Whether a component has no pin at all: an object with neither `ref` nor `part` (a copy drops a
/// pin into a project the copier cannot open this way). Anything else without a valid pin is
/// malformed, not bare.
pub fn is_bare(component: &Value) -> bool {
    matches!(component, Value::Map(c) if !c.contains_key("ref") && !c.contains_key("part"))
}

/// The ids of the pin-less components ([`is_bare`]) an operation list inserts into `components`:
/// what the kept inverse of an undone change would put back besides pins.
pub fn inserted_bare(ops: &[Op]) -> HashSet<Arc<str>> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Insert { list, item, .. } if list.len() == 1 && &*list[0] == "components" => {
                let Value::Map(m) = item else {
                    return None;
                };
                let Some(Value::Str(id)) = m.get("id") else {
                    return None;
                };
                is_bare(item).then(|| id.clone())
            }
            _ => None,
        })
        .collect()
}

/// The pins of the components an operation list inserts into `components`, by component id: what
/// the kept inverse of an undone change would put back.
pub fn inserted_pins(ops: &[Op]) -> HashMap<Arc<str>, Pin> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Insert { list, item, .. } if list.len() == 1 && &*list[0] == "components" => {
                let Value::Map(m) = item else {
                    return None;
                };
                let Some(Value::Str(id)) = m.get("id") else {
                    return None;
                };
                pin_of(id, item).ok().map(|pin| (id.clone(), pin))
            }
            _ => None,
        })
        .collect()
}

/// What a change that turned `before` into `after`, writing `writes`, does to the assembly's
/// references. `restored(id, pin)`: a component the change adds with this pin comes back as it was
/// (an undo, a revert, a restore putting back what was there) and needs no check. Looks only at
/// the components the change writes (all of them only when it replaces the whole list). `Err`: a
/// component it writes has no valid pin, or the change chooses more than [`MAX_CHOSEN_PARTS`]
/// parts.
///
/// A component with no pin at all ([`is_bare`]) is not a reference change as long as it stays so:
/// a write that keeps a bare component bare (a move, a rename, a whole-list write) needs nothing,
/// and neither does one that brings it back as it was (`restored_bare(id, present)`: an undo, a
/// revert; `present` says the component is in `before`, and an undo's kept inverse can bring back a
/// bare component only where there is none, never strip the pin of one that has since got one).
/// Any other write that leaves a component bare, or malformed, is refused as before; giving a bare
/// component a `ref` is a new pin like any other.
pub fn ref_change(
    before: &Value,
    after: &Value,
    writes: &BTreeSet<Write>,
    restored: impl Fn(&str, &Pin) -> bool,
    restored_bare: impl Fn(&str, bool) -> bool,
) -> Result<RefChange, String> {
    let mut whole = false;
    let mut touched: BTreeSet<Arc<str>> = BTreeSet::new();
    for w in writes {
        if let Write::At(p) = w
            && p.first().is_some_and(|s| &**s == "components")
        {
            match p.get(1) {
                Some(id) => {
                    touched.insert(id.clone());
                }
                None => whole = true,
            }
        }
    }
    if whole {
        let ok = match after.at(&["components"]) {
            None | Some(Value::Keyed(_)) => true,
            Some(Value::List(items)) => items.is_empty(),
            Some(_) => false,
        };
        if !ok {
            return Err("components must be a list of objects with distinct ids".into());
        }
        touched.extend(components(before).into_iter().map(|(id, _)| id.clone()));
        touched.extend(components(after).into_iter().map(|(id, _)| id.clone()));
    }
    let mut out = RefChange::default();
    let mut altered = false;
    let mut parts = HashSet::new();
    for id in touched {
        let was = before.at(&["components", &id]);
        let old = was.and_then(|c| pin_of(&id, c).ok());
        let new = match after.at(&["components", &id]) {
            Some(c) if is_bare(c) => {
                if !(was.is_some_and(is_bare) || restored_bare(&id, was.is_some())) {
                    return Err(needs_ref(&id));
                }
                None
            }
            Some(c) => Some(pin_of(&id, c)?),
            None => None,
        };
        if old == new {
            continue;
        }
        altered = true;
        if let Some(pin) = new
            && (old.is_some() || !restored(&id, &pin))
        {
            parts.insert(pin.part.clone());
            if parts.len() > MAX_CHOSEN_PARTS {
                return Err(format!(
                    "a change may choose parts from at most {MAX_CHOSEN_PARTS} documents"
                ));
            }
            out.chosen.push((id, pin));
        }
    }
    if altered {
        out.rows = Some(rows(after));
    }
    Ok(out)
}

/// Which projects of one organisation a user can open.
#[derive(Debug, Clone)]
pub struct Access {
    org: Id,
    /// An organisation owner or admin: every project.
    all: bool,
    projects: HashSet<Id>,
}

impl Access {
    /// What `user` can open in `org`: three reads at most (the membership, the user's project
    /// rows, the organisation's libraries).
    pub async fn of(store: &dyn Store, user: &str, org: &str) -> anyhow::Result<Access> {
        let mut access = Access {
            org: org.to_owned(),
            all: false,
            projects: HashSet::new(),
        };
        if let Some(m) = store.org_member(org, user).await? {
            let role = parse_role::<OrgRole>(&m.role)?;
            if role >= OrgRole::Admin {
                access.all = true;
            } else {
                access.projects = store
                    .member_projects(org, user)
                    .await?
                    .into_iter()
                    .map(|p| p.id)
                    .collect();
                // Libraries visible to the organisation count as opened, as `role_in_project` says.
                access.projects.extend(
                    store
                        .org_libraries(org)
                        .await?
                        .into_iter()
                        .filter(|p| crate::access::org_view(p, Some(role)).is_some())
                        .map(|p| p.id),
                );
            }
        }
        Ok(access)
    }

    /// Whether the user can open the project `project` of the organisation `org`.
    pub fn opens(&self, org: &str, project: &str) -> bool {
        org == self.org && (self.all || self.projects.contains(project))
    }
}

/// Checks the documents the assembly `assembly` of the organisation `org` newly chooses for `user`
/// (see the module documentation). Answers the first failure's message ([`no_part`]) for the first
/// component, in the order given, whose choice fails; when every choice passes, walks the trees of
/// the assembly states chosen ([`check_nesting`]). Reads the documents in batches, then the user's
/// roles, then the walk one level at a time. The outer `Err` is a store failure.
pub async fn check_choices(
    store: &dyn Store,
    assembly: &str,
    org: &str,
    user: &str,
    chosen: &[(Arc<str>, Pin)],
) -> anyhow::Result<Result<(), String>> {
    let ids: Vec<Id> = chosen
        .iter()
        .map(|(_, p)| p.part.to_string())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if ids.is_empty() {
        return Ok(Ok(()));
    }
    let found: HashMap<Id, PartRow> = store
        .parts_by_ids(&ids)
        .await?
        .into_iter()
        .map(|p| (p.id.clone(), p))
        .collect();
    let access = Access::of(store, user, org).await?;
    for (id, pin) in chosen {
        let usable = found.get(&*pin.part).is_some_and(|p| {
            p.deleted_at.is_none()
                // Named, not negated: a document kind added later is refused until allowed here.
                && (p.kind == "part" || p.kind == "assembly")
                && access.opens(&p.org_id, &p.project_id)
                && pin.seq <= p.head_seq
        });
        if !usable {
            return Ok(Err(no_part(id)));
        }
    }
    let nested: Vec<(Arc<str>, Pin)> = chosen
        .iter()
        .filter(|(_, pin)| found.get(&*pin.part).is_some_and(|p| p.kind == "assembly"))
        .cloned()
        .collect();
    check_nesting(store, assembly, &nested).await
}

/// Walks the trees of the assembly states `start` (chosen by components of `assembly`, in order)
/// one level at a time ([`Walk`], one [`Store::nested_states`] per level): `Err` with the message
/// for the component whose tree holds `assembly`, is too deep, or makes the walk too large (see
/// the module's "Nesting"). The outer `Err` is a store failure.
pub async fn check_nesting(
    store: &dyn Store,
    assembly: &str,
    start: &[(Arc<str>, Pin)],
) -> anyhow::Result<Result<(), String>> {
    let mut walk = match Walk::new(assembly, start) {
        Ok(walk) => walk,
        Err(message) => return Ok(Err(message)),
    };
    while !walk.wanted().is_empty() {
        let rows = store.nested_states(walk.wanted()).await?;
        if let Err(message) = walk.feed(&rows) {
            return Ok(Err(message));
        }
    }
    Ok(Ok(()))
}

/// A walk down the trees of assembly states, one level at a time (see the module's "Nesting").
/// It reads nothing itself: [`Walk::wanted`] is the level whose history rows it needs next, and
/// [`Walk::feed`] takes them.
#[derive(Debug)]
pub struct Walk {
    /// The assembly whose components chose the start: no state of it may be in a tree.
    assembly: Id,
    /// The level of `wanted` (the chosen states are level 1).
    level: usize,
    /// The states of this level, each once, in level order.
    wanted: Vec<(Id, i64)>,
    /// For each of `wanted`, the component a refusal it causes names.
    tags: Vec<Arc<str>>,
    /// Every distinct state met so far, at any level.
    seen: HashSet<(Id, i64)>,
}

impl Walk {
    /// A walk of the trees of `start`, the chosen pins (in order) whose document is an
    /// assembly: level 1, each state once, tagged with the first component choosing it. `Err`
    /// ([`uses_this`]) when one of them is `assembly` itself, or ([`too_large_to_check`]) when
    /// they are more than [`MAX_WALK_STATES`] states.
    pub fn new(assembly: &str, start: &[(Arc<str>, Pin)]) -> Result<Walk, String> {
        if let Some((component, _)) = start.iter().find(|(_, pin)| &*pin.part == assembly) {
            return Err(uses_this(component));
        }
        let mut walk = Walk {
            assembly: assembly.to_owned(),
            level: 1,
            wanted: Vec::new(),
            tags: Vec::new(),
            seen: HashSet::new(),
        };
        for (component, pin) in start {
            let state = (pin.part.to_string(), pin.seq);
            if walk.seen.insert(state.clone()) {
                if walk.seen.len() > MAX_WALK_STATES {
                    return Err(too_large_to_check(component));
                }
                walk.wanted.push(state);
                walk.tags.push(component.clone());
            }
        }
        Ok(walk)
    }

    /// The states whose history rows the walk needs next (empty: the walk is done).
    pub fn wanted(&self) -> &[(Id, i64)] {
        &self.wanted
    }

    /// Takes the history rows read for [`Walk::wanted`] (rows outside those states are ignored)
    /// and moves to the next level: the assembly states they pin, each once, tagged as the first
    /// state (in level order) pinning it. `Err`, checked in this order: a child is a state of the
    /// assembly ([`uses_this`]); the next level is not empty and past `MAX_NESTING - 1`
    /// ([`nested_too_deeply`]); the walk has now met more than [`MAX_WALK_STATES`] distinct
    /// states ([`too_large_to_check`]). Each names the offending state's component.
    pub fn feed(&mut self, rows: &[NestedRef]) -> Result<(), String> {
        if self.wanted.is_empty() {
            return Ok(());
        }
        // The level is, in effect, every (wanted state, row valid at it) pair in level order, then
        // row order: a row's first pair is at the first wanted state (in level order) at which it
        // is valid. That state is found for each row by a range minimum over the assembly's
        // wanted seqs ([`LevelIndex`]), so the work is O(rows log rows), however many wanted
        // states a row is valid at.
        let index = LevelIndex::new(&self.wanted);
        let mut firsts: Vec<(usize, usize)> = Vec::new();
        for (at, r) in rows.iter().enumerate() {
            if let Some(i) = index.first_valid(r) {
                firsts.push((i, at));
            }
        }
        // Rows of one assembly keep their order; rows of two assemblies never share a state.
        firsts.sort_unstable();
        if let Some(&(i, _)) = firsts
            .iter()
            .find(|&&(_, at)| rows[at].document_id == self.assembly)
        {
            return Err(uses_this(&self.tags[i]));
        }
        if let Some(&(i, _)) = firsts.first()
            && self.level + 1 >= MAX_NESTING
        {
            return Err(nested_too_deeply(&self.tags[i]));
        }
        let mut next = Vec::new();
        let mut tags = Vec::new();
        let mut in_next: HashSet<(&str, i64)> = HashSet::new();
        for (i, at) in firsts {
            let r = &rows[at];
            if !in_next.insert((&r.document_id, r.document_seq)) {
                continue;
            }
            let state = (r.document_id.clone(), r.document_seq);
            // Stops as soon as the bound is crossed.
            if !self.seen.contains(&state) {
                if self.seen.len() + 1 > MAX_WALK_STATES {
                    return Err(too_large_to_check(&self.tags[i]));
                }
                self.seen.insert(state.clone());
            }
            next.push(state);
            tags.push(self.tags[i].clone());
        }
        self.wanted = next;
        self.tags = tags;
        self.level += 1;
        Ok(())
    }
}

/// The wanted states of one level, by assembly: each assembly's seqs ascending with their
/// position in the level, and a sparse table of the least position over every power-of-two run
/// of them, so the first wanted state (in level order) in a range of seqs costs O(1).
struct LevelIndex<'a> {
    by_assembly: HashMap<&'a str, Runs>,
}

struct Runs {
    /// The assembly's wanted seqs, ascending (each once: the level holds a state once).
    seqs: Vec<i64>,
    /// `least[k][j]`: the least level position among `seqs[j .. j + 2^k]`.
    least: Vec<Vec<usize>>,
}

impl<'a> LevelIndex<'a> {
    fn new(wanted: &'a [(Id, i64)]) -> LevelIndex<'a> {
        let mut grouped: HashMap<&str, Vec<(i64, usize)>> = HashMap::new();
        for (at, (assembly, seq)) in wanted.iter().enumerate() {
            grouped.entry(assembly).or_default().push((*seq, at));
        }
        let by_assembly = grouped
            .into_iter()
            .map(|(assembly, mut states)| {
                states.sort_unstable();
                let seqs = states.iter().map(|(seq, _)| *seq).collect();
                let mut least = vec![states.iter().map(|(_, at)| *at).collect::<Vec<_>>()];
                let mut width = 1;
                while width * 2 <= states.len() {
                    let below = least.last().expect("level 0 is there");
                    let level = (0..=states.len() - width * 2)
                        .map(|j| below[j].min(below[j + width]))
                        .collect();
                    least.push(level);
                    width *= 2;
                }
                (assembly, Runs { seqs, least })
            })
            .collect();
        LevelIndex { by_assembly }
    }

    /// The level position of the first wanted state at which `r` is valid, if any.
    fn first_valid(&self, r: &NestedRef) -> Option<usize> {
        let runs = self.by_assembly.get(r.assembly_id.as_str())?;
        let lo = runs.seqs.partition_point(|&s| s < r.from_seq);
        let hi = match r.to_seq {
            Some(to) => runs.seqs.partition_point(|&s| s < to),
            None => runs.seqs.len(),
        };
        if lo >= hi {
            return None;
        }
        let k = (hi - lo).ilog2() as usize;
        Some(runs.least[k][lo].min(runs.least[k][hi - (1 << k)]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::content::plain_from_json;
    use serde_json::json;

    fn value(j: serde_json::Value) -> Value {
        Value::from_plain(&plain_from_json(&j)).unwrap()
    }

    #[test]
    fn a_pin_needs_a_document_and_a_state() {
        let ok = value(json!({"id": "c1", "ref": {"document": "p", "seq": 3, "version": "A"}}));
        assert_eq!(
            pin_of("c1", &ok),
            Ok(Pin {
                part: Arc::from("p"),
                seq: 3
            })
        );
        for bad in [
            json!({"id": "c1"}),
            json!({"id": "c1", "ref": "p"}),
            json!({"id": "c1", "ref": {"document": 5, "seq": 1}}),
            json!({"id": "c1", "ref": {"document": "", "seq": 1}}),
            json!({"id": "c1", "ref": {"document": "p", "seq": -1}}),
            json!({"id": "c1", "ref": {"document": "p", "seq": 1.0}}),
            json!({"id": "c1", "ref": {"document": "p", "seq": true}}),
            json!({"id": "c1", "ref": {"document": "p", "seq": "1"}}),
        ] {
            assert_eq!(
                pin_of("c1", &value(bad.clone())),
                Err(needs_ref("c1")),
                "{bad}"
            );
        }
        let copy = value(json!({"id": "c1", "part": {}, "ref": {"document": "p", "seq": 1}}));
        assert!(
            pin_of("c1", &copy)
                .unwrap_err()
                .contains("does not carry copies")
        );
        let label = value(json!({"id": "c1", "ref": {"document": "p", "seq": 1, "version": 3}}));
        assert!(pin_of("c1", &label).unwrap_err().contains("version name"));
        let long = value(json!({"id": "c1", "ref": {"document": "a".repeat(33), "seq": 1}}));
        assert_eq!(pin_of("c1", &long), Err(no_part("c1")));
    }

    #[test]
    fn chosen_parts_come_once_each_in_ascending_id_order() {
        let pin = |part: &str| Pin {
            part: Arc::from(part),
            seq: 0,
        };
        let chosen = [
            (Arc::from("c1"), pin("p3")),
            (Arc::from("c2"), pin("p1")),
            (Arc::from("c3"), pin("p3")),
            (Arc::from("c4"), pin("p2")),
        ];
        let got: Vec<(String, String)> = chosen_parts(&chosen)
            .into_iter()
            .map(|c| (c.part_id, c.component_id))
            .collect();
        let want = [("p1", "c2"), ("p2", "c4"), ("p3", "c1")];
        let want: Vec<(String, String)> = want
            .iter()
            .map(|(p, c)| ((*p).to_owned(), (*c).to_owned()))
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn only_written_components_are_compared() {
        let before = value(json!({"components": [
            {"id": "c1", "ref": {"document": "p", "seq": 0}},
            {"id": "c2", "ref": {"document": "p", "seq": 0}}]}));
        let after = value(json!({"components": [
            {"id": "c1", "ref": {"document": "p", "seq": 0, "version": "x"}, "x": 1},
            {"id": "c2", "ref": {"document": "q", "seq": 2}},
            {"id": "c3", "ref": {"document": "r", "seq": 0}}]}));
        let w = |p: &[&str]| Write::At(p.iter().map(|s| Arc::from(*s)).collect());
        let writes: BTreeSet<Write> = [
            w(&["components", "c1", "x"]),
            w(&["components", "c2", "ref"]),
            w(&["components", "c3"]),
        ]
        .into();
        let rc = ref_change(&before, &after, &writes, |_, _| false, |_, _| false).unwrap();
        let chosen: Vec<&str> = rc.chosen.iter().map(|(id, _)| &**id).collect();
        assert_eq!(chosen, ["c2", "c3"]);
        assert_eq!(rc.rows.as_ref().unwrap().len(), 3);
        // Brought back by history: the new component needs no check; the re-pin does.
        let rc = ref_change(&before, &after, &writes, |_, _| true, |_, _| true).unwrap();
        let chosen: Vec<&str> = rc.chosen.iter().map(|(id, _)| &**id).collect();
        assert_eq!(chosen, ["c2"]);
        // A relabel alone changes nothing.
        let only = [w(&["components", "c1", "x"])].into();
        assert!(
            ref_change(&before, &after, &only, |_, _| false, |_, _| false)
                .unwrap()
                .is_empty()
        );
    }

    fn chosen(component: &str, document: &str, seq: i64) -> (Arc<str>, Pin) {
        (
            Arc::from(component),
            Pin {
                part: Arc::from(document),
                seq,
            },
        )
    }

    /// A history row: `assembly` pins `document@document_seq` in its states `from..to`.
    fn row(assembly: &str, from: i64, to: Option<i64>, document: &str, seq: i64) -> NestedRef {
        NestedRef {
            assembly_id: assembly.to_owned(),
            from_seq: from,
            to_seq: to,
            document_id: document.to_owned(),
            document_seq: seq,
        }
    }

    /// Runs a walk of `assembly` from `start` to the end, as [`check_nesting`] does, the store
    /// answering every level with all of `rows` (more than it would: the walk picks its own).
    fn walk(assembly: &str, start: &[(Arc<str>, Pin)], rows: &[NestedRef]) -> Result<(), String> {
        let mut walk = Walk::new(assembly, start)?;
        while !walk.wanted().is_empty() {
            walk.feed(rows)?;
        }
        Ok(())
    }

    /// `L{first}@0 -> L{first+1}@0 -> ... -> L{first+n-1}@0` under the prefix: `n` assembly
    /// states in a chain (the last holding only parts).
    fn chain(prefix: &str, n: usize) -> Vec<NestedRef> {
        (1..n)
            .map(|i| {
                row(
                    &format!("{prefix}{i}"),
                    0,
                    None,
                    &format!("{prefix}{}", i + 1),
                    0,
                )
            })
            .collect()
    }

    #[test]
    fn choosing_the_assembly_itself_is_a_cycle() {
        assert_eq!(
            Walk::new("X", &[chosen("c0", "P", 1), chosen("c1", "X", 3)]).err(),
            Some(uses_this("c1"))
        );
    }

    #[test]
    fn a_tree_that_holds_the_assembly_is_a_cycle() {
        let rows = [row("Y", 0, None, "Z", 1), row("Z", 1, None, "X", 0)];
        assert_eq!(
            walk("X", &[chosen("c1", "Y", 2)], &rows),
            Err(uses_this("c1"))
        );
        // Another assembly may hold the same tree.
        assert_eq!(walk("W", &[chosen("c1", "Y", 2)], &rows), Ok(()));
    }

    #[test]
    fn fifteen_levels_pass_sixteen_do_not() {
        let start = [chosen("c1", "L1", 0)];
        assert_eq!(walk("X", &start, &chain("L", MAX_NESTING - 1)), Ok(()));
        assert_eq!(
            walk("X", &start, &chain("L", MAX_NESTING)),
            Err(nested_too_deeply("c1"))
        );
    }

    #[test]
    fn the_long_way_round_counts() {
        // Y@0 pins D@0 directly (D at level 2) and through C1 ... Ck; D@0 pins E@0.
        let rows = |k: usize| {
            let mut rows = chain("C", k);
            rows.push(row("Y", 0, None, "D", 0));
            rows.push(row("Y", 0, None, "C1", 0));
            rows.push(row(&format!("C{k}"), 0, None, "D", 0));
            rows.push(row("D", 0, None, "E", 0));
            rows
        };
        let start = [chosen("c1", "Y", 0)];
        // k = 12: E at level 15 by the long way. k = 13: level 16.
        assert_eq!(walk("X", &start, &rows(12)), Ok(()));
        assert_eq!(walk("X", &start, &rows(13)), Err(nested_too_deeply("c1")));
    }

    #[test]
    fn more_than_4096_states_is_too_large() {
        let rows =
            |n: i64| -> Vec<NestedRef> { (0..n).map(|s| row("Y", 0, None, "Z", s)).collect() };
        let start = [chosen("c1", "Y", 0)];
        let max = i64::try_from(MAX_WALK_STATES).unwrap();
        assert_eq!(walk("X", &start, &rows(max - 1)), Ok(()));
        assert_eq!(walk("X", &start, &rows(max)), Err(too_large_to_check("c1")));
    }

    #[test]
    fn more_than_4096_chosen_states_are_too_large_before_any_read() {
        let start = |n: i64| -> Vec<(Arc<str>, Pin)> {
            (0..n).map(|s| chosen(&format!("c{s}"), "Y", s)).collect()
        };
        let max = i64::try_from(MAX_WALK_STATES).unwrap();
        assert!(Walk::new("X", &start(max)).is_ok());
        assert_eq!(
            Walk::new("X", &start(max + 1)).err(),
            Some(too_large_to_check(&format!("c{max}")))
        );
    }

    #[test]
    fn a_refusal_names_the_component_whose_tree_caused_it() {
        let mut rows = chain("A", 3);
        rows.extend(chain("B", MAX_NESTING));
        let start = [chosen("c1", "A1", 0), chosen("c2", "B1", 0)];
        assert_eq!(walk("X", &start, &rows), Err(nested_too_deeply("c2")));
        // A state both trees reach carries the first one's component.
        rows.push(row("A1", 0, None, "B2", 0));
        assert_eq!(walk("X", &start, &rows), Err(nested_too_deeply("c1")));
    }

    #[test]
    fn a_level_past_4096_names_the_state_that_crossed_the_bound() {
        // c1 -> Y@0 and c2 -> W@0 are two states met; Y@0 pins `y` states, W@0 pins 10. The
        // 4097th state met is Y's when y > 4094, W's otherwise.
        let rows = |y: i64| -> Vec<NestedRef> {
            let mut rows: Vec<NestedRef> = (0..10).map(|s| row("W", 0, None, "V", s)).collect();
            rows.extend((0..y).map(|s| row("Y", 0, None, "Z", s)));
            rows
        };
        let start = [chosen("c1", "Y", 0), chosen("c2", "W", 0)];
        let max = i64::try_from(MAX_WALK_STATES).unwrap();
        assert_eq!(walk("X", &start, &rows(max - 12)), Ok(()));
        assert_eq!(
            walk("X", &start, &rows(max - 11)),
            Err(too_large_to_check("c2"))
        );
        assert_eq!(
            walk("X", &start, &rows(max - 1)),
            Err(too_large_to_check("c1"))
        );
    }

    #[test]
    fn many_states_of_one_assembly_cost_what_their_rows_do() {
        // X chooses Y@4001 ..= Y@8000; 4,000 rows of Y, each valid at all of them: 16 million
        // (state, row) pairs, but only 4,000 rows to read. The 97th new state crosses the bound,
        // reached from the first state chosen.
        let start: Vec<(Arc<str>, Pin)> = (0..4000)
            .map(|i| chosen(&format!("c{i}"), "Y", 4001 + i))
            .collect();
        let rows: Vec<NestedRef> = (0..4000).map(|k| row("Y", 0, None, "Z", k)).collect();
        let mut walk = Walk::new("X", &start).unwrap();
        assert_eq!(walk.feed(&rows), Err(too_large_to_check("c0")));
        // Rows closed before some of the states: each row's first state is the first it is
        // valid at, whatever the level's order.
        let start = [
            chosen("c1", "Y", 9),
            chosen("c2", "Y", 3),
            chosen("c3", "Y", 6),
        ];
        let rows = [
            row("Y", 5, None, "A", 0),
            row("Y", 0, Some(4), "B", 0),
            row("Y", 4, Some(9), "C", 0),
            row("Y", 7, Some(9), "D", 0),
        ];
        let mut walk = Walk::new("X", &start).unwrap();
        walk.feed(&rows).unwrap();
        assert_eq!(
            walk.wanted(),
            [
                ("A".to_owned(), 0),
                ("B".to_owned(), 0),
                ("C".to_owned(), 0)
            ]
        );
        assert_eq!(&*walk.tags[0], "c1");
        assert_eq!(&*walk.tags[1], "c2");
        assert_eq!(&*walk.tags[2], "c3");
    }

    #[test]
    fn rows_outside_a_state_are_ignored() {
        let rows = [
            row("Y", 0, Some(5), "X", 0),
            row("Y", 6, None, "X", 0),
            row("Y", 5, Some(6), "Z", 2),
            row("Q", 0, None, "X", 0),
        ];
        let mut walk = Walk::new("X", &[chosen("c1", "Y", 5)]).unwrap();
        assert_eq!(walk.wanted(), [("Y".to_owned(), 5)]);
        walk.feed(&rows).unwrap();
        assert_eq!(walk.wanted(), [("Z".to_owned(), 2)]);
        walk.feed(&rows).unwrap();
        assert!(walk.wanted().is_empty());
    }
}
