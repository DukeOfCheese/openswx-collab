//! `POST /api/projects/{project}/copy`: a project (a used library, say) copied as a new one.
//!
//! The body is `{name, kind?}` (`kind` `"project"`, the default, or `"library"`; `null` is not
//! given). The caller must open the source ([`require_project`] at viewer: whoever opens a project
//! can already read every document's content) and be a member of its organisation; the copy goes
//! into the same organisation and the caller owns it, alone. 201 answers `{"project": {id, name,
//! org_id, role, kind, org_visible}, "from", "documents", "folders", "pins_to_source",
//! "pins_dropped"}`.
//!
//! The checks, in order: the body (422), the source (404 `no such project`, as for one that does
//! not exist), a permit ([`COPIES_AT_ONCE`] copies run on a server; 429), the extensions' quota for
//! one more project (402), the caps on the counts ([`copy_fits`], 422), the rows listed and the
//! caps again, the quota for as many more documents as were listed (402; so never for more than the
//! cap), then
//! [`prepare`] (the reading phase: each live document's durable head read from the store, never
//! from a room, re-pinned, encoded and written to storage; 422 over the byte cap) and last one
//! transaction that inserts everything. Nothing that can fail runs after the commit; a failure
//! before it removes the snapshot files written. See [`crate::project_copy`] for what is copied
//! and how pins are rewritten.
//!
//! The reading phase holds no transaction and no organisation turn; the turn is taken only for
//! the inserts.

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::{CurrentUser, recheck_org, recheck_project, require_project};
use crate::error::{ApiError, ApiJson, ApiPath};
use crate::ext::{Event, Quota, check_quota, emit};
use crate::org_queue::OrgTurn;
use crate::project_copy::{
    CHANGED, COPIES_BUSY, OrgCopy, Prepared, Source, WrittenGuard, copy_fits, forget, prepare,
};
use crate::routes::RequestMeta;
use crate::routes::orgs::clean_name;
use crate::routes::projects::{kind_in, project_out};
use crate::security::{OrgRole, ProjectRole};
use crate::state::AppState;
use crate::store::{Id, Project, ProjectKind, ProjectMember, Tx, new_id};

pub(crate) fn router() -> Router<AppState> {
    Router::new().route("/api/projects/{project_id}/copy", post(copy_project))
}

#[derive(Debug)]
struct CopyIn {
    name: String,
    kind: Option<Value>,
}

impl<'de> Deserialize<'de> for CopyIn {
    /// Only a JSON object is a body (a derived struct would also take an array, field by field).
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Fields {
            name: String,
            #[serde(default)]
            kind: Option<Value>,
        }
        let value = Value::deserialize(d)?;
        if !value.is_object() {
            return Err(serde::de::Error::custom("the body must be a JSON object"));
        }
        let Fields { name, kind } =
            serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(Self { name, kind })
    }
}

async fn copy_project(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath(source_id): ApiPath<String>,
    ApiJson(body): ApiJson<CopyIn>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let ctx = meta.context(Some(&user));
    let name = clean_name(&body.name)?;
    let kind = kind_in(body.kind)?.unwrap_or(ProjectKind::Project);
    let (source, _) = require_project(
        state.store.as_ref(),
        &user.id,
        &source_id,
        ProjectRole::Viewer,
    )
    .await?;
    // (One copy at a time per organisation, then a permit of the server's few.)
    let _slot = OrgCopy::take(&state, &source.org_id).ok_or(ApiError::Busy(COPIES_BUSY))?;
    let _permit = state
        .copies
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::Busy(COPIES_BUSY))?;

    check_quota(&state.ext, &ctx, &source.org_id, Quota::Projects).await?;
    // (Two counts, before anything is listed or any hook is asked about the documents: a project
    // far over the caps is refused having read none of its rows, and the hook is never asked for
    // more than the cap.)
    let (counted_docs, counted_folders) = state.store.project_sizes(&source.id).await?;
    copy_fits(
        usize::try_from(counted_docs).unwrap_or(usize::MAX),
        usize::try_from(counted_folders).unwrap_or(usize::MAX),
    )?;
    // (Folders first: a folder that goes meanwhile is then found missing by its documents, 409,
    // rather than a document naming a folder the listing never had. What was added since the
    // count is checked against the caps again.)
    let folders = state.store.folders_in_project(&source.id).await?;
    let docs = state.store.documents_in_project(&source.id).await?;
    let (documents, folder_count) = (docs.len(), folders.len());
    copy_fits(documents, folder_count)?;
    // (Asked with what was listed, so the hook approves exactly the documents that are copied.)
    check_quota(
        &state.ext,
        &ctx,
        &source.org_id,
        Quota::MoreDocuments(documents as u64),
    )
    .await?;

    let project = Project {
        id: new_id(),
        org_id: source.org_id.clone(),
        name,
        created_at: state.clock.now(),
        kind: kind.as_str().into(),
        org_visible: true,
    };
    // (Removes the snapshots written if this request is dropped before its commit.)
    let mut written = WrittenGuard::new(&state);
    let prepared = match prepare(
        &state,
        &project.id,
        &user.id,
        Source {
            org: &source.org_id,
            project: &source.id,
        },
        folders,
        docs,
        &written.keys(),
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(err) => {
            written.forget_now().await;
            return Err(err);
        }
    };

    let (tx, turn) = match insert_all(&state, &user.id, &source, &project, &prepared).await {
        Ok(ready) => ready,
        Err(err) => {
            written.forget_now().await;
            return Err(err);
        }
    };
    // From the commit on the rows may exist: their files must stay whatever happens to the request.
    written.disarm();
    // (In this order: the project exists, then it is a copy.)
    let announce = {
        let (ext, org, by) = (state.ext.clone(), project.org_id.clone(), user.id.clone());
        let (new, from) = (project.id.clone(), source.id.clone());
        move || {
            let (ext, ctx, org, by, new, from) = (
                ext.clone(),
                ctx.clone(),
                org.clone(),
                by.clone(),
                new.clone(),
                from.clone(),
            );
            async move {
                let created = Event::ProjectCreated {
                    org: org.clone(),
                    project: new.clone(),
                    by: by.clone(),
                };
                emit(&ext, &ctx, created).await;
                let copied = Event::ProjectCopied {
                    org,
                    project: new,
                    from,
                    documents: documents as u64,
                    by,
                };
                emit(&ext, &ctx, copied).await;
            }
        }
    };
    // (Nothing is revoked: no one loses access.)
    match state
        .commit_then((tx, turn), |_| async {}, announce())
        .await
    {
        Ok(()) => {}
        Err(ApiError::Internal(err)) => {
            // The commit reported an error; it may still have taken effect.
            settle_commit_error(&state, &project, &prepared.keys, err).await?;
            state.after_commit(announce()).await;
        }
        Err(other) => return Err(other),
    }
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "project": project_out(&project, ProjectRole::Owner),
            "from": source.id,
            "documents": documents,
            "folders": folder_count,
            "pins_to_source": prepared.pins_to_source,
            "pins_dropped": prepared.pins_dropped,
        })),
    ))
}

/// The transaction: everything the copy inserts, in the order of the module documentation of
/// [`crate::project_copy`]. Answers it uncommitted, with the organisation's turn, for
/// `commit_then`; any error drops both.
async fn insert_all(
    state: &AppState,
    user: &Id,
    source: &Project,
    project: &Project,
    prepared: &Prepared,
) -> Result<(Box<dyn Tx>, OrgTurn), ApiError> {
    let turn = state.org_turn(&project.org_id).await?;
    let mut tx = state.store.begin().await?;
    // (The source is read again: its access may have gone meanwhile.)
    recheck_project(&mut *tx, user, &source.id, ProjectRole::Viewer).await?;
    recheck_org(&mut *tx, user, &project.org_id, OrgRole::Member).await?;
    tx.insert_project(project).await?;
    tx.insert_project_member(&ProjectMember {
        project_id: project.id.clone(),
        user_id: user.clone(),
        role: ProjectRole::Owner.as_str().to_owned(),
    })
    .await?;
    for folder in &prepared.folders {
        tx.insert_folder(folder).await?;
    }
    for (document, snapshot) in &prepared.documents {
        tx.insert_document(document).await?;
        tx.insert_snapshot(snapshot).await?;
    }
    // (In ascending id order, as `crate::assemblies` locks. A source document deleted since the
    // listing: 409. A part outside the copy that is gone stays pinned, as it is in the source.)
    let mut locks: Vec<(&Id, bool)> = prepared.sources.iter().map(|id| (id, true)).collect();
    locks.extend(prepared.outside.iter().map(|id| (id, false)));
    locks.sort();
    for (id, must_be_live) in locks {
        if !tx.lock_live_document(id).await? && must_be_live {
            return Err(ApiError::Conflict(CHANGED.into()));
        }
    }
    for (assembly, rows) in &prepared.refs {
        tx.replace_assembly_refs(assembly, rows, 0).await?;
    }
    Ok((tx, turn))
}

/// After `commit()` reported an error, which may have come after the commit took effect: finds out
/// which, as `documents::settle_commit_error` does. The project row is read; if it is absent, a
/// second transaction inserts the same project row, which waits for an unfinished transaction
/// that inserted that id (and fails on the key if it committed). Present: the copy was made
/// (`Ok`). Absent for good: the snapshot files are removed, 500. Unknown: the files are kept
/// (an orphan file is harmless; a row without its file is not), 500.
async fn settle_commit_error(
    state: &AppState,
    project: &Project,
    keys: &[String],
    err: anyhow::Error,
) -> Result<(), ApiError> {
    let took_effect = |err: &anyhow::Error| {
        tracing::warn!("a commit reported an error but took effect: {err:#}");
    };
    let unsettled = |why: anyhow::Error| {
        tracing::error!(
            "could not tell whether project {} was copied ({why:#}); keeping its snapshots",
            project.id
        );
    };
    match state.store.project_by_id(&project.id).await {
        Ok(Some(_)) => {
            took_effect(&err);
            return Ok(());
        }
        Ok(None) => {}
        Err(read) => {
            unsettled(read);
            return Err(ApiError::Internal(err));
        }
    }
    let probe = async {
        let mut tx = state.store.begin().await?;
        match tx.insert_project(project).await {
            Ok(()) => {
                tx.rollback().await?;
                anyhow::Ok(false)
            }
            Err(taken) if crate::store::is_unique_violation(&taken) => Ok(true),
            Err(other) => Err(other),
        }
    };
    match probe.await {
        Ok(true) => {
            took_effect(&err);
            Ok(())
        }
        Ok(false) => {
            forget(state, keys).await;
            Err(ApiError::Internal(err))
        }
        Err(why) => {
            unsettled(why);
            Err(ApiError::Internal(err))
        }
    }
}
