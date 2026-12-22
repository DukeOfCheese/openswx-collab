//! Projects and who has a role in them.
//!
//! - `GET` / `POST /api/orgs/{org}/projects` (a project has a `kind`: `project` or `library`)
//! - `GET /api/orgs/{org}/libraries`: the libraries the caller can open
//! - `PATCH` / `DELETE /api/projects/{project}` (`PATCH` renames it and/or changes its kind)
//! - `GET /api/projects/{project}/members`, `PUT` / `DELETE /api/projects/{project}/members/{user}`
//!
//! Any member of an organisation may start a project, and owns it. Organisation owners and admins
//! own every project; everyone else sees the projects they have a role in. A project you have no
//! role in answers 404 `no such project`, exactly as one that does not exist ([`require_project`]).

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, patch, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::{
    CurrentUser, recheck_org, recheck_project, require_org, require_project, visible_projects,
};
use crate::error::{ApiError, ApiJson, ApiPath};
use crate::ext::{Event, Quota, check_quota};
use crate::outbox;
use crate::routes::RequestMeta;
use crate::routes::orgs::clean_name;
use crate::security::{OrgRole, ProjectRole};
use crate::state::AppState;
use crate::store::{Project, ProjectKind, ProjectMember, ProjectWithRole, new_id};

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/orgs/{org_id}/projects",
            get(list_projects).post(create_project),
        )
        .route(
            "/api/projects/{project_id}",
            patch(update_project).delete(delete_project),
        )
        .route("/api/orgs/{org_id}/libraries", get(list_libraries))
        .route("/api/projects/{project_id}/members", get(list_members))
        .route(
            "/api/projects/{project_id}/members/{user_id}",
            put(set_member).delete(remove_member),
        )
}

/// The body of `POST /api/orgs/{org}/projects`. `kind` is read as a JSON value, so that every
/// way of getting it wrong gets the one message ([`kind_in`]).
#[derive(Debug, Deserialize)]
struct NewProject {
    name: String,
    #[serde(default)]
    kind: Option<Value>,
}

/// The body of `PATCH /api/projects/{project}`; `null` means not given.
#[derive(Debug, Deserialize)]
struct ProjectChange {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    kind: Option<Value>,
}

/// What a request's `kind` says: `None` for no `kind` (or `null`), else exactly `"project"` or
/// `"library"`. Anything else (another case, empty, long, a number, a list) is 422.
pub(crate) fn kind_in(v: Option<Value>) -> Result<Option<ProjectKind>, ApiError> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => s.parse().map(Some).map_err(|()| bad_kind()),
        Some(_) => Err(bad_kind()),
    }
}

fn bad_kind() -> ApiError {
    ApiError::Unprocessable("kind must be \"project\" or \"library\"".into())
}

/// A project as every answer shows it: `{id, name, org_id, role, kind, org_visible}`.
pub(crate) fn project_out(p: &Project, role: ProjectRole) -> Value {
    json!({
        "id": p.id, "name": p.name, "org_id": p.org_id, "role": role.as_str(),
        "kind": p.kind, "org_visible": p.org_visible,
    })
}

fn with_role_out(p: ProjectWithRole) -> Value {
    json!({
        "id": p.id, "name": p.name, "org_id": p.org_id, "role": p.role,
        "kind": p.kind, "org_visible": p.org_visible,
    })
}

/// The projects of the organisation the caller can see, with their role in each, by name.
async fn list_projects(
    State(state): State<AppState>,
    user: CurrentUser,
    ApiPath(org_id): ApiPath<String>,
) -> Result<Json<Value>, ApiError> {
    let role = require_org(state.store.as_ref(), &user.id, &org_id, OrgRole::Member).await?;
    let projects: Vec<Value> = visible_projects(state.store.as_ref(), &user.id, &org_id, role)
        .await?
        .into_iter()
        .map(with_role_out)
        .collect();
    Ok(Json(Value::Array(projects)))
}

/// The libraries of the organisation the caller can open (as [`visible_projects`] decides), by name.
async fn list_libraries(
    State(state): State<AppState>,
    user: CurrentUser,
    ApiPath(org_id): ApiPath<String>,
) -> Result<Json<Value>, ApiError> {
    let role = require_org(state.store.as_ref(), &user.id, &org_id, OrgRole::Member).await?;
    let libraries: Vec<Value> = visible_projects(state.store.as_ref(), &user.id, &org_id, role)
        .await?
        .into_iter()
        .filter(|p| p.kind == ProjectKind::Library.as_str())
        .map(with_role_out)
        .collect();
    Ok(Json(Value::Array(libraries)))
}

/// Starts a project, owned by the caller (if the extensions' quota allows one more: 402 if not).
async fn create_project(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath(org_id): ApiPath<String>,
    ApiJson(body): ApiJson<NewProject>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let ctx = meta.context(Some(&user));
    let name = clean_name(&body.name)?;
    let kind = kind_in(body.kind)?.unwrap_or(ProjectKind::Project);
    require_org(state.store.as_ref(), &user.id, &org_id, OrgRole::Member).await?;
    check_quota(&state.ext, &ctx, &org_id, Quota::Projects).await?;
    let project = Project {
        id: new_id(),
        org_id: org_id.clone(),
        name,
        created_at: state.clock.now(),
        kind: kind.as_str().into(),
        org_visible: true,
    };
    let turn = state.org_turn(&org_id).await?;
    let mut tx = state.store.begin().await?;
    recheck_org(&mut *tx, &user.id, &org_id, OrgRole::Member).await?;
    tx.insert_project(&project).await?;
    tx.insert_project_member(&ProjectMember {
        project_id: project.id.clone(),
        user_id: user.id.clone(),
        role: ProjectRole::Owner.as_str().to_owned(),
    })
    .await?;
    let event = Event::ProjectCreated {
        org: org_id.clone(),
        project: project.id.clone(),
        by: user.id,
    };
    outbox::record(
        tx.as_mut(),
        state.ext.as_ref(),
        state.clock.now(),
        &ctx,
        &event,
    )
    .await?;
    state
        .commit_then((tx, turn), |_| async {}, async {})
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(project_out(&project, ProjectRole::Owner)),
    ))
}

/// Renames a project and/or turns it into a library or back (owner). With neither: 422.
///
/// A kind equal to the current one writes nothing and announces nothing. A library that becomes a
/// project is refused (409, with `copy_instead`) while assemblies in other projects use its parts;
/// otherwise the members who could open it only through the organisation lose it (the hub closes
/// their connections, 4403), and those with a role row of their own keep theirs. A project that
/// becomes a library closes nothing. No quota is checked: a library counts as a project already.
async fn update_project(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath(project_id): ApiPath<String>,
    ApiJson(body): ApiJson<ProjectChange>,
) -> Result<Json<Value>, ApiError> {
    let ctx = meta.context(Some(&user));
    let name = body.name.as_deref().map(clean_name).transpose()?;
    let kind = kind_in(body.kind)?;
    if name.is_none() && kind.is_none() {
        return Err(ApiError::Unprocessable("nothing to change".into()));
    }
    let (project, _) = require_project(
        state.store.as_ref(),
        &user.id,
        &project_id,
        ProjectRole::Owner,
    )
    .await?;
    let turn = state.org_turn(&project.org_id).await?;
    let mut tx = state.store.begin().await?;
    // The project as it is under the organisation's lock (its kind is read here).
    let (mut project, role) =
        recheck_project(&mut *tx, &user.id, &project.id, ProjectRole::Owner).await?;
    let mut events = Vec::new();
    if let Some(name) = name {
        tx.set_project_name(&project.id, &name).await?;
        project.name = name;
        events.push(Event::ProjectRenamed {
            org: project.org_id.clone(),
            project: project.id.clone(),
            by: user.id.clone(),
        });
    }
    let mut members = Vec::new();
    if let Some(kind) = kind
        && kind.as_str() != project.kind
    {
        if kind == ProjectKind::Project {
            // The journal writes an assembly's references under locks on the parts' rows, so the
            // library's documents are locked first: a reference in flight is then either seen by
            // the check below, or written after this commit (and judged against a project).
            let documents = tx.project_document_ids(&project.id).await?;
            tx.lock_documents(&documents).await?;
            let users = tx.assemblies_using_project(&project.id).await?;
            if !users.is_empty() {
                tx.rollback().await?;
                let mut refusal = crate::routes::assemblies::in_use(
                    &state,
                    &user.id,
                    &project.org_id,
                    "assemblies in other projects use parts or subassemblies of this library",
                    users,
                )
                .await?;
                if let ApiError::ConflictWith(Value::Object(map)) = &mut refusal {
                    map.insert("copy_instead".to_owned(), Value::Bool(true));
                }
                return Err(refusal);
            }
            members = tx.org_view_only_ids(&project.org_id, &project.id).await?;
        }
        tx.set_project_kind(&project.id, kind).await?;
        project.kind = kind.as_str().into();
        events.push(Event::ProjectKindChanged {
            org: project.org_id.clone(),
            project: project.id.clone(),
            kind: kind.as_str().into(),
            by: user.id.clone(),
        });
    }
    for event in &events {
        outbox::record(
            tx.as_mut(),
            state.ext.as_ref(),
            state.clock.now(),
            &ctx,
            event,
        )
        .await?;
    }
    let answer = project_out(&project, role);
    let (revoker, org) = (state.clone(), project.org_id);
    state
        .commit_then(
            (tx, turn),
            |_| async move {
                // Who could open it only as a member of the organisation: the hub closes the
                // connections whose settled role changed, on every node. It runs in a task of
                // its own, tracked for shutdown, so that the answer does not wait for a large
                // organisation (the 30 s recheck is the backstop).
                if !members.is_empty() {
                    let running = revoker.after_commits.start();
                    tokio::spawn(async move {
                        let _running = running;
                        for member in &members {
                            revoker.everywhere().drop_user(member, &org).await;
                        }
                    });
                }
            },
            async {},
        )
        .await?;
    Ok(Json(answer))
}

/// Deletes a project and everything in it, and closes its open documents. The request marks it
/// (and its documents) deleted, in one short transaction: from then on it does not exist for
/// anyone. Its rows and its documents' stored snapshots are removed afterwards, in the background
/// ([`crate::purge`]).
async fn delete_project(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath(project_id): ApiPath<String>,
) -> Result<StatusCode, ApiError> {
    let ctx = meta.context(Some(&user));
    let (project, _) = require_project(
        state.store.as_ref(),
        &user.id,
        &project_id,
        ProjectRole::Owner,
    )
    .await?;
    let turn = state.org_turn(&project.org_id).await?;
    let mut tx = state.store.begin().await?;
    recheck_project(&mut *tx, &user.id, &project.id, ProjectRole::Owner).await?;
    let documents = tx.project_document_ids(&project.id).await?;
    let now = state.clock.now();
    // As for one document: mark them deleted first (their rows locked in ascending id order: the
    // lock order of `crate::store`), then look for users outside the project, in one transaction.
    tx.mark_project_documents_deleted(&project.id, now).await?;
    let users = tx.assemblies_using_project(&project.id).await?;
    if !users.is_empty() {
        tx.rollback().await?;
        return Err(crate::routes::assemblies::in_use(
            &state,
            &user.id,
            &project.org_id,
            "assemblies in other projects use parts or subassemblies of this project",
            users,
        )
        .await?);
    }
    tx.mark_project_deleted(&project.id, now).await?;
    let event = Event::ProjectDeleted {
        org: project.org_id,
        project: project.id,
        by: user.id,
    };
    outbox::record(
        tx.as_mut(),
        state.ext.as_ref(),
        state.clock.now(),
        &ctx,
        &event,
    )
    .await?;
    let revoker = state.clone();
    let committed = state
        .commit_then(
            (tx, turn),
            |_| async move {
                for document in &documents {
                    revoker
                        .everywhere()
                        .close_document(document, "the project was deleted")
                        .await;
                }
            },
            async {},
        )
        .await;
    // (Also after a commit that reported an error: the purger goes by what is marked.)
    state.wake_purger();
    committed?;
    Ok(StatusCode::NO_CONTENT)
}

/// The people with a role row in the project (organisation admins appear only if they have one).
async fn list_members(
    State(state): State<AppState>,
    user: CurrentUser,
    ApiPath(project_id): ApiPath<String>,
) -> Result<Json<Value>, ApiError> {
    require_project(
        state.store.as_ref(),
        &user.id,
        &project_id,
        ProjectRole::Viewer,
    )
    .await?;
    let members: Vec<Value> = state
        .store
        .project_members(&project_id)
        .await?
        .into_iter()
        .map(|m| json!({"id": m.id, "email": m.email, "name": m.name, "role": m.role}))
        .collect();
    Ok(Json(Value::Array(members)))
}

#[derive(Debug, Deserialize)]
struct RoleIn {
    role: String,
}

/// Gives a member of the organisation a role in the project, or changes it. Their open documents
/// in the organisation close (reconnecting picks up the new role).
async fn set_member(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath((project_id, user_id)): ApiPath<(String, String)>,
    ApiJson(body): ApiJson<RoleIn>,
) -> Result<Json<Value>, ApiError> {
    let ctx = meta.context(Some(&user));
    let role: ProjectRole = body
        .role
        .parse()
        .map_err(|_| ApiError::Unprocessable("role must be one of owner, editor, viewer".into()))?;
    let (project, _) = require_project(
        state.store.as_ref(),
        &user.id,
        &project_id,
        ProjectRole::Owner,
    )
    .await?;
    let turn = state.org_turn(&project.org_id).await?;
    let mut tx = state.store.begin().await?;
    recheck_project(&mut *tx, &user.id, &project.id, ProjectRole::Owner).await?;
    if tx.org_member(&project.org_id, &user_id).await?.is_none() {
        return Err(ApiError::Unprocessable(
            "that person is not in the organisation; invite them first".into(),
        ));
    }
    if tx.project_member(&project.id, &user_id).await?.is_some() {
        tx.set_project_member_role(&project.id, &user_id, role.as_str())
            .await?;
    } else {
        tx.insert_project_member(&ProjectMember {
            project_id: project.id.clone(),
            user_id: user_id.clone(),
            role: role.as_str().to_owned(),
        })
        .await?;
    }
    let event = Event::ProjectMemberSet {
        org: project.org_id.clone(),
        project: project.id,
        user: user_id.clone(),
        role: role.as_str().into(),
        by: user.id,
    };
    outbox::record(
        tx.as_mut(),
        state.ext.as_ref(),
        state.clock.now(),
        &ctx,
        &event,
    )
    .await?;
    let (revoker, member, org) = (state.clone(), user_id.clone(), project.org_id);
    state
        .commit_then(
            (tx, turn),
            |_| async move {
                revoker.everywhere().drop_user(&member, &org).await;
            },
            async {},
        )
        .await?;
    Ok(Json(json!({"user_id": user_id, "role": role.as_str()})))
}

/// Takes away someone's role in the project. Their open documents in the organisation close.
async fn remove_member(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath((project_id, user_id)): ApiPath<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let ctx = meta.context(Some(&user));
    let (project, _) = require_project(
        state.store.as_ref(),
        &user.id,
        &project_id,
        ProjectRole::Owner,
    )
    .await?;
    let turn = state.org_turn(&project.org_id).await?;
    let mut tx = state.store.begin().await?;
    recheck_project(&mut *tx, &user.id, &project.id, ProjectRole::Owner).await?;
    if !tx.delete_project_member(&project.id, &user_id).await? {
        return Err(ApiError::NotFound("not a member of the project"));
    }
    let event = Event::ProjectMemberRemoved {
        org: project.org_id.clone(),
        project: project.id,
        user: user_id.clone(),
        by: user.id,
    };
    outbox::record(
        tx.as_mut(),
        state.ext.as_ref(),
        state.clock.now(),
        &ctx,
        &event,
    )
    .await?;
    let (revoker, org) = (state.clone(), project.org_id);
    state
        .commit_then(
            (tx, turn),
            |_| async move {
                revoker.everywhere().drop_user(&user_id, &org).await;
            },
            async {},
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
