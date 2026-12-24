//! Who is asking: the account behind a request's bearer token.
//!
//! Handlers that need a signed-in account take [`CurrentUser`]; those that only behave differently
//! for one take [`OptionalUser`]. Both read `Authorization: Bearer <token>` (the scheme in any case,
//! the token trimmed, as the Python server's `bearer()`), and look the session up through
//! [`crate::sessions::Sessions`], which asks the database when it has no recent answer.
//!
//! What they may do: organisation roles are `owner > admin > member`, project roles
//! `owner > editor > viewer`. Organisation owners and admins own every project of the organisation;
//! everyone else has the role they were given in a project, or views it as a member of the
//! organisation if it is a visible library ([`org_view`]), or cannot see it at all. A server admin
//! has no role anywhere by being one. Something you have no role in does not exist for you:
//! [`require_org`] and [`require_project`] answer 404 with the same body as for a missing one, and
//! 403 only when you can see it but your role is too low.
//!
//! One exception, on a split server: an organisation that another region holds and the caller is
//! a member of there is answered 421 `wrong_region`, with where to ask ([`require_org`]). Nobody
//! else is told of it, and a project, document or invite of another region is simply not found.

use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;

use crate::error::{ApiError, BUSY, WRONG_REGION};
use crate::security::{OrgRole, ProjectRole, token_hash};
use crate::state::AppState;
use crate::store::{Document, Id, Project, ProjectKind, ProjectWithRole, Store, Tx};

/// The signed-in account. Rejects with 401 `sign in first` when the token is missing, malformed or
/// unknown, its session has expired, or its account is disabled or deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CurrentUser {
    /// The account's id.
    pub id: Id,
    /// The hash of the token the request presented (which session this is).
    pub token_hash: String,
}

/// The signed-in account, or `None` when the request has no usable session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptionalUser(pub Option<CurrentUser>);

/// The token in `Authorization: Bearer <token>`, or `""` when there is none.
pub fn bearer(parts: &Parts) -> &str {
    let Some(value) = parts
        .headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return "";
    };
    match value.get(..7) {
        Some(scheme) if scheme.eq_ignore_ascii_case("bearer ") => value[7..].trim(),
        _ => "",
    }
}

async fn lookup(parts: &Parts, state: &AppState) -> Result<Option<CurrentUser>, ApiError> {
    let token = bearer(parts);
    if token.is_empty() {
        return Ok(None);
    }
    let hash = token_hash(token);
    let found = state
        .sessions
        .get(state.accounts.as_ref(), &hash, state.clock.now())
        .await?;
    Ok(found.map(|id| CurrentUser {
        id,
        token_hash: hash,
    }))
}

impl FromRequestParts<AppState> for CurrentUser {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, ApiError> {
        lookup(parts, state).await?.ok_or(ApiError::Unauthorized)
    }
}

impl FromRequestParts<AppState> for OptionalUser {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, ApiError> {
        Ok(Self(lookup(parts, state).await?))
    }
}

// ------------------------------------------------------------------ roles

/// What a caller with no role in an organisation is told: the same as for one that does not exist.
pub const NO_SUCH_ORG: &str = "no such organisation";
/// What a caller with no role in a project is told: the same as for one that does not exist.
pub const NO_SUCH_PROJECT: &str = "no such project";

/// The 403 for an organisation role that is too low.
fn org_role_needed(need: OrgRole) -> &'static str {
    match need {
        OrgRole::Member => "needs the organisation role member",
        OrgRole::Admin => "needs the organisation role admin",
        OrgRole::Owner => "needs the organisation role owner",
    }
}

/// The 403 for a project role that is too low.
fn project_role_needed(need: ProjectRole) -> &'static str {
    match need {
        ProjectRole::Viewer => "needs the project role viewer",
        ProjectRole::Editor => "needs the project role editor",
        ProjectRole::Owner => "needs the project role owner",
    }
}

/// A role read from the database; one this server does not know is an error, not a role.
pub(crate) fn parse_role<R: std::str::FromStr>(role: &str) -> anyhow::Result<R> {
    role.parse()
        .map_err(|_| anyhow::anyhow!("unknown role {role:?} in the database"))
}

/// The account's role in an organisation, or `None` if it is not a member. A server admin has no
/// role in an organisation it is not a member of.
pub async fn org_role(
    store: &dyn Store,
    user: &str,
    org: &str,
) -> Result<Option<OrgRole>, ApiError> {
    match store.org_member(org, user).await? {
        Some(m) => Ok(Some(parse_role(&m.role)?)),
        None => Ok(None),
    }
}

/// The account's role in an organisation, which must be `need` or higher: 404 `no such
/// organisation` when it has none (an organisation you are not in does not exist for you), 403
/// `needs the organisation role <need>` when it is lower.
///
/// On a split server, when this region has no membership row the directory is asked: a member of
/// an organisation of another region is answered 421 `wrong_region`, whatever `need` is (their
/// role is that region's to judge), and 503 `busy` answers when the directory cannot be asked.
/// It holds no connection of the region while it asks; do not call it inside a transaction.
pub async fn require_org(
    state: &AppState,
    user: &str,
    org: &str,
    need: OrgRole,
) -> Result<OrgRole, ApiError> {
    let role = org_role(state.store.as_ref(), user, org).await?;
    if role.is_none() {
        match other_region(state, user, org).await {
            Ok(Some(api_base)) => {
                return Err(ApiError::WrongRegion {
                    api_base,
                    message: WRONG_REGION,
                });
            }
            Ok(None) => {}
            Err(e) => {
                // (An unreachable directory is said once a minute where it is asked.)
                if !e.is::<crate::sessions::DirectoryDown>() {
                    tracing::warn!("the directory could not be asked for a region: {e:#}");
                }
                return Err(ApiError::Unavailable(BUSY));
            }
        }
    }
    decide_org(role, need)
}

/// Where `org` is served, if the directory has it in another region with `user` a member; `None`
/// with one database. The index is read by the account's membership of `org` first, so an
/// organisation the account is not in is read no further than one there is not. It lags its
/// regions by about a second, and an organisation still being made is not in what is read.
async fn other_region(state: &AppState, user: &str, org: &str) -> anyhow::Result<Option<String>> {
    let Some(directory) = &state.directory else {
        return Ok(None);
    };
    let region = state
        .accounts
        .member_org_region(user, org)
        .await?
        .filter(|region| region != directory.region());
    let Some(region) = region else {
        return Ok(None);
    };
    let regions = state.regions().await?;
    Ok(regions
        .into_iter()
        .find(|r| r.id == region)
        .map(|r| r.api_base))
}

/// 404 for no role, 403 for one below `need`.
fn decide_org(role: Option<OrgRole>, need: OrgRole) -> Result<OrgRole, ApiError> {
    let role = role.ok_or(ApiError::NotFound(NO_SUCH_ORG))?;
    if role < need {
        return Err(ApiError::Forbidden(org_role_needed(need)));
    }
    Ok(role)
}

/// [`require_org`] read again inside a transaction, so that a change made with it is refused (with
/// the same answer) if the caller's role was lowered or taken away since the first check.
///
/// The organisation's row is locked first ([`Tx::lock_org`]), so whatever the transaction goes on
/// to read in the organisation (its owners, its members, a folder tree) stays as read until it
/// ends: transactions that change an organisation run one at a time.
pub async fn recheck_org(
    tx: &mut dyn Tx,
    user: &str,
    org: &str,
    need: OrgRole,
) -> Result<OrgRole, ApiError> {
    tx.lock_org(org).await?;
    let role = match tx.org_member(org, user).await? {
        Some(m) => Some(parse_role(&m.role)?),
        None => None,
    };
    decide_org(role, need)
}

/// What being a member of the project's organisation gives, with no role row: `viewer` for a
/// member (`org_role`) of the organisation of a library that is visible to the organisation
/// (`org_visible`); otherwise nothing. A plain project is reached through its role rows only, and
/// `org_visible` says nothing about it.
pub fn org_view(project: &Project, org_role: Option<OrgRole>) -> Option<ProjectRole> {
    if org_role.is_some() && project.org_visible && project.kind == ProjectKind::Library.as_str() {
        Some(ProjectRole::Viewer)
    } else {
        None
    }
}

/// The account's role in `project`: owner for an organisation owner or admin; otherwise the role
/// it was given in the project; otherwise what its membership of the organisation gives
/// ([`org_view`]); or `None`. Someone not in the project's organisation has none, whatever their
/// role row says.
pub async fn role_in_project(
    store: &dyn Store,
    user: &str,
    project: &Project,
) -> Result<Option<ProjectRole>, ApiError> {
    let Some(org) = org_role(store, user, &project.org_id).await? else {
        return Ok(None);
    };
    if org >= OrgRole::Admin {
        return Ok(Some(ProjectRole::Owner));
    }
    match store.project_member(&project.id, user).await? {
        Some(m) => Ok(Some(parse_role(&m.role)?)),
        None => Ok(org_view(project, Some(org))),
    }
}

/// The account's role in the project with this id, or `None` if it has none or there is no such
/// project.
pub async fn project_role(
    store: &dyn Store,
    user: &str,
    project: &str,
) -> Result<Option<ProjectRole>, ApiError> {
    match store.project_by_id(project).await? {
        Some(p) => role_in_project(store, user, &p).await,
        None => Ok(None),
    }
}

/// The project and the account's role in it, which must be `need` or higher: 404 `no such project`
/// when there is no such project or the account has no role in it (the same answer for both), 403
/// `needs the project role <need>` when it is lower.
pub async fn require_project(
    store: &dyn Store,
    user: &str,
    project: &str,
    need: ProjectRole,
) -> Result<(Project, ProjectRole), ApiError> {
    let found = store.project_by_id(project).await?;
    let role = match &found {
        Some(p) => role_in_project(store, user, p).await?,
        None => None,
    };
    decide_project(found, role, need)
}

/// 404 for no project or no role, 403 for one below `need`.
fn decide_project(
    project: Option<Project>,
    role: Option<ProjectRole>,
    need: ProjectRole,
) -> Result<(Project, ProjectRole), ApiError> {
    let (Some(project), Some(role)) = (project, role) else {
        return Err(ApiError::NotFound(NO_SUCH_PROJECT));
    };
    if role < need {
        return Err(ApiError::Forbidden(project_role_needed(need)));
    }
    Ok((project, role))
}

/// [`require_project`] read again inside a transaction, so that a change made with it is refused
/// (with the same answer) if the project went or the caller's role was lowered since the first
/// check.
///
/// The project's organisation is locked first, as [`recheck_org`] locks it.
pub async fn recheck_project(
    tx: &mut dyn Tx,
    user: &str,
    project: &str,
    need: ProjectRole,
) -> Result<(Project, ProjectRole), ApiError> {
    let mut found = tx.project_by_id(project).await?;
    if let Some(p) = &found {
        // Which organisation to lock is read first (a project never changes organisation); the
        // project is then read again, as it is once the transactions before this one have ended.
        tx.lock_org(&p.org_id).await?;
        found = tx.project_by_id(project).await?;
    }
    let mut role = None;
    if let Some(p) = &found
        && let Some(m) = tx.org_member(&p.org_id, user).await?
    {
        let org_role = parse_role::<OrgRole>(&m.role)?;
        if org_role >= OrgRole::Admin {
            role = Some(ProjectRole::Owner);
        } else if let Some(pm) = tx.project_member(&p.id, user).await? {
            role = Some(parse_role(&pm.role)?);
        } else {
            role = org_view(p, Some(org_role));
        }
    }
    decide_project(found, role, need)
}

/// What a caller who cannot open a document is told: the same as for one that does not exist.
pub const NO_SUCH_DOCUMENT: &str = "no such document";

/// A 404 from the project, said about the document instead (a 403 passes through).
fn as_document_error(err: ApiError) -> ApiError {
    match err {
        ApiError::NotFound(_) => ApiError::NotFound(NO_SUCH_DOCUMENT),
        other => other,
    }
}

/// The document, its project and the account's role in it, which must be `need` or higher: 404 `no
/// such document` when there is no such document, it was deleted, or the account has no role in its
/// project (the same answer for all three); 403 `needs the project role <need>` when it is lower.
pub async fn require_document(
    store: &dyn Store,
    user: &str,
    document: &str,
    need: ProjectRole,
) -> Result<(Document, Project, ProjectRole), ApiError> {
    let doc = store
        .document_by_id(document)
        .await?
        .filter(|d| d.deleted_at.is_none())
        .ok_or(ApiError::NotFound(NO_SUCH_DOCUMENT))?;
    let (project, role) = require_project(store, user, &doc.project_id, need)
        .await
        .map_err(as_document_error)?;
    Ok((doc, project, role))
}

/// [`require_document`] read again inside a transaction, so that a change made with it is refused
/// (with the same answer) if the document was deleted or the caller's role lowered since.
///
/// The document's organisation is locked first, as [`recheck_org`] locks it.
pub async fn recheck_document(
    tx: &mut dyn Tx,
    user: &str,
    document: &str,
    need: ProjectRole,
) -> Result<(Document, Project, ProjectRole), ApiError> {
    let live = |doc: Option<Document>| {
        doc.filter(|d| d.deleted_at.is_none())
            .ok_or(ApiError::NotFound(NO_SUCH_DOCUMENT))
    };
    // Which project (a document never changes project), and through it which organisation to
    // lock; the document is then read again, as it is under that lock.
    let project_id = live(tx.document_by_id(document).await?)?.project_id;
    let (project, role) = recheck_project(tx, user, &project_id, need)
        .await
        .map_err(as_document_error)?;
    let doc = live(tx.document_by_id(document).await?)?;
    Ok((doc, project, role))
}

/// The projects of an organisation the account can see, with its role in each, by name: all of
/// them as owner for an organisation admin or owner (`org_role`), otherwise those it has a role in
/// and the libraries of the organisation visible to it ([`org_view`]) it has no role in, as
/// `viewer`. Rows come first in the merge (a role row wins over the organisation's view); the result
/// is ordered by `(name, id)` in byte order, with no repeats.
pub async fn visible_projects(
    store: &dyn Store,
    user: &str,
    org: &str,
    org_role: OrgRole,
) -> Result<Vec<ProjectWithRole>, ApiError> {
    if org_role >= OrgRole::Admin {
        return Ok(store
            .projects_in_org(org)
            .await?
            .into_iter()
            .map(|p| ProjectWithRole {
                id: p.id,
                name: p.name,
                org_id: p.org_id,
                role: ProjectRole::Owner.as_str().to_owned(),
                kind: p.kind,
                org_visible: p.org_visible,
            })
            .collect());
    }
    let mut rows = store.member_projects(org, user).await?;
    for row in &rows {
        parse_role::<ProjectRole>(&row.role)?;
    }
    let have: std::collections::HashSet<Id> = rows.iter().map(|r| r.id.clone()).collect();
    for lib in store.org_libraries(org).await? {
        if have.contains(&lib.id) {
            continue;
        }
        if let Some(role) = org_view(&lib, Some(org_role)) {
            rows.push(ProjectWithRole {
                id: lib.id,
                name: lib.name,
                org_id: lib.org_id,
                role: role.as_str().to_owned(),
                kind: lib.kind,
                org_visible: lib.org_visible,
            });
        }
    }
    rows.sort_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Request;

    fn parts(auth: Option<&str>) -> Parts {
        let mut b = Request::builder();
        if let Some(a) = auth {
            b = b.header(AUTHORIZATION, a);
        }
        b.body(()).unwrap().into_parts().0
    }

    #[test]
    fn the_bearer_scheme_is_read_in_any_case_and_the_token_trimmed() {
        assert_eq!(bearer(&parts(Some("Bearer abc"))), "abc");
        assert_eq!(bearer(&parts(Some("bEaReR   abc  "))), "abc");
        assert_eq!(bearer(&parts(Some("Basic abc"))), "");
        assert_eq!(bearer(&parts(Some("Bearer"))), "");
        assert_eq!(bearer(&parts(Some("Bearerabc"))), "");
        assert_eq!(bearer(&parts(None)), "");
        let mut latin1 = parts(None);
        latin1.headers.insert(
            AUTHORIZATION,
            axum::http::HeaderValue::from_bytes(b"Bearer \xe9t\xe9").unwrap(),
        );
        assert_eq!(bearer(&latin1), "", "not visible ASCII");
    }
}
