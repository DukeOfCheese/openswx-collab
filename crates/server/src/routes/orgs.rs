//! Organisations, their members and invites.
//!
//! - `GET /api/orgs`, `POST /api/orgs`, `PATCH /api/orgs/{org}`
//! - `GET /api/orgs/{org}/members`, `PATCH` / `DELETE /api/orgs/{org}/members/{user}`
//! - `GET` / `POST /api/orgs/{org}/invites`, `DELETE /api/orgs/{org}/invites/{invite}`
//! - `POST /api/invites/accept`
//!
//! An organisation you are not a member of answers 404 `no such organisation`, exactly as one that
//! does not exist ([`require_org`], which on a split server tells a member of another region's
//! organisation where it is). Members see the member list; admins manage invites and roles
//! below owner; owners rename the organisation and decide who is an owner. There is always at least
//! one owner.
//!
//! An invite is a link with a token (only its hash is stored) that makes whoever uses it a member
//! with the invite's role and gives them the roles it names in the organisation's projects. It works
//! once, until it expires, and if it names an email address only for the account with that address.
//! It is used when registering ([`crate::routes::auth`]) or by a signed-in account
//! (`POST /api/invites/accept`).
//!
//! So that the server cannot be used to send mail to anyone at all, an organisation emails at most
//! [`INVITE_EMAILS_PER_ORG`] invites an hour and an account [`INVITE_EMAILS_PER_ACCOUNT`] a day;
//! past either an invite is still made, its link in the answer, with `emailed: false`. An
//! organisation has at most [`OPEN_INVITES_MAX`] unused, unexpired invites (409 beyond).

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::Context as _;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{delete, get, patch, post};
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::access::{CurrentUser, parse_role, recheck_org, require_org};
use crate::directory::Directory;
use crate::directory::index::{IndexChange, OrgState, index};
use crate::directory::projection::project;
use crate::error::{ApiError, ApiJson, ApiPath, BUSY, CREATED_THERE};
use crate::ext::{
    Context, Event, Extensions, check_seat, notify_member_added, notify_member_removed,
};
use crate::mail::{Mailed, invite_text, send_after_commit};
use crate::outbox;
use crate::routes::RequestMeta;
use crate::security::{OrgRole, ProjectRole, RateLimit, clean_email, new_token, token_hash};
use crate::state::{AppState, Commit, HeldAccount};
use crate::store::{DirectoryOrg, Id, Invite, Org, OrgMember, ProjectMember, Tx, User, new_id};

/// The longest organisation, project or account name (the columns' size).
pub(crate) const NAME_MAX: usize = 200;
/// The longest email address accepted (the column's size).
const EMAIL_MAX: usize = 320;
/// The longest invite token accepted (real ones are 43 characters).
const TOKEN_MAX: usize = 256;
/// The most projects one invite may give a role in.
const GRANTS_MAX: usize = 100;
/// The longest project id accepted in an invite (real ones are 32 characters).
const ID_MAX: usize = 64;
/// How long an invite lasts unless it says otherwise, and the range it may say: days.
const DAYS_DEFAULT: i64 = 7;
const DAYS: std::ops::RangeInclusive<i64> = 1..=90;

/// The longest region id (the column's size).
const REGION_MAX: usize = 32;

const NO_SUCH_REGION: &str = "no such region";
const REGION_CLOSED: &str = "this region does not take new organisations";
const ACCOUNT_DELETED: &str = "that account has been deleted";
const NOT_A_MEMBER: &str = "not a member";
const NO_SUCH_INVITE: &str = "no such invite";
const INVITE_INVALID: &str =
    "this invite is not valid (used, expired, or for another email address)";
const INVITE_JUST_USED: &str = "this invite has just been used";
/// The members changed between the seat check and the transaction; the client tries again.
const SEATS_CHANGED: &str = "the organisation's members changed while this invite was being \
     accepted; try again";
const NEEDS_AN_OWNER: &str = "an organisation needs at least one owner";

/// Invites one organisation may have emailed in an hour.
pub(crate) const INVITE_EMAILS_PER_ORG: usize = 50;
/// Invites one account may have emailed in a day.
pub(crate) const INVITE_EMAILS_PER_ACCOUNT: usize = 200;
/// Unused, unexpired invites one organisation may have.
pub(crate) const OPEN_INVITES_MAX: u64 = 1000;
const TOO_MANY_INVITES: &str =
    "this organisation has 1000 open invites; revoke some (or let them expire) first";

/// The limits on emailed invites; one set per app.
#[derive(Debug)]
struct InviteLimits {
    per_org: RateLimit,
    per_account: RateLimit,
}

impl InviteLimits {
    /// Whether one more invite of `org` made by `account` may be emailed now (counted if so).
    fn may_email(&self, org: &str, account: &str, now: f64) -> bool {
        if self.per_org.blocked(org, now) || self.per_account.blocked(account, now) {
            return false;
        }
        // (Each step is atomic; two invites at once can both pass the checks above, and then
        // one of them is refused here.)
        self.per_org.check(org, now) && self.per_account.check(account, now)
    }
}

pub(crate) fn router() -> Router<AppState> {
    let limits = Arc::new(InviteLimits {
        per_org: RateLimit::new(INVITE_EMAILS_PER_ORG, 3600),
        per_account: RateLimit::new(INVITE_EMAILS_PER_ACCOUNT, 86400),
    });
    Router::new()
        .route("/api/orgs", get(list_orgs).post(create_org))
        .route("/api/orgs/{org_id}", patch(rename_org))
        .route("/api/orgs/{org_id}/members", get(list_members))
        .route(
            "/api/orgs/{org_id}/members/{user_id}",
            patch(set_member_role).delete(remove_member),
        )
        .route(
            "/api/orgs/{org_id}/invites",
            get(list_invites).post(create_invite),
        )
        .route(
            "/api/orgs/{org_id}/invites/{invite_id}",
            delete(revoke_invite),
        )
        .route("/api/invites/accept", post(accept))
        .layer(Extension(limits))
}

/// A name as given, without the spaces around it: 422 if it is longer than [`NAME_MAX`]
/// characters, or empty once trimmed.
pub(crate) fn clean_name(name: &str) -> Result<String, ApiError> {
    if name.contains('\0') {
        return Err(ApiError::Unprocessable(crate::error::ZERO_CHARACTER.into()));
    }
    if name.chars().count() > NAME_MAX {
        return Err(ApiError::Unprocessable(format!(
            "name must be at most {NAME_MAX} characters"
        )));
    }
    match name.trim() {
        "" => Err(ApiError::Unprocessable("name must not be empty".into())),
        name => Ok(name.to_owned()),
    }
}

/// Locks the account's row until the transaction ends, and answers 401 unless it is still an
/// account that may sign in: one deleted (or disabled) while the request was on its way gains
/// nothing.
async fn still_there(tx: &mut dyn Tx, user: &str) -> Result<(), ApiError> {
    tx.lock_person(user).await?;
    match tx.person_by_id(user).await? {
        Some(account) if account.active() => Ok(()),
        _ => Err(ApiError::Unauthorized),
    }
}

/// The signed-in account's row (401 if it vanished since the session was checked).
pub(crate) async fn load_user(state: &AppState, user: &CurrentUser) -> Result<User, ApiError> {
    state
        .accounts
        .user_by_id(&user.id)
        .await?
        .ok_or(ApiError::Unauthorized)
}

// ------------------------------------------------------------------ organisations

#[derive(Debug, Deserialize)]
struct NameIn {
    name: String,
}

/// The organisations of an account, each with the region it is in and where that is reached
/// (both `null` with one database): what `GET /api/orgs` and `GET /api/me` answer, by name. This
/// database's are the memberships themselves. A split server adds the other regions' from the
/// directory's index, where a change shows within seconds.
pub(crate) async fn listed_orgs(state: &AppState, user: &str) -> Result<Vec<Value>, ApiError> {
    let here = state.directory.as_ref().map(|directory| directory.region());
    let regions = match here {
        Some(_) => state.regions().await?,
        None => Vec::new(),
    };
    let listed = |id: &str, name: &str, role: &str, members: i64, region: Option<&str>| {
        let api_base = regions
            .iter()
            .find(|r| Some(r.id.as_str()) == region)
            .map(|r| &r.api_base);
        json!({"id": id, "name": name, "role": role, "members": members,
               "region": region, "api_base": api_base})
    };
    let mine = state.store.orgs_of_user(user).await?;
    let ids: HashSet<&str> = mine.iter().map(|o| o.id.as_str()).collect();
    // (With what each is sorted by: the name, then the id.)
    let mut orgs: Vec<((String, String), Value)> = mine
        .iter()
        .map(|o| {
            let shown = listed(&o.id, &o.name, &o.role, o.members, here);
            ((o.name.clone(), o.id.clone()), shown)
        })
        .collect();
    if here.is_some() {
        for o in orgs_elsewhere(state, user, &ids).await? {
            let shown = listed(&o.id, &o.name, &o.role, o.members, o.region.as_deref());
            orgs.push(((o.name, o.id), shown));
        }
        orgs.sort_by(|a, b| a.0.cmp(&b.0));
    }
    Ok(orgs.into_iter().map(|(_, shown)| shown).collect())
}

/// The account's organisations of other regions, from the directory's index: those that are not
/// among `mine`, the ids of its memberships in this database. None with one database.
pub(crate) async fn orgs_elsewhere(
    state: &AppState,
    user: &str,
    mine: &HashSet<&str>,
) -> anyhow::Result<Vec<DirectoryOrg>> {
    let Some(directory) = &state.directory else {
        return Ok(Vec::new());
    };
    let mut elsewhere = Vec::new();
    for o in state.accounts.directory_orgs(user).await? {
        // (A row can lack its region: then this database says whether it is its own.)
        let ours = match o.region.as_deref() {
            Some(region) => region == directory.region(),
            None => state.store.org_by_id(&o.id).await?.is_some(),
        };
        if !ours && !mine.contains(o.id.as_str()) {
            elsewhere.push(o);
        }
    }
    Ok(elsewhere)
}

/// What an invite's link starts with: the public URL, or on a split server where this region,
/// which holds the invite, is reached.
async fn link_base(state: &AppState) -> Result<String, ApiError> {
    let Some(directory) = &state.directory else {
        return Ok(state.settings.public_url.trim_end_matches('/').to_owned());
    };
    let region = directory.region();
    let regions = state.regions().await.map_err(|e| {
        if !e.is::<crate::sessions::DirectoryDown>() {
            tracing::warn!("the directory could not be asked for a region: {e:#}");
        }
        ApiError::Unavailable(BUSY)
    })?;
    let listed = regions.into_iter().find(|r| r.id == region);
    Ok(listed
        .map(|r| r.api_base)
        .with_context(|| format!("the directory does not list the region `{region}`"))?)
}

async fn list_orgs(
    State(state): State<AppState>,
    user: CurrentUser,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(Value::Array(listed_orgs(&state, &user.id).await?)))
}

#[derive(Debug, Deserialize)]
struct CreateIn {
    name: String,
    /// The region to make it in; this server's when not given.
    #[serde(default)]
    region: Option<String>,
}

/// Whether a new organisation can be made here, when `asked` for this region: 422 for a region
/// that is not in the list (with one database there is none), 409 for one that takes no new
/// organisations, 421 for another region's (the client goes there).
async fn check_new_region(state: &AppState, asked: Option<&str>) -> Result<(), ApiError> {
    if asked.is_some_and(|id| id.chars().count() > REGION_MAX) {
        return Err(ApiError::Unprocessable(format!(
            "region must be at most {REGION_MAX} characters"
        )));
    }
    let unknown = || ApiError::Unprocessable(NO_SUCH_REGION.into());
    let Some(directory) = &state.directory else {
        return match asked {
            None => Ok(()),
            Some(_) => Err(unknown()),
        };
    };
    let id = asked.unwrap_or(directory.region());
    let region = state
        .regions()
        .await?
        .into_iter()
        .find(|r| r.id == id)
        .ok_or_else(unknown)?;
    if !region.accepting {
        return Err(ApiError::Conflict(REGION_CLOSED.into()));
    }
    if region.id != directory.region() {
        return Err(ApiError::WrongRegion {
            api_base: region.api_base,
            message: CREATED_THERE,
        });
    }
    Ok(())
}

/// The first step of making an organisation on a split server: the directory gets it, `creating`,
/// with its owner, in one transaction. Answers the account as that transaction saw it (401 if it
/// may no longer sign in). From here on the organisation's own outbox rows keep the index; if the
/// region's part never happens, `directory.reconcile` removes what this wrote.
async fn announce_org(
    state: &AppState,
    directory: &Directory,
    org: &Org,
    user: &str,
) -> Result<User, ApiError> {
    let mut tx = state.accounts.begin_accounts().await?;
    // (As a region locks it: the account's own deletion either sees the membership or is seen.)
    tx.lock_user(user).await?;
    let account = match tx.user_by_id(user).await? {
        Some(account) if account.active() => account,
        _ => return Err(ApiError::Unauthorized),
    };
    let creating = IndexChange::Org {
        org: org.id.clone(),
        name: Some(org.name.clone()),
        state: Some(OrgState::Creating),
    };
    let owner = IndexChange::Member {
        org: org.id.clone(),
        user: user.to_owned(),
        role: Some(OrgRole::Owner),
    };
    for change in [creating, owner] {
        tx.apply_index(&change, Some(directory.region()), org.created_at)
            .await?;
    }
    state.commit(tx).await?;
    Ok(account)
}

/// Creates an organisation with the caller as its owner. Only the server admin may, unless
/// registration is open to everyone.
async fn create_org(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiJson(body): ApiJson<CreateIn>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let ctx = meta.context(Some(&user));
    let name = clean_name(&body.name)?;
    let me = load_user(&state, &user).await?;
    if !(me.is_server_admin || state.settings.open_registration) {
        return Err(ApiError::Forbidden(
            "only the server admin can create organisations on this server",
        ));
    }
    check_new_region(&state, body.region.as_deref()).await?;
    let now = state.clock.now();
    let org = Org {
        id: new_id(),
        name,
        created_at: now,
    };
    let account = match &state.directory {
        Some(directory) => announce_org(&state, directory, &org, &user.id).await?,
        None => me,
    };
    let (tx, held) = match found_org(&state, &ctx, &org, &user.id, account).await {
        Ok(made) => made,
        Err(e) => {
            // Its commit was never tried: nothing of it can come.
            forget(&state, &org.id).await;
            return Err(e);
        }
    };
    let (after, made) = (state.clone(), org.id.clone());
    state
        .commit_then(Commit::from(tx).holding(held), |_| async {}, async move {
            // Listed at once. (Should this fail, the job says so with the organisation's row.)
            if let Err(e) = activate(&after, &made).await {
                tracing::warn!(org = %made, "a new organisation is not listed yet: {e:#}");
            }
        })
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"id": org.id, "name": org.name, "role": "owner", "members": 1})),
    ))
}

/// The region's part of making an organisation, uncommitted, with the account held for its
/// commit.
async fn found_org(
    state: &AppState,
    ctx: &Context,
    org: &Org,
    user: &str,
    account: User,
) -> Result<(Box<dyn Tx>, Option<HeldAccount>), ApiError> {
    // (The account as it is now, and locked until the region has committed.)
    let held = state.hold_account(user).await?;
    let account = held.as_ref().map_or(account, |held| held.account.clone());
    let mut tx = state.store.begin().await?;
    project(state, &mut *tx, &account).await?;
    // The account's row is locked while it gains a membership, so that its own deletion (which
    // locks it first) either sees the membership or is seen here.
    still_there(&mut *tx, user).await?;
    tx.insert_org(org).await?;
    tx.insert_org_member(&OrgMember {
        org_id: org.id.clone(),
        user_id: user.to_owned(),
        role: OrgRole::Owner.as_str().to_owned(),
        created_at: org.created_at,
    })
    .await?;
    let made = IndexChange::Org {
        org: org.id.clone(),
        name: Some(org.name.clone()),
        state: Some(OrgState::Active),
    };
    let owner = IndexChange::Member {
        org: org.id.clone(),
        user: user.to_owned(),
        role: Some(OrgRole::Owner),
    };
    index(state, &mut *tx, &made).await?;
    index(state, &mut *tx, &owner).await?;
    let event = Event::OrgCreated {
        org: org.id.clone(),
        by: user.to_owned(),
    };
    outbox::record(&mut *tx, state.ext.as_ref(), org.created_at, ctx, &event).await?;
    Ok((tx, held))
}

/// On a split server, removes from the directory what announced an organisation that was not
/// made. Should this fail, `directory.reconcile` does it.
async fn forget(state: &AppState, org: &str) {
    if state.directory.is_none() {
        return;
    }
    let forgotten = async {
        let mut tx = state.accounts.begin_accounts().await?;
        tx.forget_creating_org(org).await?;
        tx.commit().await
    };
    if let Err(e) = forgotten.await {
        tracing::warn!(org = %org, "an organisation that was not made is still announced: {e:#}");
    }
}

/// On a split server, marks in the directory an organisation that its region now has.
async fn activate(state: &AppState, org: &str) -> anyhow::Result<()> {
    if state.directory.is_none() {
        return Ok(());
    }
    let mut tx = state.accounts.begin_accounts().await?;
    tx.activate_org(org).await?;
    tx.commit().await
}

async fn rename_org(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath(org_id): ApiPath<String>,
    ApiJson(body): ApiJson<NameIn>,
) -> Result<Json<Value>, ApiError> {
    let ctx = meta.context(Some(&user));
    let name = clean_name(&body.name)?;
    require_org(&state, &user.id, &org_id, OrgRole::Owner).await?;
    let turn = state.org_turn(&org_id).await?;
    let mut tx = state.store.begin().await?;
    recheck_org(&mut *tx, &user.id, &org_id, OrgRole::Owner).await?;
    tx.set_org_name(&org_id, &name).await?;
    let renamed = IndexChange::Org {
        org: org_id.clone(),
        name: Some(name.clone()),
        state: None,
    };
    index(&state, &mut *tx, &renamed).await?;
    let event = Event::OrgRenamed {
        org: org_id.clone(),
        by: user.id,
    };
    outbox::record_all(&mut *tx, &state, &ctx, &[event]).await?;
    state.commit((tx, turn)).await?;
    Ok(Json(json!({"id": org_id, "name": name})))
}

// ------------------------------------------------------------------ members

async fn list_members(
    State(state): State<AppState>,
    user: CurrentUser,
    ApiPath(org_id): ApiPath<String>,
) -> Result<Json<Value>, ApiError> {
    require_org(&state, &user.id, &org_id, OrgRole::Member).await?;
    let members: Vec<Value> = state
        .store
        .org_members(&org_id)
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

/// Changes a member's role. Admins manage members and admins; only an owner makes or unmakes an
/// owner; the last owner stays one. The member's open documents are closed (reconnecting picks up
/// the new role).
async fn set_member_role(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath((org_id, user_id)): ApiPath<(String, String)>,
    ApiJson(body): ApiJson<RoleIn>,
) -> Result<Json<Value>, ApiError> {
    let ctx = meta.context(Some(&user));
    let role: OrgRole = body
        .role
        .parse()
        .map_err(|_| ApiError::Unprocessable("role must be one of owner, admin, member".into()))?;
    require_org(&state, &user.id, &org_id, OrgRole::Admin).await?;
    let turn = state.org_turn(&org_id).await?;
    // The region's copy of an account can be behind: who may become an owner is asked of the
    // directory, before the region's transaction holds any lock. (With one database a deleted
    // account is nobody's member.)
    let deleted = role == OrgRole::Owner
        && state.directory.is_some()
        && state
            .accounts
            .user_by_id(&user_id)
            .await?
            .is_none_or(|account| account.deleted_at.is_some());
    let mut tx = state.store.begin().await?;
    let mine = recheck_org(&mut *tx, &user.id, &org_id, OrgRole::Admin).await?;
    let Some(member) = tx.org_member(&org_id, &user_id).await? else {
        return Err(ApiError::NotFound(NOT_A_MEMBER));
    };
    let old: OrgRole = parse_role(&member.role)?;
    if (role == OrgRole::Owner || old == OrgRole::Owner) && mine != OrgRole::Owner {
        return Err(ApiError::Forbidden(
            "only an owner can change who is an owner",
        ));
    }
    if old == OrgRole::Owner && role != OrgRole::Owner && tx.org_owner_count(&org_id).await? <= 1 {
        return Err(ApiError::Conflict(NEEDS_AN_OWNER.into()));
    }
    if deleted && old != OrgRole::Owner {
        return Err(ApiError::Conflict(ACCOUNT_DELETED.into()));
    }
    tx.set_org_member_role(&org_id, &user_id, role.as_str())
        .await?;
    let changed = IndexChange::Member {
        org: org_id.clone(),
        user: user_id.clone(),
        role: Some(role),
    };
    index(&state, &mut *tx, &changed).await?;
    let event = Event::MemberRoleChanged {
        org: org_id.clone(),
        user: user_id.clone(),
        role: role.as_str().into(),
        by: user.id,
    };
    let (revoker, member) = (state.clone(), user_id.clone());
    outbox::record_all(&mut *tx, &state, &ctx, &[event]).await?;
    state
        .commit_then(
            (tx, turn),
            |_| async move {
                revoker.everywhere().drop_user(&member, &org_id).await;
            },
            async {},
        )
        .await?;
    Ok(Json(json!({"user_id": user_id, "role": role.as_str()})))
}

/// Removes a member (anyone may leave; removing someone else takes an admin, and an owner takes an
/// owner) and their roles in the organisation's projects. Their open documents close at once.
async fn remove_member(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath((org_id, user_id)): ApiPath<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let ctx = meta.context(Some(&user));
    require_org(&state, &user.id, &org_id, OrgRole::Member).await?;
    let turn = state.org_turn(&org_id).await?;
    let mut tx = state.store.begin().await?;
    let mine = recheck_org(&mut *tx, &user.id, &org_id, OrgRole::Member).await?;
    let Some(member) = tx.org_member(&org_id, &user_id).await? else {
        return Err(ApiError::NotFound(NOT_A_MEMBER));
    };
    if user_id != user.id && mine < OrgRole::Admin {
        return Err(ApiError::Forbidden("needs the organisation role admin"));
    }
    if parse_role::<OrgRole>(&member.role)? == OrgRole::Owner {
        if mine != OrgRole::Owner {
            return Err(ApiError::Forbidden("only an owner can remove an owner"));
        }
        if tx.org_owner_count(&org_id).await? <= 1 {
            return Err(ApiError::Conflict(NEEDS_AN_OWNER.into()));
        }
    }
    tx.delete_project_members_in_org(&org_id, &user_id).await?;
    tx.delete_org_member(&org_id, &user_id).await?;
    let removed = IndexChange::Member {
        org: org_id.clone(),
        user: user_id.clone(),
        role: None,
    };
    index(&state, &mut *tx, &removed).await?;
    let event = Event::MemberRemoved {
        org: org_id.clone(),
        user: user_id.clone(),
        by: user.id,
    };
    let (revoker, member, org) = (state.clone(), user_id.clone(), org_id.clone());
    outbox::record_all(&mut *tx, &state, &ctx, &[event]).await?;
    let ext = state.ext.clone();
    // Access goes first: their open documents close before the `member_removed` hook is called.
    // (The event is delivered by the outbox, in its own time.)
    state
        .commit_then(
            (tx, turn),
            |_| async move {
                revoker.everywhere().drop_user(&member, &org).await;
            },
            async move {
                notify_member_removed(&ext, &ctx, &org_id, &user_id).await;
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

// ------------------------------------------------------------------ invites

/// A project role an invite gives, as stored in `invites.projects`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Grant {
    project_id: String,
    /// Missing in a stored grant means viewer (the Python server's reading); a new grant defaults to
    /// editor ([`GrantIn`]).
    #[serde(default)]
    role: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GrantIn {
    project_id: String,
    #[serde(default = "editor")]
    role: String,
}

fn editor() -> String {
    ProjectRole::Editor.as_str().to_owned()
}

fn member() -> String {
    OrgRole::Member.as_str().to_owned()
}

fn days_default() -> i64 {
    DAYS_DEFAULT
}

fn yes() -> bool {
    true
}

#[derive(Debug, Deserialize)]
struct InviteIn {
    #[serde(default)]
    email: Option<String>,
    #[serde(default = "member")]
    role: String,
    #[serde(default)]
    projects: Vec<GrantIn>,
    #[serde(default = "days_default")]
    days: i64,
    /// Email the invite when the server can send email and the invite names an address.
    #[serde(default = "yes")]
    send_email: bool,
}

/// An invite as its organisation's admins see it (never its token).
fn invite_out(inv: &Invite) -> Result<Value, ApiError> {
    let projects: Value = serde_json::from_str(&inv.projects)?;
    Ok(json!({
        "id": inv.id,
        "email": inv.email,
        "role": inv.role,
        "projects": projects,
        "expires_at": inv.expires_at,
        "accepted_by": inv.accepted_by,
    }))
}

/// Makes an invite. The token is in this answer and in the email, and nowhere else. 409 when the
/// organisation has [`OPEN_INVITES_MAX`] open invites; not emailed past [`InviteLimits`].
async fn create_invite(
    State(state): State<AppState>,
    Extension(limits): Extension<Arc<InviteLimits>>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath(org_id): ApiPath<String>,
    ApiJson(body): ApiJson<InviteIn>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let ctx = meta.context(Some(&user));
    let role: OrgRole = match body.role.parse() {
        Ok(role @ (OrgRole::Admin | OrgRole::Member)) => role,
        _ => {
            return Err(ApiError::Unprocessable(
                "role must be admin or member".into(),
            ));
        }
    };
    if !DAYS.contains(&body.days) {
        return Err(ApiError::Unprocessable("days must be from 1 to 90".into()));
    }
    if body.projects.len() > GRANTS_MAX {
        return Err(ApiError::Unprocessable(format!(
            "an invite gives roles in at most {GRANTS_MAX} projects"
        )));
    }
    let mut grants = Vec::new();
    for g in &body.projects {
        if g.project_id.chars().count() > ID_MAX {
            return Err(ApiError::Unprocessable(format!(
                "project_id must be at most {ID_MAX} characters"
            )));
        }
        let role: ProjectRole = g.role.parse().map_err(|_| {
            ApiError::Unprocessable("a project role must be one of owner, editor, viewer".into())
        })?;
        grants.push(Grant {
            project_id: g.project_id.clone(),
            role: Some(role.as_str().to_owned()),
        });
    }
    if let Some(email) = &body.email
        && email.chars().count() > EMAIL_MAX
    {
        return Err(ApiError::Unprocessable(format!(
            "email must be at most {EMAIL_MAX} characters"
        )));
    }
    require_org(&state, &user.id, &org_id, OrgRole::Admin).await?;
    let email = match body.email.as_deref() {
        None | Some("") => None,
        Some(email) => Some(
            clean_email(email)
                .map_err(|_| ApiError::Unprocessable("not an email address".into()))?,
        ),
    };
    for g in &grants {
        let in_org = state
            .store
            .project_by_id(&g.project_id)
            .await?
            .is_some_and(|p| p.org_id == org_id);
        if !in_org {
            return Err(ApiError::Unprocessable(format!(
                "no project {} in this organisation",
                g.project_id
            )));
        }
    }
    check_seat(
        &state.ext,
        &ctx,
        &org_id,
        state.store.org_member_count(&org_id).await?,
    )
    .await?;
    // Read now: nothing that can fail runs between the commit and the answer but the email.
    let inviter = load_user(&state, &user).await?;
    // (Before the transaction: a split server asks the directory.)
    let base = link_base(&state).await?;
    let org = state
        .store
        .org_by_id(&org_id)
        .await?
        .ok_or(ApiError::NotFound(crate::access::NO_SUCH_ORG))?;

    let now = state.clock.now();
    let token = new_token();
    let invite = Invite {
        id: new_id(),
        token_hash: token_hash(&token),
        org_id: org_id.clone(),
        email,
        role: role.as_str().to_owned(),
        projects: serde_json::to_string(&grants)?,
        created_by: user.id.clone(),
        created_at: now,
        expires_at: now + body.days as f64 * 86400.0,
        accepted_by: None,
    };
    let turn = state.org_turn(&org_id).await?;
    let mut tx = state.store.begin().await?;
    recheck_org(&mut *tx, &user.id, &org_id, OrgRole::Admin).await?;
    // (Counted in the organisation's turn: two invites at once cannot both pass.)
    if tx.open_invite_count(&org_id, now).await? >= OPEN_INVITES_MAX {
        return Err(ApiError::Conflict(TOO_MANY_INVITES.into()));
    }
    tx.insert_invite(&invite).await?;

    let url = format!("{base}/invite/{token}");
    let emailing = invite.email.is_some() && body.send_email && state.mailer.configured();
    let allowed = emailing && limits.may_email(&org_id, &user.id, now);
    if emailing && !allowed {
        tracing::info!(
            org = %org_id,
            by = %user.id,
            "an invite was made but not emailed: the organisation or the account has had as many \
            emailed as it may for now"
        );
    }
    let mail = invite.email.clone().filter(|_| allowed).map(|to| {
        let days = u32::try_from(body.days).unwrap_or(DAYS_DEFAULT as u32);
        (to, invite_text(&org.name, &inviter.name, &url, days))
    });
    let event = Event::InviteCreated {
        org: org_id,
        invite: invite.id.clone(),
        by: user.id,
    };
    outbox::record(&mut *tx, state.ext.as_ref(), now, &ctx, &event).await?;
    let after = state.clone();
    let emailed = state
        .commit_then((tx, turn), |_| async {}, async move {
            let mut emailed = false;
            if let Some((to, (subject, text))) = mail {
                // `false` also when the mail server has not answered in time, or too many
                // emails were on their way: the invite is made either way, and its link is in
                // the answer.
                emailed = send_after_commit(&after, to, subject, text).await == Mailed::Sent;
            }
            emailed
        })
        .await?;
    let mut out = invite_out(&invite)?; // (written by this request: it parses)
    out["token"] = json!(token);
    out["url"] = json!(url);
    out["emailed"] = json!(emailed);
    Ok((StatusCode::CREATED, Json(out)))
}

/// The organisation's invites that are unused and unexpired, oldest first.
async fn list_invites(
    State(state): State<AppState>,
    user: CurrentUser,
    ApiPath(org_id): ApiPath<String>,
) -> Result<Json<Value>, ApiError> {
    require_org(&state, &user.id, &org_id, OrgRole::Admin).await?;
    let invites = state
        .store
        .open_invites(&org_id, state.clock.now())
        .await?
        .iter()
        .map(invite_out)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Json(Value::Array(invites)))
}

/// Deletes an invite (used or not) so that its link no longer works.
async fn revoke_invite(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath((org_id, invite_id)): ApiPath<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let ctx = meta.context(Some(&user));
    require_org(&state, &user.id, &org_id, OrgRole::Admin).await?;
    let turn = state.org_turn(&org_id).await?;
    let mut tx = state.store.begin().await?;
    recheck_org(&mut *tx, &user.id, &org_id, OrgRole::Admin).await?;
    if !tx.delete_invite(&org_id, &invite_id).await? {
        return Err(ApiError::NotFound(NO_SUCH_INVITE));
    }
    let event = Event::InviteRevoked {
        org: org_id,
        invite: invite_id,
        by: user.id,
    };
    outbox::record_all(&mut *tx, &state, &ctx, &[event]).await?;
    state.commit((tx, turn)).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Whether `invite` can be used now by the account with this (normalised) address: unused,
/// unexpired by `now`, and naming no address or exactly this one.
fn usable(invite: &Invite, email: &str, now: f64) -> bool {
    invite.accepted_by.is_none()
        && invite.expires_at >= now
        && invite.email.as_deref().is_none_or(|e| e == email)
}

/// The usable invite for this token, or `None` ([`usable`]). Read in the caller's transaction.
pub(crate) async fn find_invite(
    tx: &mut dyn Tx,
    token: Option<&str>,
    email: &str,
    now: f64,
) -> Result<Option<Invite>, ApiError> {
    let hash = token.filter(|t| !t.is_empty()).map(token_hash);
    find_invite_by_hash(tx, hash.as_deref(), email, now).await
}

/// [`find_invite`] for the hash of the token (what a browser sign-in keeps while it is away at the
/// provider).
pub(crate) async fn find_invite_by_hash(
    tx: &mut dyn Tx,
    hash: Option<&str>,
    email: &str,
    now: f64,
) -> Result<Option<Invite>, ApiError> {
    let Some(hash) = hash else {
        return Ok(None);
    };
    Ok(tx
        .invite_by_hash(hash)
        .await?
        .filter(|invite| usable(invite, email, now)))
}

/// What the seat check before the transaction approved ([`approve_invite`]), for
/// [`accept_invite`] to hold the transaction to.
#[derive(Debug)]
pub(crate) struct Approval {
    /// The invite as it was read then.
    invite: Invite,
    /// The organisation's member count the seat hook approved one more on; `None` when the account
    /// was already a member (and the hook was not asked).
    members: Option<u64>,
    /// The organisation's name (for the answer, read before the transaction).
    org_name: String,
}

/// Before the transaction: finds the usable invite for this token and, unless `user` is already a
/// member of its organisation (a new account never is), asks the seat hook whether the organisation
/// may take one more member (402, or 409 if the hook did not answer). `None` when there is no usable
/// invite.
pub(crate) async fn approve_invite(
    state: &AppState,
    ctx: &Context,
    token: Option<&str>,
    email: &str,
    user: Option<&str>,
    now: f64,
) -> Result<Option<Approval>, ApiError> {
    let hash = token.filter(|t| !t.is_empty()).map(token_hash);
    approve_invite_by_hash(state, ctx, hash.as_deref(), email, user, now).await
}

/// [`approve_invite`] for the hash of the token.
pub(crate) async fn approve_invite_by_hash(
    state: &AppState,
    ctx: &Context,
    hash: Option<&str>,
    email: &str,
    user: Option<&str>,
    now: f64,
) -> Result<Option<Approval>, ApiError> {
    let Some(hash) = hash else {
        return Ok(None);
    };
    let Some(invite) = state
        .store
        .invite_by_hash(hash)
        .await?
        .filter(|invite| usable(invite, email, now))
    else {
        return Ok(None);
    };
    let Some(org) = state.store.org_by_id(&invite.org_id).await? else {
        return Ok(None);
    };
    let already = match user {
        Some(user) => state.store.org_member(&org.id, user).await?.is_some(),
        None => false,
    };
    let members = if already {
        None
    } else {
        let n = state.store.org_member_count(&org.id).await?;
        check_seat(&state.ext, ctx, &org.id, n).await?;
        Some(n)
    };
    Ok(Some(Approval {
        invite,
        members,
        org_name: org.name,
    }))
}

/// What accepting an invite did, to record in its transaction ([`Accepted::record`]) and to tell
/// the hook once that is committed ([`Accepted::notify`]).
#[derive(Debug)]
pub(crate) struct Accepted {
    org: Id,
    invite: Id,
    user: Id,
    /// The account's role in the organisation now.
    role: OrgRole,
    /// Whether they joined (they were not a member before).
    joined: bool,
}

impl Approval {
    /// The organisation the approved invite is to.
    pub(crate) fn org(&self) -> &str {
        &self.invite.org_id
    }
}

impl Accepted {
    /// Writes the events to the outbox, and the new member to the directory's index, in `tx`,
    /// the transaction that accepted the invite.
    pub(crate) async fn record(
        &self,
        tx: &mut dyn Tx,
        state: &AppState,
        now: f64,
        ctx: &Context,
    ) -> anyhow::Result<()> {
        let ext = state.ext.as_ref();
        if self.joined {
            let member = IndexChange::Member {
                org: self.org.clone(),
                user: self.user.clone(),
                role: Some(self.role),
            };
            index(state, tx, &member).await?;
            let added = Event::MemberAdded {
                org: self.org.clone(),
                user: self.user.clone(),
                role: self.role.as_str().into(),
            };
            outbox::record(tx, ext, now, ctx, &added).await?;
        }
        let accepted = Event::InviteAccepted {
            org: self.org.clone(),
            invite: self.invite.clone(),
            by: self.user.clone(),
        };
        outbox::record(tx, ext, now, ctx, &accepted).await
    }

    /// The `member_added` hook, if they joined. Run after the commit
    /// ([`AppState::commit_then`]).
    pub(crate) async fn notify(self, ext: Arc<dyn Extensions>, ctx: Context) {
        if self.joined {
            notify_member_added(&ext, &ctx, &self.org, &self.user).await;
        }
    }
}

/// Makes `user` a member as the invite (from [`find_invite`]) says, in the caller's transaction;
/// does not commit; asks no hook. The invite is claimed first, so of two people using it at once
/// one gets 404 `this invite has just been used`. Someone already in the organisation keeps their
/// role. Someone new joins with the invite's role, if the seat check before the transaction
/// (`approval`, from [`approve_invite`]) was for this invite and the organisation has no more
/// members than it had then; otherwise 409 "try again" (the client asks again, and the hook is
/// asked again). Each project the invite names, if it still exists in the organisation, gives its
/// role unless they already have one there.
pub(crate) async fn accept_invite(
    tx: &mut dyn Tx,
    invite: &Invite,
    approval: Option<&Approval>,
    user: &str,
    now: f64,
) -> Result<Accepted, ApiError> {
    // The account's row is locked while it gains a membership (before the organisation's: the
    // lock order of `crate::store`), so that its own deletion either sees the membership or is
    // seen here.
    still_there(tx, user).await?;
    let org = &invite.org_id;
    // The organisation's row is locked before its members are counted: of two people joining at
    // once the second counts the first, and cannot take a seat the hook did not approve.
    tx.lock_org(org).await?;
    if !tx.claim_invite(&invite.id, user).await? {
        return Err(ApiError::NotFound(INVITE_JUST_USED));
    }
    let (role, joined) = match tx.org_member(org, user).await? {
        Some(member) => (parse_role(&member.role)?, false),
        None => {
            let approved = approval
                .filter(|a| a.invite.id == invite.id)
                .and_then(|a| a.members);
            match approved {
                Some(n) if tx.org_member_count(org).await? <= n => {}
                _ => return Err(ApiError::Conflict(SEATS_CHANGED.into())),
            }
            let role: OrgRole = parse_role(&invite.role)?;
            tx.insert_org_member(&OrgMember {
                org_id: org.clone(),
                user_id: user.to_owned(),
                role: role.as_str().to_owned(),
                created_at: now,
            })
            .await?;
            (role, true)
        }
    };
    let grants: Vec<Grant> = serde_json::from_str(&invite.projects)?;
    for grant in grants {
        let Some(project) = tx.project_by_id(&grant.project_id).await? else {
            continue;
        };
        if project.org_id != *org {
            continue;
        }
        let Ok(role) = grant
            .role
            .as_deref()
            .unwrap_or("viewer")
            .parse::<ProjectRole>()
        else {
            continue;
        };
        if tx.project_member(&project.id, user).await?.is_none() {
            tx.insert_project_member(&ProjectMember {
                project_id: project.id,
                user_id: user.to_owned(),
                role: role.as_str().to_owned(),
            })
            .await?;
        }
    }
    Ok(Accepted {
        org: org.clone(),
        invite: invite.id.clone(),
        user: user.to_owned(),
        role,
        joined,
    })
}

#[derive(Debug, Deserialize)]
struct AcceptIn {
    token: String,
}

/// A signed-in account uses an invite. Every way it can be unusable answers the same 404.
async fn accept(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiJson(body): ApiJson<AcceptIn>,
) -> Result<Json<Value>, ApiError> {
    let ctx = meta.context(Some(&user));
    if body.token.chars().count() > TOKEN_MAX {
        return Err(ApiError::Unprocessable(format!(
            "token must be at most {TOKEN_MAX} characters"
        )));
    }
    let me = load_user(&state, &user).await?;
    let now = state.clock.now();
    let Some(approval) = approve_invite(
        &state,
        &ctx,
        Some(&body.token),
        &me.email,
        Some(&me.id),
        now,
    )
    .await?
    else {
        return Err(ApiError::NotFound(INVITE_INVALID));
    };
    let turn = state.org_turn(approval.org()).await?;
    // (The account as it is now, and locked until the region has committed: it may have been
    // deleted since `me` was read, and its address taken by another.)
    let held = state.hold_account(&me.id).await?;
    let me = held.as_ref().map_or(me, |held| held.account.clone());
    let mut tx = state.store.begin().await?;
    let Some(invite) = find_invite(&mut *tx, Some(&body.token), &me.email, now).await? else {
        return Err(ApiError::NotFound(INVITE_INVALID));
    };
    project(&state, &mut *tx, &me).await?;
    let accepted = accept_invite(&mut *tx, &invite, Some(&approval), &me.id, now).await?;
    let answer = json!({
        "org": {"id": invite.org_id, "name": approval.org_name},
        "role": accepted.role.as_str(),
    });
    accepted.record(&mut *tx, &state, now, &ctx).await?;
    state
        .commit_then(
            Commit::from((tx, turn)).holding(held),
            |_| async {},
            accepted.notify(state.ext.clone(), ctx),
        )
        .await?;
    Ok(Json(answer))
}
