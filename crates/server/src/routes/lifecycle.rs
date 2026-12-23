//! Leaving: deleting an account or an organisation, and taking your data with you.
//!
//! - `DELETE /api/me` — body `{current_password?}`. 204. The account is emptied, not removed
//!   (history refers to it): its name becomes `Deleted user`, its address is freed (someone may
//!   register with it again), and its sessions, sign-in providers, memberships and project roles
//!   go; every open document connection of it closes (4401). The work stays: documents, history
//!   and versions belong to their organisations. It takes the current password (or, for an account
//!   that has none, a sign-in from the last ten minutes: 403 otherwise) and is refused with 409
//!   while the account is the only owner of an organisation (`{message, orgs: [{id, name}]}`) or
//!   the server's only admin while other accounts exist.
//! - `GET /api/me/export` — everything the server holds about the caller as a person, as JSON
//!   (their work belongs to their organisations, whose owners export it): `{account,
//!   organisations, regions, projects, sessions, exported_at, versions_you_named,
//!   changes_you_made}`, `regions` being `[]`. Tokens are never in it, hashed or not.
//!   On a split server it holds what the directory holds: `{account, organisations, regions,
//!   sessions, exported_at}`, the organisations of every region (`since` only for this
//!   server's), and in `regions` (`[{id, api_base}]`) where to ask for the rest.
//!   That part is small and is read before the answer begins: when the directory cannot be asked
//!   the answer is 503 `busy`, and no export is recorded.
//! - `GET /api/me/export/region` — this region's part of the caller's export: `{organisations,
//!   projects, exported_at, versions_you_named, changes_you_made}`, the organisations being
//!   those of this database's memberships, with `since`. With one database it answers the same
//!   part of the whole. Whoever gathers the parts merges organisations by id, the region's entry
//!   winning.
//! - `DELETE /api/orgs/{org}` (owner) — body `{current_password?, confirm_name}`. 204. Everything
//!   in the organisation goes: projects, documents, history, versions, invites, and the stored
//!   blobs and snapshots; its open documents close (4404 `the organisation was deleted`). There is
//!   no undo, so it takes the organisation's name typed out (422 if it is not exactly that) as
//!   well as the password. An extension may refuse it
//!   ([`crate::ext::Extensions::before_org_delete`]: 402, or 409 if it does not answer).
//! - `GET /api/orgs/{org}/export` (owner) — a zip of everything in the organisation:
//!   `organisation.json`; for each document that is not deleted
//!   `projects/<project>/<document>/document.json` (the document as it is now, openswx's JSON),
//!   `history.jsonl` (every change the journal has, oldest first, one a line, in the shape of
//!   `GET /api/documents/{document}/history`) and `versions.json`; and `blobs/<sha256>` for every
//!   blob the documents or their histories name that storage has.
//!
//! An organisation the caller is not in answers 404 `no such organisation`, exactly as one that
//! does not exist; a member below owner gets 403.
//!
//! # Exports are streamed
//!
//! The exports are written by a task of their own into a small pipe that the response body reads,
//! so what an export holds at any moment is bounded whatever the organisation holds: one
//! document (its state, then its JSON), one page of history ([`HISTORY_PAGE_BYTES`] of stored
//! operations, [`Exports::new`](crate::export::Exports::new)'s `page_rows` rows), one chunk of
//! one blob, and the pipe. Nothing
//! is read ahead of the client: when it reads slowly the export waits, and when it reads nothing
//! for [`EXPORT_STALL`](crate::export::EXPORT_STALL), or the export has run for
//! [`EXPORT_LIMIT`](crate::export::EXPORT_LIMIT), it is given up. No database transaction or
//! connection is held between reads. A client that reads more slowly than the minimum rate of
//! uploads on average loses its export too. At most `max_exports` organisation exports run on a
//! server, `max_exports` account exports apart from them, and one per account; one more is
//! answered 429. Both answer `Cache-Control: no-store`, and only to `GET`
//! (`HEAD` is 405: it would start an export to throw it away). The machinery is in
//! [`crate::export`].
//!
//! An export that fails after its answer began cannot change its status: the response is cut
//! short (the connection is closed without the end of the body, so the client sees an error, not
//! a short file) and the failure is logged with the organisation's or account's id.
//!
//! A document is exported at its newest durable change: the state is read from the journal
//! ([`crate::snapshot::state_at`] at the document's `head_seq`), not from its room, so an open
//! document is exported as of the last change the journal made permanent, with that many history
//! lines.

use std::collections::{BTreeSet, HashSet};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get};
use futures_util::stream::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::AsyncWriteExt;

use crate::access::{CurrentUser, NO_SUCH_ORG, recheck_org, require_org};
use crate::blobs::{blob_key, is_sha256};
use crate::content::{blob_refs, json_from_plain, ops_blob_refs};
use crate::directory::events::{DirectoryEvent, push_event};
use crate::directory::index::{IndexChange, OrgState, index};
use crate::directory::tail::SIGN_IN_AGAIN;
use crate::error::{ApiError, ApiJson, ApiPath, BUSY, detail_response};
use crate::export::{Archive, ExportKind, Pipe, close_entry, download};
use crate::ext::{Context, Event, check_org_delete, notify_member_removed};
use crate::outbox;
use crate::room::close;
use crate::routes::RequestMeta;
use crate::routes::auth::{CHECKED_PASSWORD_MAX, confirm, max_len};
use crate::routes::history::{history_entry_of, rows_within, stored_ops};
use crate::routes::orgs::{NAME_MAX, load_user, orgs_elsewhere};
use crate::security::OrgRole;
use crate::snapshot::{LoadError, state_at};
use crate::state::{AppState, Committed};
use crate::store::{AccountTx, Membership, Org, User};

/// What a deleted account is called from then on.
pub const DELETED_NAME: &str = "Deleted user";
/// The most stored operation bytes an organisation export reads of a history at a time (a page
/// always holds one change at least; their JSON can be several times larger).
pub const HISTORY_PAGE_BYTES: u64 = 1 << 20;

const ONLY_OWNER: &str = "you are the only owner of these organisations: make someone else an \
     owner, or delete them, first";
const ONLY_ADMIN: &str = "you are this server's only admin; make someone else admin first \
     (openswx-collab-server create-admin)";
const TYPE_THE_NAME: &str = "type the organisation's name exactly to confirm";
const ORG_DELETED: &str = "the organisation was deleted";

/// The address of the deleted account `user`. (`.invalid` can never be delivered to.)
pub(crate) fn freed_address(user: &str) -> String {
    format!("deleted-{user}@deleted.invalid")
}

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/me", delete(delete_account))
        .route("/api/me/export", get(export_account).head(no_head))
        .route("/api/me/export/region", get(export_region).head(no_head))
        .route("/api/orgs/{org_id}", delete(delete_org))
        .route("/api/orgs/{org_id}/export", get(export_org).head(no_head))
}

/// `HEAD` on an export: 405. (Left to `get`, it would start the export, take a place and record
/// an event, only to throw the body away.)
async fn no_head() -> Response {
    let mut response = detail_response(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("GET"));
    response
}

// ------------------------------------------------------------------ your account

#[derive(Debug, Deserialize)]
struct ConfirmIn {
    current_password: Option<String>,
}

/// Deletes the caller's account (see the module documentation). In order: the password (403);
/// then, in one transaction, the account read again (401 if it went meanwhile), the organisations
/// it alone owns (409), the server's last admin (409), and the emptying. After the commit, and
/// also when the commit reported an error (it may have taken effect), its sessions are forgotten
/// and its document connections closed. The events are written to the outbox in the transaction.
async fn delete_account(
    State(state): State<AppState>,
    current: CurrentUser,
    meta: RequestMeta,
    ApiJson(body): ApiJson<ConfirmIn>,
) -> Result<StatusCode, ApiError> {
    let ctx = meta.context(Some(&current));
    if let Some(password) = &body.current_password {
        max_len("current_password", password, CHECKED_PASSWORD_MAX)?;
    }
    let me = load_user(&state, &current).await?;
    confirm(
        &state,
        &me,
        &current.token_hash,
        body.current_password.as_deref(),
    )
    .await?;
    if let Some(directory) = &state.directory {
        return delete_split_account(&state, directory.region(), &current, &ctx).await;
    }

    let mut tx = state.begin_pair().await?;
    // What is counted below (admins, the owners of its organisations) is locked first, in the
    // lock order of `crate::store`: the accounts, this account, its organisations by id.
    tx.accounts().lock_accounts().await?;
    tx.accounts().lock_user(&current.id).await?;
    for org in tx.region().user_org_ids(&current.id).await? {
        tx.region().lock_org(&org).await?;
    }
    let Some(me) = tx
        .accounts()
        .user_by_id(&current.id)
        .await?
        .filter(User::active)
    else {
        return Err(ApiError::Unauthorized);
    };
    // An organisation must not be left without an owner.
    let alone = tx.region().orgs_owned_alone(&me.id).await?;
    if !alone.is_empty() {
        let orgs: Vec<serde_json::Value> = alone
            .iter()
            .map(|o| json!({"id": o.id, "name": o.name}))
            .collect();
        return Err(ApiError::ConflictWith(
            json!({"message": ONLY_OWNER, "orgs": orgs}),
        ));
    }
    keeps_an_admin(tx.accounts(), &me).await?;
    let now = state.clock.now();
    tx.accounts()
        .empty_account(&me.id, &freed_address(&me.id), DELETED_NAME, now)
        .await?;
    let orgs = tx.region().remove_memberships(&me.id).await?;
    for org in &orgs {
        let removed = IndexChange::Member {
            org: org.clone(),
            user: me.id.clone(),
            role: None,
        };
        index(&state, tx.region(), &removed).await?;
        let left = Event::MemberRemoved {
            org: org.clone(),
            user: me.id.clone(),
            by: me.id.clone(),
        };
        outbox::record(tx.region(), state.ext.as_ref(), now, &ctx, &left).await?;
    }
    let gone = Event::AccountDeleted {
        user: me.id.clone(),
    };
    outbox::record_account(&state, tx.accounts(), now, &ctx, &gone).await?;

    let (revoker, revoked) = (state.clone(), me.id.clone());
    let (ext, user) = (state.ext.clone(), me.id.clone());
    state
        .commit_then(
            tx,
            move |committed: Committed| async move {
                let (code, reason) = committed.session_close();
                revoker.everywhere().forget_user(&revoked).await;
                revoker
                    .everywhere()
                    .drop_account_with(&revoked, code, reason)
                    .await;
            },
            async move {
                for org in orgs {
                    notify_member_removed(&ext, &ctx, &org, &user).await;
                }
                tracing::info!(user = %user, "account deleted");
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Refuses to leave a server with people on it without an admin (the last person may leave).
async fn keeps_an_admin(tx: &mut dyn AccountTx, me: &User) -> Result<(), ApiError> {
    if me.is_server_admin
        && tx.active_admin_count().await? <= 1
        && tx.other_active_user_count(&me.id).await? > 0
    {
        return Err(ApiError::Conflict(ONLY_ADMIN.into()));
    }
    Ok(())
}

/// [`delete_account`] on a split server, all in the directory: the organisations it alone owns
/// are read from the index, the account is emptied, and each region is told
/// ([`crate::directory::tail`]), which removes its memberships and empties its copy.
///
/// An organisation still `creating` counts, but for one of this `region` that the region does not
/// have: its making stopped half way, or is still to lock this account, and will then find it
/// deleted. (Whether another region has its own cannot be asked: `directory.reconcile` removes
/// what stopped within minutes.)
async fn delete_split_account(
    state: &AppState,
    region: &str,
    current: &CurrentUser,
    ctx: &Context,
) -> Result<StatusCode, ApiError> {
    let mut tx = state.accounts.begin_accounts().await?;
    tx.lock_accounts().await?;
    tx.lock_user(&current.id).await?;
    let Some(me) = tx.user_by_id(&current.id).await?.filter(User::active) else {
        return Err(ApiError::Unauthorized);
    };
    let mut alone = Vec::new();
    for org in tx.orgs_owned_alone_indexed(&me.id).await? {
        let half_made = org.state == OrgState::Creating.as_str()
            && org.region.as_deref() == Some(region)
            && state.store.org_by_id(&org.id).await?.is_none();
        if !half_made {
            alone.push(json!({"id": org.id, "name": org.name}));
        }
    }
    if !alone.is_empty() {
        return Err(ApiError::ConflictWith(
            json!({"message": ONLY_OWNER, "orgs": alone}),
        ));
    }
    keeps_an_admin(&mut *tx, &me).await?;
    let now = state.clock.now();
    let ended = tx.delete_user_sessions(&me.id).await?;
    tx.empty_account(&me.id, &freed_address(&me.id), DELETED_NAME, now)
        .await?;
    let mut events = DirectoryEvent::sessions_ended(&ended, close::SIGN_IN, SIGN_IN_AGAIN);
    events.push(DirectoryEvent::UserDeleted {
        user: me.id.clone(),
    });
    push_event(state, &mut *tx, None, &events).await?;
    // After them, so that in this region the departures are recorded before the deletion.
    let gone = Event::AccountDeleted {
        user: me.id.clone(),
    };
    outbox::record_account(state, &mut *tx, now, ctx, &gone).await?;

    let (revoker, revoked) = (state.clone(), me.id.clone());
    state
        .commit_then(
            tx,
            move |committed: Committed| async move {
                let (code, reason) = committed.session_close();
                revoker.everywhere().forget_user(&revoked).await;
                revoker
                    .everywhere()
                    .drop_account_with(&revoked, code, reason)
                    .await;
            },
            async move {
                tracing::info!(user = %me.id, "account deleted");
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// What of an account's export an answer holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    /// Everything: a server with one database.
    Whole,
    /// What a split server's directory holds, and which regions hold the rest.
    Directory,
    /// What this region's database holds.
    Region,
}

/// Everything the server holds about the caller as a person, streamed (see the module
/// documentation); on a split server, what the directory holds.
async fn export_account(
    State(state): State<AppState>,
    current: CurrentUser,
    meta: RequestMeta,
) -> Result<Response, ApiError> {
    let part = match state.directory {
        Some(_) => Part::Directory,
        None => Part::Whole,
    };
    export_part(state, current, meta, part).await
}

/// This region's part of the caller's export, under the same limits and with the same event.
async fn export_region(
    State(state): State<AppState>,
    current: CurrentUser,
    meta: RequestMeta,
) -> Result<Response, ApiError> {
    export_part(state, current, meta, Part::Region).await
}

async fn export_part(
    state: AppState,
    current: CurrentUser,
    meta: RequestMeta,
    part: Part,
) -> Result<Response, ApiError> {
    let ctx = meta.context(Some(&current));
    let me = load_user(&state, &current).await?;
    let place = state.exports.place(&me.id, ExportKind::Account)?;
    // A split server's account part is small: it is read before the answer begins, so that a
    // directory that cannot be asked is an answer of its own and nothing is recorded.
    let ready = match part {
        Part::Directory => Some(directory_part(&state, &me).await.map_err(|e| {
            tracing::warn!("an account export could not be read: {e:#}");
            ApiError::Unavailable(BUSY)
        })?),
        Part::Whole | Part::Region => None,
    };
    let exported = Event::AccountExported {
        user: me.id.clone(),
    };
    // Before anything is sent: an export that cannot be recorded is not made.
    outbox::record_alone(&state, &ctx, &exported).await?;
    let (writer, id) = (state.clone(), me.id.clone());
    let body = download(&state.exports, place, "account", id, move |pipe| {
        write_account_export(writer, me, part, ready, pipe)
    });
    Ok((
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response())
}

/// A split server's answer to `GET /api/me/export`, whole.
async fn directory_part(state: &AppState, me: &User) -> anyhow::Result<Vec<u8>> {
    let mut part = about_the_account(state, me).await?;
    part["exported_at"] = state.clock.now().into();
    Ok(serde_json::to_vec(&part)?)
}

/// Writes `part` of the account's export (`ready`: what was read of it already). The two lists
/// that grow with use, `versions_you_named` (by id) and `changes_you_made` (by document, then
/// seq), are read a page at a time.
async fn write_account_export(
    state: AppState,
    me: User,
    part: Part,
    ready: Option<Vec<u8>>,
    mut out: Pipe,
) -> anyhow::Result<()> {
    if let Some(ready) = ready {
        out.write_all(&ready).await?;
        out.flush().await?;
        out.shutdown().await?;
        return Ok(());
    }
    let store = state.store.as_ref();
    let page_rows = state.exports.page_rows();
    let mut head = if part == Part::Region {
        let organisations: Vec<serde_json::Value> = store
            .user_memberships(&me.id)
            .await?
            .iter()
            .map(membership)
            .collect();
        json!({"organisations": organisations})
    } else {
        about_the_account(&state, &me).await?
    };
    let projects: Vec<serde_json::Value> = store
        .user_project_roles(&me.id)
        .await?
        .into_iter()
        .map(|p| json!({"id": p.id, "name": p.name, "org_id": p.org_id, "role": p.role, "kind": p.kind, "org_visible": p.org_visible}))
        .collect();
    head["projects"] = projects.into();
    head["exported_at"] = state.clock.now().into();
    let mut head = serde_json::to_vec(&head)?;
    // One JSON object: this part without its closing brace, then the two long lists.
    head.pop();
    out.write_all(&head).await?;

    out.write_all(b",\"versions_you_named\":[").await?;
    let (mut after, mut first) = (String::new(), true);
    loop {
        let page = store.versions_by_author(&me.id, &after, page_rows).await?;
        let Some(last) = page.last() else { break };
        after.clone_from(&last.id);
        let mut items = Vec::new();
        for v in &page {
            let item = json!({"document_id": v.document_id, "name": v.name, "seq": v.seq,
                              "time": v.created_at});
            push_item(&mut items, &mut first, &item)?;
        }
        out.write_all(&items).await?;
    }

    out.write_all(b"],\"changes_you_made\":[").await?;
    let (mut after, mut first) = ((String::new(), 0i64), true);
    loop {
        let page = store
            .changes_by_author(&me.id, &after.0, after.1, page_rows)
            .await?;
        let Some(last) = page.last() else { break };
        after = (last.document_id.clone(), last.seq);
        let mut items = Vec::new();
        for c in &page {
            let item = json!({"document_id": c.document_id, "seq": c.seq, "time": c.created_at,
                              "command": c.command});
            push_item(&mut items, &mut first, &item)?;
        }
        out.write_all(&items).await?;
    }
    out.write_all(b"]}").await?;
    out.flush().await?;
    out.shutdown().await?;
    Ok(())
}

/// A membership of this database, as an export lists it.
fn membership(o: &Membership) -> serde_json::Value {
    json!({"id": o.id, "name": o.name, "role": o.role, "since": o.since})
}

/// The account, its sign-in providers, sessions and organisations, and the regions that hold
/// more about it (none with one database).
async fn about_the_account(state: &AppState, me: &User) -> anyhow::Result<serde_json::Value> {
    let providers: Vec<String> = state
        .accounts
        .user_identities(&me.id)
        .await?
        .into_iter()
        .map(|i| i.provider)
        .collect();
    // This database's memberships, then, on a split server, the other regions' as the
    // directory's index has them (it does not say since when); by name, then id.
    let mine = state.store.user_memberships(&me.id).await?;
    let ids: HashSet<&str> = mine.iter().map(|o| o.id.as_str()).collect();
    let elsewhere = orgs_elsewhere(state, &me.id, &ids).await?;
    let mut organisations: Vec<((&str, &str), serde_json::Value)> = mine
        .iter()
        .map(|o| ((o.name.as_str(), o.id.as_str()), membership(o)))
        .chain(elsewhere.iter().map(|o| {
            let shown = json!({"id": o.id, "name": o.name, "role": o.role});
            ((o.name.as_str(), o.id.as_str()), shown)
        }))
        .collect();
    organisations.sort_by(|a, b| a.0.cmp(&b.0));
    let organisations: Vec<serde_json::Value> =
        organisations.into_iter().map(|(_, shown)| shown).collect();
    // (Never the tokens' hashes.)
    let sessions: Vec<serde_json::Value> = state
        .accounts
        .user_sessions(&me.id)
        .await?
        .into_iter()
        .map(|s| json!({"created_at": s.created_at, "expires_at": s.expires_at, "label": s.label}))
        .collect();
    let mut regions = Vec::new();
    if let Some(directory) = &state.directory {
        // The copies the directory has noted, and the regions of the organisations listed (a
        // copy is noted a moment after it is made).
        let mut holding: BTreeSet<String> = state
            .accounts
            .account_regions(&me.id)
            .await?
            .into_iter()
            .collect();
        holding.extend(elsewhere.iter().filter_map(|o| o.region.clone()));
        if !mine.is_empty() {
            holding.insert(directory.region().to_owned());
        }
        let listed = state.regions().await?;
        for id in &holding {
            match listed.iter().find(|r| &r.id == id) {
                Some(r) => regions.push(json!({"id": r.id, "api_base": r.api_base})),
                None => tracing::warn!(
                    region = %id,
                    "a region that holds part of an account is not in the list of regions"
                ),
            }
        }
    }
    Ok(json!({
        "account": {
            "id": me.id, "email": me.email, "name": me.name, "created_at": me.created_at,
            "email_verified": me.email_verified, "server_admin": me.is_server_admin,
            "has_password": me.password_hash.is_some(), "sign_in_providers": providers,
        },
        "organisations": organisations,
        "regions": regions,
        "sessions": sessions,
    }))
}

/// Appends `item` to the JSON list being written in `out`, after a comma unless it is the first.
fn push_item(
    out: &mut Vec<u8>,
    first: &mut bool,
    item: &serde_json::Value,
) -> serde_json::Result<()> {
    if !std::mem::take(first) {
        out.push(b',');
    }
    serde_json::to_writer(out, item)
}

// ------------------------------------------------------------------ organisations

#[derive(Debug, Deserialize)]
struct DeleteOrgIn {
    current_password: Option<String>,
    confirm_name: String,
}

/// Deletes an organisation (see the module documentation). In order: the body's sizes (422); the
/// caller's role (404, 403); the password (403); the name (422); the extension hook, before any
/// transaction (402, 409); then one transaction that reads the role and the name again and
/// deletes the organisation's rows. After the commit, and also when the commit reported an error,
/// every open document of the organisation closes. Only after a commit that took effect, the
/// organisation's blobs and its documents' snapshots are removed from storage (a failure there is
/// logged and leaves files behind: the organisation is gone either way) and the `member_removed`
/// hook is called. The event is written to the outbox in the transaction.
async fn delete_org(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath(org_id): ApiPath<String>,
    ApiJson(body): ApiJson<DeleteOrgIn>,
) -> Result<StatusCode, ApiError> {
    let ctx = meta.context(Some(&user));
    if let Some(password) = &body.current_password {
        max_len("current_password", password, CHECKED_PASSWORD_MAX)?;
    }
    max_len("confirm_name", &body.confirm_name, NAME_MAX)?;
    require_org(&state, &user.id, &org_id, OrgRole::Owner).await?;
    let me = load_user(&state, &user).await?;
    confirm(
        &state,
        &me,
        &user.token_hash,
        body.current_password.as_deref(),
    )
    .await?;
    let named = |org: &Org| body.confirm_name.trim() == org.name;
    let org = state
        .store
        .org_by_id(&org_id)
        .await?
        .ok_or(ApiError::NotFound(NO_SUCH_ORG))?;
    if !named(&org) {
        return Err(ApiError::Unprocessable(TYPE_THE_NAME.into()));
    }
    // Asked before the transaction (never while it holds the writer).
    check_org_delete(&state.ext, &ctx, &org.id).await?;

    let turn = state.org_turn(&org.id).await?;
    let mut tx = state.store.begin().await?;
    recheck_org(&mut *tx, &user.id, &org.id, OrgRole::Owner).await?;
    let renamed = tx.org_by_id(&org.id).await?.is_none_or(|now| !named(&now));
    if renamed {
        return Err(ApiError::Unprocessable(TYPE_THE_NAME.into()));
    }
    // Marked, not removed: from this commit the organisation, its projects and its documents are
    // gone for everyone and nobody is a member; what is left of them in the database and in
    // storage is removed afterwards, a little at a time (`crate::purge`).
    let documents = tx.org_document_ids(&org.id).await?;
    let members = tx.org_member_ids(&org.id).await?;
    let now = state.clock.now();
    tx.mark_org_deleted(&org.id, now).await?;
    let removed = IndexChange::Org {
        org: org.id.clone(),
        name: None,
        state: None,
    };
    index(&state, &mut *tx, &removed).await?;
    let deleted = Event::OrgDeleted {
        org: org.id.clone(),
        by: user.id,
    };
    outbox::record(&mut *tx, state.ext.as_ref(), now, &ctx, &deleted).await?;

    let (revoker, open) = (state.clone(), documents.clone());
    let (after, org_id) = (state.clone(), org.id);
    let committed = state
        .commit_then(
            (tx, turn),
            |_| async move {
                for document in &open {
                    revoker
                        .everywhere()
                        .close_document(document, ORG_DELETED)
                        .await;
                }
            },
            async move {
                for member in &members {
                    notify_member_removed(&after.ext, &ctx, &org_id, member).await;
                }
                tracing::info!(org = %org_id, "organisation deleted");
            },
        )
        .await;
    // (Also after a commit that reported an error: the purger goes by what is marked.)
    state.wake_purger();
    committed?;
    Ok(StatusCode::NO_CONTENT)
}

/// A zip of everything in the organisation, streamed (see the module documentation).
async fn export_org(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
    ApiPath(org_id): ApiPath<String>,
) -> Result<Response, ApiError> {
    let ctx = meta.context(Some(&user));
    require_org(&state, &user.id, &org_id, OrgRole::Owner).await?;
    let org = state
        .store
        .org_by_id(&org_id)
        .await?
        .ok_or(ApiError::NotFound(NO_SUCH_ORG))?;
    let place = state.exports.place(&user.id, ExportKind::Org)?;
    let disposition = HeaderValue::from_str(&content_disposition(&org.name))?;
    let exported = Event::OrgExported {
        org: org.id.clone(),
        by: user.id,
    };
    // Before anything is sent: an export that cannot be recorded is not made.
    outbox::record_alone(&state, &ctx, &exported).await?;
    let (writer, id) = (state.clone(), org.id.clone());
    let body = download(&state.exports, place, "organisation", id, move |pipe| {
        write_org_export(writer, org, pipe)
    });
    Ok((
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/zip"),
            ),
            (header::CONTENT_DISPOSITION, disposition),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ],
        body,
    )
        .into_response())
}

/// `attachment` with the file name the Python server gave an export: the organisation's name with
/// every character but letters, digits, `-` and `_` replaced by `-`, cut to 60 characters (or
/// `organisation`), then `-export.zip`; a name that is not ASCII goes in the `filename*` form.
fn content_disposition(org_name: &str) -> String {
    let safe: String = org_name
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .take(60)
        .collect();
    let safe = if safe.is_empty() {
        "organisation"
    } else {
        &safe
    };
    let name = format!("{safe}-export.zip");
    if name.is_ascii() {
        return format!("attachment; filename=\"{name}\"");
    }
    let mut quoted = String::new();
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.') {
            quoted.push(char::from(b));
        } else {
            quoted.push_str(&format!("%{b:02X}"));
        }
    }
    format!("attachment; filename*=utf-8''{quoted}")
}

async fn write_org_export(state: AppState, org: Org, pipe: Pipe) -> anyhow::Result<()> {
    let store = state.store.as_ref();
    let now = state.clock.now();
    let mut archive = Archive::new(pipe, now);

    let members: Vec<serde_json::Value> = store
        .org_members(&org.id)
        .await?
        .into_iter()
        .map(|m| json!({"user": m.name, "email": m.email, "role": m.role}))
        .collect();
    let projects = store.projects_in_org(&org.id).await?;
    let listed: Vec<serde_json::Value> = projects
        .iter()
        .map(|p| json!({"id": p.id, "name": p.name, "kind": p.kind, "org_visible": p.org_visible}))
        .collect();
    let about = pretty(&json!({
        "id": org.id, "name": org.name, "created_at": org.created_at, "members": members,
        "exported_at": now, "projects": listed,
    }))?;
    archive.put("organisation.json".to_owned(), &about).await?;
    drop(about);

    // Every blob a document or its history names, in order.
    let mut named = BTreeSet::new();
    for project in &projects {
        for document in store.documents_in_project(&project.id).await? {
            export_document(&state, &mut archive, &project.id, &document.id, &mut named).await?;
        }
    }
    for sha in named.iter().filter(|sha| is_sha256(sha)) {
        // (A blob storage does not have is left out, as the Python server left it out.)
        let Some((_, mut chunks)) = state.blobs.get_stream(&blob_key(&org.id, sha)).await? else {
            continue;
        };
        let mut entry = archive.entry(format!("blobs/{sha}")).await?;
        while let Some(chunk) = chunks.next().await {
            entry.write_all(&chunk?).await?;
        }
        close_entry(entry).await?;
    }
    archive.finish().await
}

/// Writes one document's three entries, and adds the blobs it and its history name to `named`. A
/// document that went since it was listed is left out.
async fn export_document(
    state: &AppState,
    archive: &mut Archive,
    project: &str,
    document: &str,
    named: &mut BTreeSet<String>,
) -> anyhow::Result<()> {
    let store = state.store.as_ref();
    // Read now, not when it was listed: its head is its newest durable change.
    let Some(doc) = store
        .document_by_id(document)
        .await?
        .filter(|d| d.deleted_at.is_none())
    else {
        return Ok(());
    };
    let head = doc.head_seq;
    let content = match state_at(store, state.blobs.as_ref(), &doc.id, head).await {
        Ok(content) => content,
        Err(LoadError::NoDocument) => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let base = format!("projects/{project}/{}", doc.id);
    let about = json!({"id": doc.id, "name": doc.name, "kind": doc.kind, "seq": head,
                       "format_version": doc.format_version});
    // Rendered on the blocking pool, one form of the document dropped as the next is made.
    let (bytes, refs) = tokio::task::spawn_blocking(move || {
        let refs = blob_refs(&content);
        let plain = content.to_plain();
        drop(content);
        let rendered = json_from_plain(&plain);
        drop(plain);
        let mut about = about;
        about["content"] = rendered;
        pretty(&about).map(|bytes| (bytes, refs))
    })
    .await??;
    named.extend(refs);
    archive.put(format!("{base}/document.json"), &bytes).await?;
    drop(bytes);

    // The history up to that head, oldest first, a page at a time.
    let page_rows = state.exports.page_rows();
    let mut entry = archive.entry(format!("{base}/history.jsonl")).await?;
    let mut after = 0i64;
    while after < head {
        // The next rows that exist, with their sizes and without their operations, so that no
        // more than the budget is loaded. A journal may lack rows (a document loads from its
        // snapshot without the journal before it): what is there is exported, as the Python
        // server exported it, however wide the gap.
        let sizes = store
            .change_sizes_after(&doc.id, after, head, page_rows)
            .await?;
        let n = rows_within(&sizes, HISTORY_PAGE_BYTES);
        let Some(last) = n.checked_sub(1).and_then(|i| sizes.get(i)).map(|s| s.seq) else {
            break;
        };
        let mut rows = store
            .history(&doc.id, last + 1, after, i64::try_from(n)?)
            .await?;
        rows.reverse();
        let id = doc.id.clone();
        let (lines, refs) = tokio::task::spawn_blocking(move || {
            let (mut lines, mut refs) = (Vec::new(), BTreeSet::new());
            for row in rows {
                let ops = stored_ops(&id, &row);
                if let Some(ops) = &ops {
                    refs.extend(ops_blob_refs(ops));
                }
                serde_json::to_writer(&mut lines, &history_entry_of(row, ops.as_deref()))?;
                lines.push(b'\n');
            }
            serde_json::Result::Ok((lines, refs))
        })
        .await??;
        named.extend(refs);
        entry.write_all(&lines).await?;
        after = last;
    }
    close_entry(entry).await?;

    let versions: Vec<serde_json::Value> = store
        .versions(&doc.id)
        .await?
        .into_iter()
        .map(|v| {
            json!({"name": v.name, "seq": v.seq, "note": v.note, "author": v.author_id,
                   "author_name": v.author_name.unwrap_or_default(), "time": v.created_at})
        })
        .collect();
    archive
        .put(format!("{base}/versions.json"), &pretty(&versions)?)
        .await
}

/// JSON as the Python server's export wrote it: indented by one space, not escaped to ASCII.
fn pretty(value: &impl Serialize) -> serde_json::Result<Vec<u8>> {
    let mut out = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b" ");
    value.serialize(&mut serde_json::Serializer::with_formatter(
        &mut out, formatter,
    ))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_download_name_is_safe_in_a_header() {
        assert_eq!(
            content_disposition("Robotics"),
            "attachment; filename=\"Robotics-export.zip\""
        );
        assert_eq!(
            content_disposition("a b/c\\d\"e\r\nf;g=h"),
            "attachment; filename=\"a-b-c-d-e--f-g-h-export.zip\""
        );
        assert_eq!(
            content_disposition(&"x".repeat(500)),
            format!("attachment; filename=\"{}-export.zip\"", "x".repeat(60))
        );
        assert_eq!(
            content_disposition("Stra\u{df}e \u{4e2d}"),
            "attachment; filename*=utf-8''Stra%C3%9Fe-%E4%B8%AD-export.zip"
        );
        assert_eq!(
            content_disposition(""),
            "attachment; filename=\"organisation-export.zip\""
        );
    }
}
