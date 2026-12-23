//! Account administration for server admins.
//!
//! - `GET /api/admin/users?email=<email>` — `{id, email, name, is_server_admin, disabled}`; 404
//!   `no such account`. The address is checked like any other (422 when it is over 320 characters,
//!   has a zero character, or is not an address).
//! - `PUT /api/admin/users/{user_id}/disabled` — body `{"disabled": bool}`; `{id, disabled}`. A
//!   disabled account cannot sign in, its sessions end, and its open documents close (4401). 404
//!   `no such account`; 409 for your own account and for the last server admin.
//!
//! Both answer 403 `needs a server admin` to anyone else. The change is one transaction
//! ([`crate::accounts::set_disabled`], which the command line shares); what follows the commit
//! (closing the account's connections on every node) cannot undo it. The event for the extensions
//! is written to the outbox in that transaction.

use axum::Router;
use axum::extract::State;
use axum::routing::{get, put};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::CurrentUser;
use crate::accounts::{AccountRefusal, disabling_events, set_disabled_ending};
use crate::directory::events::push_event;
use crate::directory::tail::DISABLED_REASON;
use crate::error::{ApiError, ApiJson, ApiPath, ApiQuery};
use crate::ext::Event;
use crate::outbox;
use crate::routes::RequestMeta;
use crate::routes::orgs::load_user;
use crate::security::clean_email;
use crate::state::{AppState, Committed};

const NO_SUCH_ACCOUNT: &str = "no such account";
const NEEDS_ADMIN: &str = "needs a server admin";
/// The longest email address (RFC 5321), in characters.
const EMAIL_MAX: usize = 320;

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/admin/users", get(find_user))
        .route(
            "/api/admin/users/{user_id}/disabled",
            put(set_account_disabled),
        )
}

async fn require_admin(state: &AppState, current: &CurrentUser) -> Result<(), ApiError> {
    let me = load_user(state, current).await?;
    if me.is_server_admin {
        Ok(())
    } else {
        Err(ApiError::Forbidden(NEEDS_ADMIN))
    }
}

#[derive(Debug, Deserialize)]
struct FindQuery {
    email: String,
}

async fn find_user(
    State(state): State<AppState>,
    current: CurrentUser,
    ApiQuery(query): ApiQuery<FindQuery>,
) -> Result<axum::Json<Value>, ApiError> {
    require_admin(&state, &current).await?;
    if query.email.chars().count() > EMAIL_MAX || query.email.contains('\0') {
        return Err(ApiError::Unprocessable("not an email address".into()));
    }
    let email = clean_email(&query.email)
        .map_err(|_| ApiError::Unprocessable("not an email address".into()))?;
    let user = state
        .accounts
        .user_by_email(&email)
        .await?
        .filter(|u| u.deleted_at.is_none())
        .ok_or(ApiError::NotFound(NO_SUCH_ACCOUNT))?;
    Ok(axum::Json(json!({
        "id": user.id,
        "email": user.email,
        "name": user.name,
        "is_server_admin": user.is_server_admin,
        "disabled": user.disabled,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DisabledIn {
    disabled: bool,
}

async fn set_account_disabled(
    State(state): State<AppState>,
    current: CurrentUser,
    meta: RequestMeta,
    ApiPath(user_id): ApiPath<String>,
    ApiJson(body): ApiJson<DisabledIn>,
) -> Result<axum::Json<Value>, ApiError> {
    require_admin(&state, &current).await?;
    let ctx = meta.context(Some(&current));
    let mut tx = state.accounts.begin_accounts().await?;
    let done = set_disabled_ending(&mut *tx, &user_id, body.disabled, Some(&current.id)).await?;
    let done = match done {
        Ok(done) => done,
        Err(AccountRefusal::NoSuchAccount) => return Err(ApiError::NotFound(NO_SUCH_ACCOUNT)),
        Err(refusal) => return Err(ApiError::Conflict(refusal.to_string())),
    };
    let (user, disabled) = (user_id.clone(), body.disabled);
    if done.changed {
        let (user, by) = (user.clone(), Some(current.id.clone()));
        let event = if disabled {
            Event::AccountDisabled { user, by }
        } else {
            Event::AccountEnabled { user, by }
        };
        let now = state.clock.now();
        outbox::record_account(&state, &mut *tx, now, &ctx, &event).await?;
    }
    // (The other regions: the last write.)
    let events = disabling_events(&user, disabled, &done);
    push_event(&state, &mut *tx, None, &events).await?;
    let revoker = state.clone();
    state
        .commit_then(
            tx,
            move |committed: Committed| async move {
                // (Idempotent: asked again, it closes what a lost message left open.)
                if disabled {
                    let (code, reason) = match committed {
                        Committed::Yes => (crate::room::close::SIGN_IN, DISABLED_REASON),
                        Committed::Uncertain => committed.session_close(),
                    };
                    revoker.everywhere().forget_user(&user).await;
                    revoker
                        .everywhere()
                        .drop_account_with(&user, code, reason)
                        .await;
                } else {
                    revoker.everywhere().forget_user(&user).await;
                }
            },
            async {},
        )
        .await?;
    Ok(axum::Json(
        json!({"id": user_id, "disabled": body.disabled}),
    ))
}
