//! Accounts: registration, sign-in and out, the current user, and forgotten passwords.
//!
//! - `POST /api/auth/register`, `POST /api/auth/login`, `POST /api/auth/logout`
//! - `GET /api/me`, `PATCH /api/me`
//! - `POST /api/auth/password-reset`, `POST /api/auth/password-reset/confirm`, and the page a reset
//!   link opens, `GET /reset-password/{token}`
//!
//! Who may register: the first account on a server (it becomes the server admin); after that anyone
//! with a valid invite; or anyone at all when `open_registration` is on.
//!
//! Sign-in attempts and reset requests are limited by [`crate::limits`], counted in the database
//! so that every node of a cluster counts the same: per email address and client address, per
//! email address, per network, and per account for failures from networks it has not used before.
//! The numbers are in `limits.rs`. Every limit counts the attempt before the password is checked,
//! in one transaction, so that parallel requests cannot all pass; a database error in that step
//! refuses the request. A success clears the sign-in counts of the address and client; a completed
//! password reset clears those of the address (and of the client completing it) and the account's
//! count of failures. The client address is the connection's peer, except that a peer listed in
//! `OSWX_COLLAB_TRUSTED_PROXIES` or a node of the cluster is taken at its word (see
//! [`crate::client_addr`]); an IPv6 client is counted by its /64.

use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access::CurrentUser;
use crate::client_addr::{ClientAddr, network_of};
use crate::config::Settings;
use crate::directory::events::{DirectoryEvent, push_event};
use crate::directory::projection::project;
use crate::directory::tail::SIGN_IN_AGAIN;
use crate::error::{ApiError, ApiJson};
use crate::ext::{Event, MeView};
use crate::limits::{self, Check, Verdict};
use crate::mail::{Mailed, reset_text, send_after_commit};
use crate::outbox;
use crate::routes::RequestMeta;
use crate::routes::meta::{Registration, registration_for};
use crate::routes::orgs::{accept_invite, approve_invite, find_invite, listed_orgs};
use crate::routes::reset_page::reset_page;
use crate::security::{
    check_password_len, clean_email, hash_password, new_token, token_hash, verify_dummy,
    verify_password,
};
use crate::sessions::{LABEL_MAX, end_everywhere};
use crate::state::{AppState, Commit, Committed};
use crate::store::{AccountTx, PasswordReset, Session, User, new_id};

/// The longest email address accepted (the column's size).
pub(crate) const EMAIL_MAX: usize = 320;
/// The longest account name (the column's size).
pub(crate) const NAME_MAX: usize = 200;
/// The longest invite, reset token or login code accepted (real ones are 43 characters).
pub(crate) const TOKEN_MAX: usize = 256;
/// The longest password accepted where one is only checked, never set (sign-in, the current
/// password): longer than any password this server sets, short enough to bound the work.
pub(crate) const CHECKED_PASSWORD_MAX: usize = 1024;
/// How recent a sign-in must be to stand in for the password of an account that has none.
const RECENT_SIGN_IN_SECS: f64 = 600.0;

pub(crate) const INVITE_ONLY: &str =
    "this server is invite-only: ask an organisation owner for an invite link";
const EMAIL_TAKEN: &str = "there is already an account with this email address";
const RESET_ANSWER: &str = "if there is an account for this address, a link is on its way";
const RESET_EXPIRED: &str = "this link has expired or was already used; ask for a new one";
const NO_EMAIL: &str = "this server cannot send email: ask its operator to reset your password";

pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route("/api/auth/register", post(register))
        .route("/api/auth/login", post(login))
        .route("/api/auth/logout", post(logout))
        .route("/api/me", get(me).patch(update_me))
        .route("/api/auth/password-reset", post(request_reset))
        .route("/api/auth/password-reset/confirm", post(confirm_reset))
        .route("/reset-password/{token}", get(reset_page))
}

/// 422 when `value` is longer than `max` characters.
pub(crate) fn max_len(field: &str, value: &str, max: usize) -> Result<(), ApiError> {
    if value.contains('\0') {
        return Err(ApiError::Unprocessable(crate::error::ZERO_CHARACTER.into()));
    }
    if value.chars().count() > max {
        return Err(ApiError::Unprocessable(format!(
            "{field} must be at most {max} characters"
        )));
    }
    Ok(())
}

/// An account as its owner sees it.
pub fn me_out(u: &User) -> Value {
    json!({"id": u.id, "email": u.email, "name": u.name, "is_server_admin": u.is_server_admin})
}

/// How long a session lasts when nothing asks for less: `session_days`.
pub(crate) fn full_lifetime(settings: &Settings) -> Duration {
    Duration::from_secs(u64::from(settings.session_days) * 86400)
}

/// Starts a session for `user_id` and answers its token (only the hash is stored). It lasts
/// `lifetime`, never longer than `session_days`. Does not commit.
pub(crate) async fn start_session(
    tx: &mut dyn AccountTx,
    settings: &Settings,
    user_id: &str,
    label: &str,
    now: f64,
    lifetime: Duration,
) -> anyhow::Result<String> {
    let cap = f64::from(settings.session_days) * 86400.0;
    let token = new_token();
    tx.insert_session(&Session {
        token_hash: token_hash(&token),
        user_id: user_id.to_owned(),
        created_at: now,
        expires_at: now + lifetime.as_secs_f64().min(cap),
        label: label
            .chars()
            .filter(|c| *c != '\0')
            .take(LABEL_MAX)
            .collect(),
    })
    .await?;
    Ok(token)
}

// ------------------------------------------------------------------ registration

#[derive(Debug, Deserialize)]
struct RegisterIn {
    email: String,
    password: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    invite: Option<String>,
}

/// Registers an account. In invite mode it needs a usable invite ([`find_invite`]: unknown, used,
/// expired and mismatched invites are all refused with 403); with one, in any mode, the account
/// joins as the invite says, in the same transaction ([`approve_invite`] asks the seat hook first,
/// 402; [`accept_invite`]: 404 `this invite has just been used` or 409 "try again" on a race).
async fn register(
    State(state): State<AppState>,
    meta: RequestMeta,
    ApiJson(body): ApiJson<RegisterIn>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    max_len("email", &body.email, EMAIL_MAX)?;
    check_password_len(&body.password)?;
    max_len("name", &body.name, NAME_MAX)?;
    if let Some(invite) = &body.invite {
        max_len("invite", invite, TOKEN_MAX)?;
    }
    let email = clean_email(&body.email)
        .map_err(|_| ApiError::Unprocessable("not an email address".into()))?;
    // Before the (slow) hash; checked again in the transaction.
    if state.accounts.user_by_email(&email).await?.is_some() {
        return Err(ApiError::Conflict(EMAIL_TAKEN.into()));
    }
    let password_hash = hash_password(&body.password).await;
    let now = state.clock.now();
    // The seat hook is asked before the transaction (never while it holds the writer).
    let user_id = new_id();
    let ctx = meta.context(None).with_actor(&user_id);
    let approval = approve_invite(&state, &ctx, body.invite.as_deref(), &email, None, now).await?;

    // (Joining an organisation changes it: this request takes its turn, as any other does.)
    let turn = match &approval {
        Some(approval) => Some(state.org_turn(approval.org()).await?),
        None => None,
    };
    let mut tx = state.begin_pair().await?;
    if tx.accounts().user_by_email(&email).await?.is_some() {
        return Err(ApiError::Conflict(EMAIL_TAKEN.into()));
    }
    // Counted in the transaction: two first registrations at once cannot both become admin.
    let mode = registration_for(tx.accounts().user_count().await?, &state.settings);
    let invite = find_invite(tx.region(), body.invite.as_deref(), &email, now).await?;
    if mode == Registration::Invite && invite.is_none() {
        return Err(ApiError::Forbidden(INVITE_ONLY));
    }
    let name = match body.name.trim() {
        "" => email.split('@').next().unwrap_or_default().to_owned(),
        name => name.to_owned(),
    };
    let first = mode == Registration::FirstUser;
    let user = User {
        id: user_id,
        email,
        name,
        password_hash: Some(password_hash),
        is_server_admin: first,
        disabled: false,
        // The operator's own account counts as confirmed; anyone else's does not, yet.
        email_verified: first,
        created_at: now,
        deleted_at: None,
    };
    if let Err(e) = tx.accounts().insert_user(&user).await {
        // Two registrations with one address at once: the second finds it taken only here.
        return Err(if crate::store::is_unique_violation(&e) {
            ApiError::Conflict(EMAIL_TAKEN.into())
        } else {
            e.into()
        });
    }
    let accepted = match &invite {
        Some(invite) => {
            project(&state, tx.region(), &user).await?;
            Some(accept_invite(tx.region(), invite, approval.as_ref(), &user.id, now).await?)
        }
        None => None,
    };
    let token = start_session(
        tx.accounts(),
        &state.settings,
        &user.id,
        "",
        now,
        full_lifetime(&state.settings),
    )
    .await?;
    let registered = Event::Registered {
        user: user.id.clone(),
    };
    // With one database the account's event comes first. On a split server it is written in
    // the directory, whose events' lock is the last to be taken.
    let split = state.directory.is_some();
    if !split {
        outbox::record_account(&state, tx.accounts(), now, &ctx, &registered).await?;
    }
    if let Some(accepted) = &accepted {
        accepted.record(tx.region(), &state, now, &ctx).await?;
    }
    if split {
        outbox::record_account(&state, tx.accounts(), now, &ctx, &registered).await?;
    }
    let ext = state.ext.clone();
    let invited = accepted.is_some();
    let mut commit = Commit::from((tx, turn));
    if invited {
        commit = commit.rechecking(&user.id);
    }
    let joined = state
        .commit_joining(commit, move |joined| async move {
            if let Some(accepted) = accepted.filter(|_| joined) {
                accepted.notify(ext, ctx).await;
            }
        })
        .await?;
    tracing::info!(user = %user.id, server_admin = first, "account created");
    let mut answer = json!({"token": token, "user": me_out(&user)});
    // (A split server only: the account was made, the invite is still to be accepted.)
    if invited && !joined {
        answer["joined"] = json!(false);
    }
    Ok((StatusCode::CREATED, Json(answer)))
}

// ------------------------------------------------------------------ sign-in

#[derive(Debug, Deserialize)]
struct LoginIn {
    email: String,
    password: String,
    #[serde(default)]
    label: String,
}

/// What a successful [`check`] leaves for the sign-in that follows it.
struct SignInTrail {
    network: String,
    network_key: String,
    login_key: String,
    email_key: String,
    counted: limits::Counted,
}

impl SignInTrail {
    /// What a successful sign-in writes, in the transaction that makes it: the account's failure
    /// count (C1) is cleared and the network is remembered as one it signs in from.
    async fn record_in(&self, tx: &mut dyn AccountTx, user: &str, now: f64) -> anyhow::Result<()> {
        tx.clear_failed_sign_ins(user).await?;
        if !self.network.is_empty() {
            tx.remember_sign_in_network(
                user,
                &self.network_key,
                now,
                limits::KNOWN_NETWORKS_MAX,
                now - limits::KNOWN_NETWORK_FOR,
            )
            .await?;
        }
        Ok(())
    }

    /// After the sign-in is committed: this attempt's counts are forgotten (N1 counts the
    /// failures of every account, so only this attempt's count is taken back). Never fails the
    /// sign-in.
    async fn forget_counts(&self, state: &AppState) {
        let cleared = state
            .limits
            .forget_after_sign_in(
                &*state.accounts,
                &self.login_key,
                &self.email_key,
                &self.counted,
            )
            .await;
        if let Err(e) = cleared {
            tracing::warn!("the sign-in counts could not be cleared after a sign-in: {e:#}");
        }
    }
}

/// Checks an email address and password for a sign-in from client `address` (as
/// [`ClientAddr`] gives it: an IPv6 address cut to its /64): the sizes, the limits (the attempt is
/// counted before the password is checked), the network check and the password itself, with one
/// scrypt run for every refusal, so the timing does not tell them apart. Does not start a session
/// or clear any count: that is for the caller, which is why `POST /api/auth/login` and
/// [`check_password`] share what comes before it.
///
/// # Errors
///
/// [`ApiError::WrongCredentials`] for an unknown address, a wrong password, an account with no
/// password and a disabled or deleted account alike; 429 when a limit refuses; 422 for a field too
/// long; a database error.
async fn check(
    state: &AppState,
    address: &str,
    email: &str,
    password: &str,
) -> Result<(User, SignInTrail), ApiError> {
    let ip = address;
    max_len("email", email, EMAIL_MAX)?;
    max_len("password", password, CHECKED_PASSWORD_MAX)?;
    let email = clean_email(email).unwrap_or_default();
    let now = state.clock.now();
    let user = if email.is_empty() {
        None
    } else {
        state.accounts.user_by_email(&email).await?
    };
    // What the limits keep is hashed: an address, a client or a network is never stored.
    let network = network_of(ip);
    let network_key = state.limits.key(&[&network]);
    let active = user.as_ref().filter(|u| u.active());
    // A network the account has signed in from lately is the owner's (an address-less request
    // is nobody's): it is not held back by what others guessed from elsewhere. Asked for every
    // sign-in, of a stand-in account when there is none, so that a refusal does not take longer
    // for an address that has an account.
    let subject = active.map_or(limits::NOBODY, |u| u.id.as_str());
    let known = if network.is_empty() {
        false
    } else {
        state
            .accounts
            .sign_in_network_known(subject, &network_key, now - limits::KNOWN_NETWORK_FOR)
            .await?
            && active.is_some()
    };
    let login_key = state.limits.key(&[&email, ip]);
    let email_key = state.limits.key(&[&email]);
    let mut checks = vec![Check::new(limits::L1, login_key.clone()).capped(true)];
    if !email.is_empty() {
        checks.push(
            Check::new(limits::L2, email_key.clone())
                .capped(true)
                .enforce(!known),
        );
    }
    checks.push(Check::new(limits::N1, network_key.clone()).max(state.limits.n1_max()));
    // (Always counted: for an account that is not active, has no password, or is signed in
    // from a known network, the stand-in account is, and nothing is.)
    let c1_user = active
        .filter(|u| u.password_hash.is_some() && !known)
        .map_or(limits::NOBODY, |u| u.id.as_str());
    // The attempt is counted before the (slow) password check, in one transaction: parallel
    // requests cannot all find the count below the limit. A database error refuses the attempt.
    let (verdict, counted) = state
        .limits
        .check(&*state.accounts, now, &checks, Some(c1_user))
        .await?;
    limits::refused(&verdict)?;
    // Every refusal costs one scrypt run, so the timing does not tell them apart.
    let accepted = match active {
        Some(User {
            password_hash: Some(hash),
            ..
        }) => verify_password(password, hash).await,
        _ => verify_dummy(password).await,
    };
    // Checked again here rather than trusting that `verify_dummy` is always false.
    let Some(user) = user.filter(|u| accepted && u.active()) else {
        // (The alarm's count is not part of the answer: the attempt is refused either way.)
        if let Err(e) = state
            .limits
            .count_failure(&*state.accounts, &state.node_id, now)
            .await
        {
            tracing::warn!("a failed sign-in could not be counted for the alarm: {e:#}");
        }
        return Err(ApiError::WrongCredentials);
    };
    let trail = SignInTrail {
        network,
        network_key,
        login_key,
        email_key,
        counted,
    };
    Ok((user, trail))
}

/// Everything sign-in does before it starts a session: the sizes, the limits (shared with
/// `POST /api/auth/login`, so a failure here counts there and the other way round), the network
/// check, one scrypt run for every refusal. `address` is the client's, in any form (the whole
/// address of [`RequestMeta::address`] or the cut one of [`ClientAddr`]; `""` when it is not
/// known): it is counted as [`ClientAddr`] counts it, an IPv6 address by its /64.
/// The caller starts the session ([`crate::sessions::issue`]).
///
/// A success puts the counts right as `login` does (this attempt's counts taken back, C1
/// cleared, the network remembered), so a second sign-in path does not run into the limits.
///
/// # Errors
///
/// [`ApiError::WrongCredentials`] (an unknown address, a wrong password, no password, a disabled
/// or deleted account), 429 from a limit, 422 for a field too long, or a database error.
pub async fn check_password(
    state: &AppState,
    address: &str,
    email: &str,
    password: &str,
) -> Result<User, ApiError> {
    // Cutting an address twice changes nothing, so the cut form `login` passes counts alike.
    let counted = match address.parse::<std::net::IpAddr>() {
        Ok(ip) => crate::serve::counted_as(ip).to_string(),
        Err(_) => address.to_owned(),
    };
    let (user, trail) = check(state, &counted, email, password).await?;
    // As `login` does once the sign-in is made: this client's counts are taken back (a success is
    // not an attempt that counts), and C1 and the known network are put right.
    let now = state.clock.now();
    let mut tx = state.accounts.begin_accounts().await?;
    trail.record_in(&mut *tx, &user.id, now).await?;
    tx.commit().await?;
    trail.forget_counts(state).await;
    Ok(user)
}

async fn login(
    State(state): State<AppState>,
    ClientAddr(ip): ClientAddr,
    meta: RequestMeta,
    ApiJson(body): ApiJson<LoginIn>,
) -> Result<Json<Value>, ApiError> {
    let (user, trail) = check(&state, &ip, &body.email, &body.password).await?;
    let now = state.clock.now();
    let mut tx = state.accounts.begin_accounts().await?;
    tx.delete_expired_user_sessions(&user.id, now).await?;
    let token = start_session(
        &mut *tx,
        &state.settings,
        &user.id,
        &body.label,
        now,
        full_lifetime(&state.settings),
    )
    .await?;
    trail.record_in(&mut *tx, &user.id, now).await?;
    let signed_in = Event::SignedIn {
        user: user.id.clone(),
    };
    let ctx = meta.context(None).with_actor(&user.id);
    outbox::record_account(&state, &mut *tx, now, &ctx, &signed_in).await?;
    state.commit(tx).await?;
    // The session exists: what follows is housekeeping and never changes the answer.
    trail.forget_counts(&state).await;
    Ok(Json(json!({"token": token, "user": me_out(&user)})))
}

/// Ends the session of the token presented (only that one), and closes the document connections
/// made with it.
async fn logout(
    State(state): State<AppState>,
    user: CurrentUser,
    meta: RequestMeta,
) -> Result<StatusCode, ApiError> {
    let mut tx = state.accounts.begin_accounts().await?;
    tx.delete_session(&user.token_hash).await?;
    let (revoker, hash) = (state.clone(), user.token_hash.clone());
    let ctx = meta.context(Some(&user));
    let signed_out = Event::SignedOut { user: user.id };
    let now = state.clock.now();
    outbox::record_account(&state, &mut *tx, now, &ctx, &signed_out).await?;
    end_everywhere(&state, &mut *tx, std::slice::from_ref(&hash), SIGN_IN_AGAIN).await?;
    state
        .commit_then(
            tx,
            move |committed: Committed| async move {
                let (code, reason) = committed.session_close();
                revoker.everywhere().forget_token(&hash).await;
                revoker
                    .everywhere()
                    .drop_session_with(&hash, code, reason)
                    .await;
            },
            async {},
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

// ------------------------------------------------------------------ the current user

/// The signed-in account's row (401 if it vanished since the session was checked).
async fn load(state: &AppState, user: &CurrentUser) -> Result<User, ApiError> {
    state
        .accounts
        .user_by_id(&user.id)
        .await?
        .ok_or(ApiError::Unauthorized)
}

async fn me(State(state): State<AppState>, user: CurrentUser) -> Result<Json<Value>, ApiError> {
    let account = load(&state, &user).await?;
    let orgs = listed_orgs(&state, &account.id).await?;
    let owns_an_org = orgs.iter().any(|org| org["role"] == "owner");
    let extra = crate::ext::me_info(
        &state.ext,
        &MeView {
            user: &account.id,
            is_server_admin: account.is_server_admin,
            owns_an_org,
        },
    );
    let mut out = me_out(&account);
    out["orgs"] = Value::Array(orgs);
    // The extension adds keys; the server's own are never replaced.
    if let (Some(out), Value::Object(extra)) = (out.as_object_mut(), extra) {
        for (key, value) in extra {
            out.entry(key).or_insert(value);
        }
    }
    Ok(Json(out))
}

#[derive(Debug, Deserialize)]
struct MeIn {
    name: Option<String>,
    password: Option<String>,
    current_password: Option<String>,
}

/// Changing how an account is signed in to takes more than a session token that may have leaked:
/// the current password, or for an account that has none, a sign-in from the last ten minutes (403
/// otherwise).
pub(crate) async fn confirm(
    state: &AppState,
    user: &User,
    token_hash: &str,
    password: Option<&str>,
) -> Result<(), ApiError> {
    if let Some(hash) = &user.password_hash {
        if !verify_password(password.unwrap_or(""), hash).await {
            return Err(ApiError::Forbidden("the current password is wrong"));
        }
        return Ok(());
    }
    let now = state.clock.now();
    let recent = state
        .accounts
        .session_by_hash(token_hash)
        .await?
        .is_some_and(|s| now - s.created_at <= RECENT_SIGN_IN_SECS);
    if !recent {
        return Err(ApiError::Forbidden(
            "sign in again first (this needs a sign-in from the last ten minutes)",
        ));
    }
    Ok(())
}

/// Renames the account and/or changes its password. A new password ends every other session and
/// closes every open document connection of the account (this device's too).
async fn update_me(
    State(state): State<AppState>,
    current: CurrentUser,
    meta: RequestMeta,
    ApiJson(body): ApiJson<MeIn>,
) -> Result<Json<Value>, ApiError> {
    let name = match &body.name {
        Some(name) => {
            max_len("name", name, NAME_MAX)?;
            if name.trim().is_empty() {
                return Err(ApiError::Unprocessable("name must not be empty".into()));
            }
            Some(name.trim())
        }
        None => None,
    };
    if let Some(password) = &body.password {
        check_password_len(password)?;
    }
    if let Some(current_password) = &body.current_password {
        max_len("current_password", current_password, CHECKED_PASSWORD_MAX)?;
    }
    let user = load(&state, &current).await?;
    let password_hash = match &body.password {
        Some(password) => {
            confirm(
                &state,
                &user,
                &current.token_hash,
                body.current_password.as_deref(),
            )
            .await?;
            Some(hash_password(password).await)
        }
        None => None,
    };
    if name.is_none() && password_hash.is_none() {
        return Ok(Json(me_out(&user)));
    }
    let mut tx = state.accounts.begin_accounts().await?;
    let mut ended = Vec::new();
    if let Some(name) = name {
        tx.set_user_name(&user.id, name).await?;
    }
    if let Some(hash) = &password_hash {
        tx.set_user_password(&user.id, Some(hash)).await?;
        ended = tx
            .delete_other_user_sessions(&user.id, &current.token_hash)
            .await?;
        // A reset link sent before the change would undo it.
        tx.delete_user_password_resets(&user.id).await?;
    }
    let changed = password_hash.is_some();
    if changed {
        let event = Event::PasswordChanged {
            user: user.id.clone(),
        };
        let (ctx, now) = (meta.context(Some(&current)), state.clock.now());
        outbox::record_account(&state, &mut *tx, now, &ctx, &event).await?;
    }
    // What a split server's other regions are told: the last writes.
    end_everywhere(&state, &mut *tx, &ended, SIGN_IN_AGAIN).await?;
    if name.is_some() {
        let renamed = DirectoryEvent::UserChanged {
            user: user.id.clone(),
        };
        push_event(&state, &mut *tx, None, &[renamed]).await?;
    }
    let (revoker, revoked) = (state.clone(), user.id.clone());
    state
        .commit_then(
            tx,
            move |committed: Committed| async move {
                if changed {
                    let (code, reason) = committed.session_close();
                    revoker.everywhere().forget_user(&revoked).await;
                    revoker
                        .everywhere()
                        .drop_account_with(&revoked, code, reason)
                        .await;
                }
            },
            async {},
        )
        .await?;
    let user = User {
        name: name.map_or(user.name, str::to_owned),
        password_hash: password_hash.or(user.password_hash),
        ..user
    };
    Ok(Json(me_out(&user)))
}

// ------------------------------------------------------------------ forgotten passwords

#[derive(Debug, Deserialize)]
struct ResetIn {
    email: String,
}

/// Emails a link to choose a new password. The answer is the same whether or not there is such an
/// account, whether the request was limited, and whether the mail server took the message.
async fn request_reset(
    State(state): State<AppState>,
    ClientAddr(ip): ClientAddr,
    meta: RequestMeta,
    ApiJson(body): ApiJson<ResetIn>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if !state.mailer.configured() {
        return Err(ApiError::NotImplemented(NO_EMAIL.into()));
    }
    max_len("email", &body.email, EMAIL_MAX)?;
    let answer = (
        StatusCode::ACCEPTED,
        Json(json!({ "message": RESET_ANSWER })),
    );
    let email = clean_email(&body.email).unwrap_or_default();
    let now = state.clock.now();
    // Counted in one transaction, so that parallel requests cannot all pass; refused requests
    // are answered as the others (a database error refuses the request).
    let checks = [
        Check::new(limits::R1, state.limits.key(&[&email, &ip])).capped(true),
        Check::new(limits::R1, state.limits.key(&[&email])).capped(true),
        Check::new(limits::N2, state.limits.key(&[&network_of(&ip)])),
    ];
    let (verdict, _) = state
        .limits
        .check(&*state.accounts, now, &checks, None)
        .await?;
    if verdict != Verdict::Allowed {
        return Ok(answer);
    }
    let user = if email.is_empty() {
        None
    } else {
        state.accounts.user_by_email(&email).await?
    };
    let Some(user) = user.filter(User::active) else {
        return Ok(answer);
    };
    let settings = &state.settings;
    let token = new_token();
    let mut tx = state.accounts.begin_accounts().await?;
    // Only the newest link works: one request at a time per account replaces it.
    tx.lock_user(&user.id).await?;
    tx.delete_user_password_resets(&user.id).await?;
    tx.delete_expired_password_resets(now).await?;
    tx.insert_password_reset(&PasswordReset {
        token_hash: token_hash(&token),
        user_id: user.id.clone(),
        expires_at: now + f64::from(settings.reset_minutes) * 60.0,
    })
    .await?;
    let url = format!(
        "{}/reset-password/{token}",
        settings.public_url.trim_end_matches('/')
    );
    let (subject, text) = reset_text(&url, settings.reset_minutes);
    let requested = Event::PasswordResetRequested {
        user: user.id.clone(),
    };
    let ctx = meta.context(None);
    outbox::record_account(&state, &mut *tx, now, &ctx, &requested).await?;
    let after = state.clone();
    state
        .commit_then(tx, |_| async {}, async move {
            // (Not held up by a slow mail server: see `send_after_commit`.)
            match send_after_commit(&after, user.email.clone(), subject, text).await {
                Mailed::Sent => tracing::info!(user = %user.id, "password reset link sent"),
                Mailed::Pending => tracing::info!(
                    user = %user.id,
                    "password reset link handed on; the mail server has not answered yet"
                ),
                Mailed::Failed => tracing::warn!(
                    user = %user.id,
                    "password reset link not sent: the mail server did not take it"
                ),
                Mailed::Refused => tracing::warn!(
                    user = %user.id,
                    "password reset link not sent: too many emails were on their way"
                ),
                Mailed::NotConfigured => {
                    tracing::warn!(user = %user.id, "password reset link not sent: no mail server");
                }
            }
        })
        .await?;
    Ok(answer)
}

/// Forgets the sign-in counts of `email` (L2) and of `email` with `ip` (L1), as a completed reset
/// does. A failure is logged: the password is set and the answer does not change.
async fn forget_sign_in_failures(state: &AppState, email: &str, ip: &str) {
    let store = &*state.accounts;
    let cleared = async {
        state
            .limits
            .clear(store, "L2", &state.limits.key(&[email]))
            .await?;
        state
            .limits
            .clear(store, "L1", &state.limits.key(&[email, ip]))
            .await
    }
    .await;
    if let Err(e) = cleared {
        tracing::warn!("the sign-in counts could not be cleared after a password reset: {e:#}");
    }
}

#[derive(Debug, Deserialize)]
struct ResetConfirmIn {
    token: String,
    password: String,
}

/// Sets the password a reset link was sent for. The address counts as confirmed (they read mail
/// sent to it), and the account is signed out everywhere. The sign-in limits on the address are
/// lifted: whoever has the link controls the mailbox, so the attempts counted against it (perhaps
/// by somebody else, to lock the owner out) no longer stand in their way. That is the count per
/// address, the one per address and the client completing the reset, and the account's failures
/// from unknown networks. (The counts per address and another client expire within ten minutes: a
/// key is a hash, so they cannot be found; the counts per network stand.)
async fn confirm_reset(
    State(state): State<AppState>,
    ClientAddr(ip): ClientAddr,
    meta: RequestMeta,
    ApiJson(body): ApiJson<ResetConfirmIn>,
) -> Result<Json<Value>, ApiError> {
    max_len("token", &body.token, TOKEN_MAX)?;
    check_password_len(&body.password)?;
    let expired = || ApiError::BadRequest(RESET_EXPIRED.into());
    let hash = token_hash(&body.token);
    let now = state.clock.now();
    // Before the (slow) hash, so that guessing tokens costs us nothing.
    let usable = state
        .accounts
        .password_reset_by_hash(&hash)
        .await?
        .is_some_and(|r| r.expires_at >= now);
    if !usable {
        return Err(expired());
    }
    let password_hash = hash_password(&body.password).await;

    let mut tx = state.accounts.begin_accounts().await?;
    // Taken in the transaction: of two requests with one link, one wins.
    let Some(reset) = tx.take_password_reset(&hash).await? else {
        return Err(expired());
    };
    if reset.expires_at < now {
        return Err(expired()); // (rolled back: an expired link is left as it was)
    }
    let user = match tx.user_by_id(&reset.user_id).await? {
        Some(user) if user.active() => user,
        _ => {
            tx.commit().await?; // the link is used up
            return Err(expired());
        }
    };
    tx.set_user_password(&user.id, Some(&password_hash)).await?;
    tx.set_user_email_verified(&user.id, true).await?;
    let ended = tx.delete_user_sessions(&user.id).await?;
    tx.delete_user_password_resets(&user.id).await?;
    tx.clear_failed_sign_ins(&user.id).await?;
    let (revoker, revoked) = (state.clone(), user.id.clone());
    // (Stored as `clean_email` gives it, as sign-in keys it.)
    let signed_in_as = clean_email(&user.email).unwrap_or_else(|_| user.email.clone());
    let completed = Event::PasswordResetCompleted {
        user: user.id.clone(),
    };
    let ctx = meta.context(None).with_actor(&user.id);
    outbox::record_account(&state, &mut *tx, now, &ctx, &completed).await?;
    end_everywhere(&state, &mut *tx, &ended, SIGN_IN_AGAIN).await?;
    state
        .commit_then(
            tx,
            move |committed: Committed| async move {
                let (code, reason) = committed.session_close();
                // Only when the password is known to be set: after an uncertain commit it may not
                // be, and the counts then stand (a later reset that commits lifts them).
                revoker.everywhere().forget_user(&revoked).await;
                revoker
                    .everywhere()
                    .drop_account_with(&revoked, code, reason)
                    .await;
                // (After the revocation, which does not wait for housekeeping.)
                if matches!(committed, Committed::Yes) {
                    forget_sign_in_failures(&revoker, &signed_in_as, &ip).await;
                }
            },
            async move {
                tracing::info!(user = %user.id, "password set through a reset link");
            },
        )
        .await?;
    Ok(Json(
        json!({"message": "your password is set; sign in again in openswx"}),
    ))
}
