//! Routes about the server itself: `/api/health`, `/api/ready`, `/api/server`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Extension, Json, Router};
use serde::Serialize;
use serde_json::{Value, json};

use crate::config::Settings;
use crate::error::ApiError;
use crate::sessions::DirectoryDown;
use crate::state::AppState;
use crate::store::{AccountStore, Store};

/// The wire protocol this server speaks on the document WebSocket.
pub const PROTOCOL: u32 = 2;

/// How long `/api/ready` waits for the database or the storage to answer.
const READY_TIMEOUT: Duration = Duration::from_secs(5);
/// How long it waits for a split server's directory, which does not decide the answer: shorter,
/// so that a directory that does not answer does not run out a proxy's patience.
const DIRECTORY_TIMEOUT: Duration = Duration::from_secs(2);
/// How long an answer of `/api/ready` is given again to those who ask, rather than asking the
/// database and the storage again (on S3 each check is a request).
pub const READY_CACHE: Duration = Duration::from_secs(1);
/// How often at most `/api/ready` logs why the server is not ready, while it stays so.
const READY_WARN_EVERY: Duration = Duration::from_secs(60);

/// The last answer of `/api/ready` and when the log last said why it was not ready. Behind an
/// async lock held through a check: one check at a time, and those who asked meanwhile get its
/// answer.
#[derive(Debug, Default)]
struct Readiness {
    /// When, whether ready, and (split) whether the directory answered.
    last: Option<(Instant, bool, Option<bool>)>,
    warned_at: Option<Instant>,
}

pub(crate) fn router() -> Router<AppState> {
    let readiness = Arc::new(tokio::sync::Mutex::new(Readiness::default()));
    Router::new()
        .route("/api/health", get(health))
        .route("/api/ready", get(ready))
        .route("/api/server", get(server))
        .layer(Extension(readiness))
}

/// Who may create an account.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Registration {
    /// There are no accounts yet: the first one becomes the server admin.
    FirstUser,
    /// Only people with an invite.
    Invite,
    /// Anyone.
    Open,
}

/// The registration mode: `first_user` while there are no accounts (deleted and disabled ones count),
/// then `open` or `invite` by `open_registration`.
pub async fn registration_mode(
    store: &dyn AccountStore,
    settings: &Settings,
) -> anyhow::Result<Registration> {
    Ok(registration_for(store.user_count().await?, settings))
}

/// The registration mode on a server with `users` accounts (see [`registration_mode`]).
pub fn registration_for(users: u64, settings: &Settings) -> Registration {
    if users == 0 {
        Registration::FirstUser
    } else if settings.open_registration {
        Registration::Open
    } else {
        Registration::Invite
    }
}

async fn health() -> Json<Value> {
    Json(json!({"ok": true}))
}

/// 503 at once (not cached) with `this server is stopping` when the server drains and `this server
/// lost its place` when it is out of place. Otherwise 200 when the database and the storage answer
/// and the journal writer runs, else 503. Why is
/// logged, not told: when the server stops being ready, then at most every
/// [`READY_WARN_EVERY`] while it stays so. An answer is given again for
/// [`AppState::ready_cache`] ([`READY_CACHE`]), and one check runs at a time.
///
/// A split server also says whether the directory answers (`"directory"`), and is ready without
/// it: its open documents go on, and a balancer that took every node out would close them.
async fn ready(
    State(state): State<AppState>,
    Extension(readiness): Extension<Arc<tokio::sync::Mutex<Readiness>>>,
) -> (StatusCode, Json<Value>) {
    // (Neither is cached or logged: they are the server's own state, and a balancer taking the
    // node out of rotation must see them at once.)
    for (is, why) in [
        (state.hub.is_draining(), "this server is stopping"),
        (state.hub.is_out_of_place(), "this server lost its place"),
    ] {
        if is {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"ok": false, "reason": why})),
            );
        }
    }
    let mut readiness = readiness.lock().await;
    let (ok, directory) = match readiness.last {
        Some((at, ok, directory)) if at.elapsed() < state.ready_cache => (ok, directory),
        last => {
            let (ok, directory, problems) = check_ready(&state).await;
            let now = Instant::now();
            let was = last.map(|(_, ok, directory)| (ok, directory != Some(false)));
            let quiet = readiness
                .warned_at
                .is_some_and(|at| now.duration_since(at) < READY_WARN_EVERY);
            let well = (ok, directory != Some(false));
            if well != (true, true) && (was != Some(well) || !quiet) {
                let what = if ok { "ready" } else { "not ready" };
                for problem in &problems {
                    tracing::warn!("{what}: {problem}");
                }
                readiness.warned_at = Some(now);
            }
            if well == (true, true) && was.is_some_and(|was| was != well) {
                tracing::info!("ready again");
                readiness.warned_at = None;
            }
            readiness.last = Some((now, ok, directory));
            (ok, directory)
        }
    };
    let status = if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let mut answer = json!({"ok": ok});
    if let Some(directory) = directory {
        answer["directory"] = json!(directory);
    }
    (status, Json(answer))
}

/// Asks the database, the storage, the journal writer and, on a split server, the directory:
/// whether this server is ready, whether the directory answers, and what is not well.
async fn check_ready(state: &AppState) -> (bool, Option<bool>, Vec<String>) {
    let store = tokio::time::timeout(READY_TIMEOUT, state.store.health());
    let blobs = tokio::time::timeout(READY_TIMEOUT, state.blobs.health());
    let directory = async {
        match &state.directory {
            Some(directory) => {
                Some(tokio::time::timeout(DIRECTORY_TIMEOUT, Store::health(directory.db())).await)
            }
            None => None,
        }
    };
    let (store, blobs, directory) = tokio::join!(store, blobs, directory);
    let mut problems = Vec::new();
    if !state.journal.healthy() {
        problems.push("the journal writer is not running".to_owned());
    }
    for (what, outcome) in [("database", store), ("storage", blobs)] {
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(err)) => problems.push(format!("the {what} failed: {err:#}")),
            Err(_) => problems.push(format!("the {what} did not answer in {READY_TIMEOUT:?}")),
        }
    }
    let ready = problems.is_empty();
    let directory = directory.map(|outcome| match outcome {
        Ok(Ok(())) => true,
        Ok(Err(err)) => {
            // (Down: what the database said of the connection may name the user.)
            problems.push(if err.is::<DirectoryDown>() {
                "the directory cannot be reached".to_owned()
            } else {
                format!("the directory failed: {err:#}")
            });
            false
        }
        Err(_) => {
            problems.push(format!(
                "the directory did not answer in {DIRECTORY_TIMEOUT:?}"
            ));
            false
        }
    });
    (ready, directory, problems)
}

async fn server(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let registration = registration_mode(state.accounts.as_ref(), &state.settings).await?;
    // (None with one database.)
    let regions: Vec<Value> = state
        .regions()
        .await?
        .into_iter()
        .map(|r| {
            json!({"id": r.id, "name": r.name, "api_base": r.api_base,
                   "accepting": r.accepting})
        })
        .collect();
    let mut info = json!({
        "name": "openswx-collab",
        "version": crate::VERSION,
        "protocol": PROTOCOL,
        "registration": registration,
        "oauth": state.settings.oauth_providers(),
        "email": state.mailer.configured(),
        "edition": "core",
        "regions": regions,
    });
    if let (Some(info), Value::Object(extra)) =
        (info.as_object_mut(), crate::ext::server_info(&state.ext))
    {
        info.extend(extra);
    }
    Ok(Json(info))
}
