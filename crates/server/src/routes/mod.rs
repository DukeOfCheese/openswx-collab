//! The routes, and how they are put together into the app.
//!
//! **Extractors.** Handlers must take their input through [`ApiJson`](crate::ApiJson),
//! [`ApiPath`](crate::ApiPath) and [`ApiQuery`](crate::ApiQuery), never axum's own `Json`, `Path` or
//! `Query`: those answer a bad request in plain text. As a backstop the app rewrites a 4xx or 5xx
//! response with no body or a `text/plain` one into `{"detail": "<status reason>"}`, keeping its other
//! headers (see `json_errors`); a response of any other content type, such as an HTML page, passes
//! through untouched. A handler that panics answers 500 `{"detail": "server error"}` with the panic
//! logged; neither is a reason to rely on the backstops.
//!
//! **Body limits.** Request bodies are refused with 413 over [`DEFAULT_BODY_LIMIT`]. A route that takes
//! bigger bodies goes into the `large` group in the router built by `router` and applies its own limit with
//! [`with_body_limit`]; nothing outside the `standard` group gets the default, so every router merged
//! into `large` must set one. A path may have its methods split between the groups (e.g. `GET` in
//! `standard`, `POST` in `large`). Only so many bodies over the default limit are read at once
//! (`max_large_bodies`; the blob upload has its own limits, [`crate::uploads`]).
//!
//! **Time limits.** Every route but the blob upload is answered within `request_timeout`
//! ([`crate::serve::within_time`]); extension routes too, unless their group asks for another
//! limit ([`crate::ext::ExtRoutes::timeout`]). Each group of an extension's routes has its own body
//! limit as well (those over [`DEFAULT_BODY_LIMIT`] also count as large bodies).
//!
//! **Request ids.** Every answer (but a panic's) carries `x-request-id`, 32 lower-case hex digits
//! made for the request; the request's own header of that name is ignored. A handler that tells
//! an extension who acts takes [`RequestMeta`] and makes a [`crate::ext::Context`] with it.

pub mod admin_users;
pub mod assemblies;
pub mod auth;
pub mod blobs;
pub mod documents;
pub mod folders;
pub mod history;
pub mod lifecycle;
pub mod meta;
pub mod oauth;
pub mod orgs;
pub mod project_copy;
pub mod projects;
pub mod reset_page;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use http_body_util::{BodyExt, Limited};
use tokio::sync::Semaphore;
use tower_http::catch_panic::CatchPanicLayer;

use crate::access::CurrentUser;
use crate::error::{ApiError, detail_response};
use crate::ext::{CLIENT_MAX, Context, USER_AGENT_MAX};
use crate::state::AppState;

/// The header every answer carries with the request's id.
pub const REQUEST_ID_HEADER: &str = "x-request-id";
/// The request header in which a client says which program it is (`openswx/0.9`): read into
/// [`Context::client`] when it is at most [`CLIENT_MAX`] bytes of `[A-Za-z0-9._/-]`.
pub const CLIENT_HEADER: &str = "x-oswx-client";

/// The largest request body a route takes unless it says otherwise: 1 MiB.
pub const DEFAULT_BODY_LIMIT: usize = 1 << 20;

/// A body declared over its route's limit is still read (and thrown away) up to this size, so the
/// client sees the 413; a bigger one is answered at once and the connection closed.
pub(crate) const DRAIN_AT_MOST: u64 = 32 << 20;
/// How long reading such a body may take.
pub(crate) const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// The app's routes over `state`.
pub(crate) fn router(state: AppState) -> Router {
    // Routes whose bodies are at most DEFAULT_BODY_LIMIT. Merge new routers here.
    let standard = Router::new()
        .merge(meta::router())
        .route(
            crate::metrics::PATH,
            axum::routing::get(crate::metrics::metrics),
        )
        .merge(auth::router())
        .merge(oauth::router())
        .merge(orgs::router())
        .merge(projects::router())
        .merge(project_copy::router())
        .merge(blobs::router())
        .merge(documents::router())
        .merge(folders::router())
        .merge(history::router())
        .merge(lifecycle::router())
        .merge(assemblies::router())
        .merge(admin_users::router())
        .merge(crate::ws::router());

    // Routes with their own body limit, each wrapped in `with_body_limit`: document creation
    // (merged below, beside the standard ones) and the blob upload, which alone has no time limit.
    let large: Router<AppState> =
        with_body_limit(blobs::upload_router(), state.settings.max_blob_bytes);

    // Everything but the blob upload must be answered within `request_timeout`; an upload takes
    // as long as its bytes keep coming (see `crate::serve`).
    let in_time = || middleware::from_fn_with_state(state.clone(), crate::serve::within_time);
    // Only so many large bodies are read at once (inside the size check: one refused for its
    // size takes no place).
    let large_bodies = Arc::new(Semaphore::new(state.settings.max_large_bodies.max(1)));
    let creation = documents::create_router().layer(middleware::from_fn_with_state(
        large_bodies.clone(),
        few_large_bodies,
    ));
    // Each group of an extension's routes has its own body limit and time limit.
    let mut extensions = Router::new();
    for group in state.ext.routes(state.clone()) {
        let group = group.checked();
        let mut routes = group.router;
        if group.body_limit > DEFAULT_BODY_LIMIT {
            routes = routes.layer(middleware::from_fn_with_state(
                large_bodies.clone(),
                few_large_bodies,
            ));
        }
        routes = with_body_limit(routes, group.body_limit);
        routes = match group.timeout {
            Some(limit) => routes.layer(middleware::from_fn_with_state(
                (state.clone(), limit),
                crate::serve::within_for,
            )),
            None => routes.layer(in_time()),
        };
        extensions = extensions.merge(routes);
    }
    with_body_limit(standard, DEFAULT_BODY_LIMIT)
        .merge(with_body_limit(creation, documents::MAX_DOCUMENT_BODY))
        .layer(in_time())
        .merge(large)
        .with_state(state.clone())
        .merge(extensions)
        .fallback(not_found)
        // After every merge: it applies to the routes registered so far.
        .method_not_allowed_fallback(method_not_allowed)
        // The limits above replace axum's own 2 MB default, which would cap the larger routes.
        .layer(DefaultBodyLimit::disable())
        .layer(middleware::from_fn(json_errors))
        .layer(middleware::from_fn(request_id))
        // Outermost: also catches a panic in the layers above.
        .layer(CatchPanicLayer::custom(panicked))
}

/// The id of a request, in its extensions (see [`request_id`]).
#[derive(Debug, Clone)]
struct RequestId(String);

/// A fresh request id: 32 lower-case hex digits.
fn new_request_id() -> String {
    use rand::RngExt as _;
    let mut bytes = [0u8; 16];
    rand::rng().fill(&mut bytes[..]);
    hex::encode(bytes)
}

/// Gives the request an id of its own (whatever `x-request-id` it came with) and puts it in the
/// answer's header.
async fn request_id(mut req: Request, next: Next) -> Response {
    let id = new_request_id();
    req.extensions_mut().insert(RequestId(id.clone()));
    let mut response = next.run(req).await;
    if let Ok(value) = HeaderValue::from_str(&id) {
        response.headers_mut().insert(REQUEST_ID_HEADER, value);
    }
    response
}

/// What a request says about itself, read once and bounded: for the [`Context`] of the hooks.
#[derive(Debug, Clone)]
pub struct RequestMeta {
    /// The client's address ([`crate::client_addr`]); empty without one.
    pub address: String,
    /// The `User-Agent`, at most [`USER_AGENT_MAX`] characters.
    pub user_agent: Option<String>,
    /// The [`CLIENT_HEADER`], if it is well formed.
    pub client: Option<String>,
    pub request_id: String,
}

impl RequestMeta {
    /// The context of a hook for this request, acted by `user` if the request is signed in.
    pub fn context(&self, user: Option<&CurrentUser>) -> Context {
        Context {
            actor: user.map(|u| u.id.clone()),
            session_hash: user.map(|u| u.token_hash.clone()),
            address: (!self.address.is_empty()).then(|| self.address.clone()),
            user_agent: self.user_agent.clone(),
            client: self.client.clone(),
            request_id: Some(self.request_id.clone()),
        }
    }
}

/// The `User-Agent`: its text with the control characters dropped, cut to [`USER_AGENT_MAX`].
fn bounded_user_agent(value: &[u8]) -> Option<String> {
    let text: String = String::from_utf8_lossy(value)
        .chars()
        .filter(|c| !c.is_control())
        .take(USER_AGENT_MAX)
        .collect();
    (!text.is_empty()).then_some(text)
}

/// The client header's text if it is 1 to [`CLIENT_MAX`] bytes of `[A-Za-z0-9._/-]`.
fn bounded_client(value: &[u8]) -> Option<String> {
    let ok = !value.is_empty()
        && value.len() <= CLIENT_MAX
        && value
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'));
    ok.then(|| String::from_utf8_lossy(value).into_owned())
}

impl FromRequestParts<AppState> for RequestMeta {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let request_id = parts
            .extensions
            .get::<RequestId>()
            .map_or_else(new_request_id, |id| id.0.clone());
        Ok(Self {
            address: crate::client_addr::full_address(parts, state),
            user_agent: parts
                .headers
                .get(header::USER_AGENT)
                .and_then(|v| bounded_user_agent(v.as_bytes())),
            client: parts
                .headers
                .get(CLIENT_HEADER)
                .and_then(|v| bounded_client(v.as_bytes())),
            request_id,
        })
    }
}

/// The backstop for [`ApiError`]'s promise that every error is `{"detail": "..."}`: a 4xx or 5xx
/// response with no body or a `text/plain` body (what axum's own rejections and framework errors
/// produce) becomes `{"detail": "<the status's reason>"}`, keeping its other headers (`Allow`,
/// `Retry-After`, `WWW-Authenticate`, ...). A response of any other content type (an HTML page, JSON,
/// a download's 416) is left alone.
async fn json_errors(req: Request, next: Next) -> Response {
    let response = next.run(req).await;
    let status = response.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return response;
    }
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_ascii_lowercase);
    if content_type
        .as_deref()
        .is_some_and(|v| !v.starts_with("text/plain"))
    {
        return response;
    }
    let (parts, _) = response.into_parts();
    let mut rewritten = detail_response(status, status.canonical_reason().unwrap_or("error"));
    for (name, value) in &parts.headers {
        if name != header::CONTENT_TYPE && name != header::CONTENT_LENGTH {
            rewritten.headers_mut().append(name.clone(), value.clone());
        }
    }
    rewritten
}

/// What a handler that panicked answers: 500 `server error`. The log gets only the kind of payload:
/// a panic message can embed request or document content. (Where the panic was is logged by the
/// program's panic hook, which withholds the message too; Rust's own hook, in a process that has
/// not replaced it, prints both to stderr.)
fn panicked(panic: Box<dyn std::any::Any + Send + 'static>) -> Response {
    let kind = if panic.is::<&str>() || panic.is::<String>() {
        "message"
    } else {
        "non-string payload"
    };
    tracing::error!("a handler panicked ({kind}; see the panic hook's output for where)");
    detail_response(StatusCode::INTERNAL_SERVER_ERROR, "server error")
}

/// Refuses request bodies over `max` bytes on every route of `router` with 413 `{"detail": "too
/// large"}`: before the handler runs when the declared `Content-Length` is over, and while reading a
/// body sent without one. A handler that reads the body as a stream sees an error once `max` bytes
/// have passed, and should answer `ApiError::TooLarge`.
pub fn with_body_limit<S>(router: Router<S>, max: usize) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(middleware::from_fn_with_state(max, enforce_body_limit))
}

async fn enforce_body_limit(State(max): State<usize>, req: Request, next: Next) -> Response {
    if declared_length(&req).is_some_and(|n| n > max as u64) {
        return too_large(req).await;
    }
    next.run(req.map(|body| Body::new(Limited::new(body, max))))
        .await
}

/// What a request whose body may be larger than [`DEFAULT_BODY_LIMIT`] is answered (503) while
/// as many such bodies are being read as the server reads at once.
pub const LARGE_BODIES_BUSY: &str =
    "the server is receiving as many large requests as it takes at once; try again in a moment";

/// Only so many requests whose bodies may be larger than [`DEFAULT_BODY_LIMIT`] (declared so, or
/// sent without a length) are read at once (`max_large_bodies`), each holding its place until it
/// is answered; one more is answered 503 [`LARGE_BODIES_BUSY`] at once. (A large body is held in
/// memory whole, and on a slow uplink for a long time.) Smaller ones are not counted.
async fn few_large_bodies(
    State(places): State<Arc<Semaphore>>,
    req: Request,
    next: Next,
) -> Response {
    // (From the headers: the body itself has been wrapped by now, and its size hint lost.) With
    // neither header there is no body.
    let large = match declared_length(&req) {
        Some(n) => n > DEFAULT_BODY_LIMIT as u64,
        None => req.headers().contains_key(header::TRANSFER_ENCODING),
    };
    if !large {
        return next.run(req).await;
    }
    let Ok(_place) = places.try_acquire_owned() else {
        crate::metrics::large_body_refused();
        // The client is still sending: read the body and throw it away (holding none of it), so
        // that it reads the answer rather than a connection reset.
        if declared_length(&req).is_some_and(|n| n <= DRAIN_AT_MOST) {
            let mut body = req.into_body();
            let drain = async { while let Some(Ok(_)) = body.frame().await {} };
            let _ = tokio::time::timeout(DRAIN_TIMEOUT, drain).await;
        }
        return ApiError::Unavailable(LARGE_BODIES_BUSY).into_response();
    };
    next.run(req).await
}

/// The request's `Content-Length`, if it has one.
fn declared_length(req: &Request) -> Option<u64> {
    req.headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
}

/// 413 for a request whose declared body is over its route's limit.
async fn too_large(req: Request) -> Response {
    if declared_length(&req).is_some_and(|n| n <= DRAIN_AT_MOST) {
        // The client is still sending: read the body and throw it away, so that it reads the 413
        // rather than a connection reset when we close with its data unread.
        let mut body = req.into_body();
        let drain = async { while let Some(Ok(_)) = body.frame().await {} };
        let _ = tokio::time::timeout(DRAIN_TIMEOUT, drain).await;
    }
    ApiError::TooLarge.into_response()
}

async fn not_found() -> ApiError {
    ApiError::NotFound("Not Found")
}

/// 405, or 413 for a body over the default limit (this runs outside the routes' own limits).
async fn method_not_allowed(req: Request) -> Response {
    if declared_length(&req).is_some_and(|n| n > DEFAULT_BODY_LIMIT as u64) {
        return too_large(req).await;
    }
    detail_response(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::{get, post};

    #[test]
    fn the_client_and_user_agent_headers_are_bounded() {
        assert_eq!(
            bounded_client(b"openswx/0.9").as_deref(),
            Some("openswx/0.9")
        );
        for bad in [&b""[..], b"a b", b"a\x7f", b"caf\xe9", &[b'a'; 65]] {
            assert_eq!(bounded_client(bad), None, "{bad:?}");
        }
        assert_eq!(
            bounded_user_agent(&[b'u'; 10_000]).unwrap().len(),
            USER_AGENT_MAX
        );
        assert_eq!(bounded_user_agent(b"a\x07b\x7fc").as_deref(), Some("abc"));
        assert_eq!(bounded_user_agent(b""), None);
    }

    async fn serve(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        base
    }

    async fn length(body: axum::body::Bytes) -> String {
        body.len().to_string()
    }

    /// The way Tasks 6 and 7 raise the limit: a route in its own router with its own limit, merged
    /// beside default-limited routes on the same path.
    #[tokio::test]
    async fn a_route_can_take_more_than_the_default_on_a_path_shared_with_the_default() {
        let standard = with_body_limit(
            Router::new()
                .route("/x", get(length))
                .route("/y", post(length)),
            DEFAULT_BODY_LIMIT,
        );
        let large = with_body_limit(Router::new().route("/x", post(length)), 4 << 20);
        let app = standard.merge(large).layer(DefaultBodyLimit::disable());
        let base = serve(app).await;
        let http = reqwest::Client::new();
        let two_mib = vec![b'a'; 2 << 20];

        let r = http
            .post(format!("{base}/x"))
            .body(two_mib.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        assert_eq!(r.text().await.unwrap(), (2 << 20).to_string());

        let r = http
            .get(format!("{base}/x"))
            .body(two_mib.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 413);
        let r = http
            .post(format!("{base}/y"))
            .body(two_mib)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 413);

        let five_mib = vec![b'a'; 5 << 20];
        let r = http
            .post(format!("{base}/x"))
            .body(five_mib)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 413);
        let body: serde_json::Value = r.json().await.unwrap();
        assert_eq!(body, serde_json::json!({"detail": "too large"}));
    }
}
