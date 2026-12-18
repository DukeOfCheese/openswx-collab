//! Errors as clients see them: a status code and FastAPI's body shape, `{"detail": "<message>"}`,
//! which the openswx client already parses.

use axum::Json;
use axum::extract::{FromRequest, FromRequestParts, Path, Query, Request};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// What a handler answers when it cannot do what was asked. Every handler returns
/// `Result<_, ApiError>`.
///
/// Any error that converts into `anyhow::Error` converts into `ApiError::Internal` with `?`: the
/// client is told only "server error", and the error is logged.
#[derive(Debug)]
pub enum ApiError {
    /// 404 with the message (e.g. `no such project`; `Not Found` for an unknown route).
    NotFound(&'static str),
    /// 404 with a message made for the request (e.g. `the document has no state 9`).
    NotFoundDetail(String),
    /// 401 `sign in first`.
    Unauthorized,
    /// 401 `wrong email address or password` (a refused sign-in).
    WrongCredentials,
    /// 403 with the message.
    Forbidden(&'static str),
    /// 409 with the message.
    Conflict(String),
    /// 409 whose `detail` is this JSON object rather than a string (as some Python 409s are, e.g.
    /// `{"message": "upload these blobs first", "blobs": [...]}`). Its [`ApiError::detail`] is the
    /// object's `message`.
    ConflictWith(serde_json::Value),
    /// 400 with the message.
    BadRequest(String),
    /// 422 with the message: well-formed input that fails validation (as FastAPI answers).
    Unprocessable(String),
    /// 402 with the message (an extension refused, e.g. a seat limit).
    PaymentRequired(String),
    /// An extension refused ([`crate::ext::Refusal`]): its status (400 to 499, else 402); the
    /// `detail` is its message, or `{"code", "message", "url"?}` unless it was made from a plain
    /// string.
    Refused(crate::ext::Refusal),
    /// 413 `too large`.
    TooLarge,
    /// 429 `too many attempts; try again in a few minutes`.
    RateLimited,
    /// 429 as [`ApiError::RateLimited`], with `Retry-After: <seconds>`.
    LimitedFor(u64),
    /// 429 `too many failed sign-ins: ...`, without `Retry-After` (waiting will not help).
    TooManyFailedSignIns,
    /// 429 with the message: the server is doing as much of this as it does at once.
    Busy(&'static str),
    /// 501 with the message.
    NotImplemented(String),
    /// 503 with the message: the server could not get to the request in time; nothing was done.
    Unavailable(&'static str),
    /// 504 `outcome_unknown` ([`OUTCOME_UNKNOWN`]): the request reached another server that may
    /// have done it, and its answer did not come back (a forwarded restore that timed out).
    OutcomeUnknown,
    /// 500 `server error`; the error itself goes to the log only.
    Internal(anyhow::Error),
}

impl ApiError {
    /// The status code this error answers with.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::NotFound(_) | Self::NotFoundDetail(_) => StatusCode::NOT_FOUND,
            Self::Unauthorized | Self::WrongCredentials => StatusCode::UNAUTHORIZED,
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::Conflict(_) | Self::ConflictWith(_) => StatusCode::CONFLICT,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Unprocessable(_) => StatusCode::UNPROCESSABLE_ENTITY,
            Self::PaymentRequired(_) => StatusCode::PAYMENT_REQUIRED,
            Self::Refused(r) => r.clone().clamped().status,
            Self::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::RateLimited
            | Self::LimitedFor(_)
            | Self::TooManyFailedSignIns
            | Self::Busy(_) => StatusCode::TOO_MANY_REQUESTS,
            Self::NotImplemented(_) => StatusCode::NOT_IMPLEMENTED,
            Self::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::OutcomeUnknown => StatusCode::GATEWAY_TIMEOUT,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// What kind of error this is, as a fixed word (for logs that must not carry a message, which
    /// can hold text from an extension or a request).
    pub fn kind(&self) -> &'static str {
        match self {
            Self::NotFound(_) | Self::NotFoundDetail(_) => "not_found",
            Self::Unauthorized => "unauthorized",
            Self::WrongCredentials => "wrong_credentials",
            Self::Forbidden(_) => "forbidden",
            Self::Conflict(_) | Self::ConflictWith(_) => "conflict",
            Self::BadRequest(_) => "bad_request",
            Self::Unprocessable(_) => "unprocessable",
            Self::PaymentRequired(_) | Self::Refused(_) => "refused_by_extension",
            Self::TooLarge => "too_large",
            Self::RateLimited | Self::LimitedFor(_) | Self::TooManyFailedSignIns => "rate_limited",
            Self::Busy(_) => "busy",
            Self::NotImplemented(_) => "not_implemented",
            Self::Unavailable(_) => "unavailable",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Internal(_) => "internal",
        }
    }

    /// The `detail` the client sees.
    pub fn detail(&self) -> &str {
        match self {
            Self::Unauthorized => "sign in first",
            Self::WrongCredentials => "wrong email address or password",
            Self::NotFound(m) | Self::Forbidden(m) | Self::Busy(m) | Self::Unavailable(m) => m,
            Self::Conflict(m)
            | Self::NotFoundDetail(m)
            | Self::BadRequest(m)
            | Self::Unprocessable(m)
            | Self::PaymentRequired(m)
            | Self::NotImplemented(m) => m,
            Self::ConflictWith(v) => v
                .get("message")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("conflict"),
            Self::Refused(r) => &r.message,
            Self::TooLarge => "too large",
            Self::RateLimited | Self::LimitedFor(_) => {
                "too many attempts; try again in a few minutes"
            }
            Self::TooManyFailedSignIns => {
                "too many failed sign-ins: reset your password, or sign in from a network you have used before"
            }
            Self::OutcomeUnknown => OUTCOME_UNKNOWN,
            Self::Internal(_) => "server error",
        }
    }
}

/// What a request is told whose text holds the zero character (U+0000), which PostgreSQL cannot
/// store: refused on both databases, so that they hold the same.
pub const ZERO_CHARACTER: &str = "text must not contain the zero character";

/// What a request is told when the database ended its transaction in favour of another one.
pub const TRY_AGAIN: &str = "another request changed the same thing at the same moment; try again";

/// The message of 504 `outcome_unknown`.
pub const OUTCOME_UNKNOWN: &str = "the restore may have been done; reload the document";

/// What a request is told when the database could not get to it in time.
pub const BUSY: &str = "the server is busy; try again";

impl<E: Into<anyhow::Error>> From<E> for ApiError {
    /// 500, except for what the database says about itself rather than about a fault:
    ///
    /// - two transactions got in each other's way, or one waited too long for the other's lock
    ///   ([`crate::store::is_conflict`]): nothing was written and the request can be sent again,
    ///   409 [`TRY_AGAIN`];
    /// - no connection came free in time, or a statement ran out of time
    ///   ([`crate::store::is_busy`]): 503 [`BUSY`];
    /// - PostgreSQL refused the zero character in a value no route checked for it (an id in a
    ///   path, say), which is the request's fault: 422 [`ZERO_CHARACTER`].
    fn from(err: E) -> Self {
        let err = err.into();
        if crate::store::is_zero_character(&err) {
            return Self::Unprocessable(ZERO_CHARACTER.into());
        }
        if crate::store::is_conflict(&err) {
            tracing::warn!("a request lost to a concurrent one: {err:#}");
            return Self::Conflict(TRY_AGAIN.into());
        }
        if crate::store::is_busy(&err) {
            tracing::warn!("the database did not get to a request in time: {err:#}");
            return Self::Unavailable(BUSY);
        }
        Self::Internal(err)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match &self {
            Self::Internal(err) => tracing::error!("request failed: {err:#}"),
            Self::OutcomeUnknown => {
                return (
                    StatusCode::GATEWAY_TIMEOUT,
                    Json(serde_json::json!({
                        "detail": {"code": "outcome_unknown", "message": OUTCOME_UNKNOWN}
                    })),
                )
                    .into_response();
            }
            Self::Refused(refusal) if !refusal.is_plain() => {
                let refusal = refusal.clone().clamped();
                let mut detail =
                    serde_json::json!({"code": refusal.code, "message": refusal.message});
                if let (Some(url), Some(map)) = (&refusal.url, detail.as_object_mut()) {
                    map.insert("url".to_owned(), url.clone().into());
                }
                return (
                    refusal.status,
                    Json(serde_json::json!({ "detail": detail })),
                )
                    .into_response();
            }
            Self::ConflictWith(detail) => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({ "detail": detail })),
                )
                    .into_response();
            }
            _ => {}
        }
        let mut response = detail_response(self.status(), self.detail());
        if let Self::LimitedFor(seconds) = &self {
            response
                .headers_mut()
                .insert(axum::http::header::RETRY_AFTER, (*seconds).max(1).into());
        }
        response
    }
}

/// A response with the given status and body `{"detail": detail}`.
pub fn detail_response(status: StatusCode, detail: &str) -> Response {
    (status, Json(serde_json::json!({ "detail": detail }))).into_response()
}

/// A JSON request body, and a JSON response. Use this rather than `axum::Json` for every body: a body
/// that is not JSON (400), is not the expected shape (422), is not declared as JSON (415) or is over
/// the route's size limit (413) is refused with a `{"detail": "..."}` body rather than plain text.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiJson<T>(pub T);

impl<T, S> FromRequest<S> for ApiJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Json::<T>::from_request(req, state).await {
            Ok(Json(value)) => Ok(Self(value)),
            Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
                Err(ApiError::TooLarge.into_response())
            }
            Err(rejection) => Err(detail_response(rejection.status(), &rejection.body_text())),
        }
    }
}

impl<T: Serialize> IntoResponse for ApiJson<T> {
    fn into_response(self) -> Response {
        Json(self.0).into_response()
    }
}

/// Path parameters. Use this rather than `axum::extract::Path`: a segment that does not parse is 400
/// with a `{"detail": "..."}` body rather than plain text.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiPath<T>(pub T);

impl<T, S> FromRequestParts<S> for ApiPath<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Response> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(Self(value)),
            // A segment that does not parse is the client's (400); a route without the parameter
            // the handler asks for is our bug (500, logged, not explained).
            Err(rejection) if rejection.status().is_server_error() => {
                Err(ApiError::Internal(anyhow::anyhow!(rejection.body_text())).into_response())
            }
            Err(rejection) => Err(detail_response(rejection.status(), &rejection.body_text())),
        }
    }
}

/// Query parameters. Use this rather than `axum::extract::Query`: a query string that does not parse
/// is 400 with a `{"detail": "..."}` body rather than plain text.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiQuery<T>(pub T);

impl<T, S> FromRequestParts<S> for ApiQuery<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, ApiError> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApiError::BadRequest(rejection.body_text())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn body(response: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn limited_answers_say_how_long_to_wait() {
        let response = ApiError::LimitedFor(620).into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "620");
        assert_eq!(
            body(response).await,
            serde_json::json!({"detail": "too many attempts; try again in a few minutes"})
        );
        assert_eq!(ApiError::LimitedFor(1).kind(), "rate_limited");

        // Never `Retry-After: 0`.
        let response = ApiError::LimitedFor(0).into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "1");

        let response = ApiError::TooManyFailedSignIns.into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(response.headers().get("retry-after").is_none());
        assert_eq!(
            body(response).await,
            serde_json::json!({"detail": "too many failed sign-ins: reset your password, or sign in from a network you have used before"})
        );
        assert_eq!(ApiError::TooManyFailedSignIns.kind(), "rate_limited");

        // The old answer stays, without a wait.
        let response = ApiError::RateLimited.into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(response.headers().get("retry-after").is_none());
    }
}
