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
    /// 421 `wrong_region`: what was asked for is another region's, whose servers are at
    /// `api_base`. Only for what the caller may know of. `message` is [`WRONG_REGION`] or
    /// [`CREATED_THERE`].
    WrongRegion {
        api_base: String,
        message: &'static str,
    },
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
            Self::WrongRegion { .. } => StatusCode::MISDIRECTED_REQUEST,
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
            Self::WrongRegion { .. } => "wrong_region",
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
            Self::WrongRegion { message, .. } => message,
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

/// The message of 421 `wrong_region` about an organisation there is.
pub const WRONG_REGION: &str = "this organisation is in another region";

/// The message of 421 `wrong_region` for making an organisation in another region.
pub const CREATED_THERE: &str = "organisations of that region are created there";

/// What a request is told when the database ended its transaction in favour of another one.
pub const TRY_AGAIN: &str = "another request changed the same thing at the same moment; try again";

/// The message of 504 `outcome_unknown`.
pub const OUTCOME_UNKNOWN: &str = "the restore may have been done; reload the document";

/// What a request is told when the database could not get to it in time.
pub const BUSY: &str = "the server is busy; try again";

impl<E: Into<anyhow::Error>> From<E> for ApiError {
    /// 500, except for what the database says about itself rather than about a fault:
    ///
    /// - the directory's events stayed locked: 503 [`BUSY`];
    /// - two transactions got in each other's way, or one waited too long for the other's lock
    ///   ([`crate::store::is_conflict`]): nothing was written and the request can be sent again,
    ///   409 [`TRY_AGAIN`];
    /// - no connection came free in time, or a statement ran out of time
    ///   ([`crate::store::is_busy`]): 503 [`BUSY`];
    /// - PostgreSQL refused the zero character in a value no route checked for it (an id in a
    ///   path, say), which is the request's fault: 422 [`ZERO_CHARACTER`].
    fn from(err: E) -> Self {
        let err = err.into();
        // (Not logged here: the sessions say it, once in a while rather than per request.)
        if err.is::<crate::sessions::DirectoryDown>() {
            return Self::Unavailable(BUSY);
        }
        // (Every change to an account takes this lock: waiting for it is the server being busy,
        // not two requests changing one thing.)
        if err.is::<crate::directory::events::EventsLocked>() {
            tracing::warn!("a request waited too long: {err:#}");
            return Self::Unavailable(BUSY);
        }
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
            Self::WrongRegion { api_base, message } => {
                return (
                    self.status(),
                    Json(serde_json::json!({
                        "detail": {"code": "wrong_region", "message": message,
                                   "api_base": api_base}
                    })),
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

/// What a form that does not parse, or lacks a field, is told. Fixed: a decode error can quote the
/// input, and a form can carry a password.
pub const BAD_FORM: &str = "the form could not be read";

/// What a request whose body is not a form is told.
pub const NOT_A_FORM: &str = "send the body as application/x-www-form-urlencoded";

/// A form body (`application/x-www-form-urlencoded`). Use this rather than `axum::Form`: another
/// content type is 415, a body that does not parse, lacks a field, or is not UTF-8 once decoded is
/// 422 [`BAD_FORM`] (a body that cannot be read at all is 400 [`BAD_FORM`]), a decoded
/// value holding the zero character is 422 [`ZERO_CHARACTER`], and a body over the route's limit is
/// 413, each with a `{"detail": "..."}` body. The refusals are fixed texts: neither a value nor the
/// body is ever put in an answer or a log (a form can carry a password).
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiForm<T>(pub T);

impl<T, S> FromRequest<S> for ApiForm<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let is_form = req
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|essence| {
                essence
                    .trim()
                    .eq_ignore_ascii_case("application/x-www-form-urlencoded")
            });
        if !is_form {
            return Err(detail_response(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                NOT_A_FORM,
            ));
        }
        let bytes = match axum::body::Bytes::from_request(req, state).await {
            Ok(bytes) => bytes,
            Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
                return Err(ApiError::TooLarge.into_response());
            }
            Err(_) => return Err(detail_response(StatusCode::BAD_REQUEST, BAD_FORM)),
        };
        let bad = || detail_response(StatusCode::UNPROCESSABLE_ENTITY, BAD_FORM);
        // The decoder passes a bad escape (`%ZZ`) through as text; a form with one is refused.
        let escapes_ok = bytes.iter().enumerate().all(|(i, b)| {
            *b != b'%'
                || bytes
                    .get(i + 1..i + 3)
                    .is_some_and(|h| h.iter().all(u8::is_ascii_hexdigit))
        });
        if !escapes_ok || !decodes_to_utf8(&bytes) {
            return Err(bad());
        }
        let pairs: Vec<(String, String)> =
            serde_urlencoded::from_bytes(&bytes).map_err(|_| bad())?;
        if pairs
            .iter()
            .any(|(k, v)| k.contains('\0') || v.contains('\0'))
        {
            return Err(ApiError::Unprocessable(ZERO_CHARACTER.into()).into_response());
        }
        serde_urlencoded::from_bytes(&bytes)
            .map(Self)
            .map_err(|_| bad())
    }
}

/// Whether a form body, percent-decoded (`+` is a space), is valid UTF-8: the decoder would
/// otherwise replace what is not with U+FFFD, and binary data is refused (rule 4). Assumes the
/// escapes are well formed. `&` and `=` are ASCII, so checking the body whole checks every key and
/// value.
fn decodes_to_utf8(body: &[u8]) -> bool {
    let hex = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    let mut decoded = Vec::with_capacity(body.len());
    let mut i = 0;
    while i < body.len() {
        match body[i] {
            b'%' => {
                let value = body
                    .get(i + 1..i + 3)
                    .and_then(|h| Some(hex(h[0])? << 4 | hex(h[1])?));
                let Some(value) = value else { return false };
                decoded.push(value);
                i += 3;
            }
            b'+' => {
                decoded.push(b' ');
                i += 1;
            }
            b => {
                decoded.push(b);
                i += 1;
            }
        }
    }
    std::str::from_utf8(&decoded).is_ok()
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

    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct Login {
        email: String,
        password: String,
    }

    fn form_request(content_type: Option<&str>, body: &str) -> Request {
        let mut r = Request::builder().method("POST").uri("/");
        if let Some(c) = content_type {
            r = r.header("content-type", c);
        }
        r.body(axum::body::Body::from(body.to_owned())).unwrap()
    }

    const FORM: &str = "application/x-www-form-urlencoded";

    async fn read(content_type: Option<&str>, body: &str) -> Result<ApiForm<Login>, Box<Response>> {
        ApiForm::<Login>::from_request(form_request(content_type, body), &())
            .await
            .map_err(Box::new)
    }

    #[tokio::test]
    async fn a_form_body_is_read() {
        let ApiForm(login) = read(Some(FORM), "email=a%40b.c&password=p+w%26x")
            .await
            .unwrap();
        assert_eq!(
            login,
            Login {
                email: "a@b.c".into(),
                password: "p w&x".into()
            }
        );
        // A charset parameter and another spelling of the type are the same type.
        let ok = read(
            Some("Application/X-WWW-Form-Urlencoded; charset=UTF-8"),
            "email=a&password=b",
        )
        .await;
        assert!(ok.is_ok());
    }

    #[tokio::test]
    async fn a_form_of_another_type_is_415() {
        for ct in [Some("application/json"), Some("text/plain"), None] {
            let response = read(ct, "email=a&password=b").await.unwrap_err();
            assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
            assert_eq!(
                body(*response).await,
                serde_json::json!({"detail": NOT_A_FORM})
            );
        }
    }

    #[tokio::test]
    async fn a_malformed_form_is_422() {
        // A bad escape, and a missing field: the answer is fixed text; no value is in it (the
        // password here must never come back, whatever the decoder says).
        for text in [
            "email=a&password=hunter2-%ZZ",
            "email=a&password=%ZZ",
            "email=ada%40example.com",
            "password=hunter2-secret",
            "email=a&email=b&password=hunter2-secret",
            // Not UTF-8: from a bad escape, in a key, and as raw bytes (below).
            "email=a&password=hunter2-%FF",
            "email=a&password=hunter2-%C3%28",
            "em%FFail=a&password=hunter2",
        ] {
            let response = read(Some(FORM), text).await.unwrap_err();
            assert_eq!(
                response.status(),
                StatusCode::UNPROCESSABLE_ENTITY,
                "{text}"
            );
            let answer = body(*response).await;
            assert_eq!(answer, serde_json::json!({"detail": BAD_FORM}), "{text}");
            assert!(!answer.to_string().contains("hunter2"));
        }
    }

    #[tokio::test]
    async fn a_form_of_raw_bytes_that_are_not_utf8_is_422() {
        let mut raw = b"email=a&password=hunter2-".to_vec();
        raw.push(0xFF);
        let request = Request::builder()
            .method("POST")
            .uri("/")
            .header("content-type", FORM)
            .body(axum::body::Body::from(raw))
            .unwrap();
        let response = ApiForm::<Login>::from_request(request, &())
            .await
            .unwrap_err();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let answer = body(response).await;
        assert_eq!(answer, serde_json::json!({"detail": BAD_FORM}));
    }

    #[tokio::test]
    async fn a_form_with_the_zero_character_is_422() {
        for text in [
            "email=a%00b&password=x",
            "email=a&password=%00",
            "em%00ail=a&password=x",
        ] {
            let response = read(Some(FORM), text).await.unwrap_err();
            assert_eq!(
                response.status(),
                StatusCode::UNPROCESSABLE_ENTITY,
                "{text}"
            );
            assert_eq!(
                body(*response).await,
                serde_json::json!({"detail": ZERO_CHARACTER})
            );
        }
    }

    #[tokio::test]
    async fn a_form_over_the_limit_is_413() {
        use tower_service::Service;
        async fn handler(ApiForm(login): ApiForm<Login>) -> String {
            login.email
        }
        let mut app = axum::Router::new()
            .route("/", axum::routing::post(handler))
            .layer(axum::extract::DefaultBodyLimit::max(32));
        let small = app
            .call(form_request(Some(FORM), "email=a&password=b"))
            .await
            .unwrap();
        assert_eq!(small.status(), StatusCode::OK);
        let big = format!("email=a&password={}", "x".repeat(64));
        let response = app.call(form_request(Some(FORM), &big)).await.unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            body(response).await,
            serde_json::json!({"detail": "too large"})
        );
    }
}
