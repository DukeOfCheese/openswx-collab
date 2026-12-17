//! A request for a document held by another node, forwarded to it over REST: the client's
//! `Authorization`, the cluster secret and the client's address go out; the holder's answer comes
//! back unchanged.
//!
//! A forward that fails before anything reached the holder is 503 `busy` (nothing was done); one
//! that fails after the request was sent (a time limit, a reset, an answer that is not one) is 504
//! `outcome_unknown`: the holder may have done it.
//!
//! [`holder_url`] builds the address of the holder for both the relay and the forwarded REST calls;
//! [`forward_json`] sends one JSON request and passes the answer back.

use std::sync::OnceLock;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use serde::Serialize;
use tracing::warn;

use crate::client_addr::{CLIENT_ADDRESS_HEADER, CLUSTER_HEADER};
use crate::error::{ApiError, BUSY};
use crate::state::AppState;

/// The most of the holder's answer that is read; more is 504 `outcome_unknown`.
pub(crate) const FORWARD_BODY_MAX: usize = 1_048_576;

/// The share of `request_timeout` the forward may take, so that it gives up (504 `outcome_unknown`)
/// before the route's own limit does (503 `request_timeout`).
pub(crate) const FORWARD_SHARE: f64 = 0.8;

/// How long a forward may take to connect to the holder.
const CONNECT_WAIT: Duration = Duration::from_secs(5);

/// The one client for forwarded requests: no redirects, no proxy from the environment, and the
/// roots of [`crate::tls`] (Mozilla's, which reqwest brings, and the machine's).
fn http_client() -> Option<&'static reqwest::Client> {
    static CLIENT: OnceLock<Option<reqwest::Client>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            let mut client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                // (A connect that hangs is a connect error: 503, nothing reached the holder.)
                .connect_timeout(CONNECT_WAIT);
            for root in crate::tls::machine_roots()
                .into_iter()
                .chain(crate::tls::extra_roots())
            {
                // (A root that does not parse is left out.)
                if let Ok(root) = reqwest::Certificate::from_der(&root) {
                    client = client.add_root_certificate(root);
                }
            }
            client.build().ok()
        })
        .as_ref()
}

/// The time a forward may take: [`FORWARD_SHARE`] of `request_timeout`, at least a second.
fn forward_limit(request_timeout: f64) -> Duration {
    Duration::from_secs_f64((request_timeout * FORWARD_SHARE).max(1.0))
}

/// Sends `body` as JSON in a `POST` to `url` on the holder `node_id`, with the client's
/// `Authorization` (and nothing else of its headers), the cluster secret and `client`'s address, and
/// answers what the holder answered: its status, `content-type`, `retry-after` and body. An
/// address that is no address, a client that cannot be built and a connection that cannot be made
/// are 503 `busy` (nothing reached the holder); a time limit, a connection that fails after the
/// request went out, an answer that is not an HTTP response, a redirect or an answer over
/// [`FORWARD_BODY_MAX`] is 504 `outcome_unknown` (the holder may have done it). Each is logged at
/// warn with the holder's id (never a header or the error text).
pub(crate) async fn forward_json(
    state: &AppState,
    node_id: &str,
    url: Option<url::Url>,
    headers: &HeaderMap,
    client: &str,
    body: &impl Serialize,
) -> Result<Response, ApiError> {
    // Nothing reached the holder.
    let busy = |kind: &str| {
        warn!(node = node_id, "a forwarded request failed: {kind}");
        ApiError::Unavailable(BUSY)
    };
    // The request may have reached it.
    let failed = |kind: &str| {
        warn!(node = node_id, "a forwarded request failed: {kind}");
        ApiError::OutcomeUnknown
    };
    let Some(url) = url else {
        return Err(busy("bad_address"));
    };
    let Some(http) = http_client() else {
        return Err(busy("client_build"));
    };
    let (Ok(mut secret), Ok(address)) = (
        HeaderValue::from_str(&state.settings.cluster_secret),
        HeaderValue::from_str(client),
    ) else {
        return Err(busy("bad_header"));
    };
    secret.set_sensitive(true);
    let mut request = http
        .post(url)
        .timeout(forward_limit(state.settings.request_timeout))
        .header(HeaderName::from_static(CLUSTER_HEADER), secret)
        .header(HeaderName::from_static(CLIENT_ADDRESS_HEADER), address)
        .json(body);
    // (Only this of the client's headers: the body is encoded here, so its type is ours.)
    if let Some(value) = headers.get(header::AUTHORIZATION) {
        let mut value = value.clone();
        value.set_sensitive(true);
        request = request.header(header::AUTHORIZATION, value);
    }
    let mut response = match request.send().await {
        Ok(response) => response,
        Err(e) if e.is_connect() || e.is_builder() => return Err(busy("connect")),
        Err(e) if e.is_timeout() => return Err(failed("timeout")),
        Err(_) => return Err(failed("request")),
    };
    let status = response.status();
    // (The holder's API never redirects: a redirect is never followed or passed on.)
    if status.is_redirection() {
        return Err(failed("redirect"));
    }
    let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
    let retry_after = response.headers().get(header::RETRY_AFTER).cloned();
    if response
        .content_length()
        .is_some_and(|n| n > FORWARD_BODY_MAX as u64)
    {
        return Err(failed("too_large"));
    }
    let mut bytes = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if bytes.len() + chunk.len() > FORWARD_BODY_MAX {
                    return Err(failed("too_large"));
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(e) if e.is_timeout() => return Err(failed("timeout")),
            Err(_) => return Err(failed("body")),
        }
    }
    let mut answer = Response::new(Body::from(bytes));
    *answer.status_mut() = StatusCode::from_u16(status.as_u16()).map_err(|_| failed("status"))?;
    if let Some(v) = content_type {
        answer.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    if let Some(v) = retry_after {
        answer.headers_mut().insert(header::RETRY_AFTER, v);
    }
    Ok(answer)
}

/// The URL of `segments` on the node whose row says `address`, or `None` when the address is empty,
/// is not `http://` or `https://`, has an empty authority (`http:///x`) or userinfo, or does not
/// parse; and for a segment that is `.` or `..`. Every segment is percent-encoded as one path
/// segment. With `websocket` the scheme becomes `ws` (for `http`) or `wss` (for `https`).
pub(crate) fn holder_url(address: &str, segments: &[&str], websocket: bool) -> Option<url::Url> {
    if !(address.starts_with("http://") || address.starts_with("https://")) {
        return None;
    }
    let rest = address.split_once("://")?.1;
    if rest.is_empty() || rest.starts_with('/') {
        return None;
    }
    if segments.iter().any(|s| *s == "." || *s == "..") {
        return None;
    }
    let mut url = url::Url::parse(address).ok()?;
    url.host()?;
    if !url.username().is_empty() || url.password().is_some() {
        return None;
    }
    {
        let mut path = url.path_segments_mut().ok()?;
        path.clear();
        path.extend(segments);
    }
    url.set_query(None);
    url.set_fragment(None);
    if websocket {
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme).ok()?;
    }
    Some(url)
}

#[cfg(test)]
mod tests {
    use super::{FORWARD_SHARE, forward_limit, holder_url};

    #[test]
    fn the_forward_ends_before_the_request_does() {
        assert!(forward_limit(60.0).as_secs_f64() < 60.0);
        assert!((forward_limit(10.0).as_secs_f64() - 10.0 * FORWARD_SHARE).abs() < 1e-9);
        assert_eq!(forward_limit(0.5).as_secs(), 1);
    }

    #[test]
    fn an_address_that_is_not_http_gives_nothing() {
        for bad in [
            "",
            "ftp://a.example",
            "a.example:8787",
            "http://",
            "http:///x",
        ] {
            assert!(holder_url(bad, &["api"], false).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn segments_are_encoded_one_by_one() {
        let url = holder_url(
            "http://10.0.0.2:8787",
            &["api", "documents", "a/b%c", "ws"],
            false,
        )
        .unwrap();
        assert_eq!(
            url.as_str(),
            "http://10.0.0.2:8787/api/documents/a%2Fb%25c/ws"
        );
    }

    #[test]
    fn a_dot_segment_gives_nothing() {
        for id in [".", ".."] {
            let segments = ["api", "documents", id, "ws"];
            assert!(holder_url("http://h.example", &segments, false).is_none());
        }
    }

    #[test]
    fn an_address_with_userinfo_gives_nothing() {
        for bad in [
            "http://user@h.example",
            "http://user:pw@h.example:8787",
            "http://:pw@h.example",
        ] {
            assert!(holder_url(bad, &["api"], false).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn a_websocket_url_swaps_the_scheme() {
        let plain = holder_url("http://h.example:1", &["api"], true).unwrap();
        assert_eq!(plain.scheme(), "ws");
        let tls = holder_url("https://h.example", &["api"], true).unwrap();
        assert_eq!(tls.as_str(), "wss://h.example/api");
    }

    #[test]
    fn a_path_query_or_fragment_in_the_address_is_dropped() {
        let url = holder_url("http://h.example/base?x=1#f", &["api"], false).unwrap();
        assert_eq!(url.as_str(), "http://h.example/api");
    }
}
