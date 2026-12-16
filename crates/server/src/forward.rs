//! A request for a document held by another node, forwarded to it over REST: the client's
//! `Authorization`, the cluster secret and the client's address go out; the holder's answer comes
//! back unchanged.
//!
//! This file holds [`holder_url`], which builds the address of the holder for both the relay and
//! the forwarded REST calls; the forwarding itself comes in a later task of the plan.

/// The URL of `segments` on the node whose row says `address`, or `None` when the address is empty,
/// is not `http://` or `https://`, has an empty authority (`http:///x`) or userinfo, or does not parse; and for a segment
/// that is `.` or `..`. Every segment is percent-encoded as one path
/// segment. With `websocket` the scheme becomes `ws` (for `http`) or `wss` (for `https`).
#[allow(dead_code)] // the forwarding and the relay (later tasks of the plan) call it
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
    use super::holder_url;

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
