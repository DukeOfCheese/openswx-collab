//! The client's address, and how the nodes of a cluster speak for a client.
//!
//! The address is the connection's peer, except that a peer listed in `OSWX_COLLAB_TRUSTED_PROXIES`
//! (by default `127.0.0.1`, a proxy on this machine, as uvicorn believes by default for the Python
//! server) is taken at its word in `X-Forwarded-For` ([`client_ip`]). An IPv6 client is counted by
//! its /64 (what one subscriber is usually given), as the connection limits count it
//! ([`counted_as`]).
//!
//! A node that forwards a request to another node of the cluster sends two headers:
//! [`CLUSTER_HEADER`], the cluster's secret, and [`CLIENT_ADDRESS_HEADER`], the address of the client
//! it saw. The second is believed only together with the first ([`cluster_vouched`]); anyone else's
//! copy of either header is the client's own and is ignored.

use std::net::{IpAddr, SocketAddr};

use axum::extract::{ConnectInfo, FromRequestParts};
use axum::http::HeaderMap;
use axum::http::request::Parts;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::config::IpNet;
use crate::serve::counted_as;
use crate::state::AppState;

/// Carries the cluster's secret on a request one node sends to another.
pub const CLUSTER_HEADER: &str = "x-oswx-cluster";
/// Carries the client's address on such a request; believed only with a right [`CLUSTER_HEADER`].
pub const CLIENT_ADDRESS_HEADER: &str = "x-oswx-client-address";

/// Whether the request carries the cluster's secret, exactly once. False when `secret` is empty (a
/// server without a cluster secret vouches for nobody), and when the header is missing, repeated,
/// or not visible ASCII or space. The comparison is of the two SHA-256 digests in constant time, so neither
/// the secret's length nor where a guess first differs can be learned from the time it takes.
pub(crate) fn cluster_vouched(headers: &HeaderMap, secret: &str) -> bool {
    if secret.is_empty() {
        return false;
    }
    let mut values = headers.get_all(CLUSTER_HEADER).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    let bytes = value.as_bytes();
    if !bytes.iter().all(|b| b.is_ascii_graphic() || *b == b' ') {
        return false;
    }
    let given = Sha256::digest(bytes);
    let wanted = Sha256::digest(secret.as_bytes());
    given.ct_eq(&wanted).into()
}

/// Whether the request came from a node of this cluster ([`cluster_vouched`] with this server's
/// secret). A handler that must not forward again asks this ("no second hop").
pub(crate) struct Vouched(pub(crate) bool);

impl FromRequestParts<AppState> for Vouched {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        Ok(Self(cluster_vouched(
            &parts.headers,
            &state.settings.cluster_secret,
        )))
    }
}

/// The network a client address belongs to, as text: `a.b.c.0/24` for IPv4 (also an IPv4 address
/// written as IPv6), the /64 as `xxxx:xxxx:xxxx:xxxx::/64` for IPv6. `""` for `""` or anything
/// that is not an address.
pub(crate) fn network_of(address: &str) -> String {
    let Ok(ip) = address.parse::<IpAddr>() else {
        return String::new();
    };
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            format!("{a}.{b}.{c}.0/24")
        }
        IpAddr::V6(v6) => {
            let mut octets = v6.octets();
            octets[8..].fill(0);
            format!("{}/64", std::net::Ipv6Addr::from(octets))
        }
    }
}

/// The client's address as the limits count it (see the module documentation): [`client_ip`],
/// with an IPv6 address cut to its /64 ([`counted_as`]).
pub(crate) struct ClientAddr(pub(crate) String);

/// The client's address: the connection's peer, unless the peer is one of the `trusted` proxies
/// and sent `X-Forwarded-For`. Then the header's addresses are read from the right (the last one
/// was added by the peer itself, the one before by the proxy before it, and so on; several
/// headers count as one list), and the client is the first that is not a trusted proxy: what the
/// outermost proxy of ours saw, whatever the client itself wrote to the left of it. If every
/// address is a trusted proxy, it is the left-most one.
///
/// An entry that is not an address (a host name, an address with a port, anything a client might
/// forge) ends the reading: the client is then the last address read before it, or the peer. So
/// the answer is always the peer's address or one a trusted proxy vouched for, in its canonical
/// spelling; never text from the header. `""` without a peer (the app was served without
/// connection info).
pub(crate) fn client_ip(
    peer: Option<SocketAddr>,
    headers: &HeaderMap,
    trusted: &[IpNet],
) -> String {
    let Some(peer) = peer else {
        return String::new();
    };
    let is_trusted = |ip: IpAddr| trusted.iter().any(|range| range.contains(ip));
    let mut client = peer.ip().to_canonical();
    if !is_trusted(client) {
        return client.to_string();
    }
    'headers: for value in headers.get_all("x-forwarded-for").iter().rev() {
        let Ok(value) = value.to_str() else {
            break;
        };
        for entry in value.rsplit(',') {
            let Ok(ip) = entry.trim().parse::<IpAddr>() else {
                break 'headers;
            };
            client = ip.to_canonical();
            if !is_trusted(client) {
                break 'headers;
            }
        }
    }
    client.to_string()
}

/// The client's address whole (an IPv6 one is not cut to its /64): what [`ClientAddr`] counts
/// from, and what a hook's [`crate::ext::Context`] carries. `""` without a peer.
pub(crate) fn full_address(parts: &Parts, state: &AppState) -> String {
    // A node of the cluster names the client it saw; a stranger's copy of the header is ignored.
    if cluster_vouched(&parts.headers, &state.settings.cluster_secret) {
        let mut named = parts.headers.get_all(CLIENT_ADDRESS_HEADER).iter();
        if let (Some(value), None) = (named.next(), named.next())
            && let Some(ip) = value.to_str().ok().and_then(|v| v.parse::<IpAddr>().ok())
        {
            return ip.to_string();
        }
    }
    let peer = parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|c| c.0);
    client_ip(peer, &parts.headers, &state.settings.trusted_proxies)
}

impl FromRequestParts<AppState> for ClientAddr {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let address = full_address(parts, state);
        Ok(Self(match address.parse::<IpAddr>() {
            Ok(ip) => counted_as(ip).to_string(),
            Err(_) => address,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn xff(value: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("x-forwarded-for", HeaderValue::from_str(value).unwrap());
        h
    }

    fn peer(ip: &str) -> Option<SocketAddr> {
        Some(SocketAddr::new(ip.parse().unwrap(), 5000))
    }

    fn ranges(list: &[&str]) -> Vec<IpNet> {
        list.iter().map(|r| r.parse().unwrap()).collect()
    }

    #[test]
    fn the_client_address_is_the_peer_unless_a_trusted_proxy_forwarded_it() {
        let local = ranges(&["127.0.0.1"]);
        let ip = |peer_ip: &str, headers: &HeaderMap| client_ip(peer(peer_ip), headers, &local);
        assert_eq!(client_ip(None, &xff("1.2.3.4"), &local), "");
        assert_eq!(ip("10.0.0.7", &HeaderMap::new()), "10.0.0.7");
        // A peer that is not listed is not believed: a forged header changes nothing.
        assert_eq!(ip("10.0.0.7", &xff("1.2.3.4")), "10.0.0.7");
        assert_eq!(ip("10.0.0.7", &xff("127.0.0.1")), "10.0.0.7");
        assert_eq!(ip("::1", &xff("1.2.3.4")), "::1");
        assert_eq!(ip("127.0.0.1", &xff("1.2.3.4")), "1.2.3.4");
        assert_eq!(ip("::ffff:127.0.0.1", &xff("1.2.3.4")), "1.2.3.4");
        // The rightmost address that is not the proxy: what the proxy saw, not what the client wrote.
        assert_eq!(ip("127.0.0.1", &xff("6.6.6.6, 1.2.3.4")), "1.2.3.4");
        assert_eq!(ip("127.0.0.1", &xff("1.2.3.4, 127.0.0.1")), "1.2.3.4");
        assert_eq!(ip("127.0.0.1", &xff("127.0.0.1, 127.0.0.1")), "127.0.0.1");
        assert_eq!(ip("127.0.0.1", &HeaderMap::new()), "127.0.0.1");
        // Nobody is trusted: the header is never read.
        assert_eq!(
            client_ip(peer("127.0.0.1"), &xff("1.2.3.4"), &[]),
            "127.0.0.1"
        );
    }

    #[test]
    fn a_chain_of_proxies_is_read_from_the_right_up_to_the_first_stranger() {
        // The Docker bridge, and a load balancer in front of it.
        let ours = ranges(&["172.16.0.0/12", "10.0.0.5", "fd00::/8"]);
        let ip = |peer_ip: &str, headers: &HeaderMap| client_ip(peer(peer_ip), headers, &ours);
        assert_eq!(ip("172.18.0.1", &xff("203.0.113.9")), "203.0.113.9");
        assert_eq!(
            ip("172.18.0.1", &xff("203.0.113.9, 10.0.0.5")),
            "203.0.113.9"
        );
        // What the client wrote itself is to the left of what our proxies added, and is never
        // reached: neither an address of its choice, nor one of our own proxies' addresses.
        assert_eq!(
            ip("172.18.0.1", &xff("6.6.6.6, 203.0.113.9, 10.0.0.5")),
            "203.0.113.9"
        );
        assert_eq!(
            ip("172.18.0.1", &xff("172.18.0.1, 10.0.0.5, 203.0.113.9")),
            "203.0.113.9"
        );
        assert_eq!(
            ip("172.18.0.1", &xff("127.0.0.1, 203.0.113.9")),
            "203.0.113.9"
        );
        // Every hop is ours: the first of them.
        assert_eq!(ip("172.18.0.1", &xff("10.0.0.5, 172.20.1.1")), "10.0.0.5");
        // IPv6, and an IPv4 address written as IPv6.
        assert_eq!(ip("fd00::2", &xff("2001:db8::7")), "2001:db8::7");
        assert_eq!(ip("fd00::2", &xff("::ffff:203.0.113.9")), "203.0.113.9");
        assert_eq!(
            ip("172.18.0.1", &xff("203.0.113.9, ::ffff:10.0.0.5")),
            "203.0.113.9"
        );
        // Several headers are one list, in order.
        let mut two = HeaderMap::new();
        two.append("x-forwarded-for", HeaderValue::from_static("6.6.6.6"));
        two.append(
            "x-forwarded-for",
            HeaderValue::from_static("203.0.113.9, 10.0.0.5"),
        );
        assert_eq!(ip("172.18.0.1", &two), "203.0.113.9");
        let mut two = HeaderMap::new();
        two.append("x-forwarded-for", HeaderValue::from_static("203.0.113.9"));
        two.append("x-forwarded-for", HeaderValue::from_static("10.0.0.5"));
        assert_eq!(ip("172.18.0.1", &two), "203.0.113.9");
    }

    #[test]
    fn a_malformed_forwarded_header_never_becomes_the_client_address() {
        let ours = ranges(&["172.16.0.0/12", "10.0.0.5"]);
        let ip = |headers: &HeaderMap| client_ip(peer("172.18.0.1"), headers, &ours);
        let long = "x".repeat(10_000);
        for junk in [
            "",
            " ",
            ",",
            "unknown",
            "localhost",
            "1.2.3.4:5678",
            "[2001:db8::7]",
            "[2001:db8::7]:443",
            "1.2.3",
            "1.2.3.4.5",
            "999.1.1.1",
            "1.2.3.4 5.6.7.8",
            "1.2.3.4;5.6.7.8",
            "0x7f.0.0.1",
            "1.2.3.4/32",
            "_hidden",
            &long,
        ] {
            // Alone: the peer (the proxy) it is.
            assert_eq!(ip(&xff(junk)), "172.18.0.1", "{junk:?}");
            // To the left of a real client: never reached.
            assert_eq!(
                ip(&xff(&format!("{junk}, 203.0.113.9"))),
                "203.0.113.9",
                "{junk:?}"
            );
            // To the right of our own proxy's entry: the last address read before it.
            assert_eq!(
                ip(&xff(&format!("203.0.113.9, {junk}, 10.0.0.5"))),
                "10.0.0.5",
                "{junk:?}"
            );
        }
        // Bytes that are not text.
        let mut h = HeaderMap::new();
        h.insert(
            "x-forwarded-for",
            HeaderValue::from_bytes(b"203.0.113.9, \xff\xfe").unwrap(),
        );
        assert_eq!(ip(&h), "172.18.0.1");
        // Thousands of entries are read without harm.
        let many = vec!["10.0.0.5"; 5000].join(",");
        assert_eq!(ip(&xff(&many)), "10.0.0.5");
        assert_eq!(ip(&xff(&format!("203.0.113.9,{many}"))), "203.0.113.9");
    }

    #[test]
    fn cluster_vouched_needs_the_exact_secret_once() {
        let secret = "s".repeat(32);
        let with = |values: &[&[u8]]| {
            let mut h = HeaderMap::new();
            for v in values {
                h.append(CLUSTER_HEADER, HeaderValue::from_bytes(v).unwrap());
            }
            h
        };
        let right = secret.as_bytes();
        assert!(cluster_vouched(&with(&[right]), &secret));
        assert!(!cluster_vouched(&with(&[b""]), ""));
        assert!(!cluster_vouched(&with(&[right]), ""));
        assert!(!cluster_vouched(&with(&[&[b't'; 32]]), &secret));
        assert!(!cluster_vouched(&with(&[&[b's'; 31]]), &secret));
        assert!(!cluster_vouched(&with(&[&[b's'; 33]]), &secret));
        assert!(!cluster_vouched(&with(&[&[right, b" "].concat()]), &secret));
        assert!(!cluster_vouched(&with(&[right, right]), &secret));
        assert!(!cluster_vouched(&with(&[b"\xff"]), &secret));
        assert!(!cluster_vouched(&HeaderMap::new(), &secret));
    }

    #[test]
    fn networks_are_24s_and_64s() {
        assert_eq!(network_of("203.0.113.9"), "203.0.113.0/24");
        assert_eq!(network_of("::ffff:10.0.0.5"), "10.0.0.0/24");
        assert_eq!(network_of("2001:db8:1:2:3:4:5:6"), "2001:db8:1:2::/64");
        assert_eq!(network_of("2001:db8:1:2::"), "2001:db8:1:2::/64");
        assert_eq!(network_of(""), "");
        assert_eq!(network_of("junk"), "");
        assert_eq!(network_of("1.2.3.4/32"), "");
    }
}
