//! Sign-in and password reset through the cluster limits ([`oswx_server::limits`]): the numbers,
//! the known networks, C1, the waits, and what a failing database does. The engine itself is
//! tested in `limits.rs`.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use oswx_server::Clock;
use oswx_server::admin;
use oswx_server::ext::{Extensions, NoExtensions};
use oswx_server::mail::MemoryMailer;
use reqwest::StatusCode;
use serde_json::{Value, json};

/// One sign-in attempt: the status, the `Retry-After` header and the body. `xff` names the
/// client address (the tests connect from 127.0.0.1, a trusted proxy by default).
async fn attempt(
    server: &TestServer,
    email: &str,
    password: &str,
    xff: Option<&str>,
) -> (StatusCode, Option<String>, Value) {
    let mut r = reqwest::Client::new()
        .post(server.url("/api/auth/login"))
        .json(&json!({"email": email, "password": password}));
    if let Some(xff) = xff {
        r = r.header("x-forwarded-for", xff);
    }
    let r = r.send().await.unwrap();
    let status = r.status();
    let retry = r
        .headers()
        .get("retry-after")
        .map(|v| v.to_str().unwrap().to_owned());
    let body = r.json().await.unwrap_or(Value::Null);
    (status, retry, body)
}

const WRONG: &str = "not the password";
const C1_TEXT: &str =
    "too many failed sign-ins: reset your password, or sign in from a network you have used before";

async fn wrong(server: &TestServer, email: &str, xff: Option<&str>) -> StatusCode {
    attempt(server, email, WRONG, xff).await.0
}

/// `203.0.<k / 10>.<k % 10 + 1>`: ten addresses in each of many networks.
fn spread(k: usize) -> String {
    format!("203.0.{}.{}", k / 10, k % 10 + 1)
}

/// 200 attempts for an address with no account, each from another client, alternating between
/// `nodes`: exactly 100 are answered 401, then every one is 429 with a `Retry-After`.
async fn two_hundred_addresses_stop_at_100(nodes: &[&TestServer]) {
    for k in 0..200 {
        let node = nodes[k % nodes.len()];
        let (status, retry, body) =
            attempt(node, "nobody@example.com", WRONG, Some(&spread(k))).await;
        if k < 100 {
            assert_eq!(status, StatusCode::UNAUTHORIZED, "try {k}: {body}");
        } else {
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "try {k}: {body}");
            assert!(retry.is_some(), "try {k}: a refusal says how long to wait");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_email_from_200_addresses_stops_at_100() {
    let (server, _) = timed_server().await;
    two_hundred_addresses_stop_at_100(&[&server]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_email_from_200_addresses_in_20_networks_on_two_nodes_stops_at_100() {
    if !on_postgres() {
        return; // two nodes need one database that both can write to
    }
    // One clock for both nodes, standing still: no attempt falls either side of a bucket
    // boundary, where two nodes may let one attempt too many through (limits.rs).
    let (first, _) = timed_server().await;
    let second = first.second_node(|_| {}).await;
    two_hundred_addresses_stop_at_100(&[&first, &second]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_emails_from_one_network_stop_at_n1_and_at_20_under_the_alarm() {
    let server = TestServer::start().await;
    let (mut wrongs, mut limited) = (0, 0);
    for k in 0..120 {
        let from = format!("198.51.100.{}", k + 1);
        match wrong(&server, &format!("u{k}@example.com"), Some(&from)).await {
            StatusCode::UNAUTHORIZED => wrongs += 1,
            StatusCode::TOO_MANY_REQUESTS => limited += 1,
            other => panic!("try {k}: {other}"),
        }
    }
    assert_eq!((wrongs, limited), (100, 20));

    // Under the alarm a network is allowed 20.
    let token = "a-metrics-token-0123456789";
    let server = TestServer::start_with(|s| {
        s.sign_in_alarm = 50;
        s.metrics_token = token.into();
    })
    .await;
    for k in 0..50 {
        let from = format!("192.0.{}.{}", k / 10, k % 10 + 1);
        assert_eq!(
            wrong(&server, &format!("a{k}@example.com"), Some(&from)).await,
            StatusCode::UNAUTHORIZED,
            "try {k}"
        );
    }
    let state = &server.state;
    assert!(
        state
            .limits
            .refresh_alarm(&*state.accounts, state.clock.now())
            .await
            .unwrap()
    );
    let (mut wrongs, mut limited) = (0, 0);
    for k in 0..25 {
        let from = format!("100.64.0.{}", k + 1);
        match wrong(&server, &format!("b{k}@example.com"), Some(&from)).await {
            StatusCode::UNAUTHORIZED => wrongs += 1,
            StatusCode::TOO_MANY_REQUESTS => limited += 1,
            other => panic!("try {k}: {other}"),
        }
    }
    assert_eq!((wrongs, limited), (20, 5));
    let text = reqwest::Client::new()
        .get(server.url("/metrics"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(text.contains("oswx_collab_sign_in_alarm 1"), "{text}");
    let n1 = text
        .lines()
        .find_map(|l| l.strip_prefix("oswx_collab_rate_limited_total{limit=\"N1\"} "))
        .expect("the N1 counter");
    assert!(n1.trim().parse::<f64>().unwrap() > 0.0, "{n1}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forged_forwarded_for_from_an_untrusted_peer_counts_as_the_peer() {
    let server = TestServer::start_with(|s| s.trusted_proxies = vec![]).await;
    for k in 0..10 {
        let forged = format!("203.0.113.{}", k + 1);
        assert_eq!(
            wrong(&server, "ada@example.com", Some(&forged)).await,
            StatusCode::UNAUTHORIZED,
            "try {k}"
        );
    }
    assert_eq!(
        wrong(&server, "ada@example.com", Some("198.51.100.1")).await,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forged_client_address_without_the_secret_counts_as_the_peer() {
    let secret = "c".repeat(32);
    // No secret on the server at all, then a secret the request does not know.
    for (server_secret, cluster_header) in [("", None), (secret.as_str(), Some("w".repeat(32)))] {
        let server = TestServer::start_with(|s| {
            s.trusted_proxies = vec![];
            s.cluster_secret = server_secret.to_owned();
        })
        .await;
        let send = |k: usize| {
            let mut r = reqwest::Client::new()
                .post(server.url("/api/auth/login"))
                .header("x-oswx-client-address", format!("203.0.113.{}", k + 1))
                .json(&json!({"email": "ada@example.com", "password": WRONG}));
            if let Some(header) = &cluster_header {
                r = r.header("x-oswx-cluster", header);
            }
            async move { r.send().await.unwrap().status() }
        };
        for k in 0..10 {
            assert_eq!(
                send(k).await,
                StatusCode::UNAUTHORIZED,
                "with a secret: {} {k}",
                !server_secret.is_empty()
            );
        }
        assert_eq!(
            send(10).await,
            StatusCode::TOO_MANY_REQUESTS,
            "with a secret: {}",
            !server_secret.is_empty()
        );
    }
}

/// Fills C1 of `ada` (100 wrong attempts, ten from each of ten networks).
async fn fill_c1(server: &TestServer, id: &str) {
    for k in 0..100 {
        assert_eq!(
            wrong(server, "ada@example.com", Some(&spread(k))).await,
            StatusCode::UNAUTHORIZED,
            "try {k}"
        );
    }
    assert_eq!(
        server.state.accounts.failed_sign_ins(id).await.unwrap(),
        100
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_owner_gets_in_from_a_known_network_while_an_attacker_holds_l2_and_c1() {
    let server = TestServer::start().await;
    let (_, id) = server.register("ada@example.com").await;
    assert_eq!(
        attempt(&server, "ada@example.com", PASSWORD, Some("192.0.2.10"))
            .await
            .0,
        StatusCode::OK
    );
    fill_c1(&server, &id).await;

    let (status, retry, body) =
        attempt(&server, "ada@example.com", PASSWORD, Some("198.51.100.7")).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(retry.is_none(), "waiting does not help");
    assert_eq!(body["detail"], C1_TEXT, "{body}");

    let (status, _, body) = attempt(&server, "ada@example.com", PASSWORD, Some("192.0.2.11")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_the_limits_store_is_hashed() {
    let server = TestServer::start().await;
    let (_, id) = server.register("ada@example.com").await;
    attempt(&server, "ada@example.com", PASSWORD, Some("192.0.2.10")).await;
    wrong(&server, "ada@example.com", Some("203.0.113.9")).await;
    for table in ["rate_counts", "sign_in_networks"] {
        let column = if table == "rate_counts" {
            "key"
        } else {
            "network"
        };
        let rows: i64 = server
            .account_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .await;
        assert!(rows > 0, "{table}");
        let raw: i64 = server
            .account_scalar(&format!(
                "SELECT COUNT(*) FROM {table} WHERE {column} LIKE '%example.com%' \
                 OR {column} LIKE '%192.0.2%' OR {column} LIKE '%203.0.113%' OR {column} LIKE '%/24%' \
                 OR LENGTH({column}) <> 64"
            ))
            .await;
        assert_eq!(raw, 0, "{table}");
    }
    // Keyed: not the plain SHA-256 of the address or the network.
    use sha2::{Digest, Sha256};
    for plain in ["ada@example.com", "192.0.2.0/24"] {
        let unkeyed = hex::encode(Sha256::digest(plain.as_bytes()));
        for (table, column) in [("rate_counts", "key"), ("sign_in_networks", "network")] {
            let found: i64 = server
                .account_scalar(&format!(
                    "SELECT COUNT(*) FROM {table} WHERE {column} = '{unkeyed}'"
                ))
                .await;
            assert_eq!(found, 0, "{plain} in {table}");
        }
    }
    let known: i64 = server
        .account_scalar(&format!(
            "SELECT COUNT(*) FROM sign_in_networks WHERE user_id = '{id}'"
        ))
        .await;
    assert_eq!(known, 1);
}

/// The link in the last mail of `mailer`.
fn reset_token(mailer: &MemoryMailer) -> String {
    let text = mailer.sent().last().unwrap().text.clone();
    text.split_whitespace()
        .find_map(|word| word.strip_prefix("http://testserver/reset-password/"))
        .expect("a reset link")
        .to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c1_at_100_refuses_an_unknown_network_until_a_reset() {
    let clock = Clock::manual(1_000_000.0);
    let kept = clock.clone();
    let mailer = std::sync::Arc::new(MemoryMailer::new(true));
    let kept_mailer = mailer.clone();
    let server = TestServer::start_custom(
        |s| {
            s.smtp_host = "127.0.0.1".into();
            s.smtp_from = "collab@example.org".into();
        },
        |s| {
            s.clock = clock;
            s.mailer = kept_mailer;
        },
    )
    .await;
    let (_, id) = server.register("ada@example.com").await;
    fill_c1(&server, &id).await;

    // Two hours later L2 and N1 are empty, C1 is not.
    kept.advance(7200.0);
    let (status, retry, body) =
        attempt(&server, "ada@example.com", PASSWORD, Some("198.51.100.7")).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(retry.is_none());
    assert_eq!(body["detail"], C1_TEXT, "{body}");

    // A completed reset lifts it.
    let (s, _) = server
        .post(
            "/api/auth/password-reset",
            None,
            json!({"email": "ada@example.com"}),
        )
        .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    for _ in 0..100 {
        if !mailer.sent().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (s, body) = server
        .post(
            "/api/auth/password-reset/confirm",
            None,
            json!({"token": reset_token(&mailer), "password": "a brand new one"}),
        )
        .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 0);
    let (status, _, body) = attempt(
        &server,
        "ada@example.com",
        "a brand new one",
        Some("198.51.100.7"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // So does the operator's command (from a network the account has not signed in from).
    kept.advance(7200.0);
    fill_c1(&server, &id).await;
    kept.advance(7200.0);
    let (status, ..) = attempt(
        &server,
        "ada@example.com",
        "a brand new one",
        Some("192.0.9.7"),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let settings = (*server.state.settings).clone();
    admin::reset_password(
        &settings,
        &(Arc::new(NoExtensions) as Arc<dyn Extensions>),
        "ada@example.com",
        "an operator's one",
    )
    .await
    .unwrap();
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 0);
    let (status, _, body) = attempt(
        &server,
        "ada@example.com",
        "an operator's one",
        Some("192.0.9.7"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn timed_server() -> (TestServer, Clock) {
    let clock = Clock::manual(1000.0);
    let kept = clock.clone();
    let server = TestServer::start_custom(|_| {}, |s| s.clock = clock).await;
    (server, kept)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retry_after_is_exact_and_the_wait_ends_when_it_says() {
    let (server, clock) = timed_server().await;
    for k in 0..10 {
        assert_eq!(
            wrong(&server, "ada@example.com", None).await,
            StatusCode::UNAUTHORIZED,
            "{k}"
        );
    }
    let (status, retry, _) = attempt(&server, "ada@example.com", WRONG, None).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(retry.as_deref(), Some("620"));
    clock.advance(619.0);
    let (status, retry, _) = attempt(&server, "ada@example.com", WRONG, None).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(retry.as_deref(), Some("1"));
    clock.advance(1.0);
    assert_eq!(
        wrong(&server, "ada@example.com", None).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_attempt_does_not_extend_the_wait() {
    let (server, clock) = timed_server().await;
    for _ in 0..10 {
        wrong(&server, "ada@example.com", None).await;
    }
    for _ in 0..50 {
        clock.advance(12.0); // from 1000 to 1600
        assert_eq!(
            wrong(&server, "ada@example.com", None).await,
            StatusCode::TOO_MANY_REQUESTS
        );
    }
    clock.advance(20.0);
    assert_eq!(
        wrong(&server, "ada@example.com", None).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn addresses_in_one_ipv6_64_are_one_client() {
    let server = TestServer::start().await;
    for k in 0..10 {
        assert_eq!(
            wrong(
                &server,
                "ada@example.com",
                Some(&format!("2001:db8:1:2::{}", k + 1))
            )
            .await,
            StatusCode::UNAUTHORIZED,
            "{k}"
        );
    }
    assert_eq!(
        wrong(&server, "ada@example.com", Some("2001:db8:1:2:ffff::1")).await,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        wrong(&server, "ada@example.com", Some("2001:db8:1:3::1")).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_limit_check_refuses_the_sign_in() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    let (_, id) = server.register("ada@example.com").await;
    let sessions = || async {
        server
            .account_scalar::<i64>(&format!(
                "SELECT COUNT(*) FROM sessions WHERE user_id = '{id}'"
            ))
            .await
    };
    let before = sessions().await;
    flaky.fail_rate_counts(true);
    let (status, ..) = attempt(&server, "ada@example.com", PASSWORD, None).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(sessions().await, before);
    flaky.fail_rate_counts(false);
    assert_eq!(
        attempt(&server, "ada@example.com", PASSWORD, None).await.0,
        StatusCode::OK
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sign_in_flood_does_not_stall_document_changes() {
    let (server, world) = world().await;
    let doc = world.document(&server, None, None, None).await;
    let mut live = Live::connect(&server, &doc, &world.admin).await;
    let base = server.base.clone();
    let flood = tokio::spawn(async move {
        let client = reqwest::Client::new();
        for chunk in 0..10 {
            let tries = (0..30).map(|i| {
                let k = chunk * 30 + i;
                let r = client
                    .post(format!("{base}/api/auth/login"))
                    .header("x-forwarded-for", format!("10.{}.{}.1", k / 200, k % 200))
                    .json(&json!({"email": format!("flood{k}@example.com"), "password": WRONG}));
                async move { r.send().await.unwrap().status() }
            });
            for status in futures_util::future::join_all(tries).await {
                assert_eq!(status, StatusCode::UNAUTHORIZED);
            }
        }
    });
    for n in 0..20 {
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            live.change(vec![set_depth(100 + n)], vec![], vec![]),
        )
        .await
        .unwrap_or_else(|_| panic!("change {n} was not accepted within 2 s"));
        outcome.seq();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    flood.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_requests_stop_at_r1_and_n2() {
    let (server, mailer) = TestServer::start_mailing(|s| s.open_registration = true).await;
    server.register("ada@example.com").await;
    let reset = |email: String, from: String| {
        let server = &server;
        async move {
            let r = reqwest::Client::new()
                .post(server.url("/api/auth/password-reset"))
                .header("x-forwarded-for", from)
                .json(&json!({"email": email}))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::ACCEPTED);
        }
    };
    async fn mails(mailer: &MemoryMailer, expected: usize) -> usize {
        for _ in 0..100 {
            if mailer.sent().len() >= expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        mailer.sent().len()
    }
    for _ in 0..6 {
        reset("ada@example.com".into(), "192.0.2.1".into()).await;
    }
    assert_eq!(mails(&mailer, 5).await, 5);
    for k in 0..25 {
        server.register(&format!("r{k}@example.com")).await;
    }
    for k in 0..25 {
        reset(format!("r{k}@example.com"), format!("198.51.100.{}", k + 1)).await;
    }
    assert_eq!(mails(&mailer, 25).await, 5 + 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_alarm_counts_only_failures() {
    let server = TestServer::start().await;
    server.register("ada@example.com").await;
    let store = &server.state.accounts;
    for _ in 0..5 {
        assert_eq!(
            attempt(&server, "ada@example.com", PASSWORD, None).await.0,
            StatusCode::OK
        );
    }
    assert_eq!(store.rate_total("A", 0).await.unwrap(), 0);
    for _ in 0..3 {
        wrong(&server, "ada@example.com", None).await;
    }
    assert_eq!(store.rate_total("A", 0).await.unwrap(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_costs_the_same_store_calls_whether_or_not_the_account_exists() {
    let (server, flaky) = TestServer::start_flaky(|_| {}).await;
    server.register("ada@example.com").await;
    for email in ["ada@example.com", "nobody@example.com"] {
        for _ in 0..10 {
            assert_eq!(wrong(&server, email, None).await, StatusCode::UNAUTHORIZED);
        }
    }
    let mut probes = Vec::new();
    for email in ["ada@example.com", "nobody@example.com"] {
        let before = flaky.sign_in_probes();
        assert_eq!(
            wrong(&server, email, None).await,
            StatusCode::TOO_MANY_REQUESTS
        );
        let after = flaky.sign_in_probes();
        probes.push((after.0 - before.0, after.1 - before.1));
    }
    // (A known-network read and a C1 update each: neither says whether there is an account.)
    assert_eq!(probes, [(1, 1), (1, 1)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_sign_in_from_a_known_network_does_not_count_in_c1_but_l1_and_n1_hold() {
    let server = TestServer::start().await;
    let (_, id) = server.register("ada@example.com").await;
    attempt(&server, "ada@example.com", PASSWORD, Some("192.0.2.10")).await;
    for k in 0..10 {
        assert_eq!(
            wrong(&server, "ada@example.com", Some("192.0.2.10")).await,
            StatusCode::UNAUTHORIZED,
            "{k}"
        );
    }
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 0);
    // L1 of (ada, 192.0.2.10) holds.
    assert_eq!(
        wrong(&server, "ada@example.com", Some("192.0.2.10")).await,
        StatusCode::TOO_MANY_REQUESTS
    );
    // So does N1 of the network: others fill it up to 100 and the owner is refused too.
    for k in 0..90 {
        let from = format!("192.0.2.{}", 100 + k % 100);
        assert_eq!(
            wrong(&server, &format!("o{k}@example.com"), Some(&from)).await,
            StatusCode::UNAUTHORIZED,
            "{k}"
        );
    }
    let (status, retry, _) =
        attempt(&server, "ada@example.com", PASSWORD, Some("192.0.2.50")).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(retry.is_some());
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_operators_reset_deletes_the_l2_count_of_the_address() {
    // (A manual clock: on the real one the attempts could straddle a bucket boundary. A cluster
    // secret: the operator's command can only make the keys of a server whose key it can derive.)
    let server = TestServer::start_custom(
        |s| s.cluster_secret = "a cluster secret of the right length!".into(),
        |s| s.clock = Clock::manual(1000.0),
    )
    .await;
    server.register("ada@example.com").await;
    for k in 0..3 {
        wrong(
            &server,
            "ada@example.com",
            Some(&format!("203.0.113.{}", k + 1)),
        )
        .await;
    }
    let l2 = server.state.limits.key(&["ada@example.com"]);
    let count = || async {
        server
            .account_scalar::<i64>(&format!(
                "SELECT COUNT(*) FROM rate_counts WHERE kind = 'L2' AND key = '{l2}'"
            ))
            .await
    };
    assert_eq!(count().await, 1);
    let settings = (*server.state.settings).clone();
    admin::reset_password(
        &settings,
        &(Arc::new(NoExtensions) as Arc<dyn Extensions>),
        "ada@example.com",
        "an operator's one",
    )
    .await
    .unwrap();
    assert_eq!(count().await, 0);
}
