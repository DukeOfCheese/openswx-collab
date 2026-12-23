//! The limits engine ([`oswx_server::limits`]): counts in the database, the sign-in alarm and the
//! table cap. The routes that use it are tested in `sign_in_limits.rs`.

mod common;

use common::{LogCapture, TestServer};
use oswx_server::Clock;
use oswx_server::limits::{Check, Limits, Rule, Verdict, bucket, first_bucket};
use oswx_server::metrics::LimitName;
use oswx_server::store::AccountStore;
use reqwest::StatusCode;

/// The test clock's time.
const T: f64 = 1000.0;

const RULE_A: Rule = Rule::new(LimitName::L1, "L1", 3, 600.0);
const RULE_B: Rule = Rule::new(LimitName::L2, "L2", 1, 600.0);
const RULE_N: Rule = Rule::new(LimitName::N1, "N1", 100, 600.0);

const SECRET: &str = "a cluster secret of the right length!";

/// A key as any node with the cluster secret [`SECRET`] makes it.
fn key(parts: &[&str]) -> String {
    Limits::with_secret(0, SECRET).key(parts)
}

async fn server() -> TestServer {
    TestServer::start_custom(|_| {}, |s| s.clock = Clock::manual(T)).await
}

fn store(server: &TestServer) -> &dyn AccountStore {
    &*server.state.accounts
}

async fn sum(server: &TestServer, kind: &str) -> i64 {
    server
        .account_scalar::<i64>(&format!(
            "SELECT CAST(COALESCE(SUM(count), 0) AS BIGINT) FROM rate_counts WHERE kind = '{kind}'"
        ))
        .await
}

async fn rows(server: &TestServer) -> i64 {
    server
        .account_scalar::<i64>("SELECT COUNT(*) FROM rate_counts")
        .await
}

fn limited(by: LimitName, retry_after: Option<u64>) -> Verdict {
    Verdict::Limited { by, retry_after }
}

#[tokio::test]
async fn a_check_counts_up_to_the_max_and_refuses_without_recording() {
    let server = server().await;
    let limits = Limits::new(300);
    let checks = [Check::new(RULE_A, key(&["ada@example.com"]))];
    for _ in 0..3 {
        let (verdict, _) = limits
            .check(store(&server), T, &checks, None)
            .await
            .unwrap();
        assert_eq!(verdict, Verdict::Allowed);
    }
    for _ in 0..2 {
        let (verdict, counted) = limits
            .check(store(&server), T, &checks, None)
            .await
            .unwrap();
        assert_eq!(verdict, limited(LimitName::L1, Some(620)));
        assert!(counted.0.is_empty());
    }
    assert_eq!(sum(&server, "L1").await, 3);
    let (verdict, _) = limits
        .check(store(&server), T + 620.0, &checks, None)
        .await
        .unwrap();
    assert_eq!(verdict, Verdict::Allowed);
}

#[tokio::test]
async fn a_refusal_rolls_back_every_count_of_the_request() {
    let server = server().await;
    let limits = Limits::new(300);
    let checks = [
        Check::new(RULE_A, key(&["a"])).max(5),
        Check::new(RULE_B, key(&["b"])).max(1),
    ];
    let (first, _) = limits
        .check(store(&server), T, &checks, None)
        .await
        .unwrap();
    assert_eq!(first, Verdict::Allowed);
    let (second, _) = limits
        .check(store(&server), T, &checks, None)
        .await
        .unwrap();
    assert_eq!(second, limited(LimitName::L2, Some(620)));
    assert_eq!(sum(&server, "L1").await, 1);
    assert_eq!(sum(&server, "L2").await, 1);
}

#[tokio::test]
async fn an_unenforced_check_counts_but_never_refuses() {
    let server = server().await;
    let limits = Limits::new(300);
    let checks = [Check::new(RULE_B, key(&["b"])).max(1).enforce(false)];
    for _ in 0..3 {
        let (verdict, _) = limits
            .check(store(&server), T, &checks, None)
            .await
            .unwrap();
        assert_eq!(verdict, Verdict::Allowed);
    }
    assert_eq!(sum(&server, "L2").await, 3);
}

#[tokio::test]
async fn c1_refuses_at_its_ceiling_and_says_no_wait() {
    let server = server().await;
    let limits = Limits::new(300);
    let (_, id) = server.register("c1@example.com").await;
    server
        .account_sql(&format!(
            "UPDATE users SET failed_sign_ins = 99 WHERE id = '{id}'"
        ))
        .await;
    let (verdict, _) = limits
        .check(store(&server), T, &[], Some(&id))
        .await
        .unwrap();
    assert_eq!(verdict, Verdict::Allowed);
    let (verdict, counted) = limits
        .check(store(&server), T, &[], Some(&id))
        .await
        .unwrap();
    assert_eq!(verdict, limited(LimitName::C1, None));
    assert!(counted.0.is_empty());
    assert_eq!(store(&server).failed_sign_ins(&id).await.unwrap(), 100);

    // With a window limit over as well, C1's answer is the one given (waiting would not help).
    let checks = [Check::new(RULE_A, key(&["x"])).max(1)];
    let (verdict, _) = limits
        .check(store(&server), T, &checks, None)
        .await
        .unwrap();
    assert_eq!(verdict, Verdict::Allowed);
    let (verdict, _) = limits
        .check(store(&server), T, &checks, Some(&id))
        .await
        .unwrap();
    assert_eq!(verdict, limited(LimitName::C1, None));
}

#[tokio::test]
async fn taking_back_and_clearing() {
    let server = server().await;
    let limits = Limits::new(300);
    let checks = [Check::new(RULE_A, key(&["a"]))];
    let (_, first) = limits
        .check(store(&server), T, &checks, None)
        .await
        .unwrap();
    let (_, second) = limits
        .check(store(&server), T, &checks, None)
        .await
        .unwrap();
    assert_eq!(first.0.len(), 1);
    assert_eq!(sum(&server, "L1").await, 2);
    // Another kind's counts are not taken back.
    limits
        .take_back(store(&server), &second, "N1")
        .await
        .unwrap();
    assert_eq!(sum(&server, "L1").await, 2);
    limits
        .take_back(store(&server), &second, "L1")
        .await
        .unwrap();
    assert_eq!(sum(&server, "L1").await, 1);
    // Never below 0.
    limits
        .take_back(store(&server), &second, "L1")
        .await
        .unwrap();
    limits
        .take_back(store(&server), &second, "L1")
        .await
        .unwrap();
    assert_eq!(sum(&server, "L1").await, 0);
    let (_, _) = limits
        .check(store(&server), T, &checks, None)
        .await
        .unwrap();
    limits
        .clear(store(&server), "L1", &key(&["a"]))
        .await
        .unwrap();
    assert_eq!(rows(&server).await, 0);
}

#[tokio::test]
async fn the_wait_is_for_the_sum_to_fall_to_the_max_not_for_the_oldest_bucket() {
    // N1 under the alarm: 100 stored, max 20. The oldest bucket leaving is not enough.
    let server = server().await;
    let limits = Limits::new(300);
    let k = key(&["net"]);
    let s = store(&server);
    // 10 in the bucket of T - 300 (bucket 11) and 20 in that of T (bucket 16).
    for _ in 0..10 {
        s.add_rate_count("N1", &k, bucket(T - 300.0, 600.0))
            .await
            .unwrap();
    }
    for _ in 0..20 {
        s.add_rate_count("N1", &k, bucket(T, 600.0)).await.unwrap();
    }
    let checks = [Check::new(RULE_N, k.clone()).max(20)];
    let (verdict, _) = limits.check(s, T, &checks, None).await.unwrap();
    // Dropping bucket 11 leaves 21 (with this attempt): still over; bucket 16 must go too.
    assert_eq!(verdict, limited(LimitName::N1, Some(620)));
    assert_eq!(first_bucket(T + 620.0, 600.0), 17);
    let (verdict, _) = limits.check(s, T + 620.0, &checks, None).await.unwrap();
    assert_eq!(verdict, Verdict::Allowed);
}

#[tokio::test]
async fn two_nodes_at_once_admit_exactly_the_max() {
    if !common::on_postgres() {
        return;
    }
    let first = server().await;
    let second = first.second_node(|_| {}).await;
    let k = key(&["race"]);
    for _ in 0..9 {
        store(&first)
            .add_rate_count("L1", &k, bucket(T, 600.0))
            .await
            .unwrap();
    }
    let rule = Rule::new(LimitName::L1, "L1", 10, 600.0);
    let checks = [Check::new(rule, k)];
    let mut attempts = Vec::new();
    for _ in 0..10 {
        attempts.push(first.state.limits.check(store(&first), T, &checks, None));
        attempts.push(second.state.limits.check(store(&second), T, &checks, None));
    }
    let results = futures_util::future::join_all(attempts).await;
    let allowed = results
        .into_iter()
        .map(|r| r.unwrap().0)
        .filter(|v| *v == Verdict::Allowed)
        .count();
    assert_eq!(allowed, 1);
    assert_eq!(sum(&first, "L1").await, 10);
}

#[tokio::test]
async fn the_alarm_turns_on_at_the_threshold_and_off_below() {
    let logs = LogCapture::start();
    let server = server().await;
    let limits = Limits::new(5);
    let s = store(&server);
    for _ in 0..4 {
        limits.count_failure(s, "node-a", T).await.unwrap();
    }
    assert!(!limits.refresh_alarm(s, T).await.unwrap());
    assert!(!limits.alarm_on());
    assert_eq!(limits.n1_max(), 100);
    limits.count_failure(s, "node-a", T).await.unwrap();
    assert!(limits.refresh_alarm(s, T).await.unwrap());
    assert!(limits.refresh_alarm(s, T).await.unwrap());
    assert!(limits.alarm_on());
    assert_eq!(limits.n1_max(), 20);
    assert!(!limits.refresh_alarm(s, T + 660.0).await.unwrap());
    assert!(!limits.refresh_alarm(s, T + 660.0).await.unwrap());
    assert_eq!(limits.n1_max(), 100);
    let text = logs.text();
    assert_eq!(text.matches("sign-in alarm on:").count(), 1, "{text}");
    assert!(
        text.contains(
            "5 failed sign-ins in 10 minutes across the cluster; per-network limit now 20"
        ),
        "{text}"
    );
    assert_eq!(text.matches("sign-in alarm off").count(), 1, "{text}");
    // The node's id is hashed in the table.
    assert_eq!(
        server
            .account_scalar::<i64>("SELECT COUNT(*) FROM rate_counts WHERE key LIKE '%node-a%'")
            .await,
        0
    );
}

#[tokio::test]
async fn two_nodes_failures_add_up_to_the_alarm() {
    if !common::on_postgres() {
        return;
    }
    let first = server().await;
    let second = first.second_node(|_| {}).await;
    let (a, b) = (Limits::new(5), Limits::new(5));
    for _ in 0..3 {
        a.count_failure(store(&first), "node-a", T).await.unwrap();
        b.count_failure(store(&second), "node-b", T).await.unwrap();
    }
    assert!(a.refresh_alarm(store(&first), T).await.unwrap());
    assert!(b.refresh_alarm(store(&second), T).await.unwrap());
}

#[tokio::test]
async fn the_alarm_shows_in_metrics() {
    let server = TestServer::start_custom(
        |s| {
            s.sign_in_alarm = 1;
            s.metrics_token = "a-metrics-token-0123456789".into();
        },
        |s| s.clock = Clock::manual(T),
    )
    .await;
    async fn alarm(server: &TestServer) -> String {
        let r = reqwest::Client::new()
            .get(server.url("/metrics"))
            .bearer_auth("a-metrics-token-0123456789")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        r.text()
            .await
            .unwrap()
            .lines()
            .find(|l| l.starts_with("oswx_collab_sign_in_alarm "))
            .expect("the gauge")
            .to_owned()
    }
    assert_eq!(alarm(&server).await, "oswx_collab_sign_in_alarm 0");
    let state = &server.state;
    state
        .limits
        .count_failure(&*state.accounts, &state.node_id, T)
        .await
        .unwrap();
    assert!(
        state
            .limits
            .refresh_alarm(&*state.accounts, T)
            .await
            .unwrap()
    );
    assert_eq!(alarm(&server).await, "oswx_collab_sign_in_alarm 1");
}

#[tokio::test]
async fn sweeping_forgets_old_buckets_and_caps_new_keys() {
    let logs = LogCapture::start();
    let server = server().await;
    let limits = Limits::new(300);
    limits.set_row_cap(5);
    let s = store(&server);
    let keys: Vec<String> = (0..7).map(|i| key(&[&format!("k{i}")])).collect();
    for k in &keys[..6] {
        let checks = [Check::new(RULE_A, k.clone()).capped(true)];
        let (verdict, counted) = limits.check(s, T, &checks, None).await.unwrap();
        assert_eq!(verdict, Verdict::Allowed);
        assert_eq!(counted.0.len(), 1);
    }
    assert!(!limits.capped());
    limits.sweep(s, T).await.unwrap();
    assert!(limits.capped());
    limits.sweep(s, T).await.unwrap();
    assert!(limits.refresh_alarm(s, T).await.unwrap());

    // A new key is neither recorded nor enforced.
    let checks = [Check::new(RULE_A, keys[6].clone()).max(0).capped(true)];
    let (verdict, counted) = limits.check(s, T, &checks, None).await.unwrap();
    assert_eq!(verdict, Verdict::Allowed);
    assert!(counted.0.is_empty());
    assert_eq!(rows(&server).await, 6);
    // A key that has a row counts as usual.
    let checks = [Check::new(RULE_A, keys[0].clone()).capped(true)];
    let (verdict, counted) = limits.check(s, T, &checks, None).await.unwrap();
    assert_eq!(verdict, Verdict::Allowed);
    assert_eq!(counted.0.len(), 1);
    assert_eq!(sum(&server, "L1").await, 7);
    // A check that is not capped (N1) records a new key.
    let checks = [Check::new(RULE_N, keys[6].clone())];
    let (verdict, _) = limits.check(s, T, &checks, None).await.unwrap();
    assert_eq!(verdict, Verdict::Allowed);
    assert_eq!(rows(&server).await, 7);

    // An hour later nothing is left, and the cap is lifted.
    limits.sweep(s, T + 3_960.0).await.unwrap();
    assert_eq!(s.rate_count_rows().await.unwrap(), 0);
    assert!(!limits.capped());
    assert!(!limits.refresh_alarm(s, T + 3_960.0).await.unwrap());
    let text = logs.text();
    assert_eq!(text.matches("rate_counts holds").count(), 1, "{text}");
}

#[tokio::test]
async fn a_started_server_runs_its_limits_task_once() {
    let server = server().await;
    // (`serve` builds the app, which starts it, in a task of its own: wait for the handle.)
    let mut first = None;
    for _ in 0..200 {
        first = server.state.limits.task_id();
        if first.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(first.is_some(), "the task handle is set");
    oswx_server::limits::start(&server.state);
    oswx_server::limits::start(&server.state);
    assert_eq!(
        server.state.limits.task_id(),
        first,
        "the task is not replaced"
    );
}

#[tokio::test]
async fn second_node_shares_the_database() {
    if !common::on_postgres() {
        return;
    }
    let first = server().await;
    let (_, id) = first.register("shared@example.com").await;
    let second = first.second_node(|_| {}).await;
    assert_ne!(first.state.node_id, second.state.node_id);
    assert!(second.state.accounts.failed_sign_ins(&id).await.is_ok());
    let user = second
        .state
        .accounts
        .user_by_email("shared@example.com")
        .await
        .unwrap();
    assert!(user.is_some_and(|u| u.id == id));
    // And it serves on a port of its own.
    assert_ne!(first.base, second.base);
    assert_eq!(second.get("/api/server", None).await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_server_with_the_cluster_secret_keys_as_the_secret_says() {
    let server = TestServer::start_custom(
        |s| {
            s.cluster_secret = SECRET.into();
            // (A split server counts in the directory, so its secret is the directory's.)
            if s.is_split() {
                s.directory_secret = SECRET.into();
            }
        },
        |s| s.clock = Clock::manual(T),
    )
    .await;
    assert_eq!(
        server.state.limits.key(&["ada@example.com"]),
        key(&["ada@example.com"])
    );
    // Without a secret every start has a key of its own.
    let plain = self::server().await;
    assert_ne!(
        plain.state.limits.key(&["ada@example.com"]),
        key(&["ada@example.com"])
    );
    assert_ne!(
        plain.state.limits.key(&["ada@example.com"]),
        Limits::new(1).key(&["ada@example.com"])
    );
}

#[tokio::test]
async fn two_nodes_with_one_secret_count_the_same_keys() {
    if !common::on_postgres() {
        return;
    }
    let first = TestServer::start_custom(
        |s| s.cluster_secret = SECRET.into(),
        |s| s.clock = Clock::manual(T),
    )
    .await;
    let second = first.second_node(|_| {}).await;
    // (The second node derived its key from the same secret, as a node of a real cluster does.)
    let (a, b) = (&first.state.limits, &second.state.limits);
    assert_eq!(
        a.key(&["ada@example.com", "203.0.113.9"]),
        b.key(&["ada@example.com", "203.0.113.9"])
    );
    let rule = Rule::new(LimitName::L1, "L1", 2, 600.0);
    let checks = |limits: &Limits| [Check::new(rule, limits.key(&["ada@example.com"]))];
    let (v, _) = a.check(store(&first), T, &checks(a), None).await.unwrap();
    assert_eq!(v, Verdict::Allowed);
    let (v, _) = b.check(store(&second), T, &checks(b), None).await.unwrap();
    assert_eq!(v, Verdict::Allowed);
    let (v, _) = a.check(store(&first), T, &checks(a), None).await.unwrap();
    assert!(matches!(v, Verdict::Limited { .. }));
}
