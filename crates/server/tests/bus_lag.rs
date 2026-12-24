//! A bus that lags, loses messages or hangs: revocations still arrive first, a lag or a gap is
//! recovered from by reading the database again, and a publish never holds up its caller for long.

mod common;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common::*;
use oswx_server::bus::{Bus, BusMsg, Envelope, LocalBus, Subscription};
use oswx_server::cluster::{Cluster, ClusterTiming};
use oswx_server::hub::Online;
use oswx_server::security::token_hash;

fn from_other(msg: BusMsg) -> Envelope {
    Envelope {
        from: "other".into(),
        msg,
    }
}

fn on_bus(bus: &Arc<dyn Bus>) -> impl FnOnce(&mut oswx_server::AppState) + use<> {
    let bus = bus.clone();
    move |s| s.cluster = Cluster::new(bus, ClusterTiming::default())
}

async fn closed_within(live: &mut Live, secs: f64) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs_f64(secs), live.closed())
        .await
        .expect("the socket was closed in time")
}

async fn delete_session(server: &TestServer, token: &str) {
    server
        .account_sql(&format!(
            "DELETE FROM sessions WHERE token_hash = '{}'",
            token_hash(token)
        ))
        .await;
}

fn online_msg(n: usize) -> Envelope {
    from_other(BusMsg::Online {
        doc: format!("d{n}"),
        people: vec![Online {
            name: "x".into(),
            colour: "#000000".into(),
        }],
        count: 1,
    })
}

#[tokio::test]
async fn a_flood_of_online_lists_never_delays_a_revocation() {
    let bus = LocalBus::with_capacity(4, 4);
    let dynbus: Arc<dyn Bus> = bus.clone();
    let server = TestServer::start_custom(|s| s.access_recheck = 3600.0, on_bus(&dynbus)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    for n in 0..10_000 {
        bus.publish(online_msg(n)).await.unwrap();
    }
    bus.publish(from_other(BusMsg::DropAccount {
        user: world.admin_id.clone(),
        code: 4401,
        reason: "sign in again".into(),
    }))
    .await
    .unwrap();
    assert_eq!(closed_within(&mut ada, 1.0).await.0, 4401);
}

#[tokio::test]
async fn a_lagged_must_channel_rechecks_every_connection() {
    let bus = LocalBus::with_capacity(4, 4);
    let dynbus: Arc<dyn Bus> = bus.clone();
    let server = TestServer::start_custom(|s| s.access_recheck = 3600.0, on_bus(&dynbus)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    delete_session(&server, &world.admin).await;
    // (Without yielding: the listener cannot keep up, and lags.)
    for n in 0..100 {
        bus.publish(from_other(BusMsg::ForgetUser {
            user: format!("u{n}"),
        }))
        .await
        .unwrap();
    }
    assert_eq!(closed_within(&mut ada, 2.0).await.0, 4401);
}

#[tokio::test]
async fn a_reported_gap_forgets_cached_sessions_and_clears_the_board() {
    let bus = LocalBus::with_capacity(4, 4);
    let dynbus: Arc<dyn Bus> = bus.clone();
    let server = TestServer::start_custom(|s| s.access_recheck = 3600.0, on_bus(&dynbus)).await;
    let world = World::new(&server).await.unwrap();
    // (Cached by this request.)
    assert_eq!(server.get("/api/me", Some(&world.admin)).await.0, 200);
    delete_session(&server, &world.admin).await;
    assert_eq!(server.get("/api/me", Some(&world.admin)).await.0, 200);
    let board = &server.state.online_board;
    let now = server.state.clock.now();
    // (No await between the three: the node task does not change who is alive meanwhile.)
    board.put("other", "d1", Vec::new(), 1, now);
    board.set_live(["other".to_owned()].into(), now);
    assert!(board.get("d1").is_some());

    bus.report_gap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while server.get("/api/me", Some(&world.admin)).await.0 != 401 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the session is still cached"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    board.set_live(["other".to_owned()].into(), now);
    assert!(board.get("d1").is_none(), "the board was not cleared");
}

#[tokio::test]
async fn a_slow_drop_user_holds_up_nothing_behind_it() {
    let bus = LocalBus::new();
    let dynbus: Arc<dyn Bus> = bus.clone();
    let (server, flaky) =
        TestServer::start_flaky_full(|s| s.access_recheck = 3600.0, new_journal, on_bus(&dynbus))
            .await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let (bob_token, bob_id) = world.editor(&server, "bob@example.com").await;
    let mut bob = Live::connect(&server, &doc, &bob_token).await;
    flaky.project_read_delay(Duration::from_secs(2));
    bus.publish(from_other(BusMsg::DropUser {
        user: bob_id.clone(),
        org: world.org.clone(),
    }))
    .await
    .unwrap();
    bus.publish(from_other(BusMsg::DropAccount {
        user: bob_id,
        code: 4401,
        reason: "sign in again".into(),
    }))
    .await
    .unwrap();
    assert_eq!(closed_within(&mut bob, 1.0).await.0, 4401);
}

/// A bus whose `publish` never returns.
struct Hanging(Arc<LocalBus>);

#[async_trait]
impl Bus for Hanging {
    async fn publish(&self, _envelope: Envelope) -> anyhow::Result<()> {
        std::future::pending().await
    }

    fn subscribe(&self) -> Subscription {
        self.0.subscribe()
    }
}

#[tokio::test]
async fn a_bus_that_hangs_does_not_hold_up_the_caller() {
    let bus: Arc<dyn Bus> = Arc::new(Hanging(LocalBus::new()));
    let server = TestServer::start_custom(|s| s.access_recheck = 3600.0, on_bus(&bus)).await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let mut ada = Live::connect(&server, &doc, &world.admin).await;
    let started = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(5),
        server
            .state
            .everywhere()
            .drop_account_with(&world.admin_id, 4401, "sign in again"),
    )
    .await
    .expect("the call returned at all");
    assert!(
        started.elapsed() < Duration::from_millis(2500),
        "the call waited {:?}",
        started.elapsed()
    );
    assert_eq!(closed_within(&mut ada, 1.0).await.0, 4401);
}

#[tokio::test]
async fn a_lost_listener_connection_recovers_as_from_a_lag() {
    use sqlx::Connection as _;
    if !on_postgres() {
        return;
    }
    // (Two nodes, each with a bus of its own, as `start_cluster` makes them; here b's is kept, to
    // find its LISTEN connection by name.)
    let mut buses = Vec::new();
    let mut own = |state: &mut oswx_server::AppState| {
        let url = state.settings.database_url.clone();
        let bus = oswx_server::pgbus::PgBus::start(&url, &test_channel(&url));
        state.cluster = Cluster::new(bus.clone(), state.cluster.timing().clone());
        buses.push(bus);
    };
    let a = TestServer::start_custom(clustered, &mut own).await;
    let b = a.second_node_custom(clustered, &mut own).await;
    let bus_b = buses[1].clone();
    for bus in &buses {
        bus.listening(oswx_server::pgbus::LISTEN_WAIT)
            .await
            .unwrap();
    }
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob_token, bob_id) = world.editor(&a, "bob@example.com").await;
    let mut ada = Live::connect(&b, &doc, &world.admin).await;
    let mut bob = Live::connect(&b, &doc, &bob_token).await;
    delete_session(&a, &world.admin).await;

    let mut conn = sqlx::PgConnection::connect(&a.state.settings.database_url)
        .await
        .unwrap();
    let killed: i64 = sqlx::query_scalar(
        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
         WHERE application_name = $1 AND query LIKE 'LISTEN%'",
    )
    .bind(bus_b.application_name())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(killed, 1, "b's LISTEN connection was found");

    assert_eq!(closed_within(&mut ada, 3.0).await.0, 4401);
    // (And its bus listens again: what a publishes reaches b.)
    a.state
        .everywhere()
        .drop_account_with(&bob_id, 4401, "sign in again")
        .await;
    assert_eq!(closed_within(&mut bob, 2.0).await.0, 4401);
}
