//! The bus between machines: two nodes on one PostgreSQL talk through `LISTEN`/`NOTIFY`. Every
//! test here needs PostgreSQL and returns at once without it.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Live, LogCapture, PgSchema, TestServer, World, test_channel};
use oswx_core::wire::ServerMsg;
use oswx_server::bus::{Bus, BusMsg, Envelope, Subscription};
use oswx_server::pgbus::{LISTEN_WAIT, MAX_PAYLOAD, PG_CHANNEL, PgBus};
use sqlx::Connection as _;

/// A raw connection to the test's schema, for `NOTIFY`s the bus did not send.
async fn raw(url: &str) -> sqlx::PgConnection {
    sqlx::PgConnection::connect(url)
        .await
        .expect("a raw connection")
}

async fn notify(conn: &mut sqlx::PgConnection, channel: &str, payload: &str) {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(channel)
        .bind(payload)
        .execute(conn)
        .await
        .expect("a raw notify");
}

async fn started(url: &str, channel: &str) -> Arc<PgBus> {
    let bus = PgBus::start(url, channel);
    bus.listening(LISTEN_WAIT).await.expect("the bus listens");
    bus
}

fn forget(from: &str, user: &str) -> Envelope {
    Envelope {
        from: from.into(),
        msg: BusMsg::ForgetUser { user: user.into() },
    }
}

async fn next_must(sub: &mut Subscription) -> Envelope {
    tokio::time::timeout(Duration::from_secs(5), sub.must.recv())
        .await
        .expect("a message comes")
        .expect("the bus is open")
}

async fn silent_must(sub: &mut Subscription, wait: Duration) {
    if let Ok(got) = tokio::time::timeout(wait, sub.must.recv()).await {
        panic!("a message came: {got:?}");
    }
}

#[tokio::test]
async fn two_buses_on_one_channel_deliver_to_each_other_and_to_themselves() {
    if !common::on_postgres() {
        return;
    }
    let schema = PgSchema::create().await;
    let channel = test_channel(&schema.url);
    let a = started(&schema.url, &channel).await;
    let b = started(&schema.url, &channel).await;
    let mut on_a = a.subscribe();
    let mut on_b = b.subscribe();
    for n in 0..100 {
        a.publish(forget("a", &format!("a{n}"))).await.unwrap();
        b.publish(forget("b", &format!("b{n}"))).await.unwrap();
    }
    for sub in [&mut on_a, &mut on_b] {
        let (mut from_a, mut from_b) = (0, 0);
        for _ in 0..200 {
            let got = next_must(sub).await;
            let BusMsg::ForgetUser { user } = got.msg else {
                panic!("{:?}", got.msg);
            };
            // (In the order each sender sent.)
            match got.from.as_str() {
                "a" => {
                    assert_eq!(user, format!("a{from_a}"));
                    from_a += 1;
                }
                "b" => {
                    assert_eq!(user, format!("b{from_b}"));
                    from_b += 1;
                }
                other => panic!("{other}"),
            }
        }
        assert_eq!((from_a, from_b), (100, 100));
    }
    a.flush(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn a_payload_over_the_limit_is_dropped_and_the_bus_goes_on() {
    if !common::on_postgres() {
        return;
    }
    let log = LogCapture::start();
    let schema = PgSchema::create().await;
    let channel = test_channel(&schema.url);
    let bus = started(&schema.url, &channel).await;
    let mut sub = bus.subscribe();
    let mut conn = raw(&schema.url).await;
    let forged = "PAYLOADSECRET".repeat(1000)[..MAX_PAYLOAD + 1].to_owned();
    assert_eq!(forged.len(), 7001);
    notify(&mut conn, &channel, &forged).await;
    // (Valid JSON of a known kind, only too long: it must not be parsed at all.)
    let long_valid = format!(
        r#"{{"v":1,"from":"x","k":"forget_user","user":"u","pad":"{}"}}"#,
        "p".repeat(MAX_PAYLOAD)
    );
    notify(&mut conn, &channel, &long_valid).await;
    notify(&mut conn, &channel, "{not json PAYLOADSECRET").await;
    bus.publish(forget("good", "u1")).await.unwrap();
    let got = next_must(&mut sub).await;
    assert_eq!(got.from, "good");
    silent_must(&mut sub, Duration::from_millis(300)).await;
    let text = log.text();
    assert!(text.contains("7001"), "{text}");
    assert!(!text.contains("PAYLOADSECRET"), "{text}");
}

#[tokio::test]
async fn a_payload_that_does_not_read_is_dropped_and_the_bus_goes_on() {
    if !common::on_postgres() {
        return;
    }
    let schema = PgSchema::create().await;
    let channel = test_channel(&schema.url);
    let bus = started(&schema.url, &channel).await;
    let mut sub = bus.subscribe();
    let mut conn = raw(&schema.url).await;
    let hash = "a".repeat(64);
    for forged in [
        r#"{"v":2,"from":"x","k":"forget_user","user":"u"}"#.to_owned(),
        r#"{"v":1,"from":"x","k":"drop_account","user":"u","code":70000,"reason":""}"#.to_owned(),
        format!(
            r#"{{"v":1,"from":"x","k":"forget_token","token_hash":"{}"}}"#,
            "A".repeat(64)
        ),
        r#"{"v":1,"from":"x","k":"notify","doc":"d","frame":"%%%"}"#.to_owned(),
        r#"{"v":1,"from":"x","k":"online","doc":"d","people":[],"count":-1}"#.to_owned(),
        r#"{"v":1,"from":"x","k":"a-kind-from-the-future","user":"u"}"#.to_owned(),
        "[]".to_owned(),
    ] {
        notify(&mut conn, &channel, &forged).await;
    }
    // (And a good one, from outside the bus, is taken.)
    notify(
        &mut conn,
        &channel,
        &format!(r#"{{"v":1,"from":"x","k":"forget_token","token_hash":"{hash}","extra":[1]}}"#),
    )
    .await;
    let got = next_must(&mut sub).await;
    assert!(matches!(got.msg, BusMsg::ForgetToken { ref token_hash } if *token_hash == hash));
    silent_must(&mut sub, Duration::from_millis(300)).await;
}

#[tokio::test]
async fn a_soft_message_arrives_on_the_soft_channel_only() {
    if !common::on_postgres() {
        return;
    }
    let schema = PgSchema::create().await;
    let channel = test_channel(&schema.url);
    let bus = started(&schema.url, &channel).await;
    let mut sub = bus.subscribe();
    bus.publish(Envelope {
        from: "n".into(),
        msg: BusMsg::Online {
            doc: "d".into(),
            people: Vec::new(),
            count: 0,
        },
    })
    .await
    .unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), sub.soft.recv())
        .await
        .expect("the soft message comes")
        .unwrap();
    assert!(matches!(got.msg, BusMsg::Online { .. }));
    silent_must(&mut sub, Duration::from_millis(200)).await;
}

#[tokio::test]
async fn a_publish_over_the_limit_is_refused_and_the_local_effect_stands() {
    if !common::on_postgres() {
        return;
    }
    let log = LogCapture::start();
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let mut live = Live::connect(&a, &doc, &world.admin).await;
    let mut on_b = b.state.cluster.bus().subscribe();
    let msg = ServerMsg::ReferenceUpdate {
        document: "part".into(),
        components: (0..200).map(|n| format!("component-{n:0>40}")).collect(),
    };
    assert!(oswx_core::wire::encode_server(&msg).len() > MAX_PAYLOAD * 3 / 4);
    a.state.everywhere().notify(&doc, msg.clone()).await;
    // (The local room's client has it.)
    let got = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let m = live.recv().await;
            if matches!(m, ServerMsg::ReferenceUpdate { .. }) {
                break m;
            }
        }
    })
    .await
    .expect("the local client got the message");
    assert_eq!(got, msg);
    // (The other node heard nothing, and this node said so.)
    silent_must(&mut on_b, Duration::from_millis(500)).await;
    let text = log.text();
    assert!(text.contains("could not be told"), "{text}");
    assert!(!text.contains("component-0000"), "{text}");
    // (The bus goes on.)
    let small = ServerMsg::ReferenceUpdate {
        document: "part".into(),
        components: vec!["c1".into()],
    };
    a.state.everywhere().notify(&doc, small).await;
    let heard = next_must(&mut on_b).await;
    assert!(matches!(heard.msg, BusMsg::Notify { .. }));
}

#[tokio::test]
async fn a_node_does_not_apply_its_own_message_twice() {
    if !common::on_postgres() {
        return;
    }
    let (a, _b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let mut live = Live::connect(&a, &doc, &world.admin).await;
    let mut own = a.state.cluster.bus().subscribe();
    let msg = ServerMsg::ReferenceUpdate {
        document: "part".into(),
        components: vec!["c1".into()],
    };
    a.state.everywhere().notify(&doc, msg).await;
    // (It came back to a over the bus: a heard itself, and did nothing about it.)
    let heard = next_must(&mut own).await;
    assert_eq!(heard.from, a.state.node_id);
    tokio::time::sleep(Duration::from_millis(500)).await;
    // (`drain` keeps what it reads in `seen`, with what was read before.)
    live.drain().await;
    let updates = live
        .seen
        .iter()
        .filter(|m| matches!(m, ServerMsg::ReferenceUpdate { .. }))
        .count();
    assert_eq!(updates, 1);
}

#[tokio::test]
async fn a_revocation_on_one_node_closes_a_client_on_the_other_over_postgres() {
    if !common::on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob, _) = world.editor(&a, "bob@example.com").await;
    // (The document is held by b, so that bob's socket is b's own.)
    let _holder = Live::connect(&b, &doc, &world.admin).await;
    let mut live = Live::connect(&b, &doc, &bob).await;
    let (status, _) = a
        .call(reqwest::Method::POST, "/api/auth/logout", Some(&bob), None)
        .await;
    assert!(status.is_success(), "{status}");
    let closed = tokio::time::timeout(Duration::from_secs(2), live.closed())
        .await
        .expect("bob's socket on b is closed within 2 s");
    assert_eq!(closed.0, 4401);
}

fn settings_on(schema: &PgSchema, dir: &std::path::Path, secret: &str) -> oswx_server::Settings {
    let dir = dir.to_string_lossy().replace('\\', "/");
    oswx_server::Settings {
        database_url: schema.url.clone(),
        database_pool: 4,
        storage_url: format!("{dir}/storage"),
        public_url: "http://testserver".into(),
        cluster_secret: secret.to_owned(),
        node_address: "http://127.0.0.1:1".into(),
        node_dead_after: 60.0,
        ..oswx_server::Settings::default()
    }
}

#[tokio::test]
async fn a_server_on_postgres_with_a_secret_starts_on_pgbus() {
    if !common::on_postgres() {
        return;
    }
    let schema = PgSchema::create().await;
    let dir = tempfile::tempdir().unwrap();
    let state = oswx_server::AppState::from_settings(settings_on(
        &schema,
        dir.path(),
        common::TEST_CLUSTER_SECRET,
    ))
    .await
    .expect("the server starts, its bus listening");
    oswx_server::cluster::start_node(&state);
    let mut sub = state.cluster.bus().subscribe();
    // A raw `forget_user` from another connection, on the production channel, reaches it.
    let mut conn = raw(&schema.url).await;
    let user = format!("pgbus-start-{}", oswx_server::store::new_id());
    notify(
        &mut conn,
        PG_CHANNEL,
        &format!(r#"{{"v":1,"from":"elsewhere","k":"forget_user","user":"{user}"}}"#),
    )
    .await;
    // (The channel is the production one: the other test's raw `forget_user` may come first.)
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let got = next_must(&mut sub).await;
            if matches!(got.msg, BusMsg::ForgetUser { user: ref u } if *u == user) {
                break;
            }
        }
    })
    .await
    .expect("this test's message is heard");
    // And what this node publishes is NOTIFYed to the others.
    let mut listener = sqlx::postgres::PgListener::connect(&schema.url)
        .await
        .unwrap();
    listener.listen(PG_CHANNEL).await.unwrap();
    state.everywhere().forget_user("pgbus-start-out").await;
    // (The channel is the production one, shared by the tests of the database: look for ours.)
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let heard = listener.recv().await.unwrap();
            if heard.payload().contains("pgbus-start-out") {
                break;
            }
        }
    })
    .await
    .expect("a NOTIFY comes");
    state.shutdown().await;
}

#[tokio::test]
async fn a_server_without_a_secret_does_not_use_postgres_for_its_bus() {
    if !common::on_postgres() {
        return;
    }
    let schema = PgSchema::create().await;
    let dir = tempfile::tempdir().unwrap();
    let state = oswx_server::AppState::from_settings(settings_on(&schema, dir.path(), ""))
        .await
        .expect("the server starts");
    let mut sub = state.cluster.bus().subscribe();
    let mut conn = raw(&schema.url).await;
    notify(
        &mut conn,
        PG_CHANNEL,
        r#"{"v":1,"from":"elsewhere","k":"forget_user","user":"u"}"#,
    )
    .await;
    silent_must(&mut sub, Duration::from_millis(500)).await;
    // (It is a `LocalBus`: what it publishes is heard on the same bus, and nowhere else.)
    let mut listener = sqlx::postgres::PgListener::connect(&schema.url)
        .await
        .unwrap();
    listener.listen(PG_CHANNEL).await.unwrap();
    state.everywhere().forget_user("no-secret-user").await;
    let heard = next_must(&mut sub).await;
    assert!(matches!(heard.msg, BusMsg::ForgetUser { .. }));
    // (Another test of the binary may NOTIFY on the production channel: only ours counts.)
    let seen = tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            let heard = listener.recv().await.unwrap();
            if heard.payload().contains("no-secret-user") {
                break;
            }
        }
    })
    .await;
    assert!(seen.is_err(), "it was NOTIFYed");
    state.shutdown().await;
}

#[tokio::test]
async fn a_raw_forget_user_is_applied_not_only_received() {
    if !common::on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    // (A request on b caches the session there.)
    let (status, _) = b.get("/api/me", Some(&world.admin)).await;
    assert_eq!(status, 200);
    assert!(!b.state.sessions.is_empty(), "the session is cached on b");
    let url = b.state.settings.database_url.clone();
    let mut conn = raw(&url).await;
    notify(
        &mut conn,
        &test_channel(&url),
        &format!(
            r#"{{"v":1,"from":"elsewhere","k":"forget_user","user":"{}"}}"#,
            world.admin_id
        ),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !b.state.sessions.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("b forgot the session");
}

#[tokio::test]
async fn a_notify_whose_frame_is_no_server_message_is_dropped() {
    if !common::on_postgres() {
        return;
    }
    use base64::Engine as _;
    let schema = PgSchema::create().await;
    let channel = test_channel(&schema.url);
    let bus = started(&schema.url, &channel).await;
    let mut sub = bus.subscribe();
    let mut conn = raw(&schema.url).await;
    let frame = base64::engine::general_purpose::STANDARD.encode(b"hostile bytes");
    notify(
        &mut conn,
        &channel,
        &format!(r#"{{"v":1,"from":"x","k":"notify","doc":"d","frame":"{frame}"}}"#),
    )
    .await;
    bus.publish(forget("good", "u1")).await.unwrap();
    assert_eq!(next_must(&mut sub).await.from, "good");
    silent_must(&mut sub, Duration::from_millis(300)).await;
}

#[tokio::test]
async fn a_sender_that_lost_its_connection_sends_again() {
    if !common::on_postgres() {
        return;
    }
    let schema = PgSchema::create().await;
    let channel = test_channel(&schema.url);
    let bus = started(&schema.url, &channel).await;
    let mut sub = bus.subscribe();
    bus.publish(forget("first", "u0")).await.unwrap();
    assert_eq!(next_must(&mut sub).await.from, "first");
    let mut conn = raw(&schema.url).await;
    let killed: bool = sqlx::query_scalar(
        "SELECT bool_or(pg_terminate_backend(pid)) FROM pg_stat_activity \
         WHERE application_name = $1",
    )
    .bind(bus.sender_application_name())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(killed, "the sender's backend was found");
    // (What is sent on the dead connection may be lost; a later publish arrives.)
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            bus.publish(forget("later", "u1")).await.unwrap();
            if let Ok(Ok(got)) =
                tokio::time::timeout(Duration::from_millis(300), sub.must.recv()).await
                && got.from == "later"
            {
                break;
            }
        }
    })
    .await
    .expect("the sender made its connection again");
}

#[tokio::test]
async fn a_forged_ext_message_is_dropped() {
    if !common::on_postgres() {
        return;
    }
    let schema = PgSchema::create().await;
    let channel = test_channel(&schema.url);
    let bus = started(&schema.url, &channel).await;
    let mut sub = bus.subscribe();
    let mut conn = raw(&schema.url).await;
    let ext = |topic: &str, payload: &str| {
        format!(r#"{{"v":1,"from":"x","k":"ext","topic":"{topic}","payload":{payload}}}"#)
    };
    let forged = [
        // A topic over 64 bytes, in upper case, with a character outside the set, empty.
        ext(&"a".repeat(65), "{}"),
        ext("Licence", "{}"),
        ext("li cence", "{}"),
        ext("", "{}"),
        // A payload over 4,096 bytes (the whole message is still under what the bus carries).
        ext("licence", &format!(r#""{}""#, "p".repeat(4_100))),
        // A zero character in a string, and in a key.
        ext("licence", r#""a\u0000b""#),
        ext("licence", r#"{"k\u0000":1}"#),
        ext("licence", r#"{"a":["ok","b\u0000"]}"#),
        // Nested deeper than the parser reads.
        ext(
            "licence",
            &format!("{}{}", "[".repeat(200), "]".repeat(200)),
        ),
        // A topic that is not text, and one that is missing.
        r#"{"v":1,"from":"x","k":"ext","topic":7,"payload":{}}"#.to_owned(),
        r#"{"v":1,"from":"x","k":"ext","payload":{}}"#.to_owned(),
        // A payload that is missing.
        r#"{"v":1,"from":"x","k":"ext","topic":"licence"}"#.to_owned(),
    ];
    for payload in &forged {
        notify(&mut conn, &channel, payload).await;
    }
    notify(&mut conn, &channel, &ext("licence", r#"{"v":2}"#)).await;
    let got = next_must(&mut sub).await;
    assert_eq!(got.from, "x");
    let BusMsg::Ext { topic, payload } = got.msg else {
        panic!("{:?}", got.msg);
    };
    assert_eq!(topic, "licence");
    assert_eq!(payload, serde_json::json!({"v": 2}));
    silent_must(&mut sub, Duration::from_millis(300)).await;
}

#[test]
fn an_ext_message_round_trips_and_prints_no_payload() {
    let envelope = Envelope {
        from: "n".into(),
        msg: BusMsg::Ext {
            topic: "licence".into(),
            payload: serde_json::json!({"secret": "PAYLOADSECRET"}),
        },
    };
    let text = oswx_server::pgbus::encode(&envelope).unwrap();
    let back = oswx_server::pgbus::decode(&text).unwrap().unwrap();
    assert!(matches!(
        back.msg,
        BusMsg::Ext { ref topic, ref payload }
            if topic == "licence" && payload == &serde_json::json!({"secret": "PAYLOADSECRET"})
    ));
    let printed = format!("{envelope:?}");
    assert!(printed.contains("licence"), "{printed}");
    assert!(!printed.contains("PAYLOADSECRET"), "{printed}");
}
