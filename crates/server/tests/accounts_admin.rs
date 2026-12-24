//! Disabling and enabling accounts: `GET /api/admin/users`, `PUT /api/admin/users/{id}/disabled`
//! and `oswx_server::accounts::set_disabled`, which the command line shares.

mod common;

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use common::*;
use oswx_server::accounts::{AccountRefusal, set_disabled};
use oswx_server::ext::{Context, Event, Extensions};
use serde_json::json;

const WITHIN: Duration = Duration::from_secs(2);

async fn disable(
    server: &TestServer,
    token: &str,
    user: &str,
    to: bool,
) -> (StatusCode, serde_json::Value) {
    server
        .put(
            &format!("/api/admin/users/{user}/disabled"),
            Some(token),
            json!({"disabled": to}),
        )
        .await
}

#[tokio::test]
async fn a_server_admin_disables_and_enables_an_account() {
    let (server, world) = world().await;
    let doc = world.document(&server, None, None, None).await;
    let (bob, bob_id) = world.editor(&server, "bob@example.com").await;
    let mut socket = Live::connect(&server, &doc, &bob).await;

    let (status, body) = server
        .get("/api/admin/users?email=Bob@Example.com", Some(&world.admin))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"id": bob_id, "email": "bob@example.com", "name": "bob",
               "is_server_admin": false, "disabled": false})
    );

    let (status, body) = disable(&server, &world.admin, &bob_id, true).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"id": bob_id, "disabled": true}));

    let closed = tokio::time::timeout(WITHIN, socket.closed())
        .await
        .expect("the socket closes within 2 s");
    assert_eq!(closed.0, 4401);
    let (status, _) = server.get("/api/me", Some(&bob)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // Refused as for a wrong password.
    let attempt = |password: &'static str| {
        server.post(
            "/api/auth/login",
            None,
            json!({"email": "bob@example.com", "password": password}),
        )
    };
    let refused = attempt(PASSWORD).await;
    let wrong = attempt("not the password at all").await;
    assert_eq!(refused.0, StatusCode::UNAUTHORIZED);
    assert_eq!(refused, wrong);
    let (_, body) = server
        .get("/api/admin/users?email=bob@example.com", Some(&world.admin))
        .await;
    assert_eq!(body["disabled"], json!(true));

    // Disabling again changes nothing and still answers.
    let (status, _) = disable(&server, &world.admin, &bob_id, true).await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) = disable(&server, &world.admin, &bob_id, false).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"id": bob_id, "disabled": false}));
    let token = server.login("bob@example.com", PASSWORD).await;
    let (status, _) = server.get("/api/me", Some(&token)).await;
    assert_eq!(status, StatusCode::OK);
    // A token from before the disable stays dead: enabling revives no old session.
    let (status, _) = server.get("/api/me", Some(&bob)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn only_a_server_admin_may() {
    let (server, world) = world().await;
    let (bob, bob_id) = world.editor(&server, "bob@example.com").await;
    let (status, body) = server
        .get("/api/admin/users?email=ada@example.com", Some(&bob))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["detail"], json!("needs a server admin"));
    let (status, body) = disable(&server, &bob, &world.admin_id, true).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["detail"], json!("needs a server admin"));
    let (status, _) = disable(&server, &bob, &bob_id, false).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // Nobody signed in: 401, and nothing was disabled.
    let (status, _) = server
        .put(
            &format!("/api/admin/users/{}/disabled", world.admin_id),
            None,
            json!({"disabled": true}),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = server.get("/api/me", Some(&world.admin)).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn nobody_disables_themselves_or_the_last_admin() {
    let (server, world) = world().await;
    let (status, body) = disable(&server, &world.admin, &world.admin_id, true).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["detail"], json!("you cannot disable your own account"));
    let (status, body) = disable(&server, &world.admin, "no-such-id", true).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["detail"], json!("no such account"));

    // The last active admin, asked from outside a request (the command line).
    let store = server.state.accounts.clone();
    let mut tx = store.begin_accounts().await.unwrap();
    let refused = set_disabled(&mut *tx, &world.admin_id, true, None)
        .await
        .unwrap();
    assert!(
        matches!(refused, Err(AccountRefusal::LastAdmin)),
        "{refused:?}"
    );
    drop(tx);
    // With another admin, one of them may be disabled by the other, then no more.
    let (bob, bob_id) = world.editor(&server, "bob@example.com").await;
    server
        .account_sql("UPDATE users SET is_server_admin = TRUE WHERE email = 'bob@example.com'")
        .await;
    let (status, _) = disable(&server, &bob, &world.admin_id, true).await;
    assert_eq!(status, StatusCode::OK);
    let mut tx = store.begin_accounts().await.unwrap();
    let refused = set_disabled(&mut *tx, &bob_id, true, None).await.unwrap();
    assert!(
        matches!(refused, Err(AccountRefusal::LastAdmin)),
        "{refused:?}"
    );
    drop(tx);
    let (status, _) = disable(&server, &bob, &bob_id, true).await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn a_hostile_disable_request_is_refused() {
    let (server, world) = world().await;
    let (_, bob_id) = world.editor(&server, "bob@example.com").await;
    let path = format!("/api/admin/users/{bob_id}/disabled");
    for body in [
        json!({"disabled": "yes"}),
        json!({}),
        json!({"disabled": null}),
    ] {
        let (status, _) = server.put(&path, Some(&world.admin), body.clone()).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    }
    let (status, _) = server
        .put(
            &path,
            Some(&world.admin),
            json!({"disabled": true, "extra": 1}),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let long = "a".repeat(10_000);
    let (status, _) = disable(&server, &world.admin, &long, true).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let too_long = format!("{}@example.com", "a".repeat(320));
    for email in [
        "a%00b@example.com".to_owned(),
        too_long,
        "not-an-address".to_owned(),
    ] {
        let (status, _) = server
            .get(
                &format!("/api/admin/users?email={email}"),
                Some(&world.admin),
            )
            .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{email}");
    }
    let (status, body) = server
        .get(
            "/api/admin/users?email=nobody@example.com",
            Some(&world.admin),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["detail"], json!("no such account"));
    // None of it disabled anyone.
    let (_, body) = server
        .get("/api/admin/users?email=bob@example.com", Some(&world.admin))
        .await;
    assert_eq!(body["disabled"], json!(false));
}

#[tokio::test]
async fn a_disable_on_one_node_closes_the_account_on_the_other() {
    if !on_postgres() {
        return;
    }
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob, bob_id) = world.editor(&a, "bob@example.com").await;
    let mut socket = Live::connect(&b, &doc, &bob).await;
    let (status, body) = disable(&a, &world.admin, &bob_id, true).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let closed = tokio::time::timeout(WITHIN, socket.closed())
        .await
        .expect("the socket on the other node closes within 2 s");
    assert_eq!(closed.0, 4401);
    let (status, _) = b.get("/api/me", Some(&bob)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[derive(Default)]
struct Seen(Mutex<Vec<(Context, Event)>>);

#[async_trait]
impl Extensions for Seen {
    async fn on_event(&self, delivery: &oswx_server::ext::Delivery) -> anyhow::Result<()> {
        let ctx = &delivery.ctx;
        let event = &delivery.event;
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((ctx.clone(), event.clone()));
        Ok(())
    }
}

#[tokio::test]
async fn disabling_emits_an_event_with_the_admin_as_actor() {
    let seen = Arc::new(Seen::default());
    let server = TestServer::start_ext(seen.clone(), |_| {}).await;
    let world = World::new(&server).await.unwrap();
    let (_, bob_id) = world.editor(&server, "bob@example.com").await;
    disable(&server, &world.admin, &bob_id, true).await;
    // Asked twice: the second changes nothing and says nothing.
    disable(&server, &world.admin, &bob_id, true).await;
    disable(&server, &world.admin, &bob_id, false).await;
    server.drained().await;
    let events: Vec<(Context, Event)> = seen
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, e)| {
            matches!(
                e,
                Event::AccountDisabled { .. } | Event::AccountEnabled { .. }
            )
        })
        .cloned()
        .collect();
    assert_eq!(events.len(), 2, "{events:?}");
    let admin = Some(world.admin_id.clone());
    assert_eq!(
        events[0].1,
        Event::AccountDisabled {
            user: bob_id.clone(),
            by: admin.clone()
        }
    );
    assert_eq!(
        events[1].1,
        Event::AccountEnabled {
            user: bob_id,
            by: admin.clone()
        }
    );
    for (ctx, _) in &events {
        assert_eq!(ctx.actor, admin);
        assert!(ctx.request_id.is_some());
    }
}
