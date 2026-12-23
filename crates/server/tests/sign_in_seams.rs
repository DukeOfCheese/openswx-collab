//! The seams a second way of signing in uses: `check_password` (the checks `POST /api/auth/login`
//! makes before it starts a session, shared with it) and `sessions::{issue, end}`.

mod common;

use std::time::Duration;

use common::*;
use oswx_server::Clock;
use oswx_server::error::ApiError;
use oswx_server::routes::auth::check_password;
use oswx_server::security::token_hash;
use oswx_server::sessions;
use reqwest::StatusCode;
use serde_json::{Value, json};

const WRONG: &str = "not the password";

async fn login_attempt(server: &TestServer, email: &str, xff: &str) -> (StatusCode, Value) {
    let r = reqwest::Client::new()
        .post(server.url("/api/auth/login"))
        .header("x-forwarded-for", xff)
        .json(&json!({"email": email, "password": WRONG}))
        .send()
        .await
        .unwrap();
    let status = r.status();
    (status, r.json().await.unwrap_or(Value::Null))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn check_password_counts_like_the_login_route() {
    let server = TestServer::start().await;
    server.register("ada@example.com").await;
    let client = "198.51.100.7";
    // Ten failures count against the same limit (L1: 10 per client and address), five from each
    // side.
    for k in 0..10 {
        if k % 2 == 0 {
            let err = check_password(&server.state, client, "ada@example.com", WRONG)
                .await
                .unwrap_err();
            assert!(matches!(err, ApiError::WrongCredentials), "{k}: {err:?}");
        } else {
            let (status, body) = login_attempt(&server, "ada@example.com", client).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{k}: {body}");
        }
    }
    // The attempt after the limit is refused alike on either side.
    let (status, body) = login_attempt(&server, "ada@example.com", client).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    let err = check_password(&server.state, client, "ada@example.com", WRONG)
        .await
        .unwrap_err();
    assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["detail"], err.detail());
    // Not even the right password passes a limit.
    let err = check_password(&server.state, client, "ada@example.com", PASSWORD)
        .await
        .unwrap_err();
    assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS);
    // Another client is not held back, and the right password gives the account.
    let user = check_password(&server.state, "198.51.100.8", "ada@example.com", PASSWORD)
        .await
        .unwrap();
    assert_eq!(user.email, "ada@example.com");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn check_password_counts_an_ipv6_client_by_its_network() {
    let server = TestServer::start().await;
    server.register("ada@example.com").await;
    // The whole address, as `RequestMeta::address` has it: rotating the low 64 bits must not give
    // each attempt a counter of its own.
    for k in 0..10 {
        let address = format!("2001:db8:1:2:{k:x}:{k:x}:{k:x}:{k:x}");
        let err = check_password(&server.state, &address, "ada@example.com", WRONG)
            .await
            .unwrap_err();
        assert!(matches!(err, ApiError::WrongCredentials), "{k}: {err:?}");
    }
    let err = check_password(
        &server.state,
        "2001:db8:1:2:ffff:ffff:ffff:ffff",
        "ada@example.com",
        WRONG,
    )
    .await
    .unwrap_err();
    assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS, "{err:?}");
    // The cut form (what `login` passes) is the same client.
    let err = check_password(&server.state, "2001:db8:1:2::", "ada@example.com", WRONG)
        .await
        .unwrap_err();
    assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS, "{err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn check_password_refuses_a_disabled_account_like_a_wrong_password() {
    let server = TestServer::start_with(|s| s.open_registration = true).await;
    server.register("ada@example.com").await;
    let (_, bob) = server.register("bob@example.com").await;
    let mut tx = server.state.accounts.begin_accounts().await.unwrap();
    tx.set_user_disabled(&bob, true).await.unwrap();
    tx.commit().await.unwrap();

    let disabled = check_password(&server.state, "", "bob@example.com", PASSWORD)
        .await
        .unwrap_err();
    let wrong = check_password(&server.state, "", "ada@example.com", WRONG)
        .await
        .unwrap_err();
    let unknown = check_password(&server.state, "", "nobody@example.com", PASSWORD)
        .await
        .unwrap_err();
    for err in [&disabled, &wrong, &unknown] {
        assert!(matches!(err, ApiError::WrongCredentials), "{err:?}");
    }
    assert_eq!(disabled.detail(), wrong.detail());
    // The route says the same.
    let (status, body) = server
        .post(
            "/api/auth/login",
            None,
            json!({"email": "bob@example.com", "password": PASSWORD}),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(body["detail"], wrong.detail());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_issued_session_works_and_ends() {
    let server = TestServer::start().await;
    let world = World::new(&server).await.unwrap();
    let doc = world.document(&server, None, None, None).await;
    let token = sessions::issue(
        &server.state,
        &world.admin_id,
        "console",
        Duration::from_secs(8 * 3600),
    )
    .await
    .unwrap();
    let (status, body) = server.get("/api/me", Some(&token)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["id"], world.admin_id.as_str());
    let hash = token_hash(&token);
    let label: String = server
        .account_scalar(&format!(
            "SELECT label FROM sessions WHERE token_hash = '{hash}'"
        ))
        .await;
    assert_eq!(label, "console");

    let mut live = Live::connect(&server, &doc, &token).await;
    sessions::end(&server.state, &hash).await.unwrap();
    let (status, _) = server.get("/api/me", Some(&token)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(live.closed().await, (4401, "signed out".to_owned()));
    // The admin's own session is untouched.
    let (status, _) = server.get("/api/me", Some(&world.admin)).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_never_outlives_session_days() {
    let clock = Clock::manual(1000.0);
    let server = TestServer::start_custom(|_| {}, |s| s.clock = clock.clone()).await;
    let (_, ada) = server.register("ada@example.com").await;
    let days = f64::from(server.state.settings.session_days);
    let token = sessions::issue(
        &server.state,
        &ada,
        &"x".repeat(500),
        Duration::from_secs(400 * 86400),
    )
    .await
    .unwrap();
    let row = server
        .state
        .accounts
        .session_by_hash(&token_hash(&token))
        .await
        .unwrap()
        .expect("the session is stored");
    assert_eq!(row.expires_at, 1000.0 + days * 86400.0);
    assert_eq!(row.label.chars().count(), 200, "the label is cut");
    // A shorter lifetime is kept as it is.
    let short = sessions::issue(&server.state, &ada, "", Duration::from_secs(3600))
        .await
        .unwrap();
    let row = server
        .state
        .accounts
        .session_by_hash(&token_hash(&short))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.expires_at, 1000.0 + 3600.0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn successful_check_passwords_leave_no_counts_behind() {
    let server = TestServer::start().await;
    let (_, ada) = server.register("ada@example.com").await;
    let client = "198.51.100.9";
    // More than L1's ten in a row: each success takes its own count back, so none is refused.
    for k in 0..11 {
        let user = check_password(&server.state, client, "ada@example.com", PASSWORD)
            .await
            .unwrap_or_else(|e| panic!("try {k}: {e:?}"));
        assert_eq!(user.id, ada);
    }
    let failed: i64 = server
        .account_scalar(&format!(
            "SELECT failed_sign_ins FROM users WHERE id = '{ada}'"
        ))
        .await;
    assert_eq!(failed, 0, "C1 is back to nothing");
    // The login route is not held back either.
    let (status, body) = server
        .post(
            "/api/auth/login",
            None,
            json!({"email": "ada@example.com", "password": PASSWORD}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}
