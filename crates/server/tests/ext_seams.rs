//! The hook surface of `oswx_server::ext`: who acts and from where (`Context`), refusals with a
//! status, a code and a link (`Refusal`), routes with limits of their own (`ExtRoutes`), the
//! request id on every answer, and what an extension adds to `GET /api/me` and `GET /api/server`.
//! On SQLite, or on PostgreSQL when the tests run against it.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::routing::{get, post};
use common::{TestServer, World};
use oswx_server::AppState;
use oswx_server::ext::{
    Context, Event, ExtRoutes, Extensions, MeView, Quota, Refusal, USER_AGENT_MAX,
};
use oswx_server::security::token_hash;
use oswx_server::store::Id;
use reqwest::StatusCode;
use serde_json::{Value, json};

/// What a recording extension is told and what it answers; clones share it.
#[derive(Default)]
struct Seen {
    /// What `quota` answers.
    refusal: Option<Refusal>,
    /// The context of every `quota` call.
    quotas: Vec<Context>,
    /// Every event with its context.
    events: Vec<(Context, Event)>,
    /// What `me_info` answers, and what it was shown (`is_server_admin`, `owns_an_org`).
    me: Option<Value>,
    shown: Vec<(bool, bool)>,
    /// Whether `me_info` and `server_info` panic.
    panic_me: bool,
    panic_server: bool,
}

#[derive(Clone, Default)]
struct Probe(Arc<Mutex<Seen>>);

impl Probe {
    fn lock(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.0.lock().unwrap()
    }

    fn refuse(&self, refusal: Refusal) {
        self.lock().refusal = Some(refusal);
    }

    fn last_quota(&self) -> Context {
        self.lock().quotas.last().cloned().expect("a quota call")
    }
}

#[async_trait]
impl Extensions for Probe {
    async fn quota(&self, ctx: &Context, _org: &Id, _what: Quota) -> Result<(), Refusal> {
        let mut seen = self.lock();
        seen.quotas.push(ctx.clone());
        seen.refusal.clone().map_or(Ok(()), Err)
    }

    async fn on_event(&self, delivery: &oswx_server::ext::Delivery) -> anyhow::Result<()> {
        let ctx = &delivery.ctx;
        let event = &delivery.event;
        self.lock().events.push((ctx.clone(), event.clone()));
        Ok(())
    }

    fn me_info(&self, me: &MeView<'_>) -> Value {
        let (broken, answer) = {
            let mut seen = self.lock();
            seen.shown.push((me.is_server_admin, me.owns_an_org));
            (seen.panic_me, seen.me.clone())
        };
        assert!(!broken, "a broken me_info");
        answer.unwrap_or_else(|| json!({}))
    }

    fn server_info(&self) -> Value {
        let broken = self.lock().panic_server;
        assert!(!broken, "a broken server_info");
        json!({})
    }
}

async fn server_with(probe: &Probe) -> TestServer {
    let probe = probe.clone();
    TestServer::start_custom(|_| {}, move |s| s.ext = Arc::new(probe)).await
}

/// Sends `POST /api/orgs/{org}/projects` with these extra headers; answers the status, the answer's
/// headers and its JSON body.
async fn create_project(
    server: &TestServer,
    token: &str,
    org: &str,
    headers: &[(&str, reqwest::header::HeaderValue)],
) -> (StatusCode, reqwest::header::HeaderMap, Value) {
    let mut request = reqwest::Client::new()
        .post(server.url(&format!("/api/orgs/{org}/projects")))
        .bearer_auth(token)
        .json(&json!({"name": "Rover"}));
    for (name, value) in headers {
        request = request.header(*name, value.clone());
    }
    let response = request.send().await.unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let body = response.json().await.unwrap_or(Value::Null);
    (status, headers, body)
}

async fn an_org(server: &TestServer) -> (String, String, Id) {
    let (token, id) = server.register("ada@example.com").await;
    let (status, org) = server
        .post("/api/orgs", Some(&token), json!({"name": "Robotics"}))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{org}");
    (token, org["id"].as_str().unwrap().to_owned(), id)
}

/// Waits for what a detached task does after a commit.
async fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..200 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{what} did not happen");
}

// ------------------------------------------------------------------ refusals

#[tokio::test]
async fn a_refusal_answers_its_status_code_and_url() {
    let probe = Probe::default();
    let server = server_with(&probe).await;
    let (token, org, _) = an_org(&server).await;
    probe.refuse(
        Refusal::new(
            StatusCode::FORBIDDEN,
            "sso_required",
            "sign in with your company",
        )
        .with_url("https://idp.example/start"),
    );
    let (status, _, body) = create_project(&server, &token, &org, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        body["detail"],
        json!({"code": "sso_required", "message": "sign in with your company",
               "url": "https://idp.example/start"})
    );
    // Without a link there is no `url` key.
    probe.refuse(Refusal::new(StatusCode::CONFLICT, "busy_plan", "not now"));
    let (status, _, body) = create_project(&server, &token, &org, &[]).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["detail"],
        json!({"code": "busy_plan", "message": "not now"})
    );
}

#[tokio::test]
async fn a_plain_string_refusal_still_answers_402_text() {
    let probe = Probe::default();
    let server = server_with(&probe).await;
    let (token, org, _) = an_org(&server).await;
    probe.refuse("no more".into());
    let (status, _, body) = create_project(&server, &token, &org, &[]).await;
    assert_eq!(status, StatusCode::PAYMENT_REQUIRED);
    assert_eq!(body, json!({"detail": "no more"}));
    // An empty one is the server's own words.
    probe.refuse(String::new().into());
    let (status, _, body) = create_project(&server, &token, &org, &[]).await;
    assert_eq!(status, StatusCode::PAYMENT_REQUIRED);
    assert_eq!(
        body,
        json!({"detail": "this organisation has reached a limit of its plan"})
    );
}

#[tokio::test]
async fn a_refusal_out_of_bounds_is_clamped() {
    let probe = Probe::default();
    let server = server_with(&probe).await;
    let (token, org, _) = an_org(&server).await;

    // A status that is not a 4xx answers 402 (200, a redirect, a server error).
    for status in [
        StatusCode::OK,
        StatusCode::FOUND,
        StatusCode::INTERNAL_SERVER_ERROR,
    ] {
        probe.refuse(Refusal::new(status, "limit", "no"));
        let (got, _, body) = create_project(&server, &token, &org, &[]).await;
        assert_eq!(got, StatusCode::PAYMENT_REQUIRED, "{status}");
        assert_eq!(body["detail"]["code"], "limit");
    }
    // A code that is not `^[a-z][a-z0-9_]{0,63}$` is `refused`.
    for code in ["Bad Code!", "", "1abc", "a-b", &"a".repeat(65)] {
        probe.refuse(Refusal::new(StatusCode::FORBIDDEN, code, "no"));
        let (got, _, body) = create_project(&server, &token, &org, &[]).await;
        assert_eq!(got, StatusCode::FORBIDDEN);
        assert_eq!(body["detail"]["code"], "refused", "{code:?}");
    }
    // The longest valid one stays.
    let longest = format!("a{}", "9".repeat(63));
    probe.refuse(Refusal::new(StatusCode::FORBIDDEN, &longest, "no"));
    let (_, _, body) = create_project(&server, &token, &org, &[]).await;
    assert_eq!(body["detail"]["code"], longest.as_str());
    // A long message is cut to 500 characters (characters, not bytes).
    probe.refuse(Refusal::new(
        StatusCode::FORBIDDEN,
        "limit",
        "x".repeat(10_000),
    ));
    let (_, _, body) = create_project(&server, &token, &org, &[]).await;
    assert_eq!(body["detail"]["message"].as_str().unwrap().len(), 500);
    probe.refuse(Refusal::new(
        StatusCode::FORBIDDEN,
        "limit",
        "é".repeat(600),
    ));
    let (_, _, body) = create_project(&server, &token, &org, &[]).await;
    assert_eq!(
        body["detail"]["message"].as_str().unwrap().chars().count(),
        500
    );
    // A link that is not http(s), or is too long, or has a space in it, is left out.
    for url in [
        "javascript:alert(1)",
        "data:text/html,hi",
        "ftp://x.example/",
        "//x.example/",
        "https://x.example/ a",
        &format!("https://x.example/{}", "a".repeat(2_048)),
    ] {
        probe.refuse(Refusal::new(StatusCode::FORBIDDEN, "limit", "no").with_url(url));
        let (got, _, body) = create_project(&server, &token, &org, &[]).await;
        assert_eq!(got, StatusCode::FORBIDDEN);
        assert!(body["detail"].get("url").is_none(), "{url:.40}");
    }
    // The longest allowed link stays.
    let longest = format!("http://x.example/{}", "a".repeat(2_048 - 17));
    assert_eq!(longest.len(), 2_048);
    probe.refuse(Refusal::new(StatusCode::FORBIDDEN, "limit", "no").with_url(longest.clone()));
    let (_, _, body) = create_project(&server, &token, &org, &[]).await;
    assert_eq!(body["detail"]["url"], longest.as_str());
}

// ------------------------------------------------------------------ the context

#[tokio::test]
async fn a_hook_sees_the_whole_ipv6_address_not_its_network() {
    let probe = Probe::default();
    let server = server_with(&probe).await;
    let (token, org, _) = an_org(&server).await;
    let (status, _, body) = create_project(
        &server,
        &token,
        &org,
        &[("x-forwarded-for", "2001:db8:1:2:3:4:5:6".parse().unwrap())],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(
        probe.last_quota().address.as_deref(),
        Some("2001:db8:1:2:3:4:5:6")
    );
}

#[tokio::test]
async fn hooks_see_who_acts_and_from_where() {
    let probe = Probe::default();
    let server = server_with(&probe).await;
    let (token, org, ada) = an_org(&server).await;
    let (status, headers, body) = create_project(
        &server,
        &token,
        &org,
        &[
            ("user-agent", "oswx-test/1.0".parse().unwrap()),
            ("x-oswx-client", "openswx/0.9".parse().unwrap()),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let ctx = probe.last_quota();
    assert_eq!(ctx.actor, Some(ada));
    assert_eq!(ctx.session_hash, Some(token_hash(&token)));
    assert_eq!(ctx.address.as_deref(), Some("127.0.0.1"));
    assert_eq!(ctx.user_agent.as_deref(), Some("oswx-test/1.0"));
    assert_eq!(ctx.client.as_deref(), Some("openswx/0.9"));
    assert_eq!(
        ctx.request_id.as_deref(),
        Some(headers["x-request-id"].to_str().unwrap())
    );
    // What the debug text shows is not the session, the address or the user agent.
    let shown = format!("{ctx:?}");
    for secret in [
        ctx.session_hash.as_deref().unwrap(),
        "127.0.0.1",
        "oswx-test",
    ] {
        assert!(!shown.contains(secret), "{shown}");
    }
}

#[tokio::test]
async fn a_hostile_user_agent_and_client_header_are_bounded() {
    let probe = Probe::default();
    let server = server_with(&probe).await;
    let (token, org, _) = an_org(&server).await;
    let long = "u".repeat(10_000);
    let (status, ..) = create_project(
        &server,
        &token,
        &org,
        &[("user-agent", long.parse().unwrap())],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let agent = probe.last_quota().user_agent.unwrap();
    assert_eq!(agent.chars().count(), USER_AGENT_MAX);
    assert_eq!(USER_AGENT_MAX, 256);

    // 64 bytes of the allowed kind stay; every other kind of value is dropped.
    let allowed = "a".repeat(64);
    let tests: [(&[u8], Option<&str>); 6] = [
        (allowed.as_bytes(), Some(allowed.as_str())),
        (b"v1.2_x-y/z", Some("v1.2_x-y/z")),
        (&[b'a'; 65], None),
        (b"a b", None),
        (b"caf\xe9", None),
        (b"a;b", None),
    ];
    for (value, expected) in tests {
        let header = reqwest::header::HeaderValue::from_bytes(value).unwrap();
        let (status, ..) =
            create_project(&server, &token, &org, &[("x-oswx-client", header)]).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(
            probe.last_quota().client.as_deref(),
            expected,
            "{:?}",
            String::from_utf8_lossy(value)
        );
    }
    // None at all.
    create_project(&server, &token, &org, &[]).await;
    assert_eq!(probe.last_quota().client, None);
}

#[tokio::test]
async fn every_answer_carries_a_request_id() {
    let server = TestServer::start().await;
    let client = reqwest::Client::new();
    let mut ids = Vec::new();
    let health = client.get(server.url("/api/health")).send().await.unwrap();
    assert_eq!(health.status(), 200);
    ids.push(
        health.headers()["x-request-id"]
            .to_str()
            .unwrap()
            .to_owned(),
    );
    let missing = client
        .get(server.url("/api/no/such/path"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
    ids.push(
        missing.headers()["x-request-id"]
            .to_str()
            .unwrap()
            .to_owned(),
    );
    let big = client
        .post(server.url("/api/auth/login"))
        .body(vec![b'a'; 2 << 20])
        .send()
        .await
        .unwrap();
    assert_eq!(big.status(), 413);
    ids.push(big.headers()["x-request-id"].to_str().unwrap().to_owned());
    // A request's own header is ignored.
    let own = client
        .get(server.url("/api/health"))
        .header("x-request-id", "abc")
        .send()
        .await
        .unwrap();
    ids.push(own.headers()["x-request-id"].to_str().unwrap().to_owned());
    for id in &ids {
        assert_eq!(id.len(), 32, "{id}");
        assert!(
            id.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "{id}"
        );
    }
    assert_ne!(ids[3], "abc");
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 4, "every answer has an id of its own");
}

#[tokio::test]
async fn events_carry_the_context() {
    let probe = Probe::default();
    let server = server_with(&probe).await;
    let (_, ada) = server.register("ada@example.com").await;
    server.drained().await;
    eventually("the Registered event", || {
        probe
            .lock()
            .events
            .iter()
            .any(|(_, e)| matches!(e, Event::Registered { .. }))
    })
    .await;
    {
        let seen = probe.lock();
        let (ctx, event) = seen
            .events
            .iter()
            .find(|(_, e)| matches!(e, Event::Registered { .. }))
            .unwrap();
        assert_eq!(*event, Event::Registered { user: ada.clone() });
        assert_eq!(ctx.actor, Some(ada.clone()));
        assert_eq!(ctx.address.as_deref(), Some("127.0.0.1"));
        assert!(ctx.request_id.is_some());
    }

    // Signing in: the account itself acts (there is no session yet).
    server.login("ada@example.com", common::PASSWORD).await;
    server.drained().await;
    eventually("the SignedIn event", || {
        probe
            .lock()
            .events
            .iter()
            .any(|(_, e)| matches!(e, Event::SignedIn { .. }))
    })
    .await;
    let seen = probe.lock();
    let (ctx, _) = seen
        .events
        .iter()
        .find(|(_, e)| matches!(e, Event::SignedIn { .. }))
        .unwrap();
    assert_eq!(ctx.actor, Some(ada));
}

// ------------------------------------------------------------------ route groups

async fn byte_count(body: Bytes) -> String {
    body.len().to_string()
}

async fn slow() -> &'static str {
    tokio::time::sleep(Duration::from_secs(3)).await;
    "late"
}

/// Three groups: bodies up to 2 MiB; the default; and a time limit of one second.
struct Groups;

impl Extensions for Groups {
    fn routes(&self, state: AppState) -> Vec<ExtRoutes> {
        vec![
            ExtRoutes::new(
                Router::new()
                    .route("/api/test/big", post(byte_count))
                    .with_state(state.clone()),
            )
            .body_limit(2 << 20),
            ExtRoutes::new(
                Router::new()
                    .route("/api/test/small", post(byte_count))
                    .with_state(state.clone()),
            ),
            ExtRoutes::new(
                Router::new()
                    .route("/api/test/slow", get(slow))
                    .with_state(state),
            )
            .timeout(Duration::from_secs(1)),
        ]
    }
}

#[tokio::test]
async fn extension_routes_keep_their_body_limit_and_timeout() {
    let server = TestServer::start_custom(|_| {}, |s| s.ext = Arc::new(Groups)).await;
    let client = reqwest::Client::new();
    let body = vec![b'a'; 3 << 19]; // 1.5 MiB

    let r = client
        .post(server.url("/api/test/big"))
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), (3 << 19).to_string());
    // More than the group's limit.
    let r = client
        .post(server.url("/api/test/big"))
        .body(vec![b'a'; 3 << 20])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 413);

    let r = client
        .post(server.url("/api/test/small"))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 413);
    assert_eq!(
        r.json::<Value>().await.unwrap(),
        json!({"detail": "too large"})
    );

    let started = std::time::Instant::now();
    let r = client
        .get(server.url("/api/test/slow"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 503);
    assert_eq!(
        r.json::<Value>().await.unwrap(),
        json!({"detail": oswx_server::serve::TOO_SLOW})
    );
    assert!(started.elapsed() < Duration::from_secs(3));
}

// ------------------------------------------------------------------ me_info and server_info

#[tokio::test]
async fn me_info_adds_keys_but_never_replaces_the_servers() {
    let probe = Probe::default();
    probe.lock().me = Some(json!({"licence": {"state": "grace"}, "email": "x", "id": "y"}));
    let server = server_with(&probe).await;
    let w = World::new(&server).await.expect("a world");
    let (member, _) = w
        .invite(&server, "bob@example.com", None, None, "member")
        .await;

    let (status, me) = server.get("/api/me", Some(&w.admin)).await;
    assert_eq!(status, StatusCode::OK, "{me}");
    assert_eq!(me["licence"], json!({"state": "grace"}));
    // The server's own keys win.
    assert_eq!(me["email"], "ada@example.com");
    assert_eq!(me["id"], w.admin_id.as_str());
    assert_eq!(me["is_server_admin"], true);

    let (status, me) = server.get("/api/me", Some(&member)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(me["email"], "bob@example.com");
    assert_eq!(me["licence"], json!({"state": "grace"}));
    // (the owner first, then the plain member who is not a server admin)
    assert_eq!(probe.lock().shown, vec![(true, true), (false, false)]);
}

#[tokio::test]
async fn a_panicking_me_info_leaves_api_me_whole() {
    let probe = Probe::default();
    probe.lock().panic_me = true;
    let server = server_with(&probe).await;
    let (token, id) = server.register("ada@example.com").await;
    let (status, me) = server.get("/api/me", Some(&token)).await;
    assert_eq!(status, StatusCode::OK, "{me}");
    assert_eq!(
        me,
        json!({"id": id, "email": "ada@example.com", "name": "ada", "is_server_admin": true,
               "orgs": []})
    );
}

#[tokio::test]
async fn a_panicking_server_info_leaves_api_server_whole() {
    let probe = Probe::default();
    probe.lock().panic_server = true;
    let server = server_with(&probe).await;
    let (status, info) = server.get("/api/server", None).await;
    assert_eq!(status, StatusCode::OK, "{info}");
    assert_eq!(info["name"], "openswx-collab");
    assert_eq!(info["edition"], "core");
}
