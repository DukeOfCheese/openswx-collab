//! Sign-in through Google and GitHub (the providers are faked: `common::FakeProviders`), the
//! tests of the Python `test_accounts.py` and what the round trip must refuse.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::{LogCapture, PASSWORD, TestServer, Token};
use oswx_server::ext::{Event, Extensions};
use oswx_server::store::Id;
use oswx_server::{Clock, Settings};
use reqwest::StatusCode;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// The secret the app keeps; the server only sees its hash until the exchange.
const VERIFIER: &str = "vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv";
/// Another app's secret.
const OTHER_VERIFIER: &str = "wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww";
/// The app's loopback address.
const REDIRECT: &str = "http://127.0.0.1:53111/done";
/// A start time for manual clocks.
const T0: f64 = 1_800_000_000.0;

fn challenge(verifier: &str) -> String {
    hex::encode(Sha256::digest(verifier.as_bytes()))
}

fn google(s: &mut Settings) {
    s.google_client_id = "gid".into();
    s.google_client_secret = "gs".into();
}

fn both(s: &mut Settings) {
    google(s);
    s.github_client_id = "hid".into();
    s.github_client_secret = "hs".into();
}

/// A client that does not follow redirects.
fn browser() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

/// The query of `url` as a map of lists, as Python's `parse_qs`.
fn query(url: &str) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for (k, v) in url::Url::parse(url).unwrap().query_pairs() {
        out.entry(k.into_owned()).or_default().push(v.into_owned());
    }
    out
}

fn location(r: &reqwest::Response) -> String {
    r.headers()
        .get("location")
        .map(|v| v.to_str().unwrap().to_owned())
        .unwrap_or_default()
}

async fn get(server: &TestServer, path: &str, params: &[(&str, &str)]) -> reqwest::Response {
    browser()
        .get(server.url(path))
        .query(params)
        .send()
        .await
        .unwrap()
}

/// `GET /start` for `provider` with these query parameters.
async fn start(server: &TestServer, provider: &str, params: &[(&str, &str)]) -> reqwest::Response {
    get(server, &format!("/api/auth/oauth/{provider}/start"), params).await
}

/// The provider sends the browser back.
async fn callback(
    server: &TestServer,
    provider: &str,
    params: &[(&str, &str)],
) -> reqwest::Response {
    get(
        server,
        &format!("/api/auth/oauth/{provider}/callback"),
        params,
    )
    .await
}

/// What came back on the loopback address.
type Back = HashMap<String, Vec<String>>;

/// Starts a sign-in (with [`VERIFIER`]'s challenge, `redirect`, `invite`), checks the provider is
/// told this server's callback, and completes it as the person `code`. Answers what came back and
/// the state.
async fn oauth_to(
    server: &TestServer,
    provider: &str,
    code: &str,
    invite: Option<&str>,
    redirect: &str,
    verifier: &str,
) -> (Back, String) {
    let challenge = challenge(verifier);
    let mut params = vec![
        ("redirect_uri", redirect),
        ("code_challenge", challenge.as_str()),
    ];
    if let Some(invite) = invite {
        params.push(("invite", invite));
    }
    let r = start(server, provider, &params).await;
    assert_eq!(r.status(), StatusCode::FOUND, "{:?}", r.text().await);
    let q = query(&location(&r));
    assert_eq!(
        q["redirect_uri"],
        [format!(
            "http://testserver/api/auth/oauth/{provider}/callback"
        )]
    );
    let state = q["state"][0].clone();
    let r = callback(
        server,
        provider,
        &[("code", code), ("state", state.as_str())],
    )
    .await;
    assert_eq!(r.status(), StatusCode::FOUND);
    let to = location(&r);
    assert!(to.starts_with(redirect), "{to}");
    (query(&to), state)
}

async fn oauth(
    server: &TestServer,
    provider: &str,
    code: &str,
    invite: Option<&str>,
) -> (Back, String) {
    oauth_to(server, provider, code, invite, REDIRECT, VERIFIER).await
}

async fn exchange_with(server: &TestServer, back: &Back, verifier: &str) -> (StatusCode, Value) {
    server
        .post(
            "/api/auth/exchange",
            None,
            json!({"code": back["code"][0], "code_verifier": verifier}),
        )
        .await
}

async fn exchange(server: &TestServer, back: &Back) -> (StatusCode, Value) {
    exchange_with(server, back, VERIFIER).await
}

/// Signs in through `provider` as `code` and answers the token and the account's id.
async fn sign_in(server: &TestServer, provider: &str, code: &str) -> (Token, Id) {
    let (back, _) = oauth(server, provider, code, None).await;
    let (s, body) = exchange(server, &back).await;
    assert_eq!(s, StatusCode::OK, "{body} {back:?}");
    (
        body["token"].as_str().unwrap().to_owned(),
        body["user"]["id"].as_str().unwrap().to_owned(),
    )
}

fn error(back: &Back) -> &str {
    assert_eq!(back.len(), 1, "one key only: {back:?}");
    &back["error"][0]
}

/// A count of the account tables' rows.
async fn count(server: &TestServer, sql: &str) -> i64 {
    server.account_scalar(sql).await
}

// ------------------------------------------------------------------ ported from test_accounts.py

#[tokio::test]
async fn test_oauth_sign_in() {
    let server = TestServer::start_with(both).await;
    for who in ["ada", "bob", "eve"] {
        server.providers.person(who, &format!("{who}@example.com"));
    }
    assert_eq!(
        server.get("/api/server", None).await.1["oauth"],
        json!(["google", "github"])
    );
    // first person through Google becomes the admin
    let (back, state) = oauth(&server, "google", "ada", None).await;
    let (s, ada) = exchange(&server, &back).await;
    assert_eq!(s, StatusCode::OK, "{ada}");
    assert_eq!(ada["user"]["email"], "ada@example.com");
    assert_eq!(ada["user"]["is_server_admin"], true);
    let ada_token = ada["token"].as_str().unwrap();
    assert_eq!(
        server.get("/api/me", Some(ada_token)).await.0,
        StatusCode::OK
    );
    // the code and the state work once
    assert_eq!(exchange(&server, &back).await.0, StatusCode::BAD_REQUEST);
    let r = callback(
        &server,
        "google",
        &[("code", "ada"), ("state", state.as_str())],
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(location(&r), "");
    // the same person through GitHub lands in the same account (verified address matches)
    let (back, _) = oauth(&server, "github", "ada", None).await;
    assert_eq!(
        exchange(&server, &back).await.1["user"]["id"],
        ada["user"]["id"]
    );
    // a stranger needs an invite
    let (back, _) = oauth(&server, "github", "eve", None).await;
    assert_eq!(error(&back), "invite_required");
    let (_, org) = server
        .post("/api/orgs", Some(ada_token), json!({"name": "Robotics"}))
        .await;
    let org = org["id"].as_str().unwrap();
    let (_, inv) = server
        .post(
            &format!("/api/orgs/{org}/invites"),
            Some(ada_token),
            json!({"email": "bob@example.com"}),
        )
        .await;
    let (back, _) = oauth(&server, "google", "bob", inv["token"].as_str()).await;
    // a code is useless to a program that did not start the sign-in, and one wrong try burns it
    assert_eq!(
        exchange_with(&server, &back, OTHER_VERIFIER).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(exchange(&server, &back).await.0, StatusCode::BAD_REQUEST);
    let (bob, _) = sign_in(&server, "google", "bob").await;
    server.drained().await;
    let orgs = server.get("/api/orgs", Some(&bob)).await.1;
    let ids: Vec<&str> = orgs
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [org]);
    // a provider that refuses the code
    let (back, _) = oauth(&server, "google", "nobody", None).await;
    assert_eq!(error(&back), "provider_refused");
}

#[tokio::test]
async fn test_oauth_only_redirects_to_this_machine() {
    let server = TestServer::start_with(google).await;
    let c = challenge(VERIFIER);
    for bad in [
        "https://evil.example/cb",
        "http://evil.example:80/cb",
        "http://127.0.0.1/cb",
        "http://user@127.0.0.1:5000/cb",
        "myapp://cb",
    ] {
        let r = start(
            &server,
            "google",
            &[("redirect_uri", bad), ("code_challenge", c.as_str())],
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{bad}");
    }
    let ok = [
        ("redirect_uri", "http://127.0.0.1:5000/"),
        ("code_challenge", c.as_str()),
    ];
    assert_eq!(
        start(&server, "github", &ok).await.status(),
        StatusCode::NOT_FOUND
    ); // not set up
    let short = [
        ("redirect_uri", "http://127.0.0.1:5000/"),
        ("code_challenge", "short"),
    ];
    assert_eq!(
        start(&server, "google", &short).await.status(),
        StatusCode::BAD_REQUEST
    );
    let missing = [("redirect_uri", "http://127.0.0.1:5000/")];
    assert_eq!(
        start(&server, "google", &missing).await.status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
        start(&server, "google", &ok).await.status(),
        StatusCode::FOUND
    );
}

#[tokio::test]
async fn test_oauth_does_not_join_an_account_nobody_verified() {
    // Someone registers your address with their password and waits for you to arrive through Google.
    let server = TestServer::start_with(|s| {
        google(s);
        s.open_registration = true;
    })
    .await;
    server.providers.person("vic", "victim@example.com");
    server.providers.person("inv", "invited@example.com");
    let (admin, _) = server.register("ada@example.com").await;
    server
        .register_with("victim@example.com", "attacker's own")
        .await;
    let (back, _) = oauth(&server, "google", "vic", None).await;
    assert_eq!(error(&back), "account_exists_use_password");
    // an invite proves nothing either: whoever makes it holds the link and could register the
    // address themselves
    let (_, org) = server
        .post("/api/orgs", Some(&admin), json!({"name": "Robotics"}))
        .await;
    let org = org["id"].as_str().unwrap().to_owned();
    let (_, inv) = server
        .post(
            &format!("/api/orgs/{org}/invites"),
            Some(&admin),
            json!({"email": "invited@example.com"}),
        )
        .await;
    let (invited, invited_id) = server
        .register_invited("invited@example.com", None, inv["token"].as_str().unwrap())
        .await;
    let (back, _) = oauth(&server, "google", "inv", None).await;
    assert_eq!(error(&back), "account_exists_use_password");
    // the account's owner, signed in with the password, adds Google themselves
    let link = json!({"redirect_uri": REDIRECT, "code_challenge": challenge(VERIFIER),
        "current_password": PASSWORD});
    let browser = |token: Token, who: &'static str| {
        let (server, link) = (&server, link.clone());
        async move {
            let (s, body) = server
                .post("/api/auth/oauth/google/link", Some(&token), link)
                .await;
            assert_eq!(s, StatusCode::OK, "{body}");
            let state = query(body["url"].as_str().unwrap())["state"][0].clone();
            let r = callback(
                server,
                "google",
                &[("code", who), ("state", state.as_str())],
            )
            .await;
            query(&location(&r))
        }
    };
    let finish = |token: Token, back: Back, verifier: &'static str| {
        let server = &server;
        async move {
            server
                .post(
                    "/api/auth/oauth/link/finish",
                    Some(&token),
                    json!({"code": back["code"][0], "code_verifier": verifier}),
                )
                .await
        }
    };
    assert_eq!(
        server
            .post("/api/auth/oauth/google/link", None, link.clone())
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let mut wrong = link.clone();
    wrong["current_password"] = json!("wrong");
    // a stolen session alone cannot add a way in
    assert_eq!(
        server
            .post("/api/auth/oauth/google/link", Some(&invited), wrong)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let back = browser(invited.clone(), "inv").await;
    // a link code never signs anyone in
    assert_eq!(exchange(&server, &back).await.0, StatusCode::BAD_REQUEST);
    let back = browser(invited.clone(), "inv").await;
    // ... and only the account that started it can finish it
    assert_eq!(
        finish(admin.clone(), back, VERIFIER).await.0,
        StatusCode::BAD_REQUEST
    );
    let back = browser(invited.clone(), "inv").await;
    assert_eq!(
        finish(invited.clone(), back, OTHER_VERIFIER).await.0,
        StatusCode::BAD_REQUEST
    );
    let back = browser(invited.clone(), "inv").await;
    let (s, body) = finish(invited.clone(), back, VERIFIER).await;
    assert_eq!((s, &body["linked"]), (StatusCode::OK, &json!("google")));
    assert_eq!(
        server.get("/api/me/providers", Some(&invited)).await.1,
        json!({"providers": ["google"], "has_password": true})
    );
    // the provider vouched for the very address the account has
    assert_eq!(
        count(
            &server,
            &format!("SELECT COUNT(*) FROM users WHERE id = '{invited_id}' AND email_verified")
        )
        .await,
        1
    );
    // from now on Google signs them in
    let (back, _) = oauth(&server, "google", "inv", None).await;
    assert_eq!(exchange(&server, &back).await.1["user"]["id"], invited_id);

    // The trick this guards against: Mallory starts a link on HER account and gets the victim to
    // open the address. The victim completes Google in their browser - and nothing is attached to
    // Mallory's account.
    let (mallory, _) = server.register("mallory@example.com").await;
    let back = browser(mallory.clone(), "vic").await;
    assert!(back.contains_key("code"));
    assert_eq!(
        server.get("/api/me/providers", Some(&mallory)).await.1["providers"],
        json!([])
    );
    // the victim's own Google sign-in is still not Mallory's account
    let (back2, _) = oauth(&server, "google", "vic", None).await;
    assert_eq!(error(&back2), "account_exists_use_password");
    // a provider identity that already belongs to one account cannot be moved to another
    let back = browser(admin.clone(), "inv").await;
    assert_eq!(error(&back), "identity_in_use");
    // unlinking needs the password; the last way in cannot be removed
    assert_eq!(
        server
            .post("/api/me/providers/google/unlink", Some(&invited), json!({}))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        server
            .post(
                "/api/me/providers/google/unlink",
                Some(&invited),
                json!({"current_password": PASSWORD})
            )
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        server.get("/api/me/providers", Some(&invited)).await.1["providers"],
        json!([])
    );
}

#[tokio::test]
async fn test_an_account_with_only_a_provider_cannot_unlink_it() {
    let server = TestServer::start_custom(google, |s| s.clock = Clock::manual(T0)).await;
    server.providers.person("ada", "ada@example.com");
    let (token, _) = sign_in(&server, "google", "ada").await;
    assert_eq!(
        server.get("/api/me/providers", Some(&token)).await.1,
        json!({"providers": ["google"], "has_password": false})
    );
    assert_eq!(
        server
            .post("/api/me/providers/google/unlink", Some(&token), json!({}))
            .await
            .0,
        StatusCode::CONFLICT
    );
    // with no password to ask for, changing sign-in methods needs a recent sign-in instead
    let link = json!({"redirect_uri": REDIRECT, "code_challenge": challenge(VERIFIER)});
    assert_eq!(
        server
            .post("/api/auth/oauth/google/link", Some(&token), link.clone())
            .await
            .0,
        StatusCode::OK
    );
    server.state.clock.advance(3600.0);
    let (s, body) = server
        .post("/api/auth/oauth/google/link", Some(&token), link)
        .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    assert!(body["detail"].as_str().unwrap().contains("sign in again"));
    // ... and so does setting a first password: it would be a way round the rule above
    assert_eq!(
        server
            .patch(
                "/api/me",
                Some(&token),
                json!({"password": "attacker's own"})
            )
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let (s, _) = server
        .post(
            "/api/auth/login",
            None,
            json!({"email": "ada@example.com", "password": "attacker's own"}),
        )
        .await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    // a fresh sign-in may set one
    let (fresh, _) = sign_in(&server, "google", "ada").await;
    assert_eq!(
        server
            .patch(
                "/api/me",
                Some(&fresh),
                json!({"password": "my own password"})
            )
            .await
            .0,
        StatusCode::OK
    );
}

// ------------------------------------------------------------------ the redirect address

#[tokio::test]
async fn a_redirect_uri_off_this_machine_is_refused_without_redirecting() {
    let server = TestServer::start_with(google).await;
    let (admin, _) = server.register("ada@example.com").await;
    let c = challenge(VERIFIER);
    let long = format!("http://127.0.0.1:5000/{}", "a".repeat(3000));
    for bad in [
        "http://127.0.0.1.evil.com:5000/cb",
        "http://localhost@evil.com:5000/cb",
        "http://evil.com@localhost:5000/cb",
        "http://user:pw@127.0.0.1:5000/cb",
        "http://127.0.0.1:5000@evil.com/cb",
        "http://127.0.0.1:abc/cb",
        "http://127.0.0.1:/cb",
        "http://127.0.0.1:0/cb",
        "http://127.0.0.1:99999/cb",
        "http://127.0.0.1:5000/cb#fragment",
        "http://127.1:5000/cb",
        "http://0x7f000001:5000/cb",
        "http://[0:0::1]:5000/cb",
        "http://127.0.0.1:5000\\@evil.com/",
        "http://127.0.0.1:5000/a b",
        "http://127.0.0.1:5000/\r\nSet-Cookie: x=1",
        "javascript:alert(1)",
        "",
        &long,
    ] {
        let r = start(
            &server,
            "google",
            &[("redirect_uri", bad), ("code_challenge", c.as_str())],
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{bad}");
        assert_eq!(location(&r), "", "{bad}: no redirect");
        let (s, _) = server
            .post(
                "/api/auth/oauth/google/link",
                Some(&admin),
                json!({"redirect_uri": bad, "code_challenge": c, "current_password": PASSWORD}),
            )
            .await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{bad}");
    }
    for bad_challenge in [
        c.to_uppercase(),
        format!("{c}0"),
        "g".repeat(64),
        String::new(),
    ] {
        let r = start(
            &server,
            "google",
            &[
                ("redirect_uri", REDIRECT),
                ("code_challenge", bad_challenge.as_str()),
            ],
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{bad_challenge}");
    }
    assert_eq!(count(&server, "SELECT COUNT(*) FROM oauth_states").await, 0);
    assert_eq!(server.providers.calls(), 0);
}

#[tokio::test]
async fn the_loopback_address_keeps_its_query_and_the_answer_is_not_cached() {
    let server = TestServer::start_with(google).await;
    server.providers.person("ada", "ada@example.com");
    let c = challenge(VERIFIER);
    let r = start(
        &server,
        "google",
        &[
            ("redirect_uri", "http://LOCALHOST:5000/cb?app=1"),
            ("code_challenge", c.as_str()),
        ],
    )
    .await;
    let state = query(&location(&r))["state"][0].clone();
    let r = callback(
        &server,
        "google",
        &[("code", "ada"), ("state", state.as_str())],
    )
    .await;
    assert_eq!(r.status(), StatusCode::FOUND);
    assert_eq!(r.headers()["cache-control"], "no-store");
    assert_eq!(r.headers()["referrer-policy"], "no-referrer");
    let to = location(&r);
    assert!(
        to.starts_with("http://localhost:5000/cb?app=1&code="),
        "{to}"
    );
    // [::1] works too
    let (back, _) = oauth_to(
        &server,
        "google",
        "ada",
        None,
        "http://[::1]:5000/x",
        VERIFIER,
    )
    .await;
    assert!(back.contains_key("code"));
}

// ------------------------------------------------------------------ states and codes

#[tokio::test]
async fn a_state_expires_and_expired_states_are_cleared() {
    let server = TestServer::start_custom(google, |s| s.clock = Clock::manual(T0)).await;
    server.providers.person("ada", "ada@example.com");
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    let first = query(&location(&start(&server, "google", &params).await))["state"][0].clone();
    start(&server, "google", &params).await;
    server.state.clock.advance(600.5);
    let r = callback(
        &server,
        "google",
        &[("code", "ada"), ("state", first.as_str())],
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(location(&r), "");
    assert_eq!(server.providers.calls(), 0, "the provider is not asked");
    // a new sign-in clears the expired ones
    let fresh = query(&location(&start(&server, "google", &params).await))["state"][0].clone();
    assert_eq!(count(&server, "SELECT COUNT(*) FROM oauth_states").await, 1);
    server.state.clock.advance(599.0);
    let r = callback(
        &server,
        "google",
        &[("code", "ada"), ("state", fresh.as_str())],
    )
    .await;
    assert!(query(&location(&r)).contains_key("code"));
}

#[tokio::test]
async fn a_state_is_for_its_own_provider_and_is_stored_hashed() {
    let server = TestServer::start_with(both).await;
    server.providers.person("ada", "ada@example.com");
    let c = challenge(VERIFIER);
    let r = start(
        &server,
        "google",
        &[("redirect_uri", REDIRECT), ("code_challenge", c.as_str())],
    )
    .await;
    let state = query(&location(&r))["state"][0].clone();
    let stored = count(
        &server,
        &format!(
            "SELECT COUNT(*) FROM oauth_states WHERE state_hash = '{}'",
            hex::encode(Sha256::digest(state.as_bytes()))
        ),
    )
    .await;
    assert_eq!(stored, 1);
    // GitHub's callback does not take Google's state (which stays for Google)
    let r = callback(
        &server,
        "github",
        &[("code", "ada"), ("state", state.as_str())],
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let r = callback(
        &server,
        "google",
        &[("code", "ada"), ("state", state.as_str())],
    )
    .await;
    assert!(query(&location(&r)).contains_key("code"));
    // no state, an unknown one, a huge one
    for params in [
        vec![("code", "ada")],
        vec![("code", "ada"), ("state", "nonsense")],
        vec![("code", "ada"), ("state", &*"s".repeat(10_000))],
    ] {
        let r = callback(&server, "google", &params).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let body: Value = r.json().await.unwrap();
        assert_eq!(
            body["detail"],
            "this sign-in has expired; start again from the app"
        );
    }
}

#[tokio::test]
async fn a_login_code_is_used_once_expires_and_needs_its_own_verifier() {
    let server = TestServer::start_custom(google, |s| {
        s.clock = Clock::manual(T0);
    })
    .await;
    server.providers.person("ada", "ada@example.com");
    sign_in(&server, "google", "ada").await;

    // expires after two minutes, and is gone once presented
    let (back, _) = oauth(&server, "google", "ada", None).await;
    server.state.clock.advance(120.5);
    let (s, body) = exchange(&server, &back).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["detail"],
        "this code is not valid any more; sign in again"
    );

    // stored hashed
    let (back, _) = oauth(&server, "google", "ada", None).await;
    let hash = hex::encode(Sha256::digest(back["code"][0].as_bytes()));
    assert_eq!(
        count(
            &server,
            &format!("SELECT COUNT(*) FROM login_codes WHERE code_hash = '{hash}'")
        )
        .await,
        1
    );
    // a malformed verifier is refused before the code is touched
    let (s, _) = exchange_with(&server, &back, &"v".repeat(42)).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let (s, _) = exchange_with(&server, &back, &"v".repeat(201)).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(exchange(&server, &back).await.0, StatusCode::OK);
    assert_eq!(count(&server, "SELECT COUNT(*) FROM login_codes").await, 0);

    // the verifier of another sign-in does not work, and uses the code up
    let (mine, _) = oauth(&server, "google", "ada", None).await;
    let (theirs, _) = oauth_to(&server, "google", "ada", None, REDIRECT, OTHER_VERIFIER).await;
    let (s, body) = exchange_with(&server, &mine, OTHER_VERIFIER).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["detail"],
        "this code was issued to another app; sign in again"
    );
    assert_eq!(exchange(&server, &mine).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(
        exchange_with(&server, &theirs, OTHER_VERIFIER).await.0,
        StatusCode::OK
    );
    // hostile bodies
    for body in [
        json!({"code": "x".repeat(300), "code_verifier": VERIFIER}),
        json!({"code": 5, "code_verifier": VERIFIER}),
        json!({"code_verifier": VERIFIER}),
        json!({"code": "x"}),
    ] {
        let (s, _) = server.post("/api/auth/exchange", None, body.clone()).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_exchanges_of_one_code_at_once_make_one_session() {
    let server = TestServer::start_with(google).await;
    server.providers.person("ada", "ada@example.com");
    let (_, ada) = sign_in(&server, "google", "ada").await;
    let sessions = format!("SELECT COUNT(*) FROM sessions WHERE user_id = '{ada}'");
    for round in 1..=10 {
        let (back, _) = oauth(&server, "google", "ada", None).await;
        let (a, b) = tokio::join!(exchange(&server, &back), exchange(&server, &back));
        let mut statuses = [a.0, b.0];
        statuses.sort();
        assert_eq!(
            statuses,
            [StatusCode::OK, StatusCode::BAD_REQUEST],
            "round {round}"
        );
        assert_eq!(count(&server, &sessions).await, 1 + round);
    }
}

// ------------------------------------------------------------------ what the loopback hears

/// Admits members when invites are made (the first `allow` calls), then refuses.
struct SeatsRunOut(Mutex<usize>);

#[async_trait]
impl Extensions for SeatsRunOut {
    async fn may_add_member(
        &self,
        _ctx: &oswx_server::ext::Context,
        _org: &Id,
        _current: usize,
    ) -> Result<(), oswx_server::ext::Refusal> {
        let mut left = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if *left == 0 {
            return Err("no seats".into());
        }
        *left -= 1;
        Ok(())
    }
}

#[tokio::test]
async fn every_error_code_reaches_the_loopback_address() {
    let server =
        TestServer::start_custom(both, |s| s.ext = Arc::new(SeatsRunOut(Mutex::new(1)))).await;
    let p = &server.providers;
    for who in ["ada", "eve", "pwd", "seat"] {
        p.person(who, &format!("{who}@example.com"));
    }
    p.person_with("unverified", "unverified@example.com", false);
    let c = challenge(VERIFIER);
    let (ada, ada_id) = sign_in(&server, "google", "ada").await;

    // cancelled: the person said no at the provider, or nothing came back
    for params in [vec![("error", "access_denied")], vec![], vec![("code", "")]] {
        let r = start(
            &server,
            "google",
            &[("redirect_uri", REDIRECT), ("code_challenge", c.as_str())],
        )
        .await;
        let state = query(&location(&r))["state"][0].clone();
        let mut params = params.clone();
        params.push(("state", state.as_str()));
        let r = callback(&server, "google", &params).await;
        assert_eq!(error(&query(&location(&r))), "cancelled", "{params:?}");
    }
    // a provider's own error code is passed through; anything else is not
    for (sent, heard) in [
        ("temporarily_unavailable", "temporarily_unavailable"),
        ("x&code=forged", "provider_refused"),
        ("Server Error", "provider_refused"),
    ] {
        let r = start(
            &server,
            "google",
            &[("redirect_uri", REDIRECT), ("code_challenge", c.as_str())],
        )
        .await;
        let state = query(&location(&r))["state"][0].clone();
        let r = callback(
            &server,
            "google",
            &[("error", sent), ("code", "ada"), ("state", state.as_str())],
        )
        .await;
        assert_eq!(error(&query(&location(&r))), heard, "{sent}");
    }
    // provider_refused: a code the provider does not know, or one too long to be real
    let (back, _) = oauth(&server, "google", "nobody", None).await;
    assert_eq!(error(&back), "provider_refused");
    let calls = p.calls();
    let (back, _) = oauth(&server, "google", &"x".repeat(5000), None).await;
    assert_eq!(error(&back), "provider_refused");
    assert_eq!(p.calls(), calls, "not sent to the provider");
    // provider_unreachable
    p.unreachable(true);
    let (back, _) = oauth(&server, "google", "ada", None).await;
    assert_eq!(error(&back), "provider_unreachable");
    p.unreachable(false);
    // no_verified_email, through Google and through GitHub (only unverified addresses)
    for provider in ["google", "github"] {
        let (back, _) = oauth(&server, provider, "unverified", None).await;
        assert_eq!(error(&back), "no_verified_email", "{provider}");
    }
    // invite_required
    let (back, _) = oauth(&server, "google", "eve", None).await;
    assert_eq!(error(&back), "invite_required");
    // account_exists_use_password
    let (s, inv) = server
        .post("/api/orgs", Some(&ada), json!({"name": "Robotics"}))
        .await;
    assert_eq!(s, StatusCode::CREATED);
    let org = inv["id"].as_str().unwrap().to_owned();
    let (s, inv) = server
        .post(&format!("/api/orgs/{org}/invites"), Some(&ada), json!({}))
        .await;
    assert_eq!(s, StatusCode::CREATED, "{inv}");
    let invite = inv["token"].as_str().unwrap().to_owned();
    server
        .account_sql(&format!(
            "INSERT INTO users (id, email, name, password_hash, is_server_admin, disabled, \
             email_verified, created_at, deleted_at) VALUES ('{}', 'pwd@example.com', 'pwd', \
             'scrypt$x', FALSE, FALSE, FALSE, 0, NULL)",
            "p".repeat(32)
        ))
        .await;
    let (back, _) = oauth(&server, "google", "pwd", None).await;
    assert_eq!(error(&back), "account_exists_use_password");
    // not_allowed: the seat hook refuses (it allowed only the invite itself); nothing is created
    let (back, _) = oauth(&server, "google", "seat", Some(&invite)).await;
    assert_eq!(error(&back), "not_allowed");
    assert_eq!(
        count(
            &server,
            "SELECT COUNT(*) FROM users WHERE email = 'seat@example.com'"
        )
        .await,
        0
    );
    assert_eq!(
        server
            .scalar::<i64>("SELECT COUNT(*) FROM invites WHERE accepted_by IS NULL")
            .await,
        1
    );
    // (identity_in_use: test_oauth_does_not_join_an_account_nobody_verified, through the API)
    // account_disabled: a disabled account with a provider identity cannot sign in
    let (back, _) = oauth(&server, "google", "ada", None).await; // (a code from before)
    server
        .account_sql(&format!(
            "UPDATE users SET disabled = TRUE WHERE id = '{ada_id}'"
        ))
        .await;
    let (late, _) = oauth(&server, "google", "ada", None).await;
    assert_eq!(error(&late), "account_disabled");
    let (s, body) = exchange(&server, &back).await;
    assert_eq!(
        (s, &body["detail"]),
        (StatusCode::FORBIDDEN, &json!("this account is disabled"))
    );
    // (also through GitHub, which matches the address)
    let (late, _) = oauth(&server, "github", "ada", None).await;
    assert_eq!(error(&late), "account_disabled");
}

#[tokio::test]
async fn a_provider_that_answers_a_code_with_someone_else_is_believed_each_time() {
    let server = TestServer::start_with(|s| {
        google(s);
        s.open_registration = true;
    })
    .await;
    server
        .providers
        .answer("code-1", "ada", "ada@example.com", true);
    let (_, ada) = sign_in(&server, "google", "code-1").await;
    // the same code, replayed to the provider later, now answers for Bob
    server
        .providers
        .answer("code-1", "bob", "bob@example.com", true);
    let (back, _) = oauth(&server, "google", "code-1", None).await;
    let (s, body) = exchange(&server, &back).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["user"]["email"], "bob@example.com");
    assert_ne!(body["user"]["id"], ada);
}

// ------------------------------------------------------------------ accounts made through a provider

#[tokio::test]
async fn the_first_account_made_through_a_provider_is_the_admin_with_a_confirmed_address() {
    let server = TestServer::start_with(google).await;
    server.providers.person("ada", "Ada@Example.com");
    let (token, id) = sign_in(&server, "google", "ada").await;
    let me = server.get("/api/me", Some(&token)).await.1;
    assert_eq!(
        me,
        json!({"id": id, "email": "ada@example.com", "name": "ada", "is_server_admin": true})
    );
    assert_eq!(
        count(
            &server,
            "SELECT COUNT(*) FROM users WHERE email_verified AND password_hash IS NULL"
        )
        .await,
        1
    );
    assert_eq!(
        server.get("/api/server", None).await.1["registration"],
        "invite"
    );
    // the next one is not
    server.providers.person("bob", "bob@example.com");
    let (back, _) = oauth(&server, "google", "bob", None).await;
    assert_eq!(error(&back), "invite_required");
}

#[tokio::test]
async fn an_invite_carried_through_a_provider_gives_its_roles_once() {
    let server = TestServer::start_with(both).await;
    let w = common::World::new(&server).await.unwrap();
    server.providers.person("bob", "bob@example.com");
    server.providers.person("cat", "cat@example.com");
    let (s, inv) = server
        .post(
            &format!("/api/orgs/{}/invites", w.org),
            Some(&w.admin),
            json!({"role": "admin", "projects": [{"project_id": w.project, "role": "viewer"}]}),
        )
        .await;
    assert_eq!(s, StatusCode::CREATED);
    let invite = inv["token"].as_str().unwrap();
    // stored only as its hash while the sign-in is away
    let r = start(
        &server,
        "github",
        &[
            ("redirect_uri", REDIRECT),
            ("code_challenge", challenge(VERIFIER).as_str()),
            ("invite", invite),
        ],
    )
    .await;
    assert_eq!(
        count(
            &server,
            &format!(
                "SELECT COUNT(*) FROM oauth_states WHERE invite = '{}'",
                hex::encode(Sha256::digest(invite.as_bytes()))
            )
        )
        .await,
        1
    );
    let state = query(&location(&r))["state"][0].clone();
    let r = callback(
        &server,
        "github",
        &[("code", "bob"), ("state", state.as_str())],
    )
    .await;
    let (s, bob) = exchange(&server, &query(&location(&r))).await;
    assert_eq!(s, StatusCode::OK, "{bob}");
    let bob = bob["token"].as_str().unwrap();
    // (A split server's list is the directory's index.)
    server.drained().await;
    let orgs = server.get("/api/orgs", Some(bob)).await.1;
    assert_eq!(orgs[0]["role"], "admin");
    // (an organisation admin owns every project; the grant is kept as given)
    assert_eq!(
        server
            .scalar::<i64>(&format!(
                "SELECT COUNT(*) FROM project_members WHERE project_id = '{}' AND role = 'viewer'",
                w.project
            ))
            .await,
        1
    );
    // used up
    let (back, _) = oauth(&server, "google", "cat", Some(invite)).await;
    assert_eq!(error(&back), "invite_required");
}

#[tokio::test]
async fn an_unconfigured_or_unknown_provider_is_404() {
    let server = TestServer::start_with(google).await;
    let (admin, _) = server.register("ada@example.com").await;
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    for provider in ["github", "facebook", "Google"] {
        assert_eq!(
            start(&server, provider, &params).await.status(),
            StatusCode::NOT_FOUND
        );
        let r = callback(&server, provider, &[("code", "x"), ("state", "y")]).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        let (s, _) = server
            .post(
                &format!("/api/auth/oauth/{provider}/link"),
                Some(&admin),
                json!({"redirect_uri": REDIRECT, "code_challenge": c, "current_password": PASSWORD}),
            )
            .await;
        assert_eq!(s, StatusCode::NOT_FOUND);
    }
    // a server with none set up
    let bare = TestServer::start().await;
    assert_eq!(
        start(&bare, "google", &params).await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(count(&server, "SELECT COUNT(*) FROM oauth_states").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hanging_provider_is_unreachable_in_time_and_holds_no_writer() {
    let server = TestServer::start_with(google).await;
    server.providers.person("ada", "ada@example.com");
    server.providers.set_timeout(Duration::from_millis(1500));
    server.providers.hang(true);
    let c = challenge(VERIFIER);
    let r = start(
        &server,
        "google",
        &[("redirect_uri", REDIRECT), ("code_challenge", c.as_str())],
    )
    .await;
    let state = query(&location(&r))["state"][0].clone();
    let url = server.url("/api/auth/oauth/google/callback");
    let began = Instant::now();
    let waiting = tokio::spawn(async move {
        browser()
            .get(url)
            .query(&[("code", "ada"), ("state", state.as_str())])
            .send()
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    // another write goes through while the provider is being waited for
    let written =
        tokio::time::timeout(Duration::from_secs(1), server.register("bob@example.com")).await;
    assert!(written.is_ok(), "a write waited for the provider");
    assert!(!waiting.is_finished());
    let r = waiting.await.unwrap();
    let elapsed = began.elapsed();
    assert_eq!(error(&query(&location(&r))), "provider_unreachable");
    assert!(elapsed >= Duration::from_millis(1400), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
}

#[tokio::test]
async fn start_is_limited_per_client_and_exchange_is_not() {
    let server = TestServer::start_with(google).await;
    server.providers.person("ada", "ada@example.com");
    // Codes are 256 bits and used once: junk exchanges and finishes block nobody.
    let junk = json!({"code": "guess", "code_verifier": VERIFIER});
    for _ in 0..100 {
        let (s, _) = server.post("/api/auth/exchange", None, junk.clone()).await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
    }
    let (token, _) = sign_in(&server, "google", "ada").await;
    for _ in 0..100 {
        let (s, _) = server
            .post("/api/auth/oauth/link/finish", Some(&token), junk.clone())
            .await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
    }
    // start and link share 600 per ten minutes per client address (one was the sign-in above)
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    for _ in 0..598 {
        assert_eq!(
            start(&server, "google", &params).await.status(),
            StatusCode::FOUND
        );
    }
    let link = json!({"redirect_uri": REDIRECT, "code_challenge": c});
    let (s, _) = server
        .post("/api/auth/oauth/google/link", Some(&token), link.clone())
        .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(
        start(&server, "google", &params).await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let (s, _) = server
        .post("/api/auth/oauth/google/link", Some(&token), link)
        .await;
    assert_eq!(s, StatusCode::TOO_MANY_REQUESTS);
    // exchanges still go through
    let (s, _) = server.post("/api/auth/exchange", None, junk).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn o1_is_shared_by_two_nodes_and_says_how_long() {
    if !common::on_postgres() {
        return;
    }
    // a manual clock (shared by the second node), 40 s into a 60 s bucket: the wait is exact
    let first = TestServer::start_custom(google, |s| s.clock = Clock::manual(T0 + 40.0)).await;
    let second = first.second_node(|_| {}).await;
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    // one client address, 300 starts on each node: 600, the whole budget
    for _ in 0..300 {
        for server in [&first, &second] {
            assert_eq!(
                start(server, "google", &params).await.status(),
                StatusCode::FOUND
            );
        }
    }
    // all 600 are in one bucket: it leaves the window at T0 + 60 + 600, 620 s after now
    for server in [&first, &second] {
        let r = start(server, "google", &params).await;
        assert_eq!(r.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(r.headers().get("retry-after").unwrap(), "620");
    }
}

#[tokio::test]
async fn a_failing_limit_check_refuses_a_start_without_redirecting() {
    let (server, flaky) = TestServer::start_flaky(google).await;
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    flaky.fail_rate_counts(true);
    let r = start(&server, "google", &params).await;
    assert!(r.status().is_server_error(), "{}", r.status());
    assert!(r.headers().get("location").is_none());
    // and it recovers
    flaky.fail_rate_counts(false);
    assert_eq!(
        start(&server, "google", &params).await.status(),
        StatusCode::FOUND
    );
}

#[tokio::test]
async fn o1_ignores_a_forged_client_address() {
    let server = TestServer::start_with(|s| {
        google(s);
        s.trusted_proxies = Vec::new();
    })
    .await;
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    // no cluster secret: the header names nobody, so the 601st start is refused whatever it claims
    let forged = |n: usize| {
        browser()
            .get(server.url("/api/auth/oauth/google/start"))
            .query(&params)
            .header(
                "x-oswx-client-address",
                format!("198.51.{}.{}", n / 250, n % 250 + 1),
            )
            .send()
    };
    for n in 0..600 {
        assert_eq!(forged(n).await.unwrap().status(), StatusCode::FOUND, "{n}");
    }
    let r = forged(600).await.unwrap();
    assert_eq!(r.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(r.headers().get("retry-after").is_some());
}

#[tokio::test]
async fn a_store_error_after_the_state_is_taken_still_goes_back_to_the_app() {
    let server = TestServer::start_with(|s| {
        google(s);
        s.open_registration = true;
    })
    .await;
    server.providers.person("ada", "ada@example.com");
    let (admin, _) = server.register("bob@example.com").await;
    // Every insert of a login code fails in the database, each database in its own words.
    if common::on_postgres() {
        server
            .account_sql(
                "CREATE FUNCTION no_codes() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$",
            )
            .await;
        server
            .account_sql(
                "CREATE TRIGGER no_codes BEFORE INSERT ON login_codes \
                 FOR EACH ROW EXECUTE FUNCTION no_codes()",
            )
            .await;
    } else {
        server
            .account_sql(
                "CREATE TRIGGER no_codes BEFORE INSERT ON login_codes \
                 BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
            )
            .await;
    }
    // a sign-in
    let (back, _) = oauth(&server, "google", "ada", None).await;
    assert_eq!(error(&back), "server_error");
    // ... rolled back: no account was made
    assert_eq!(
        count(
            &server,
            "SELECT COUNT(*) FROM users WHERE email = 'ada@example.com'"
        )
        .await,
        0
    );
    // a link
    let (s, body) = server
        .post(
            "/api/auth/oauth/google/link",
            Some(&admin),
            json!({"redirect_uri": REDIRECT, "code_challenge": challenge(VERIFIER),
                "current_password": PASSWORD}),
        )
        .await;
    assert_eq!(s, StatusCode::OK);
    let state = query(body["url"].as_str().unwrap())["state"][0].clone();
    let r = callback(
        &server,
        "google",
        &[("code", "ada"), ("state", state.as_str())],
    )
    .await;
    assert_eq!(r.status(), StatusCode::FOUND);
    assert_eq!(error(&query(&location(&r))), "server_error");
}

#[tokio::test]
async fn hostile_finish_and_unlink_bodies_are_refused() {
    let server = TestServer::start_with(google).await;
    server.providers.person("ada", "ada@example.com");
    let (token, _) = sign_in(&server, "google", "ada").await;
    for body in [
        json!({"code": "x", "code_verifier": "v".repeat(42)}),
        json!({"code": "x", "code_verifier": "v".repeat(201)}),
        json!({"code": "x".repeat(300), "code_verifier": VERIFIER}),
        json!({"code": 5, "code_verifier": VERIFIER}),
        json!({"code": "x", "code_verifier": ["v"]}),
        json!({"code_verifier": VERIFIER}),
        json!({"code": "x"}),
    ] {
        let (s, _) = server
            .post("/api/auth/oauth/link/finish", Some(&token), body.clone())
            .await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    }
    for body in [
        json!({"current_password": "p".repeat(1025)}),
        json!({"current_password": 5}),
        json!({"current_password": {"a": 1}}),
    ] {
        let (s, _) = server
            .post(
                "/api/me/providers/google/unlink",
                Some(&token),
                body.clone(),
            )
            .await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    }
    // a provider the account does not have
    let (s, body) = server
        .post("/api/me/providers/github/unlink", Some(&token), json!({}))
        .await;
    assert_eq!(
        (s, &body["detail"]),
        (StatusCode::NOT_FOUND, &json!("not linked"))
    );
    assert_eq!(
        server.get("/api/me/providers", Some(&token)).await.1["providers"],
        json!(["google"])
    );
}

#[tokio::test]
async fn a_link_whose_account_was_disabled_meanwhile_is_account_disabled() {
    let server = TestServer::start_with(google).await;
    server.providers.person("zed", "zed@example.com");
    let (admin, admin_id) = server.register("ada@example.com").await;
    let (s, body) = server
        .post(
            "/api/auth/oauth/google/link",
            Some(&admin),
            json!({"redirect_uri": REDIRECT, "code_challenge": challenge(VERIFIER),
                "current_password": PASSWORD}),
        )
        .await;
    assert_eq!(s, StatusCode::OK);
    server
        .account_sql(&format!(
            "UPDATE users SET disabled = TRUE WHERE id = '{admin_id}'"
        ))
        .await;
    let state = query(body["url"].as_str().unwrap())["state"][0].clone();
    let r = callback(
        &server,
        "google",
        &[("code", "zed"), ("state", state.as_str())],
    )
    .await;
    assert_eq!(error(&query(&location(&r))), "account_disabled");
    assert_eq!(count(&server, "SELECT COUNT(*) FROM login_codes").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_callbacks_with_one_state_at_once_proceed_once() {
    let server = TestServer::start_with(google).await;
    server.providers.person("ada", "ada@example.com");
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    for round in 0..10 {
        let r = start(&server, "google", &params).await;
        let state = query(&location(&r))["state"][0].clone();
        let back = [("code", "ada"), ("state", state.as_str())];
        let (a, b) = tokio::join!(
            callback(&server, "google", &back),
            callback(&server, "google", &back)
        );
        let mut statuses = [a.status(), b.status()];
        statuses.sort();
        assert_eq!(
            statuses,
            [StatusCode::FOUND, StatusCode::BAD_REQUEST],
            "round {round}"
        );
    }
    assert_eq!(count(&server, "SELECT COUNT(*) FROM users").await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_first_sign_ins_at_once_make_one_admin() {
    let server = TestServer::start_with(google).await;
    server.providers.person("ada", "ada@example.com");
    server.providers.person("bob", "bob@example.com");
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    let mut states = Vec::new();
    for _ in 0..2 {
        let r = start(&server, "google", &params).await;
        states.push(query(&location(&r))["state"][0].clone());
    }
    let ada = [("code", "ada"), ("state", states[0].as_str())];
    let bob = [("code", "bob"), ("state", states[1].as_str())];
    let (a, b) = tokio::join!(
        callback(&server, "google", &ada),
        callback(&server, "google", &bob)
    );
    let mut outcomes: Vec<String> = [a, b]
        .iter()
        .map(|r| {
            let back = query(&location(r));
            if back.contains_key("code") {
                "code".to_owned()
            } else {
                error(&back).to_owned()
            }
        })
        .collect();
    outcomes.sort();
    assert_eq!(outcomes, ["code", "invite_required"]);
    assert_eq!(
        count(&server, "SELECT COUNT(*) FROM users WHERE is_server_admin").await,
        1
    );
    assert_eq!(count(&server, "SELECT COUNT(*) FROM users").await, 1);
}

#[tokio::test]
async fn link_finish_refuses_an_identity_taken_meanwhile_and_uses_the_code_up() {
    let server = TestServer::start_with(|s| {
        google(s);
        s.open_registration = true;
    })
    .await;
    server.providers.person("zed", "zed@example.com");
    let (admin, _) = server.register("ada@example.com").await;
    let (s, body) = server
        .post(
            "/api/auth/oauth/google/link",
            Some(&admin),
            json!({"redirect_uri": REDIRECT, "code_challenge": challenge(VERIFIER),
                "current_password": PASSWORD}),
        )
        .await;
    assert_eq!(s, StatusCode::OK);
    let state = query(body["url"].as_str().unwrap())["state"][0].clone();
    let r = callback(
        &server,
        "google",
        &[("code", "zed"), ("state", state.as_str())],
    )
    .await;
    let back = query(&location(&r));
    // meanwhile Zed signs up with that Google account
    sign_in(&server, "google", "zed").await;
    let finish = json!({"code": back["code"][0], "code_verifier": VERIFIER});
    let (s, _) = server
        .post("/api/auth/oauth/link/finish", Some(&admin), finish.clone())
        .await;
    assert_eq!(s, StatusCode::CONFLICT);
    let (s, _) = server
        .post("/api/auth/oauth/link/finish", Some(&admin), finish)
        .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert_eq!(
        server.get("/api/me/providers", Some(&admin)).await.1["providers"],
        json!([])
    );
}

/// Keeps every event.
#[derive(Default)]
struct Events(Mutex<Vec<Event>>);

struct Recording(Arc<Events>);

#[async_trait]
impl Extensions for Recording {
    async fn on_event(&self, delivery: &oswx_server::ext::Delivery) -> anyhow::Result<()> {
        let event = &delivery.event;
        self.0
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event.clone());
        Ok(())
    }
}

#[tokio::test]
async fn sign_ins_links_and_unlinks_are_events() {
    let events = Arc::new(Events::default());
    let kept = events.clone();
    let server = TestServer::start_custom(both, |s| s.ext = Arc::new(Recording(kept))).await;
    server.providers.person("ada", "ada@example.com");
    let (token, ada) = sign_in(&server, "google", "ada").await;
    sign_in(&server, "github", "ada").await;
    let (s, _) = server
        .post("/api/me/providers/github/unlink", Some(&token), json!({}))
        .await;
    assert_eq!(s, StatusCode::NO_CONTENT);
    server.drained().await;
    let got = events.0.lock().unwrap().clone();
    let user = || ada.clone();
    assert_eq!(
        got,
        [
            Event::RegisteredWithProvider {
                user: user(),
                provider: "google".into()
            },
            Event::SignedInWithProvider { user: user() },
            Event::ProviderLinked {
                user: user(),
                provider: "github".into()
            },
            Event::SignedInWithProvider { user: user() },
            Event::ProviderUnlinked {
                user: user(),
                provider: "github".into()
            },
        ]
    );
    assert_eq!(
        server.get("/api/me/providers", Some(&token)).await.1["providers"],
        json!(["google"])
    );
}

#[tokio::test]
async fn states_codes_verifiers_tokens_and_addresses_are_never_logged() {
    let logs = LogCapture::start();
    let server = TestServer::start_with(|s| {
        google(s);
        s.open_registration = true;
    })
    .await;
    let code = "provider-code-8c1f2e";
    let email = "ada.secret@example.com";
    server.providers.person(code, email);
    let (back, state) = oauth(&server, "google", code, None).await;
    let login_code = back["code"][0].clone();
    let (s, body) = exchange(&server, &back).await;
    assert_eq!(s, StatusCode::OK);
    let token = body["token"].as_str().unwrap().to_owned();
    let id = body["user"]["id"].as_str().unwrap().to_owned();
    // a wrong verifier, a link and its finish, an error
    let (wrong, wrong_state) = oauth(&server, "google", code, None).await;
    exchange_with(&server, &wrong, OTHER_VERIFIER).await;
    let (_, link) = server
        .post(
            "/api/auth/oauth/google/link",
            Some(&token),
            json!({"redirect_uri": REDIRECT, "code_challenge": challenge(VERIFIER)}),
        )
        .await;
    let link_state = query(link["url"].as_str().unwrap())["state"][0].clone();
    let r = callback(
        &server,
        "google",
        &[("code", code), ("state", link_state.as_str())],
    )
    .await;
    let link_code = query(&location(&r))["code"][0].clone();
    server
        .post(
            "/api/auth/oauth/link/finish",
            Some(&token),
            json!({"code": link_code, "code_verifier": VERIFIER}),
        )
        .await;
    oauth(&server, "google", "nobody", None).await;
    assert!(
        logs.text().contains("browser sign-in code issued") && logs.text().contains(&id),
        "the capture works: {}",
        logs.text()
    );
    logs.assert_never_logged(&[
        code,
        email,
        &state,
        &wrong_state,
        &link_state,
        &login_code,
        &wrong["code"][0],
        &link_code,
        VERIFIER,
        OTHER_VERIFIER,
        &token,
        "at-provider-code",
    ]);
}

// ------------------------------------------------------------------ Task 16: PostgreSQL

/// One person, two browsers, a first sign-in in both at the same moment: both transactions find
/// no account and make one. The second meets the first's address (or identity) at its insert,
/// and tries again: it signs in to the account the first made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_first_sign_ins_of_one_person_at_once_make_one_account() {
    let server = TestServer::start_with(|s| {
        google(s);
        s.open_registration = true;
    })
    .await;
    server.register("first@example.com").await;
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    for round in 0..8 {
        let who = format!("p{round}");
        server.providers.person(&who, &format!("{who}@example.com"));
        let mut states = Vec::new();
        for _ in 0..2 {
            let r = start(&server, "google", &params).await;
            states.push(query(&location(&r))["state"][0].clone());
        }
        let one = [("code", who.as_str()), ("state", states[0].as_str())];
        let two = [("code", who.as_str()), ("state", states[1].as_str())];
        let (a, b) = tokio::join!(
            callback(&server, "google", &one),
            callback(&server, "google", &two)
        );
        for r in [a, b] {
            let back = query(&location(&r));
            assert!(back.contains_key("code"), "round {round}: {back:?}");
        }
        assert_eq!(
            count(
                &server,
                &format!("SELECT COUNT(*) FROM users WHERE email = '{who}@example.com'")
            )
            .await,
            1,
            "round {round}"
        );
    }
    assert_eq!(
        count(&server, "SELECT COUNT(*) FROM oauth_identities").await,
        8
    );
}

/// An account being deleted while a provider sign-in attaches to it: the deletion holds the account
/// (parked as it erases it), the sign-in finds the account by its address and waits for it in
/// `attach` (`lock_user`), and then sees it gone: no code, no identity on a deleted account. On
/// SQLite the sign-in's transaction waits for the deletion's before it begins, and finds no such
/// account at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sign_in_that_attaches_to_an_account_being_deleted_waits_for_it_and_gets_no_code() {
    let (server, flaky) = TestServer::start_flaky(google).await;
    let (token, ada) = server.register("ada@example.com").await;
    server.providers.person("ada", "ada@example.com");
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    let r = start(&server, "google", &params).await;
    let state = query(&location(&r))["state"][0].clone();
    let server = Arc::new(server);
    // The deletion holds the account's lock, parked just before it erases it.
    flaky.erase_gate.shut();
    let deletion = {
        let (server, token) = (server.clone(), token.clone());
        tokio::spawn(async move {
            server
                .call(
                    reqwest::Method::DELETE,
                    "/api/me",
                    Some(&token),
                    Some(json!({"current_password": PASSWORD})),
                )
                .await
                .0
        })
    };
    tokio::time::timeout(Duration::from_secs(10), flaky.erase_gate.until_waiting(1))
        .await
        .expect("the deletion holds the account");
    let signing_in = {
        let server = server.clone();
        tokio::spawn(async move {
            let r = callback(
                &server,
                "google",
                &[("code", "ada"), ("state", state.as_str())],
            )
            .await;
            query(&location(&r))
        })
    };
    // (Long enough for the sign-in to reach the account's lock, or the writer on SQLite.)
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!signing_in.is_finished(), "the sign-in did not wait");
    flaky.erase_gate.open();
    assert_eq!(deletion.await.unwrap(), StatusCode::NO_CONTENT);
    let back = signing_in.await.unwrap();
    assert!(!back.contains_key("code"), "{back:?}");
    let expected = if common::on_postgres() {
        "account_disabled"
    } else {
        "invite_required"
    };
    assert_eq!(error(&back), expected);
    let attached = format!("SELECT COUNT(*) FROM oauth_identities WHERE user_id = '{ada}'");
    assert_eq!(count(&server, &attached).await, 0);
}

/// A sign-in whose every try meets a taken key: after the last try the app is told
/// `server_error` on its loopback address (not a 500 page), and nothing is kept.
#[tokio::test]
async fn a_sign_in_that_meets_a_taken_key_on_every_try_ends_in_server_error() {
    let (server, flaky) = TestServer::start_flaky(google).await;
    server.register("ada@example.com").await;
    server.providers.person("ada", "ada@example.com");
    flaky.duplicate_identity_inserts(true);
    let logs = LogCapture::start();
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    let r = start(&server, "google", &params).await;
    let state = query(&location(&r))["state"][0].clone();
    let r = callback(
        &server,
        "google",
        &[("code", "ada"), ("state", state.as_str())],
    )
    .await;
    let back = location(&r);
    assert!(back.starts_with(REDIRECT), "{back}");
    assert_eq!(error(&query(&back)), "server_error");
    assert!(
        logs.text().contains("a sign-in kept meeting a taken key"),
        "{}",
        logs.text()
    );
    assert_eq!(
        count(&server, "SELECT COUNT(*) FROM oauth_identities").await,
        0
    );
    // With the fault gone, the same person signs in.
    flaky.duplicate_identity_inserts(false);
    let r = start(&server, "google", &params).await;
    let state = query(&location(&r))["state"][0].clone();
    let r = callback(
        &server,
        "google",
        &[("code", "ada"), ("state", state.as_str())],
    )
    .await;
    assert!(query(&location(&r)).contains_key("code"));
}

/// Two first sign-ins through a provider, both past the count of accounts before either inserts
/// its account (on SQLite, and with the accounts lock, the second waits for the first instead).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_first_sign_ins_that_both_count_nobody_make_one_admin() {
    let (server, flaky) = TestServer::start_flaky(google).await;
    server.providers.person("ada", "ada@example.com");
    server.providers.person("bob", "bob@example.com");
    let c = challenge(VERIFIER);
    let params = [("redirect_uri", REDIRECT), ("code_challenge", c.as_str())];
    let mut states = Vec::new();
    for _ in 0..2 {
        let r = start(&server, "google", &params).await;
        states.push(query(&location(&r))["state"][0].clone());
    }
    let server = Arc::new(server);
    let back = |who: &'static str, state: String| {
        let server = server.clone();
        tokio::spawn(async move {
            let r = callback(
                &server,
                "google",
                &[("code", who), ("state", state.as_str())],
            )
            .await;
            query(&location(&r))
        })
    };
    // Each is held just before it inserts its account, having counted the accounts.
    flaky.user_gate.shut();
    let (a, b) = (
        back("ada", states[0].clone()),
        back("bob", states[1].clone()),
    );
    flaky.user_gate.until_waiting(1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    flaky.user_gate.open();
    let mut outcomes: Vec<String> = Vec::new();
    for task in [a, b] {
        let back = task.await.unwrap();
        outcomes.push(if back.contains_key("code") {
            "code".to_owned()
        } else {
            error(&back).to_owned()
        });
    }
    outcomes.sort();
    assert_eq!(outcomes, ["code", "invite_required"]);
    assert_eq!(
        count(&server, "SELECT COUNT(*) FROM users WHERE is_server_admin").await,
        1
    );
    assert_eq!(count(&server, "SELECT COUNT(*) FROM users").await, 1);
}

// ------------------------------------------------------------------ sign-in limits

/// A password sign-in of `email` from the client address `from`.
async fn password_from(server: &TestServer, email: &str, password: &str, from: &str) -> StatusCode {
    reqwest::Client::new()
        .post(server.url("/api/auth/login"))
        .header("x-forwarded-for", from)
        .json(&json!({"email": email, "password": password}))
        .send()
        .await
        .unwrap()
        .status()
}

/// The exchange of `back`, sent from the client address `from`.
async fn exchange_from(server: &TestServer, back: &Back, from: &str) -> (StatusCode, Value) {
    let r = reqwest::Client::new()
        .post(server.url("/api/auth/exchange"))
        .header("x-forwarded-for", from)
        .json(&json!({"code": back["code"][0], "code_verifier": VERIFIER}))
        .send()
        .await
        .unwrap();
    (r.status(), r.json().await.unwrap_or(Value::Null))
}

/// A server with Google, and `ada` (a password account whose address Google vouches for).
///
/// The clock stands still: a window is ten buckets and attempts either side of a bucket boundary
/// (every 60 s) write different `rate_counts` rows, so on the real clock the row counts these
/// tests read would depend on when they ran.
async fn ada_with_a_password() -> (TestServer, Id) {
    let server = TestServer::start_custom(
        |s| {
            google(s);
            s.open_registration = true;
        },
        |state| state.clock = Clock::manual(T0),
    )
    .await;
    server.providers.person("ada", "ada@example.com");
    let (_, id) = server.register("ada@example.com").await;
    server
        .account_sql("UPDATE users SET email_verified = TRUE WHERE email = 'ada@example.com'")
        .await;
    (server, id)
}

async fn l2_rows(server: &TestServer) -> i64 {
    let key = server.state.limits.key(&["ada@example.com"]);
    count(
        server,
        &format!("SELECT COUNT(*) FROM rate_counts WHERE kind = 'L2' AND key = '{key}'"),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oauth_sign_in_lifts_c1_and_the_email_counts() {
    let (server, id) = ada_with_a_password().await;
    for k in 0..100 {
        let from = format!("203.0.{}.{}", k / 10, k % 10 + 1);
        let status = password_from(&server, "ada@example.com", "not the password", &from).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "try {k}");
    }
    assert_eq!(
        server.state.accounts.failed_sign_ins(&id).await.unwrap(),
        100
    );
    assert_eq!(l2_rows(&server).await, 1);
    // C1 (and L2) are full: the owner cannot get in by password from a network never used.
    assert_eq!(
        password_from(&server, "ada@example.com", common::PASSWORD, "198.51.100.7").await,
        StatusCode::TOO_MANY_REQUESTS
    );

    let (back, _) = oauth(&server, "google", "ada", None).await;
    let (s, body) = exchange_from(&server, &back, "198.51.100.7").await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(body["user"]["id"], id.as_str());
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 0);
    assert_eq!(l2_rows(&server).await, 0);
    assert_eq!(
        password_from(&server, "ada@example.com", common::PASSWORD, "198.51.101.7").await,
        StatusCode::OK
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oauth_sign_in_makes_its_network_known() {
    let (server, id) = ada_with_a_password().await;
    let (back, _) = oauth(&server, "google", "ada", None).await;
    let (s, body) = exchange_from(&server, &back, "192.0.2.10").await;
    assert_eq!(s, StatusCode::OK, "{body}");
    // Wrong passwords from that network do not count against the account (L1 stops them at 10).
    for k in 0..10 {
        let status =
            password_from(&server, "ada@example.com", "not the password", "192.0.2.77").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "try {k}");
    }
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 0);
    // From a network it has not used they do.
    let status = password_from(
        &server,
        "ada@example.com",
        "not the password",
        "203.0.113.9",
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_or_refused_oauth_sign_in_lifts_nothing() {
    let (server, id) = ada_with_a_password().await;
    for k in 0..3 {
        let from = format!("203.0.113.{}", k + 1);
        password_from(&server, "ada@example.com", "not the password", &from).await;
    }
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 3);
    assert_eq!(l2_rows(&server).await, 1);

    // The provider refuses the code, or the person declines: no code comes back.
    let (back, _) = oauth(&server, "google", "nobody", None).await;
    assert_eq!(error(&back), "provider_refused");
    let (back, _) = oauth(&server, "google", "", None).await;
    assert_eq!(error(&back), "cancelled");
    // A code that is another program's (wrong verifier), unknown, or a replay.
    let (back, _) = oauth(&server, "google", "ada", None).await;
    assert_eq!(
        exchange_with(&server, &back, OTHER_VERIFIER).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        exchange_from(&server, &back, "192.0.2.10").await.0,
        StatusCode::BAD_REQUEST
    );
    let junk = json!({"code": "no-such-code", "code_verifier": VERIFIER});
    assert_eq!(
        server.post("/api/auth/exchange", None, junk).await.0,
        StatusCode::BAD_REQUEST
    );
    // A link code, traded at exchange, signs nobody in.
    server.providers.person("mal", "mallory@example.com");
    let (mallory, _) = server.register("mallory@example.com").await;
    let link = json!({"redirect_uri": REDIRECT, "code_challenge": challenge(VERIFIER),
        "current_password": common::PASSWORD});
    let (s, body) = server
        .post("/api/auth/oauth/google/link", Some(&mallory), link)
        .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let state = query(body["url"].as_str().unwrap())["state"][0].clone();
    let r = callback(
        &server,
        "google",
        &[("code", "mal"), ("state", state.as_str())],
    )
    .await;
    let link_back = query(&location(&r));
    assert!(link_back.contains_key("code"), "{link_back:?}");
    assert_eq!(
        exchange_from(&server, &link_back, "192.0.2.10").await.0,
        StatusCode::BAD_REQUEST
    );
    // A disabled account's code is refused.
    let (back, _) = oauth(&server, "google", "ada", None).await;
    server
        .account_sql("UPDATE users SET disabled = TRUE WHERE email = 'ada@example.com'")
        .await;
    assert_eq!(
        exchange_from(&server, &back, "192.0.2.10").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(server.state.accounts.failed_sign_ins(&id).await.unwrap(), 3);
    assert_eq!(l2_rows(&server).await, 1);
    assert_eq!(
        count(&server, "SELECT COUNT(*) FROM sign_in_networks").await,
        0
    );
}

/// A split server commits the account first: if the region's commit then fails, the sign-in still
/// stands and the invite can still be used.
#[tokio::test]
async fn a_split_sign_in_with_an_invite_survives_a_lost_second_commit() {
    if !common::on_postgres() {
        return;
    }
    let server = TestServer::start_split(google).await;
    server.providers.person("bob", "bob@example.com");
    server.providers.person("cy", "cy@example.com");
    let (ada, _) = server.register("ada@example.com").await;
    let (_, org) = server
        .post("/api/orgs", Some(&ada), json!({"name": "Robotics"}))
        .await;
    let path = format!("/api/orgs/{}/invites", org["id"].as_str().unwrap());
    // A first sign-in with an invite joins.
    let (_, invite) = server.post(&path, Some(&ada), json!({})).await;
    let (back, _) = oauth(&server, "google", "cy", invite["token"].as_str()).await;
    assert_eq!(exchange(&server, &back).await.0, StatusCode::OK);
    assert_eq!(
        server
            .scalar::<i64>("SELECT COUNT(*) FROM org_members")
            .await,
        2
    );

    let (_, invite) = server.post(&path, Some(&ada), json!({})).await;
    let invite = invite["token"].as_str().unwrap().to_owned();
    server
        .sql(
            "CREATE FUNCTION refuse_it() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$",
        )
        .await;
    server
        .sql(
            "CREATE CONSTRAINT TRIGGER refuse_it AFTER INSERT ON org_members DEFERRABLE \
             INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_it()",
        )
        .await;
    let (back, _) = oauth(&server, "google", "bob", Some(&invite)).await;
    let (status, body) = exchange(&server, &back).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    server.sql("DROP TRIGGER refuse_it ON org_members").await;
    let (status, body) = server
        .post(
            "/api/invites/accept",
            body["token"].as_str(),
            json!({ "token": invite }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}
