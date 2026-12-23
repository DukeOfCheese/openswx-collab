//! A split server asked about another region's: only a member of an organisation is told where
//! it is, links open in the right region, and an account's export is gathered region by region.
//! Split servers are PostgreSQL only (on SQLite those tests return early).

mod common;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use common::{Live, TestServer, on_postgres, part, set_depth, two_regions};
use oswx_server::ext::Extensions;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

/// An id no organisation, project, document or invite has.
const NO_ID: &str = "0123456789abcdef0123456789abcdef";

const METHODS: [Method; 5] = [
    Method::GET,
    Method::POST,
    Method::PUT,
    Method::PATCH,
    Method::DELETE,
];

/// A whole answer but what differs between any two requests (its id and time).
#[derive(Debug, PartialEq)]
struct Answer {
    status: StatusCode,
    headers: Vec<(String, String)>,
    body: Value,
}

async fn answer(
    server: &TestServer,
    method: Method,
    path: &str,
    token: &str,
    body: Option<&Value>,
) -> Answer {
    let mut request = reqwest::Client::new()
        .request(method, server.url(path))
        .bearer_auth(token);
    if let Some(body) = body {
        request = request.json(body);
    }
    let response = request.send().await.expect("an answer");
    let status = response.status();
    let mut headers: Vec<(String, String)> = response
        .headers()
        .iter()
        .filter(|(name, _)| !["date", "x-request-id"].contains(&name.as_str()))
        .map(|(name, value)| (name.to_string(), format!("{value:?}")))
        .collect();
    headers.sort();
    let bytes = response.bytes().await.expect("the body");
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    Answer {
        status,
        headers,
        body,
    }
}

/// Every path under `/api/orgs/{…}` that a route of the server's source names: a route added
/// later is asked about without anybody adding it here. Outside it: an extension's routes, and a
/// path that is not written as a string literal in its `.route(` call.
fn org_routes() -> BTreeSet<String> {
    fn read(dir: &Path, found: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).expect("the source") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                read(&path, found);
                continue;
            }
            let source = std::fs::read_to_string(&path).expect("a source file");
            for call in source.split(".route(").skip(1) {
                if let Some(literal) = call.trim_start().strip_prefix('"')
                    && let Some((route, _)) = literal.split_once('"')
                    && route.starts_with("/api/orgs/{")
                {
                    found.insert(route.to_owned());
                }
            }
        }
    }
    let mut found = BTreeSet::new();
    read(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut found,
    );
    found
}

/// `route` with `org` for its organisation and an unknown id for every other parameter.
fn filled(route: &str, org: &str) -> String {
    route
        .split('/')
        .map(|segment| match segment {
            "{org_id}" => org,
            s if s.starts_with('{') => NO_ID,
            s => s,
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// One body that every route under an organisation can read.
fn any_body() -> Value {
    json!({"name": "West", "role": "member", "confirm_name": "West"})
}

async fn create(server: &TestServer, path: &str, token: &str, body: Value) -> Value {
    let (status, body) = server.post(path, Some(token), body).await;
    assert_eq!(status, StatusCode::CREATED, "{path}: {body}");
    body
}

async fn create_org(server: &TestServer, token: &str, name: &str) -> String {
    let made = create(server, "/api/orgs", token, json!({ "name": name })).await;
    made["id"].as_str().unwrap().to_owned()
}

/// Invites someone into `org` and registers them with the invite, on the organisation's server.
async fn member(server: &TestServer, owner: &str, org: &str, email: &str) -> (String, String) {
    let invite = create(
        server,
        &format!("/api/orgs/{org}/invites"),
        owner,
        json!({}),
    )
    .await;
    server
        .register_invited(email, None, invite["token"].as_str().unwrap())
        .await
}

#[tokio::test]
async fn only_a_member_is_told_the_region() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, _) = us.register("ada@example.com").await;
    let west = create_org(&eu, &ada, "West").await;
    let (bob, _) = member(&eu, &ada, &west, "bob@example.com").await;
    // (In an organisation of the asking region, so that she has memberships of her own.)
    let east = create_org(&us, &ada, "East").await;
    let (carol, carol_id) = member(&us, &ada, &east, "carol@example.com").await;
    eu.drained().await;
    us.drained().await;

    let routes = org_routes();
    assert!(routes.len() >= 8, "the routes were not found: {routes:?}");
    let body = any_body();
    for server_admin in [false, true] {
        if server_admin {
            us.account_sql(&format!(
                "UPDATE users SET is_server_admin = TRUE WHERE id = '{carol_id}'"
            ))
            .await;
        }
        for route in &routes {
            let mut asked = 0;
            for method in METHODS {
                let at = format!("{method} {route}");
                let path = filled(route, &west);
                let told = answer(&us, method.clone(), &path, &bob, Some(&body)).await;
                if told.status == StatusCode::METHOD_NOT_ALLOWED {
                    continue;
                }
                asked += 1;
                // (A plain member, whatever role the route needs: no role is judged here.)
                assert_eq!(told.status, StatusCode::MISDIRECTED_REQUEST, "{at}");
                assert_eq!(
                    told.body,
                    json!({"detail": {"code": "wrong_region",
                                      "message": "this organisation is in another region",
                                      "api_base": eu.base}}),
                    "{at}"
                );
                let stranger = answer(&us, method.clone(), &path, &carol, Some(&body)).await;
                let missing = filled(route, NO_ID);
                let not_there = answer(&us, method.clone(), &missing, &carol, Some(&body)).await;
                assert_eq!(not_there.status, StatusCode::NOT_FOUND, "{at}");
                assert_eq!(
                    not_there.body,
                    json!({"detail": "no such organisation"}),
                    "{at}"
                );
                assert_eq!(stranger, not_there, "{at}");
                // A member of nothing with this id is told the same.
                assert_eq!(
                    answer(&us, method, &missing, &bob, Some(&body)).await,
                    not_there,
                    "{at}"
                );
            }
            assert!(asked > 0, "{route} was not asked about");
        }
    }
    // Making one there is refused in words of its own, with the same code.
    let new = json!({"name": "No", "region": "eu-1"});
    let (status, body) = us.post("/api/orgs", Some(&ada), new).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    assert_eq!(
        body,
        json!({"detail": {"code": "wrong_region",
                          "message": "organisations of that region are created there",
                          "api_base": eu.base}})
    );
    // In its own region a member is answered.
    let path = format!("/api/orgs/{west}/members");
    assert_eq!(eu.get(&path, Some(&bob)).await.0, StatusCode::OK);
}

#[tokio::test]
async fn what_the_index_does_not_say_for_certain_is_not_told() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, _) = us.register("ada@example.com").await;
    let west = create_org(&eu, &ada, "West").await;
    let east = create_org(&us, &ada, "East").await;
    let (bob, _) = member(&eu, &ada, &west, "bob@example.com").await;
    eu.drained().await;
    us.drained().await;
    let path = format!("/api/orgs/{west}/members");
    let not_there = (
        StatusCode::NOT_FOUND,
        json!({"detail": "no such organisation"}),
    );
    // Still being made, or of no known region: nowhere to send anybody.
    for unsure in ["state = 'creating'", "region = NULL", "region = 'ap-1'"] {
        us.account_sql(&format!(
            "UPDATE org_directory SET {unsure} WHERE org_id = '{west}'"
        ))
        .await;
        assert_eq!(us.get(&path, Some(&bob)).await, not_there, "{unsure}");
        us.account_sql(&format!(
            "UPDATE org_directory SET state = 'active', region = 'eu-1' WHERE org_id = '{west}'"
        ))
        .await;
    }
    assert_eq!(
        us.get(&path, Some(&bob)).await.0,
        StatusCode::MISDIRECTED_REQUEST
    );

    // The directory cannot be asked: who has a membership here is not asked about, anybody else
    // is told to try again, for an organisation that exists or does not.
    us.account_sql("ALTER TABLE org_directory RENAME TO org_directory_away")
        .await;
    let busy = (
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"detail": "the server is busy; try again"}),
    );
    assert_eq!(us.get(&path, Some(&bob)).await, busy);
    let missing = format!("/api/orgs/{NO_ID}/members");
    assert_eq!(us.get(&missing, Some(&bob)).await, busy);
    let here = format!("/api/orgs/{east}/members");
    assert_eq!(us.get(&here, Some(&ada)).await.0, StatusCode::OK);
    us.account_sql("ALTER TABLE org_directory_away RENAME TO org_directory")
        .await;
}

#[tokio::test]
async fn a_project_document_or_invite_of_another_region_is_404() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, _) = us.register("ada@example.com").await;
    let west = create_org(&eu, &ada, "West").await;
    let projects = format!("/api/orgs/{west}/projects");
    let project = create(&eu, &projects, &ada, json!({"name": "Rover"})).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let documents = format!("/api/projects/{project}/documents");
    let made = json!({"name": "Bracket", "content": part()});
    let document = create(&eu, &documents, &ada, made).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let invites = format!("/api/orgs/{west}/invites");
    let token = create(&eu, &invites, &ada, json!({})).await["token"]
        .as_str()
        .unwrap()
        .to_owned();
    eu.drained().await;

    // Even a member of the organisation: ids carry no region.
    for (method, path, never) in [
        (
            Method::GET,
            format!("/api/projects/{project}/documents"),
            format!("/api/projects/{NO_ID}/documents"),
        ),
        (
            Method::GET,
            format!("/api/documents/{document}"),
            format!("/api/documents/{NO_ID}"),
        ),
        (
            Method::DELETE,
            format!("/api/documents/{document}"),
            format!("/api/documents/{NO_ID}"),
        ),
    ] {
        let told = answer(&us, method.clone(), &path, &ada, None).await;
        assert_eq!(told.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(
            told,
            answer(&us, method, &never, &ada, None).await,
            "{path}"
        );
    }
    let accept = "/api/invites/accept";
    let body = json!({ "token": token });
    let told = answer(&us, Method::POST, accept, &ada, Some(&body)).await;
    assert_eq!(told.status, StatusCode::NOT_FOUND);
    let never = json!({"token": "never-made"});
    assert_eq!(
        told,
        answer(&us, Method::POST, accept, &ada, Some(&never)).await
    );
}

#[tokio::test]
async fn an_invite_link_opens_in_its_region() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, _) = us.register("ada@example.com").await;
    for (server, name) in [(&eu, "West"), (&us, "East")] {
        let org = create_org(server, &ada, name).await;
        let invites = format!("/api/orgs/{org}/invites");
        let made = create(server, &invites, &ada, json!({})).await;
        let token = made["token"].as_str().unwrap();
        assert_eq!(made["url"], format!("{}/invite/{token}", server.base));
    }
}

/// A document in a new project of `org`, with one change and one named version by `token`.
async fn worked_on(server: &TestServer, token: &str, org: &str) -> (String, String) {
    let projects = format!("/api/orgs/{org}/projects");
    let project = create(server, &projects, token, json!({"name": "Rover"})).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let documents = format!("/api/projects/{project}/documents");
    let made = json!({"name": "Bracket", "content": part()});
    let document = create(server, &documents, token, made).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut live = Live::connect(server, &document, token).await;
    let seq = live.change(vec![set_depth(4)], vec![], vec![]).await.seq();
    assert_eq!(seq, 1);
    let versions = format!("/api/documents/{document}/versions");
    create(server, &versions, token, json!({"name": "Rev B"})).await;
    (project, document)
}

async fn get(server: &TestServer, path: &str, token: &str) -> Value {
    let (status, body) = server.get(path, Some(token)).await;
    assert_eq!(status, StatusCode::OK, "{path}: {body}");
    body
}

fn keys(value: &Value) -> Vec<&str> {
    value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

#[tokio::test]
async fn an_export_is_gathered_from_both_regions() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, ada_id) = us.register("ada@example.com").await;
    let east = create_org(&us, &ada, "East").await;
    let west = create_org(&eu, &ada, "West").await;
    let there = [
        worked_on(&us, &ada, &east).await,
        worked_on(&eu, &ada, &west).await,
    ];
    us.drained().await;
    eu.drained().await;

    let whole = get(&us, "/api/me/export", &ada).await;
    assert_eq!(
        keys(&whole),
        [
            "account",
            "exported_at",
            "organisations",
            "regions",
            "sessions"
        ]
    );
    assert_eq!(whole["account"]["id"], ada_id.as_str());
    assert_eq!(whole["account"]["sign_in_providers"], json!([]));
    assert_eq!(whole["sessions"].as_array().unwrap().len(), 1);
    let since = whole["organisations"][0]["since"].clone();
    assert!(since.is_f64(), "{whole}");
    assert_eq!(
        whole["organisations"],
        json!([{"id": east, "name": "East", "role": "owner", "since": since},
               {"id": west, "name": "West", "role": "owner"}])
    );
    assert_eq!(
        whole["regions"],
        json!([{"id": "eu-1", "api_base": eu.base}, {"id": "us-1", "api_base": us.base}])
    );

    for (server, org, name, (project, document)) in [
        (&us, &east, "East", &there[0]),
        (&eu, &west, "West", &there[1]),
    ] {
        let part = get(server, "/api/me/export/region", &ada).await;
        let since = part["organisations"][0]["since"].clone();
        assert!(since.is_f64(), "{part}");
        assert_eq!(
            part["organisations"],
            json!([{"id": org, "name": name, "role": "owner", "since": since}])
        );
        assert_eq!(
            keys(&part),
            [
                "changes_you_made",
                "exported_at",
                "organisations",
                "projects",
                "versions_you_named"
            ]
        );
        assert_eq!(
            part["projects"],
            json!([{"id": project, "name": "Rover", "org_id": org, "role": "owner",
                    "kind": "project", "org_visible": true}])
        );
        for list in ["changes_you_made", "versions_you_named"] {
            let listed = part[list].as_array().unwrap();
            assert_eq!(listed.len(), 1, "{part}");
            assert_eq!(listed[0]["document_id"], document.as_str(), "{part}");
        }
    }
    for path in ["/api/me/export/region", "/api/me/export"] {
        assert_eq!(
            us.get(path, None).await,
            (StatusCode::UNAUTHORIZED, json!({"detail": "sign in first"}))
        );
    }
}

#[tokio::test]
async fn one_database_exports_everything_in_one() {
    let server = TestServer::start().await;
    if server.state.directory.is_some() {
        return;
    }
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    worked_on(&server, &ada, &org).await;
    let whole = get(&server, "/api/me/export", &ada).await;
    assert_eq!(
        keys(&whole),
        [
            "account",
            "changes_you_made",
            "exported_at",
            "organisations",
            "projects",
            "regions",
            "sessions",
            "versions_you_named"
        ]
    );
    assert_eq!(whole["regions"], json!([]));
    let part = get(&server, "/api/me/export/region", &ada).await;
    for key in [
        "organisations",
        "projects",
        "versions_you_named",
        "changes_you_made",
    ] {
        assert_eq!(part[key], whole[key], "{key}");
    }
    assert_eq!(
        keys(&part),
        [
            "changes_you_made",
            "exported_at",
            "organisations",
            "projects",
            "versions_you_named"
        ]
    );
}

#[tokio::test]
async fn a_region_worked_in_and_left_is_still_named() {
    if !on_postgres() {
        return;
    }
    let (us, eu) = two_regions().await;
    let (ada, _) = us.register("ada@example.com").await;
    let west = create_org(&eu, &ada, "West").await;
    let (bob, bob_id) = member(&eu, &ada, &west, "bob@example.com").await;
    let path = format!("/api/orgs/{west}/members/{bob_id}");
    assert_eq!(eu.delete(&path, Some(&ada)).await.0, StatusCode::NO_CONTENT);
    eu.drained().await;
    // Nothing lists an organisation there: only the note of the copy says there is one.
    let whole = get(&us, "/api/me/export", &bob).await;
    assert_eq!(whole["organisations"], json!([]));
    assert_eq!(
        whole["regions"],
        json!([{"id": "eu-1", "api_base": eu.base}])
    );
}

/// Wants events only once told to: a split server does not yet take an account's events.
#[derive(Default)]
struct Audit(Arc<AtomicBool>);

#[async_trait]
impl Extensions for Audit {
    fn wants_events(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn an_export_the_directory_cannot_answer_is_busy_and_not_recorded() {
    if !on_postgres() {
        return;
    }
    let audit = Audit::default();
    let wanted = audit.0.clone();
    let server = TestServer::start_split_ext(Arc::new(audit), |_| {}).await;
    let (ada, _) = server.register("ada@example.com").await;
    server.hold_outbox().await;
    wanted.store(true, Ordering::SeqCst);
    let rows = "SELECT COUNT(*) FROM event_outbox WHERE kind = 'event'";
    // What the account's part alone reads, and what names the regions.
    for table in ["org_directory", "account_regions"] {
        server
            .account_sql(&format!("ALTER TABLE {table} RENAME TO {table}_away"))
            .await;
        assert_eq!(
            server.get("/api/me/export", Some(&ada)).await,
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"detail": "the server is busy; try again"})
            ),
            "{table}"
        );
        server
            .account_sql(&format!("ALTER TABLE {table}_away RENAME TO {table}"))
            .await;
    }
    assert_eq!(server.scalar::<i64>(rows).await, 0);
    assert_eq!(server.state.exports.running(), 0);
    get(&server, "/api/me/export", &ada).await;
    assert_eq!(server.scalar::<i64>(rows).await, 1);
}

#[tokio::test]
async fn an_invite_whose_link_cannot_be_built_is_busy() {
    if !on_postgres() {
        return;
    }
    let server = TestServer::start_split(|_| {}).await;
    let (ada, _) = server.register("ada@example.com").await;
    let org = create_org(&server, &ada, "Robotics").await;
    // (A node that has not read the list of regions yet.)
    let server = server.restart().await;
    server
        .account_sql("ALTER TABLE regions RENAME TO regions_away")
        .await;
    let invites = format!("/api/orgs/{org}/invites");
    assert_eq!(
        server.post(&invites, Some(&ada), json!({})).await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"detail": "the server is busy; try again"})
        )
    );
    server
        .account_sql("ALTER TABLE regions_away RENAME TO regions")
        .await;
    assert_eq!(
        server.scalar::<i64>("SELECT COUNT(*) FROM invites").await,
        0
    );
    create(&server, &invites, &ada, json!({})).await;
}
