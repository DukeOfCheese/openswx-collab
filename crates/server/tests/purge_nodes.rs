//! Two purgers (two nodes on one database and one storage) working on one deleted organisation:
//! whatever the other removed first counts as done, and neither logs a warning or backs off.

mod common;

use std::time::Duration;

use common::{LogCapture, PASSWORD, TestServer, clustered, part};
use oswx_server::purge::{Purger, RETRY};
use oswx_server::record::encode_ops;
use oswx_server::store::{NewChange, Store};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

async fn created(server: &TestServer, path: &str, token: &str, body: Value) -> String {
    let (status, answer) = server.post(path, Some(token), body).await;
    assert_eq!(status, StatusCode::CREATED, "{path}: {answer}");
    answer["id"].as_str().expect("an id").to_owned()
}

/// `n` journal rows written straight into the store for `doc`, and the head moved.
async fn fill_journal(store: &dyn Store, doc: &str, author: &str, n: i64) {
    let ids: Vec<String> = (1..=n).map(|i| format!("c{i}")).collect();
    let ops = encode_ops(&[]);
    let rows: Vec<NewChange<'_>> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| NewChange {
            document_id: doc,
            seq: i as i64 + 1,
            parent_seq: i as i64,
            branch_id: "main",
            epoch: 0,
            author_id: author,
            client_id: Some("u.c"),
            change_id: Some(id),
            created_at: 1.0,
            command: "fill",
            ops: &ops,
            inverse: &ops,
            paths: &ops,
            reads: &ops,
            undo_of: None,
            reverts: None,
            reverted_by: None,
            broke: None,
        })
        .collect();
    let mut tx = store.begin().await.unwrap();
    assert_eq!(tx.insert_changes(&rows).await.unwrap(), n as u64);
    tx.set_document_head(doc, n, 2.0).await.unwrap();
    tx.commit().await.unwrap();
}

/// Both nodes' purgers remove one deleted organisation (3 projects of 5 documents of 10 changes,
/// snapshots and a blob in storage) at the same time, five times over: both finish, nothing is
/// left in the database or in storage, and neither logged a warning or an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_purgers_on_one_deleted_organisation_both_finish_clean() {
    if !common::on_postgres() {
        return;
    }
    let logs = LogCapture::start();
    let a = TestServer::start_custom(
        |s| {
            clustered(s);
            s.open_registration = true;
        },
        |s| s.purger = Purger::new(2, RETRY),
    )
    .await;
    let b = a.second_node(clustered).await;
    assert_eq!(b.state.purger.chunk_rows(), 2);
    let (token, user) = a.register("ada@example.com").await;
    let store = a.state.store.clone();

    for round in 0..5 {
        let name = format!("Org{round}");
        let org = created(&a, "/api/orgs", &token, json!({"name": name})).await;
        let mut docs = Vec::new();
        for p in 0..3 {
            let project = created(
                &a,
                &format!("/api/orgs/{org}/projects"),
                &token,
                json!({"name": format!("P{p}")}),
            )
            .await;
            created(
                &a,
                &format!("/api/projects/{project}/folders"),
                &token,
                json!({"name": "F"}),
            )
            .await;
            for d in 0..5 {
                let doc = created(
                    &a,
                    &format!("/api/projects/{project}/documents"),
                    &token,
                    json!({"name": format!("D{d}"), "content": part()}),
                )
                .await;
                fill_journal(store.as_ref(), &doc, &user, 10).await;
                docs.push(doc);
            }
        }
        for doc in &docs {
            assert!(
                !a.stored_under(&format!("docs/{doc}/")).await.is_empty(),
                "a snapshot of {doc} is stored"
            );
        }
        let body = format!("a blob of {name}").into_bytes();
        let sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&body));
        let project = store_first_project(&a, &org).await;
        let put = reqwest::Client::new()
            .put(a.url(&format!("/api/projects/{project}/blobs/{sha}")))
            .bearer_auth(&token)
            .body(body)
            .send()
            .await
            .unwrap();
        assert!(put.status().is_success(), "{}", put.status());
        let prefix = format!("orgs/{org}/");
        assert_eq!(a.stored_under(&prefix).await.len(), 1);

        // Both purgers are held, then let go together.
        a.state.purger.gate().shut();
        b.state.purger.gate().shut();
        let (status, _) = a
            .call(
                Method::DELETE,
                &format!("/api/orgs/{org}"),
                Some(&token),
                Some(json!({"confirm_name": name, "current_password": PASSWORD})),
            )
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        b.state.wake_purger();
        a.state.purger.gate().open();
        b.state.purger.gate().open();
        tokio::time::timeout(Duration::from_secs(60), async {
            a.purged().await;
            b.purged().await;
        })
        .await
        .expect("both purgers finish");

        for table in [
            "orgs",
            "org_members",
            "projects",
            "folders",
            "documents",
            "changes",
            "snapshots",
            "versions",
        ] {
            let left: i64 = a.scalar(&format!("SELECT COUNT(*) FROM {table}")).await;
            assert_eq!(left, 0, "round {round}: rows left in {table}");
        }
        assert!(a.stored_under(&prefix).await.is_empty());
        for doc in &docs {
            assert!(a.stored_under(&format!("docs/{doc}/")).await.is_empty());
        }
        assert_eq!(a.state.purger.waiting(), 0);
        assert_eq!(b.state.purger.waiting(), 0);
    }

    let text = logs.text();
    let bad: Vec<&str> = text
        .lines()
        .filter(|l| {
            l.contains("oswx_server::purge") && (l.contains(" WARN ") || l.contains(" ERROR "))
        })
        .collect();
    assert!(bad.is_empty(), "the purgers logged: {bad:#?}");
}

/// The id of the organisation's first (only listed) project.
async fn store_first_project(server: &TestServer, org: &str) -> String {
    let id: String = server
        .scalar(&format!(
            "SELECT id FROM projects WHERE org_id = '{org}' ORDER BY id LIMIT 1"
        ))
        .await;
    id
}
