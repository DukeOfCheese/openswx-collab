//! A server started with an extension applies the extension's migrations and keeps the extension
//! across `restart`.

mod common;

use std::sync::Arc;

use async_trait::async_trait;
use oswx_server::ext::{Dialect, Extensions, Migration, Scope};

/// The probe extension's migrations. (One place, so that the shape of `Migration` is spelled once.)
fn probe(_dialect: Dialect) -> Vec<Migration> {
    vec![Migration {
        id: "0001_probe",
        scope: Scope::Both,
        sql: "CREATE TABLE ext_probe (id VARCHAR(8) PRIMARY KEY)",
    }]
}

struct Probe;

#[async_trait]
impl Extensions for Probe {
    fn migrations(&self, dialect: Dialect) -> Vec<Migration> {
        probe(dialect)
    }
}

#[tokio::test]
async fn an_extensions_migrations_are_applied_at_start() {
    let ext: Arc<dyn Extensions> = Arc::new(Probe);
    let server = common::TestServer::start_ext(ext.clone(), |_| {}).await;
    assert!(Arc::ptr_eq(&server.state.ext, &ext));
    assert_eq!(
        server.scalar::<i64>("SELECT COUNT(*) FROM ext_probe").await,
        0
    );
    assert_eq!(
        server
            .scalar::<i64>("SELECT COUNT(*) FROM extension_migrations")
            .await,
        1
    );

    let server = server.restart().await;
    assert!(Arc::ptr_eq(&server.state.ext, &ext));
    assert_eq!(
        server.scalar::<i64>("SELECT COUNT(*) FROM ext_probe").await,
        0
    );
}

#[tokio::test]
async fn a_second_node_may_have_an_extension_of_its_own() {
    if !common::on_postgres() {
        return;
    }
    let first: Arc<dyn Extensions> = Arc::new(Probe);
    let a = common::TestServer::start_ext(first.clone(), |_| {}).await;
    let own: Arc<dyn Extensions> = Arc::new(Probe);
    let b = a.second_node_ext(own.clone(), |_| {}).await;
    assert!(Arc::ptr_eq(&a.state.ext, &first));
    assert!(Arc::ptr_eq(&b.state.ext, &own));
    assert!(!Arc::ptr_eq(&b.state.ext, &first));
}
