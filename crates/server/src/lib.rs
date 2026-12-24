//! The openswx collaboration server: REST routes and (from later tasks) the live document WebSocket.
//!
//! Everything a handler needs is in [`AppState`]; [`app`] builds the router from it. Handlers return
//! `Result<_, ApiError>` and take JSON bodies through [`ApiJson`], paths through [`ApiPath`] and queries through [`ApiQuery`], so every error a client sees has the
//! shape `{"detail": "..."}`.

// (The harness in `tests/common` names the crate as `oswx_server`, as an integration test does.)
extern crate self as oswx_server;

pub mod access;
pub mod accounts;
pub mod admin;
pub mod assemblies;
pub mod blobs;
pub mod bus;
pub(crate) mod client_addr;
pub mod clock;
pub mod cluster;
pub mod config;
pub mod content;
pub mod directory;
pub mod error;
pub mod everywhere;
pub mod export;
pub mod ext;
pub mod ext_db;
pub mod forward;
pub mod hub;
pub mod jobs;
pub mod journal;
pub mod lease;
pub mod limits;
pub mod mail;
pub mod metrics;
pub mod oauth;
pub mod online;
pub mod org_queue;
pub mod outbox;
pub mod pgbus;
pub mod project_copy;
#[cfg(test)]
mod protocol_doc;
pub mod purge;
pub mod record;
pub mod relay;
pub mod room;
pub mod routes;
pub mod security;
pub mod serve;
pub mod sessions;
pub mod snapshot;
pub mod state;
pub mod store;
#[cfg(feature = "testing")]
#[path = "../tests/common/mod.rs"]
pub mod testing;
pub mod tls;
pub mod uploads;
pub mod ws;

pub use clock::Clock;
pub use config::Settings;
pub use error::{ApiError, ApiJson, ApiPath, ApiQuery};
pub use state::{AppState, app};

/// The server's version, reported by `GET /api/server`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
