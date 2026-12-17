//! The v1 dialect: REST plus the JSON WebSocket protocol of the Python server (docs/protocol.md).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use crate::dialect::{Dialect, Outcome, Peer, Target};
use crate::doc::{build_document, feature_id};

const EMAIL: &str = "loadgen@example.com";
const PASSWORD: &str = "loadgen password 1";
/// The server wants a ping at least every 45 s; 15 s is what docs/protocol.md says.
pub(crate) const PING_EVERY: Duration = Duration::from_secs(15);

pub struct V1 {
    /// Makes client ids unique per run, so two runs never disconnect each other (4409).
    nonce: String,
}

impl V1 {
    pub fn new() -> Self {
        Self {
            nonce: uuid::Uuid::new_v4().simple().to_string()[..8].to_owned(),
        }
    }
}

async fn json_or_fail(what: &str, resp: reqwest::Response) -> Result<Value> {
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!(
            "{what}: the server answered {status}: {}",
            body.chars().take(300).collect::<String>()
        );
    }
    serde_json::from_str(&body).with_context(|| format!("{what}: the answer was not JSON"))
}

/// The REST part of a run, which both dialects share (the Rust server keeps the Python server's REST
/// shapes): registers (or signs in) the loadgen account and creates an organisation, a project and `docs`
/// documents. `run` goes into the names, so that two runs on one server do not collide.
pub(crate) async fn rest_setup(
    run: &str,
    base_url: &str,
    docs: usize,
    features: usize,
    doc_bytes: usize,
) -> Result<Target> {
    if features == 0 {
        bail!("--features must be at least 1");
    }
    let base = base_url.trim_end_matches('/');
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()?;

    let info = http
        .get(format!("{base}/api/server"))
        .send()
        .await
        .map_err(|e| anyhow!("cannot reach the server at {base}: {e}"))?;
    let info = json_or_fail("GET /api/server", info).await?;
    let server = format!(
        "{} {} (protocol {})",
        info["name"].as_str().unwrap_or("unknown server"),
        info["version"].as_str().unwrap_or("?"),
        info["protocol"]
    );

    let creds = json!({"email": EMAIL, "password": PASSWORD, "name": "Loadgen"});
    let resp = http
        .post(format!("{base}/api/auth/register"))
        .json(&creds)
        .send()
        .await?;
    let token = if resp.status().is_success() {
        json_or_fail("register", resp).await?
    } else {
        // The first user exists already (an earlier scenario on the same server): sign in as it.
        let login = http
            .post(format!("{base}/api/auth/login"))
            .json(&json!({"email": EMAIL, "password": PASSWORD}))
            .send()
            .await?;
        if !login.status().is_success() {
            bail!(
                "the server has users but not the loadgen account; start it on a fresh database \
                 (registration answered {})",
                resp.status()
            );
        }
        json_or_fail("login", login).await?
    };
    let token = token["token"]
        .as_str()
        .context("no token in the sign-in answer")?
        .to_owned();

    let auth = format!("Bearer {token}");
    let org = http
        .post(format!("{base}/api/orgs"))
        .header("Authorization", &auth)
        .json(&json!({"name": format!("Loadgen {run}")}))
        .send()
        .await?;
    let org = json_or_fail("create organisation", org).await?;
    let org = org["id"].as_str().context("no organisation id")?;
    let project = http
        .post(format!("{base}/api/orgs/{org}/projects"))
        .header("Authorization", &auth)
        .json(&json!({"name": format!("Bench {run}")}))
        .send()
        .await?;
    let project = json_or_fail("create project", project).await?;
    let project = project["id"].as_str().context("no project id")?;

    let content = build_document(features, doc_bytes);
    let document_bytes = serde_json::to_vec(&content)?.len();
    let mut documents = Vec::with_capacity(docs);
    for i in 0..docs {
        let doc = http
            .post(format!("{base}/api/projects/{project}/documents"))
            .header("Authorization", &auth)
            .json(&json!({"name": format!("Bench-{i}"), "content": content}))
            .send()
            .await?;
        let doc = json_or_fail("create document", doc).await?;
        documents.push(doc["id"].as_str().context("no document id")?.to_owned());
    }
    Ok(Target {
        base_url: base.to_owned(),
        nodes: vec![base.to_owned()],
        token,
        documents,
        features,
        document_bytes,
        server,
    })
}

#[async_trait]
impl Dialect for V1 {
    fn name(&self) -> &'static str {
        "v1"
    }

    async fn setup(
        &self,
        base_url: &str,
        docs: usize,
        features: usize,
        doc_bytes: usize,
    ) -> Result<Target> {
        rest_setup(&self.nonce, base_url, docs, features, doc_bytes).await
    }

    async fn connect(&self, target: &Target, n: usize) -> Result<Box<dyn Peer>> {
        let mut ws = open_socket(target, n).await?;

        let hello = json!({
            "type": "hello", "protocol": 1, "token": target.token,
            "client_id": format!("lg{}-{n}", self.nonce), "format_version": 3, "last_seq": null,
            "app": "loadgen",
        });
        let started = Instant::now();
        ws.send(Message::text(hello.to_string()))
            .await
            .context("sending hello")?;
        let (seq, open_time, welcome_bytes) = loop {
            let frame = ws
                .next()
                .await
                .context("the server closed the socket before welcome")??;
            let Message::Text(text) = frame else {
                if let Message::Close(c) = frame {
                    bail!("the server closed the socket before welcome: {c:?}");
                }
                continue;
            };
            let v: Value = serde_json::from_str(text.as_str()).context("welcome was not JSON")?;
            match v["type"].as_str() {
                Some("welcome") => {
                    let seq = parse_welcome(&v)?;
                    break (seq, started.elapsed(), text.len() as u64);
                }
                Some("error") => bail!("the server refused hello: {v}"),
                _ => {}
            }
        };

        let shared = Arc::new(Shared::new(seq));
        let (mut sink, mut stream) = ws.split();
        let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

        let writer_shared = shared.clone();
        let writer = tokio::spawn(async move {
            while let Some(m) = rx.recv().await {
                if sink.send(m).await.is_err() {
                    writer_shared.close();
                    return;
                }
            }
            let _ = sink.close().await;
        });
        let reader_shared = shared.clone();
        let reader = tokio::spawn(async move {
            while let Some(frame) = stream.next().await {
                match frame {
                    Ok(Message::Text(text)) => reader_shared.on_text(text.as_str()),
                    Ok(Message::Binary(_)) => {
                        reader_shared
                            .protocol_errors
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(Message::Close(_)) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            reader_shared.close();
        });
        let ping_tx = tx.clone();
        let ping = tokio::spawn(async move {
            let mut tick = tokio::time::interval(PING_EVERY);
            tick.tick().await;
            loop {
                tick.tick().await;
                if ping_tx
                    .send(Message::text(json!({"type": "ping"}).to_string()))
                    .is_err()
                {
                    return;
                }
            }
        });

        Ok(Box::new(V1Peer {
            shared,
            tx,
            features: target.features.max(1),
            counter: 0,
            open_time,
            welcome_bytes,
            tasks: vec![reader, ping, writer],
        }))
    }
}

pub(crate) type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The WebSocket URL of connection `n`: document `documents[n % documents.len()]` on node `node_for(n)`.
pub(crate) fn ws_url(target: &Target, n: usize) -> Result<String> {
    if target.documents.is_empty() {
        bail!("the target has no documents");
    }
    let doc = &target.documents[n % target.documents.len()];
    let node = target.node_for(n);
    let ws_base = if let Some(rest) = node.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = node.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        bail!("the url must start with http:// or https://");
    };
    Ok(format!("{ws_base}/api/documents/{doc}/ws"))
}

/// A WebSocket on document `target.documents[n % documents.len()]`, nothing sent yet. The same for both
/// dialects, so that their numbers differ only by the protocol and the server.
pub(crate) async fn open_socket(target: &Target, n: usize) -> Result<Socket> {
    let url = ws_url(target, n)?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(1 << 30))
        .max_frame_size(None);
    let (ws, _) = tokio_tungstenite::connect_async_with_config(url, Some(config), false)
        .await
        .context("WebSocket handshake")?;
    Ok(ws)
}

/// A welcome counts only if it carries the whole document (we send no `last_seq`); returns its `seq`.
fn parse_welcome(v: &Value) -> Result<u64> {
    if !v["content"].is_object() {
        bail!("the welcome carried no document content (the server sent changes or nothing)");
    }
    v["seq"].as_u64().context("the welcome has no seq")
}

/// Takes the edit's entry out of the pending map when the edit ends, however it ends (answer, error, or the
/// caller giving up on a timeout), so abandoned edits do not pile up.
pub(crate) struct PendingGuard<'a> {
    pub(crate) shared: &'a Shared,
    pub(crate) id: String,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

/// What a peer's socket tasks and its `edit` share. Both dialects use it; only reading a frame differs.
pub(crate) struct Shared {
    /// The newest seq heard of.
    pub(crate) seq: AtomicU64,
    pub(crate) open: AtomicBool,
    pub(crate) protocol_errors: AtomicU64,
    pub(crate) pending: Mutex<HashMap<String, oneshot::Sender<Outcome>>>,
}

impl Shared {
    pub(crate) fn new(seq: u64) -> Self {
        Self {
            seq: AtomicU64::new(seq),
            open: AtomicBool::new(true),
            protocol_errors: AtomicU64::new(0),
            pending: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn close(&self) {
        self.open.store(false, Ordering::Relaxed);
        // Dropping the senders wakes every waiting edit with an error.
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub(crate) fn bump_seq(&self, seq: u64) {
        self.seq.fetch_max(seq, Ordering::Relaxed);
    }

    pub(crate) fn answer(&self, change_id: &str, outcome: Outcome) {
        let waiter = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(change_id);
        if let Some(w) = waiter {
            let _ = w.send(outcome);
        }
    }

    fn on_text(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            self.protocol_errors.fetch_add(1, Ordering::Relaxed);
            return;
        };
        match v["type"].as_str() {
            Some("change") => self.bump_seq(v["seq"].as_u64().unwrap_or(0)),
            Some("change.accepted") => {
                self.bump_seq(v["seq"].as_u64().unwrap_or(0));
                if let Some(id) = v["change_id"].as_str() {
                    self.answer(id, Outcome::Accepted);
                }
            }
            Some("change.rejected") => {
                if let Some(id) = v["change_id"].as_str() {
                    self.answer(
                        id,
                        Outcome::Rejected(v["code"].as_str().unwrap_or("unknown").to_owned()),
                    );
                }
            }
            Some(_) => {}
            None => {
                self.protocol_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

struct V1Peer {
    shared: Arc<Shared>,
    tx: mpsc::UnboundedSender<Message>,
    features: usize,
    counter: u64,
    open_time: Duration,
    welcome_bytes: u64,
    tasks: Vec<JoinHandle<()>>,
}

impl V1Peer {
    fn send(&self, v: &Value) -> Result<()> {
        if !self.shared.open.load(Ordering::Relaxed) {
            bail!("the connection is closed");
        }
        self.tx
            .send(Message::text(v.to_string()))
            .map_err(|_| anyhow!("the connection is closed"))
    }
}

impl Drop for V1Peer {
    fn drop(&mut self) {
        // The writer ends (and closes the socket) once the senders are gone, so only the readers are stopped.
        for t in self.tasks.iter().take(2) {
            t.abort();
        }
    }
}

#[async_trait]
impl Peer for V1Peer {
    async fn edit(&mut self, feature: usize) -> Result<Outcome> {
        self.counter += 1;
        let change_id = uuid::Uuid::new_v4().to_string();
        let (done, answer) = oneshot::channel();
        let _guard = PendingGuard {
            shared: &self.shared,
            id: change_id.clone(),
        };
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(change_id.clone(), done);
        let msg = json!({
            "type": "change", "change_id": change_id,
            "base_seq": self.shared.seq.load(Ordering::Relaxed),
            "ops": [{
                "op": "feature.update", "id": feature_id(feature % self.features),
                "set": [[["params", "depth"], self.counter]], "unset": [],
            }],
            "command": "bench",
        });
        self.send(&msg)?;
        answer
            .await
            .map_err(|_| anyhow!("the connection closed before the answer"))
    }

    async fn presence(&mut self) -> Result<()> {
        self.send(&json!({"type": "presence", "data": {"tool": "bench"}}))
    }

    async fn drain(&mut self) -> Result<()> {
        if self.shared.open.load(Ordering::Relaxed) {
            Ok(())
        } else {
            bail!("the connection is closed")
        }
    }

    fn open_time(&self) -> Duration {
        self.open_time
    }

    fn welcome_bytes(&self) -> u64 {
        self.welcome_bytes
    }

    fn is_open(&self) -> bool {
        self.shared.open.load(Ordering::Relaxed)
    }

    fn protocol_errors(&self) -> u64 {
        self.shared.protocol_errors.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_socket_is_opened_on_the_node_of_its_connection() {
        let target = Target {
            base_url: "http://a:1".into(),
            nodes: vec!["http://a:1".into(), "https://b:2".into()],
            token: String::new(),
            documents: vec!["d0".into()],
            features: 1,
            document_bytes: 0,
            server: String::new(),
        };
        assert_eq!(ws_url(&target, 0).unwrap(), "ws://a:1/api/documents/d0/ws");
        assert_eq!(ws_url(&target, 1).unwrap(), "wss://b:2/api/documents/d0/ws");
    }

    fn shared() -> Shared {
        Shared::new(0)
    }

    #[test]
    fn answers_reach_the_waiting_edit_and_move_seq() {
        let s = shared();
        let (a, mut a_rx) = oneshot::channel();
        let (r, mut r_rx) = oneshot::channel();
        s.pending.lock().unwrap().insert("a".into(), a);
        s.pending.lock().unwrap().insert("r".into(), r);
        s.on_text(r#"{"type":"change","seq":4,"author":"u","ops":[]}"#);
        s.on_text(r#"{"type":"change.accepted","change_id":"a","seq":5}"#);
        s.on_text(r#"{"type":"change.rejected","change_id":"r","code":"stale"}"#);
        assert_eq!(a_rx.try_recv().unwrap(), Outcome::Accepted);
        assert_eq!(r_rx.try_recv().unwrap(), Outcome::Rejected("stale".into()));
        assert_eq!(s.seq.load(Ordering::Relaxed), 5);
        assert_eq!(s.protocol_errors.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn seq_never_moves_backwards() {
        let s = shared();
        s.on_text(r#"{"type":"change","seq":9}"#);
        s.on_text(r#"{"type":"change","seq":3}"#);
        assert_eq!(s.seq.load(Ordering::Relaxed), 9);
    }

    #[test]
    fn garbage_is_a_protocol_error_not_a_panic() {
        let s = shared();
        s.on_text("not json at all");
        s.on_text("[1, 2]");
        s.on_text(r#"{"type":"change.accepted"}"#); // no change_id: ignored
        s.on_text(r#"{"type":"change.accepted","change_id":"unknown","seq":1}"#);
        assert_eq!(s.protocol_errors.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn welcome_without_content_is_an_error() {
        let with: Value =
            serde_json::from_str(r#"{"type":"welcome","seq":3,"content":{"features":[]}}"#)
                .unwrap();
        assert_eq!(parse_welcome(&with).unwrap(), 3);
        let changes: Value =
            serde_json::from_str(r#"{"type":"welcome","seq":3,"changes":[]}"#).unwrap();
        assert!(parse_welcome(&changes).is_err());
        let null: Value =
            serde_json::from_str(r#"{"type":"welcome","seq":3,"content":null}"#).unwrap();
        assert!(parse_welcome(&null).is_err());
    }

    #[test]
    fn abandoned_edit_leaves_nothing_pending() {
        let s = shared();
        let (tx, _rx) = oneshot::channel::<Outcome>();
        s.pending.lock().unwrap().insert("x".into(), tx);
        drop(PendingGuard {
            shared: &s,
            id: "x".into(),
        });
        assert!(s.pending.lock().unwrap().is_empty());
    }

    #[test]
    fn closing_wakes_waiting_edits_with_an_error() {
        let s = shared();
        let (tx, mut rx) = oneshot::channel::<Outcome>();
        s.pending.lock().unwrap().insert("x".into(), tx);
        s.close();
        assert!(rx.try_recv().is_err());
        assert!(!s.open.load(Ordering::Relaxed));
    }
}
