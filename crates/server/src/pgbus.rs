//! A bus between machines: PostgreSQL's `LISTEN`/`NOTIFY` ([`PgBus`]), and the text of a message
//! on it ([`encode`], [`decode`]).
//!
//! Delivery is at most once: a `NOTIFY` that no listener hears is gone (a node whose listening
//! connection was down hears nothing sent meanwhile). The bus tells its subscribers when that may
//! have happened ([`crate::bus::Subscription::gaps`]), and they read the database again.
//!
//! A payload is input from outside the process: whoever can reach the database can write one.
//! [`decode`] rebuilds a message from known fields only, every field typed and bounded, and the
//! listener drops a payload over [`MAX_PAYLOAD`] before it parses it. A payload is never logged,
//! only its length.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use serde_json::{Map, Value};
use sqlx::Connection as _;
use sqlx::postgres::{PgConnection, PgListener};
use tokio::sync::{Notify, broadcast, mpsc, watch};
use tokio::task::AbortHandle;

use crate::bus::{Bus, BusMsg, Envelope, MUST_CAPACITY, SOFT_CAPACITY, Subscription};
use crate::hub::Online;
use crate::online::ONLINE_NAME_MAX;
use crate::room::MAX_ONLINE;

/// The channel a cluster talks on in production (one cluster per database).
pub const PG_CHANNEL: &str = "oswx_bus";
/// The most bytes a payload (the JSON text) holds, both ways. (PostgreSQL's own limit is 8,000.)
pub const MAX_PAYLOAD: usize = 7_000;
/// How many publishes wait for the sender connection.
pub const OUTGOING: usize = 4_096;
/// How long the first `LISTEN` may take at the start (and a connection to be made at any time).
pub const LISTEN_WAIT: Duration = Duration::from_secs(10);
/// How long a connection that was lost waits before it is made again.
pub const RECONNECT_PAUSE: Duration = Duration::from_secs(1);

/// The version of the text of a message.
const VERSION: u64 = 1;
/// The longest an id (a user, a document, a node) is, in bytes.
pub(crate) const ID_MAX: usize = 64;
/// The longest a close reason is, in bytes (a close frame carries 123).
const REASON_MAX: usize = 123;
/// The longest a colour is, in bytes.
const COLOUR_MAX: usize = 64;

/// Why a payload was not taken as a message. The text names a field, never its content.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(String);

impl DecodeError {
    fn field(name: &str) -> Self {
        Self(format!("the field `{name}` is missing or not acceptable"))
    }
}

/// The text of an envelope, for `NOTIFY`. `Err` when it is over [`MAX_PAYLOAD`] bytes.
pub fn encode(envelope: &Envelope) -> anyhow::Result<String> {
    let mut o = Map::new();
    o.insert("v".into(), VERSION.into());
    o.insert("from".into(), envelope.from.clone().into());
    let mut put = |k: &str, v: Value| {
        o.insert(k.into(), v);
    };
    match &envelope.msg {
        BusMsg::DropAccount { user, code, reason } => {
            put("k", "drop_account".into());
            put("user", user.clone().into());
            put("code", (*code).into());
            put("reason", reason.clone().into());
        }
        BusMsg::DropSession {
            token_hash,
            code,
            reason,
        } => {
            put("k", "drop_session".into());
            put("token_hash", token_hash.clone().into());
            put("code", (*code).into());
            put("reason", reason.clone().into());
        }
        BusMsg::DropUser { user, org } => {
            put("k", "drop_user".into());
            put("user", user.clone().into());
            put("org", org.clone().into());
        }
        BusMsg::CloseDocument { doc, reason } => {
            put("k", "close_document".into());
            put("doc", doc.clone().into());
            put("reason", reason.clone().into());
        }
        BusMsg::Notify { doc, frame } => {
            put("k", "notify".into());
            put("doc", doc.clone().into());
            put("frame", STANDARD.encode(frame).into());
        }
        BusMsg::ForgetToken { token_hash } => {
            put("k", "forget_token".into());
            put("token_hash", token_hash.clone().into());
        }
        BusMsg::ForgetUser { user } => {
            put("k", "forget_user".into());
            put("user", user.clone().into());
        }
        BusMsg::Online { doc, people, count } => {
            put("k", "online".into());
            put("doc", doc.clone().into());
            let people = people
                .iter()
                .map(|p| {
                    let mut person = Map::new();
                    person.insert("name".into(), p.name.clone().into());
                    person.insert("colour".into(), p.colour.clone().into());
                    Value::Object(person)
                })
                .collect();
            put("people", Value::Array(people));
            put("count", (*count).into());
        }
        BusMsg::Ext { topic, payload } => {
            put("k", "ext".into());
            put("topic", topic.clone().into());
            put("payload", payload.clone());
        }
    }
    let text = Value::Object(o).to_string();
    anyhow::ensure!(
        text.len() <= MAX_PAYLOAD,
        "the message is {} bytes, over the {MAX_PAYLOAD} the bus carries",
        text.len()
    );
    Ok(text)
}

fn text<'a>(
    o: &'a Map<String, Value>,
    key: &str,
    min: usize,
    max: usize,
) -> Result<&'a str, DecodeError> {
    match o.get(key) {
        Some(Value::String(s)) if (min..=max).contains(&s.len()) && !s.contains('\0') => Ok(s),
        _ => Err(DecodeError::field(key)),
    }
}

fn id(o: &Map<String, Value>, key: &str) -> Result<String, DecodeError> {
    text(o, key, 1, ID_MAX).map(str::to_owned)
}

fn reason(o: &Map<String, Value>) -> Result<String, DecodeError> {
    text(o, "reason", 0, REASON_MAX).map(str::to_owned)
}

fn token_hash(o: &Map<String, Value>) -> Result<String, DecodeError> {
    let hash = text(o, "token_hash", 64, 64)?;
    if hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        Ok(hash.to_owned())
    } else {
        Err(DecodeError::field("token_hash"))
    }
}

fn code(o: &Map<String, Value>) -> Result<u16, DecodeError> {
    o.get("code")
        .and_then(Value::as_u64)
        .filter(|c| (1000..=4999).contains(c))
        .and_then(|c| u16::try_from(c).ok())
        .ok_or_else(|| DecodeError::field("code"))
}

fn people(o: &Map<String, Value>) -> Result<Vec<Online>, DecodeError> {
    let Some(Value::Array(list)) = o.get("people") else {
        return Err(DecodeError::field("people"));
    };
    if list.len() > MAX_ONLINE {
        return Err(DecodeError::field("people"));
    }
    list.iter()
        .map(|p| {
            let Value::Object(p) = p else {
                return Err(DecodeError::field("people"));
            };
            let name = match p.get("name") {
                Some(Value::String(s))
                    if s.chars().count() <= ONLINE_NAME_MAX && !s.contains('\0') =>
                {
                    s.clone()
                }
                _ => return Err(DecodeError::field("name")),
            };
            let colour = text(p, "colour", 0, COLOUR_MAX)?.to_owned();
            Ok(Online { name, colour })
        })
        .collect()
}

/// The envelope a payload says. `Ok(None)`: a kind this node does not know (a newer node in a
/// rolling deploy). Fields it does not know are dropped; every field it reads is typed and
/// bounded.
pub fn decode(payload: &str) -> Result<Option<Envelope>, DecodeError> {
    let Ok(Value::Object(o)) = serde_json::from_str::<Value>(payload) else {
        return Err(DecodeError("the payload is not a JSON object".into()));
    };
    if o.get("v").and_then(Value::as_u64) != Some(VERSION) {
        return Err(DecodeError::field("v"));
    }
    let from = id(&o, "from")?;
    let Some(Value::String(kind)) = o.get("k") else {
        return Err(DecodeError::field("k"));
    };
    let msg = match kind.as_str() {
        "drop_account" => BusMsg::DropAccount {
            user: id(&o, "user")?,
            code: code(&o)?,
            reason: reason(&o)?,
        },
        "drop_session" => BusMsg::DropSession {
            token_hash: token_hash(&o)?,
            code: code(&o)?,
            reason: reason(&o)?,
        },
        "drop_user" => BusMsg::DropUser {
            user: id(&o, "user")?,
            org: id(&o, "org")?,
        },
        "close_document" => BusMsg::CloseDocument {
            doc: id(&o, "doc")?,
            reason: reason(&o)?,
        },
        "notify" => {
            let frame = match o.get("frame") {
                // (A frame that is no server message never reaches a client.)
                Some(Value::String(s)) if s.len() <= MAX_PAYLOAD * 2 => STANDARD
                    .decode(s)
                    .ok()
                    .filter(|f| (1..=MAX_PAYLOAD).contains(&f.len()))
                    .filter(|f| oswx_core::wire::decode_server(f).is_ok()),
                _ => None,
            };
            BusMsg::Notify {
                doc: id(&o, "doc")?,
                frame: Bytes::from(frame.ok_or_else(|| DecodeError::field("frame"))?),
            }
        }
        "forget_token" => BusMsg::ForgetToken {
            token_hash: token_hash(&o)?,
        },
        "forget_user" => BusMsg::ForgetUser {
            user: id(&o, "user")?,
        },
        "online" => BusMsg::Online {
            doc: id(&o, "doc")?,
            people: people(&o)?,
            count: o
                .get("count")
                .and_then(Value::as_u64)
                .and_then(|c| u32::try_from(c).ok())
                .ok_or_else(|| DecodeError::field("count"))?,
        },
        "ext" => {
            let topic = text(&o, "topic", 1, crate::bus::EXT_TOPIC_MAX)?.to_owned();
            let payload = o
                .get("payload")
                .cloned()
                .ok_or_else(|| DecodeError::field("payload"))?;
            crate::bus::check_ext(&topic, &payload).map_err(|e| {
                DecodeError::field(match e {
                    crate::bus::BusRefused::Topic => "topic",
                    _ => "payload",
                })
            })?;
            BusMsg::Ext { topic, payload }
        }
        _ => return Ok(None),
    };
    Ok(Some(Envelope { from, msg }))
}

/// How many publishes are on their way to the database, and who waits for them to be sent.
#[derive(Default)]
struct Pending {
    count: AtomicUsize,
    sent: Notify,
}

impl Pending {
    fn done(&self) {
        if self.count.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.sent.notify_waiters();
        }
    }
}

/// A bus over PostgreSQL's `LISTEN`/`NOTIFY`: one connection listens, another sends, each kept
/// alive by a task of its own that makes it again when it is lost. Dropping the bus ends the tasks.
pub struct PgBus {
    must: broadcast::Sender<Envelope>,
    soft: broadcast::Sender<Envelope>,
    gaps: watch::Sender<u64>,
    outgoing: mpsc::Sender<String>,
    pending: Arc<Pending>,
    listening: watch::Receiver<bool>,
    application_name: String,
    send_name: String,
    tasks: [AbortHandle; 2],
}

impl PgBus {
    /// Starts the bus on `channel` of the database at `database_url`: the listening task and the
    /// sending task. Must be called inside a tokio runtime. It returns at once;
    /// [`PgBus::listening`] waits until the first `LISTEN` holds.
    pub fn start(database_url: &str, channel: &str) -> Arc<PgBus> {
        let application_name = format!("oswx_bus:{}", hex::encode(rand::random::<[u8; 4]>()));
        let url = with_application_name(database_url, &application_name);
        let (must, _) = broadcast::channel(MUST_CAPACITY);
        let (soft, _) = broadcast::channel(SOFT_CAPACITY);
        let (gaps, _) = watch::channel(0);
        let (outgoing, queue) = mpsc::channel(OUTGOING);
        let (ready, listening) = watch::channel(false);
        let pending = Arc::new(Pending::default());
        let listen = tokio::spawn(listen_loop(
            url.clone(),
            channel.to_owned(),
            must.clone(),
            soft.clone(),
            gaps.clone(),
            ready,
        ));
        let send_name = format!("oswx_bus_send:{}", &application_name["oswx_bus:".len()..]);
        let send = tokio::spawn(send_loop(
            with_application_name(database_url, &send_name),
            channel.to_owned(),
            queue,
            pending.clone(),
        ));
        Arc::new(PgBus {
            must,
            soft,
            gaps,
            outgoing,
            pending,
            listening,
            application_name,
            send_name,
            tasks: [listen.abort_handle(), send.abort_handle()],
        })
    }

    /// Waits until the bus listens (its first `LISTEN` has succeeded), at most `wait`.
    pub async fn listening(&self, wait: Duration) -> anyhow::Result<()> {
        let mut ready = self.listening.clone();
        match tokio::time::timeout(wait, ready.wait_for(|up| *up)).await {
            Ok(Ok(_)) => Ok(()),
            _ => anyhow::bail!(
                "the bus did not start listening within {} s",
                wait.as_secs_f64()
            ),
        }
    }

    /// The `application_name` of the bus's connections (a test finds its backend by it).
    #[doc(hidden)]
    pub fn application_name(&self) -> &str {
        &self.application_name
    }

    /// The `application_name` of the sending connection (`oswx_bus_send:` and the same id).
    #[doc(hidden)]
    pub fn sender_application_name(&self) -> &str {
        &self.send_name
    }

    /// Ends both tasks at once, without a word to the database (a test that kills a node).
    #[doc(hidden)]
    pub fn stop(&self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Drop for PgBus {
    fn drop(&mut self) {
        self.stop();
    }
}

#[async_trait]
impl Bus for PgBus {
    async fn publish(&self, envelope: Envelope) -> anyhow::Result<()> {
        let payload = encode(&envelope)?;
        self.pending.count.fetch_add(1, Ordering::SeqCst);
        if self.outgoing.try_send(payload).is_err() {
            self.pending.done();
            anyhow::bail!("the bus's queue of publishes is full or its sender has ended");
        }
        Ok(())
    }

    fn subscribe(&self) -> Subscription {
        Subscription {
            must: self.must.subscribe(),
            soft: self.soft.subscribe(),
            gaps: self.gaps.subscribe(),
        }
    }

    async fn flush(&self, wait: Duration) {
        let waiting = async {
            loop {
                let sent = self.pending.sent.notified();
                tokio::pin!(sent);
                sent.as_mut().enable();
                if self.pending.count.load(Ordering::SeqCst) == 0 {
                    return;
                }
                sent.await;
            }
        };
        let _ = tokio::time::timeout(wait, waiting).await;
    }

    fn stop(&self) {
        PgBus::stop(self);
    }
}

/// `url` with `application_name` among its query parameters.
fn with_application_name(url: &str, name: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut parsed) => {
            parsed
                .query_pairs_mut()
                .append_pair("application_name", name);
            parsed.into()
        }
        Err(_) => url.to_owned(),
    }
}

/// Keeps one connection listening on `channel` and hands what it hears to the subscribers. When
/// the connection is lost it is made again after [`RECONNECT_PAUSE`], and once it listens again
/// the subscribers are told that messages may have been lost.
async fn listen_loop(
    url: String,
    channel: String,
    must: broadcast::Sender<Envelope>,
    soft: broadcast::Sender<Envelope>,
    gaps: watch::Sender<u64>,
    ready: watch::Sender<bool>,
) {
    let mut first = true;
    let mut warned = false;
    loop {
        let connecting = async {
            let mut listener = PgListener::connect(&url).await?;
            // (Ours to remake: a silent reconnect would hide the gap.)
            listener.eager_reconnect(false);
            listener.listen(&channel).await?;
            Ok::<_, sqlx::Error>(listener)
        };
        let mut listener = match tokio::time::timeout(LISTEN_WAIT, connecting).await {
            Ok(Ok(listener)) => listener,
            failed => {
                if !std::mem::replace(&mut warned, true) {
                    match failed {
                        Ok(Err(e)) => tracing::warn!("the bus cannot listen: {e}"),
                        _ => tracing::warn!("the bus cannot listen: the database is too slow"),
                    }
                }
                tokio::time::sleep(RECONNECT_PAUSE).await;
                continue;
            }
        };
        if warned {
            tracing::info!("the bus listens again");
            warned = false;
        }
        if first {
            first = false;
        } else {
            // (After the `LISTEN`: whatever came before it may be lost; what comes after is not.)
            gaps.send_modify(|n| *n += 1);
        }
        ready.send_replace(true);
        loop {
            match listener.try_recv().await {
                Ok(Some(notification)) => {
                    let payload = notification.payload();
                    if payload.len() > MAX_PAYLOAD {
                        // (Not parsed, not printed.)
                        tracing::warn!(
                            "a bus payload of {} bytes was dropped: over the {MAX_PAYLOAD} limit",
                            payload.len()
                        );
                        continue;
                    }
                    match decode(payload) {
                        Ok(Some(envelope)) => {
                            let sent = if envelope.msg.is_soft() {
                                soft.send(envelope)
                            } else {
                                must.send(envelope)
                            };
                            // (No subscriber: nobody to tell.)
                            let _ = sent;
                        }
                        Ok(None) => tracing::debug!(
                            "a bus message of a kind this node does not know ({} bytes) was ignored",
                            payload.len()
                        ),
                        Err(e) => tracing::warn!(
                            "a bus payload of {} bytes was dropped: {e}",
                            payload.len()
                        ),
                    }
                }
                Ok(None) => {
                    tracing::warn!("the bus lost its connection; listening again");
                    break;
                }
                Err(e) => {
                    tracing::warn!("the bus's connection failed: {e}; listening again");
                    break;
                }
            }
        }
        drop(listener);
        tokio::time::sleep(RECONNECT_PAUSE).await;
    }
}

/// Sends the queued payloads, one at a time and in order, over one connection that it makes again
/// when it is lost. A payload that cannot be sent is dropped (the bus delivers at most once), and
/// said so once per outage.
async fn send_loop(
    url: String,
    channel: String,
    mut queue: mpsc::Receiver<String>,
    pending: Arc<Pending>,
) {
    let mut conn: Option<PgConnection> = None;
    let mut warned = false;
    while let Some(payload) = queue.recv().await {
        if conn.is_none() {
            match tokio::time::timeout(LISTEN_WAIT, PgConnection::connect(&url)).await {
                Ok(Ok(made)) => {
                    if std::mem::replace(&mut warned, false) {
                        tracing::info!("the bus sends again");
                    }
                    conn = Some(made);
                }
                failed => {
                    if !std::mem::replace(&mut warned, true) {
                        match failed {
                            Ok(Err(e)) => tracing::warn!("the bus cannot send: {e}"),
                            _ => tracing::warn!("the bus cannot send: the database is too slow"),
                        }
                    }
                    // (The queue is emptied, not tried payload by payload: at most once.)
                    pending.done();
                    while queue.try_recv().is_ok() {
                        pending.done();
                    }
                    tokio::time::sleep(RECONNECT_PAUSE).await;
                    continue;
                }
            }
        }
        if let Some(c) = conn.as_mut() {
            let sending = sqlx::query("SELECT pg_notify($1, $2)")
                .bind(&channel)
                .bind(&payload)
                .execute(c);
            match tokio::time::timeout(LISTEN_WAIT, sending).await {
                Ok(Ok(_)) => {}
                failed => {
                    conn = None;
                    if !std::mem::replace(&mut warned, true) {
                        match failed {
                            Ok(Err(e)) => tracing::warn!("the bus cannot send: {e}"),
                            _ => tracing::warn!("the bus cannot send: the database is too slow"),
                        }
                    }
                }
            }
        }
        pending.done();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(msg: BusMsg) -> Envelope {
        Envelope {
            from: "node-1".into(),
            msg,
        }
    }

    fn hash() -> String {
        "0123456789abcdef".repeat(4)
    }

    fn every_message() -> Vec<BusMsg> {
        vec![
            BusMsg::DropAccount {
                user: "u1".into(),
                code: 4401,
                reason: "sign in again".into(),
            },
            BusMsg::DropSession {
                token_hash: hash(),
                code: 4401,
                reason: "sign in again".into(),
            },
            BusMsg::DropUser {
                user: "u1".into(),
                org: "o1".into(),
            },
            BusMsg::CloseDocument {
                doc: "d1".into(),
                reason: "deleted".into(),
            },
            BusMsg::Notify {
                doc: "d1".into(),
                frame: oswx_core::wire::encode_server(
                    &oswx_core::wire::ServerMsg::ReferenceUpdate {
                        document: "part".into(),
                        components: vec!["c1".into()],
                    },
                ),
            },
            BusMsg::ForgetToken { token_hash: hash() },
            BusMsg::ForgetUser { user: "u1".into() },
            BusMsg::Online {
                doc: "d1".into(),
                people: vec![
                    Online {
                        name: "Ada é".into(),
                        colour: "#abcdef".into(),
                    },
                    Online {
                        name: String::new(),
                        colour: String::new(),
                    },
                ],
                count: 12,
            },
        ]
    }

    /// Field by field (`BusMsg` has no `PartialEq`: a token hash is not for comparing by accident).
    fn same(a: &BusMsg, b: &BusMsg) -> bool {
        match (a, b) {
            (
                BusMsg::DropAccount { user, code, reason },
                BusMsg::DropAccount {
                    user: u,
                    code: c,
                    reason: r,
                },
            ) => (user, code, reason) == (u, c, r),
            (
                BusMsg::DropSession {
                    token_hash,
                    code,
                    reason,
                },
                BusMsg::DropSession {
                    token_hash: t,
                    code: c,
                    reason: r,
                },
            ) => (token_hash, code, reason) == (t, c, r),
            (BusMsg::DropUser { user, org }, BusMsg::DropUser { user: u, org: o }) => {
                (user, org) == (u, o)
            }
            (
                BusMsg::CloseDocument { doc, reason },
                BusMsg::CloseDocument { doc: d, reason: r },
            ) => (doc, reason) == (d, r),
            (BusMsg::Notify { doc, frame }, BusMsg::Notify { doc: d, frame: f }) => {
                (doc, frame) == (d, f)
            }
            (BusMsg::ForgetToken { token_hash }, BusMsg::ForgetToken { token_hash: t }) => {
                token_hash == t
            }
            (BusMsg::ForgetUser { user }, BusMsg::ForgetUser { user: u }) => user == u,
            (
                BusMsg::Online { doc, people, count },
                BusMsg::Online {
                    doc: d,
                    people: p,
                    count: c,
                },
            ) => {
                doc == d
                    && count == c
                    && people.len() == p.len()
                    && people
                        .iter()
                        .zip(p)
                        .all(|(x, y)| x.name == y.name && x.colour == y.colour)
            }
            _ => false,
        }
    }

    #[test]
    fn every_message_goes_both_ways() {
        for msg in every_message() {
            let sent = envelope(msg);
            let text = encode(&sent).unwrap();
            assert!(text.len() <= MAX_PAYLOAD);
            let got = decode(&text).unwrap().expect("a known kind");
            assert_eq!(got.from, "node-1");
            assert!(
                same(&sent.msg, &got.msg),
                "{:?} became {:?}",
                sent.msg,
                got.msg
            );
        }
    }

    #[test]
    fn a_message_over_the_limit_is_not_encoded() {
        let sent = envelope(BusMsg::Notify {
            doc: "d1".into(),
            frame: Bytes::from(vec![7u8; 6_000]),
        });
        let refused = encode(&sent).unwrap_err().to_string();
        assert!(refused.contains("bytes"), "{refused}");
        // (A frame that fits is carried.)
        let sent = envelope(BusMsg::Notify {
            doc: "d1".into(),
            frame: Bytes::from(vec![7u8; 5_000]),
        });
        assert!(encode(&sent).is_ok());
    }

    /// A good payload of each kind, as JSON, to spoil one field at a time.
    fn good(kind: &str) -> Value {
        let text = encode(
            &every_message()
                .into_iter()
                .map(envelope)
                .find(|e| {
                    let t = encode(e).unwrap();
                    t.contains(&format!("\"k\":\"{kind}\""))
                })
                .unwrap(),
        )
        .unwrap();
        serde_json::from_str(&text).unwrap()
    }

    fn spoiled(kind: &str, key: &str, value: Value) -> String {
        let mut v = good(kind);
        v[key] = value;
        v.to_string()
    }

    #[test]
    fn a_forged_payload_is_dropped_field_by_field() {
        let long_people = (0..9)
            .map(|_| serde_json::json!({"name": "a", "colour": "b"}))
            .collect::<Vec<_>>();
        let bad = [
            spoiled("drop_account", "v", 2.into()),
            spoiled("drop_account", "from", "f".repeat(65).into()),
            spoiled("drop_account", "from", "".into()),
            spoiled("drop_account", "user", "".into()),
            spoiled("drop_account", "user", "u".repeat(65).into()),
            spoiled("drop_account", "code", 70000.into()),
            spoiled("drop_account", "code", 999.into()),
            spoiled("drop_account", "code", (-1).into()),
            spoiled("drop_account", "code", 4401.5.into()),
            spoiled("drop_account", "code", "4401".into()),
            spoiled("drop_account", "reason", "r".repeat(124).into()),
            spoiled("drop_account", "reason", "a\u{0}b".into()),
            spoiled("drop_session", "token_hash", "a".repeat(63).into()),
            spoiled("drop_session", "token_hash", "A".repeat(64).into()),
            spoiled("drop_session", "token_hash", "g".repeat(64).into()),
            spoiled("forget_token", "token_hash", Value::Null),
            spoiled("online", "people", long_people.into()),
            spoiled(
                "online",
                "people",
                serde_json::json!([{"name": "n".repeat(65), "colour": "c"}]),
            ),
            spoiled(
                "online",
                "people",
                serde_json::json!([{"name": "n", "colour": "c".repeat(65)}]),
            ),
            spoiled(
                "online",
                "people",
                serde_json::json!([{"name": "n\u{0}", "colour": "c"}]),
            ),
            spoiled("online", "people", serde_json::json!(["n"])),
            spoiled("online", "count", (-1).into()),
            spoiled("online", "count", 4_294_967_296u64.into()),
            spoiled("online", "count", "3".into()),
            spoiled("notify", "frame", "not base64!".into()),
            spoiled("notify", "frame", "".into()),
            spoiled("notify", "frame", 5.into()),
            spoiled("notify", "frame", STANDARD.encode(vec![1u8; 7_001]).into()),
            spoiled("notify", "doc", "d\u{0}".into()),
            // (Base64 of bytes that are no server message.)
            spoiled("notify", "frame", STANDARD.encode(b"not a frame").into()),
            spoiled(
                "notify",
                "frame",
                STANDARD.encode([0xc1u8, 0xff, 0x00]).into(),
            ),
            // (Valid MessagePack that is no server message: an empty map, a map with no `t`, an
            // array.)
            spoiled("notify", "frame", STANDARD.encode([0x80u8]).into()),
            spoiled(
                "notify",
                "frame",
                STANDARD.encode([0x81u8, 0xa1, b'x', 0x01]).into(),
            ),
            spoiled("notify", "frame", STANDARD.encode([0x90u8]).into()),
            // (NaN is not JSON, and is not a number to this reader either.)
            r#"{"v":1,"from":"n","k":"drop_account","user":"u","code":NaN,"reason":""}"#.into(),
            r#"{"v":1,"from":"n","k":"online","doc":"d","people":[],"count":NaN}"#.into(),
            "not json".into(),
            "[]".into(),
            "null".into(),
            r#"{"v":1,"from":"n"}"#.into(),
            r#"{"v":1,"from":"n","k":7}"#.into(),
            r#"{"from":"n","k":"forget_user","user":"u"}"#.into(),
        ];
        for payload in &bad {
            assert!(decode(payload).is_err(), "taken: {payload}");
        }
        // An unknown kind is ignored, and so is a field it does not know.
        let unknown = r#"{"v":1,"from":"n","k":"something_new","x":1}"#;
        assert!(decode(unknown).unwrap().is_none());
        let extra = r#"{"v":1,"from":"n","k":"forget_user","user":"u","extra":{"a":[1]}}"#;
        let got = decode(extra).unwrap().unwrap();
        assert!(matches!(got.msg, BusMsg::ForgetUser { ref user } if user == "u"));
        // The error names a field and never its content.
        let e = decode(&spoiled(
            "drop_account",
            "reason",
            "S3CRET".repeat(30).into(),
        ))
        .unwrap_err()
        .to_string();
        assert!(!e.contains("S3CRET"), "{e}");
        assert!(e.contains("reason"), "{e}");
    }

    #[test]
    fn the_name_is_counted_in_characters_and_the_colour_in_bytes() {
        let mut v = good("online");
        v["people"] = serde_json::json!([{"name": "é".repeat(64), "colour": "c"}]);
        assert!(decode(&v.to_string()).unwrap().is_some());
    }
}
