//! Extension points: paid features (seat limits, quotas, audit, extra routes) attach here from
//! outside, as a [`Extensions`] implementation in [`crate::AppState::ext`].
//!
//! Every method has a default that does nothing (or allows everything), which is the open-source
//! server, [`NoExtensions`].
//!
//! The server never calls a hook directly: each call goes through this module, which runs it on a
//! task of its own and waits at most [`Extensions::hook_timeout`] for it, never while a database
//! transaction is open (so a slow hook delays only its own request, or for an event the deliveries
//! after it):
//!
//! - The refusing hooks are asked **before the request's transaction begins**:
//!   [`check_seat`] ([`Extensions::may_add_member`], then [`Extensions::quota`] for
//!   [`Quota::Members`]) when an invite is made and when one is accepted by someone not yet a
//!   member; [`check_quota`] ([`Extensions::quota`]) before a project is created
//!   ([`Quota::Projects`]), before a document is created ([`Quota::Documents`]), and before a blob
//!   that is not stored yet is uploaded ([`Quota::BlobBytes`], with its declared size, or the
//!   largest a blob may be when it declares none); [`check_org_delete`]
//!   ([`Extensions::before_org_delete`]) before an organisation is deleted. A refusal is a
//!   [`Refusal`]: made from a string it answers 402 with that text (or a default one); made with
//!   [`Refusal::new`] it answers its own status (400 to 499), a code, a message and perhaps a
//!   link, all bounded (see [`Refusal`]). A hook that times
//!   out or panics counts as a refusal and answers 409 "try again" (logged as an error with the
//!   organisation's id). Because the answer is given before the transaction, the transaction checks
//!   that what was approved still holds (e.g. the member count has not grown) and otherwise answers
//!   409 "try again" without asking again.
//! - The notifying hooks are called **after the commit**, after the session cache and the open
//!   documents have been updated and after any email: [`notify_member_added`] and
//!   [`notify_member_removed`]. A timeout or panic is logged and ignored: the request has already
//!   happened. (The Python server called the member hooks inside its transaction so they could write
//!   to it; an extension here keeps its own state.)
//! - Events ([`Extensions::on_event`]) are delivered by the outbox ([`crate::outbox`]): an event is
//!   written in the transaction of its change, and a job delivers it afterwards. Delivery is at least
//!   once: after a failure (an error, a timeout or a panic) or a crash the same event comes again,
//!   with the same [`Delivery::id`], and it is retried until the hook answers `Ok`.
//!
//! The refusing and notifying hooks are told who acts and from where, in a [`Context`] (the request's account, session,
//! address, user agent and client, and its request id); a command line action has
//! [`Context::cli`].

use std::borrow::Cow;
use std::fmt;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::task::JoinHandle;

use crate::error::ApiError;
use crate::jobs::AbortOnDrop;
use crate::state::AppState;
use crate::store::Id;

/// How long the server waits for a hook unless the extension says otherwise.
pub const HOOK_TIMEOUT: Duration = Duration::from_secs(5);

/// What a hook that did not answer in time (or panicked) is told to the person.
pub const HOOK_FAILED: &str =
    "the server could not check this with its extensions in time; try again";

/// Something that happened, for an audit log ([`Extensions::on_event`]). Events carry ids and the
/// acting account, never names, email addresses, tokens or content. `by` is the account that did it.
///
/// **A stored format** ([`crate::outbox`]): an event waits in the database as JSON and is read back
/// by whichever version runs then, newer or (in a rolling upgrade) older. A new field is an
/// `Option` or has a `#[serde(default)]`; a variant or a field is never renamed (nor a field
/// removed); a newer node's row must stay readable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Event {
    /// An account was created (and signed in).
    Registered { user: Id },
    /// An account signed in with its password.
    SignedIn { user: Id },
    /// An account was created by signing in through a provider (`google` or `github`) for the
    /// first time. (The session itself starts when the app exchanges its code:
    /// [`Event::SignedInWithProvider`].)
    RegisteredWithProvider { user: Id, provider: String },
    /// An account signed in through a provider: the app exchanged the browser's one-time code for a
    /// session. (Which provider is not known at that point: the code's row does not say; the
    /// account's providers are in `oauth_identities`.)
    SignedInWithProvider { user: Id },
    /// A provider identity was attached to an account: by its owner (link), or on a first sign-in
    /// through it to an account whose address was confirmed.
    ProviderLinked { user: Id, provider: String },
    /// An account's owner removed a provider from it.
    ProviderUnlinked { user: Id, provider: String },
    /// A session was ended by its owner.
    SignedOut { user: Id },
    /// An account changed its password (its other sessions ended).
    PasswordChanged { user: Id },
    /// A password reset link was sent to an account's address.
    PasswordResetRequested { user: Id },
    /// An account's password was set through a reset link (every session ended).
    PasswordResetCompleted { user: Id },
    /// An organisation was created; its creator is its owner.
    OrgCreated { org: Id, by: Id },
    /// An organisation was renamed.
    OrgRenamed { org: Id, by: Id },
    /// Someone joined an organisation (by accepting an invite).
    MemberAdded {
        org: Id,
        user: Id,
        role: Cow<'static, str>,
    },
    /// Someone left an organisation or was removed from it (and from its projects).
    MemberRemoved { org: Id, user: Id, by: Id },
    /// A member's organisation role changed.
    MemberRoleChanged {
        org: Id,
        user: Id,
        role: Cow<'static, str>,
        by: Id,
    },
    /// An invite was made.
    InviteCreated { org: Id, invite: Id, by: Id },
    /// An invite was used.
    InviteAccepted { org: Id, invite: Id, by: Id },
    /// An invite was withdrawn before anyone used it.
    InviteRevoked { org: Id, invite: Id, by: Id },
    /// A project was created; its creator owns it.
    ProjectCreated { org: Id, project: Id, by: Id },
    /// A project was copied as a new one (after its `ProjectCreated`); `documents` is how many
    /// documents the copy holds.
    ProjectCopied {
        org: Id,
        project: Id,
        from: Id,
        documents: u64,
        by: Id,
    },
    /// A project was renamed.
    ProjectRenamed { org: Id, project: Id, by: Id },
    /// A project became a library or a library a project (`kind` is the new one).
    ProjectKindChanged {
        org: Id,
        project: Id,
        kind: Cow<'static, str>,
        by: Id,
    },
    /// A project was deleted with everything in it.
    ProjectDeleted { org: Id, project: Id, by: Id },
    /// Someone was given a role in a project, or their role changed.
    ProjectMemberSet {
        org: Id,
        project: Id,
        user: Id,
        role: Cow<'static, str>,
        by: Id,
    },
    /// Someone's role in a project was taken away.
    ProjectMemberRemoved {
        org: Id,
        project: Id,
        user: Id,
        by: Id,
    },
    /// A document was created.
    DocumentCreated {
        org: Id,
        project: Id,
        document: Id,
        by: Id,
    },
    /// A document was renamed.
    DocumentRenamed {
        org: Id,
        project: Id,
        document: Id,
        by: Id,
    },
    /// A document was moved into a folder (`None`: the top of the project).
    DocumentMoved {
        org: Id,
        project: Id,
        document: Id,
        folder: Option<Id>,
        by: Id,
    },
    /// A document was deleted (the row stays, marked deleted).
    DocumentDeleted {
        org: Id,
        project: Id,
        document: Id,
        by: Id,
    },
    /// A document was put back to an earlier state (as one new change, `seq`).
    DocumentRestored {
        org: Id,
        project: Id,
        document: Id,
        seq: u64,
        by: Id,
    },
    /// A named version of a document was made.
    VersionCreated {
        org: Id,
        project: Id,
        document: Id,
        version: Id,
        by: Id,
    },
    /// A named version of a document was deleted.
    VersionDeleted {
        org: Id,
        project: Id,
        document: Id,
        version: Id,
        by: Id,
    },
    /// A folder was created.
    FolderCreated {
        org: Id,
        project: Id,
        folder: Id,
        by: Id,
    },
    /// A folder was renamed.
    FolderRenamed {
        org: Id,
        project: Id,
        folder: Id,
        by: Id,
    },
    /// A folder was moved into another (`parent: None`: the top of the project).
    FolderMoved {
        org: Id,
        project: Id,
        folder: Id,
        parent: Option<Id>,
        by: Id,
    },
    /// A folder was deleted; what was in it moved to its parent.
    FolderDeleted {
        org: Id,
        project: Id,
        folder: Id,
        by: Id,
    },
    /// An account was deleted by its owner: emptied, signed out everywhere and taken out of its
    /// organisations (a [`Event::MemberRemoved`] for each comes first).
    AccountDeleted { user: Id },
    /// An account's owner began downloading what the server holds about them.
    AccountExported { user: Id },
    /// An account was disabled (it cannot sign in, and its sessions ended); `by` is the operator,
    /// `None` from the command line.
    AccountDisabled { user: Id, by: Option<Id> },
    /// A disabled account was enabled again.
    AccountEnabled { user: Id, by: Option<Id> },
    /// An account was made a server administrator.
    ServerAdminGranted { user: Id, by: Option<Id> },
    /// An operator set an account's password (its sessions ended).
    PasswordSetByOperator { user: Id },
    /// An organisation was deleted with everything in it.
    OrgDeleted { org: Id, by: Id },
    /// An owner began downloading an organisation's export (which may not have been read to its
    /// end).
    OrgExported { org: Id, by: Id },
    /// On a split server: the last owner's account was deleted, and the longest-standing admin,
    /// `user`, was made owner.
    OwnerPromoted { org: Id, user: Id },
    /// On a split server: the last owner's account was deleted and there was no admin to take
    /// over.
    OrgOwnerless { org: Id },
}

impl Event {
    /// The organisation it happened in; `None` for what happens to an account alone.
    pub fn org(&self) -> Option<&str> {
        match self {
            Self::OrgCreated { org, .. }
            | Self::OrgRenamed { org, .. }
            | Self::MemberAdded { org, .. }
            | Self::MemberRemoved { org, .. }
            | Self::MemberRoleChanged { org, .. }
            | Self::InviteCreated { org, .. }
            | Self::InviteAccepted { org, .. }
            | Self::InviteRevoked { org, .. }
            | Self::ProjectCreated { org, .. }
            | Self::ProjectCopied { org, .. }
            | Self::ProjectRenamed { org, .. }
            | Self::ProjectKindChanged { org, .. }
            | Self::ProjectDeleted { org, .. }
            | Self::ProjectMemberSet { org, .. }
            | Self::ProjectMemberRemoved { org, .. }
            | Self::DocumentCreated { org, .. }
            | Self::DocumentRenamed { org, .. }
            | Self::DocumentMoved { org, .. }
            | Self::DocumentDeleted { org, .. }
            | Self::DocumentRestored { org, .. }
            | Self::VersionCreated { org, .. }
            | Self::VersionDeleted { org, .. }
            | Self::FolderCreated { org, .. }
            | Self::FolderRenamed { org, .. }
            | Self::FolderMoved { org, .. }
            | Self::FolderDeleted { org, .. }
            | Self::OrgDeleted { org, .. }
            | Self::OrgExported { org, .. }
            | Self::OwnerPromoted { org, .. }
            | Self::OrgOwnerless { org } => Some(org),
            Self::Registered { .. }
            | Self::SignedIn { .. }
            | Self::RegisteredWithProvider { .. }
            | Self::SignedInWithProvider { .. }
            | Self::ProviderLinked { .. }
            | Self::ProviderUnlinked { .. }
            | Self::SignedOut { .. }
            | Self::PasswordChanged { .. }
            | Self::PasswordResetRequested { .. }
            | Self::PasswordResetCompleted { .. }
            | Self::AccountDeleted { .. }
            | Self::AccountExported { .. }
            | Self::AccountDisabled { .. }
            | Self::AccountEnabled { .. }
            | Self::ServerAdminGranted { .. }
            | Self::PasswordSetByOperator { .. } => None,
        }
    }
}

/// One delivery of an [`Event`] to [`Extensions::on_event`]. It may be repeated (a crash between
/// the delivery and its removal from the outbox), with the same `id`.
#[derive(Debug, Clone)]
pub struct Delivery {
    pub id: i64,
    pub created_at: f64,
    /// The directory event it came from (4c2); `None` when it was written here.
    pub source_id: Option<i64>,
    pub ctx: Context,
    pub event: Event,
}

/// The databases the server runs on, for [`Extensions::migrations`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Sqlite,
    Postgres,
}

/// Where a migration's tables live: in the directory (the one database that holds accounts,
/// organisations and everything shared), in a region's database (documents), or in both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    Directory,
    Region,
    Both,
}

impl Scope {
    /// The scope as one word (`"directory"`, `"region"`, `"both"`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Directory => "directory",
            Self::Region => "region",
            Self::Both => "both",
        }
    }
}

/// One step of an extension's schema ([`Extensions::migrations`]). The id names the step and
/// never changes (`"0001_seats"`); the same step has the same id and the same scope in both
/// dialects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Migration {
    pub id: &'static str,
    pub scope: Scope,
    pub sql: &'static str,
}

/// Why an extension's migrations cannot be used ([`check_migrations`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MigrationsError {
    /// The two dialects do not have the same number of migrations.
    #[error(
        "the extension has {sqlite} migrations for SQLite and {postgres} for PostgreSQL; it \
         must have the same number, in the same order, for both"
    )]
    Counts { sqlite: usize, postgres: usize },
    /// A migration has no SQL in it.
    #[error("the extension's migration {version} for {dialect:?} is empty")]
    Empty { dialect: Dialect, version: usize },
    /// A migration has no id.
    #[error("the extension's migration {version} for {dialect:?} has no id")]
    NoId { dialect: Dialect, version: usize },
    /// The dialects have different steps at one place: their ids differ.
    #[error(
        "the extension's migration {version} is {sqlite:?} for SQLite and {postgres:?} for \
         PostgreSQL; both dialects must have the same steps in the same order"
    )]
    Ids {
        version: usize,
        sqlite: &'static str,
        postgres: &'static str,
    },
    /// Two migrations have one id.
    #[error("the extension has two migrations called {id:?}")]
    Repeated { id: &'static str },
    /// The dialects give one step different scopes.
    #[error(
        "the extension's migration {id:?} has the scope {sqlite:?} for SQLite and {postgres:?} \
         for PostgreSQL; both dialects must give a step the same scope"
    )]
    Scopes {
        id: &'static str,
        sqlite: Scope,
        postgres: Scope,
    },
}

/// Checks the rule of [`Extensions::migrations`] as far as it can be seen without a database:
/// both dialects have the same steps (the same ids, in the same order), every id is given once,
/// and no migration is empty. The server checks this before it connects to a database for an
/// extension (start, `migrate`, `db-status`); an extension's own tests should call it, and apply
/// both lists to a database of each kind.
pub fn check_migrations(ext: &dyn Extensions) -> Result<(), MigrationsError> {
    let (sqlite, postgres) = (
        ext.migrations(Dialect::Sqlite),
        ext.migrations(Dialect::Postgres),
    );
    if sqlite.len() != postgres.len() {
        return Err(MigrationsError::Counts {
            sqlite: sqlite.len(),
            postgres: postgres.len(),
        });
    }
    for (dialect, list) in [(Dialect::Sqlite, &sqlite), (Dialect::Postgres, &postgres)] {
        for (place, migration) in list.iter().enumerate() {
            let version = place + 1;
            if migration.id.trim().is_empty() {
                return Err(MigrationsError::NoId { dialect, version });
            }
            if migration.sql.trim().is_empty() {
                return Err(MigrationsError::Empty { dialect, version });
            }
        }
    }
    let mut seen = std::collections::HashSet::new();
    for (place, (ours, theirs)) in sqlite.iter().zip(&postgres).enumerate() {
        if ours.id != theirs.id {
            return Err(MigrationsError::Ids {
                version: place + 1,
                sqlite: ours.id,
                postgres: theirs.id,
            });
        }
        if ours.scope != theirs.scope {
            return Err(MigrationsError::Scopes {
                id: ours.id,
                sqlite: ours.scope,
                postgres: theirs.scope,
            });
        }
        if !seen.insert(ours.id) {
            return Err(MigrationsError::Repeated { id: ours.id });
        }
    }
    Ok(())
}

/// The longest `User-Agent` a [`Context`] carries, in characters.
pub const USER_AGENT_MAX: usize = 256;
/// The longest `x-oswx-client` a [`Context`] carries, in bytes.
pub const CLIENT_MAX: usize = 64;
/// The largest body limit a group of an extension's routes may ask for.
pub const EXT_BODY_LIMIT_MAX: usize = 64 << 20;
/// The shortest and longest time limit of a group of an extension's routes.
pub const EXT_TIMEOUT_MIN: Duration = Duration::from_secs(1);
pub const EXT_TIMEOUT_MAX: Duration = Duration::from_secs(600);
/// The longest message of a [`Refusal`], in characters (a longer one is cut).
pub const REFUSAL_MESSAGE_MAX: usize = 500;
/// The longest link of a [`Refusal`], in bytes (a longer one is left out).
pub const REFUSAL_URL_MAX: usize = 2_048;

/// Who acts and from where, for every hook. What the server could read of the request is here
/// bounded and never trusted further than that; a field the request did not give is `None`.
///
/// **A stored format** ([`crate::outbox`]), as [`Event`] is: a new field is an `Option` or has a
/// `#[serde(default)]`; a field is never renamed or removed; a newer node's row must stay readable.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Context {
    /// The account that acts (the one registering or signing in, for those requests).
    pub actor: Option<Id>,
    /// The hash of the session's token (never the token): which session acted.
    pub session_hash: Option<String>,
    /// The client's address, as [`crate::client_addr`] reads it.
    pub address: Option<String>,
    /// The `User-Agent`, at most [`USER_AGENT_MAX`] characters.
    pub user_agent: Option<String>,
    /// The `x-oswx-client` header (at most [`CLIENT_MAX`] bytes of `[A-Za-z0-9._/-]`), `"cli"` for
    /// a command line action, `"console"` for the operator console.
    pub client: Option<String>,
    /// The request's id (also its answer's `x-request-id` header).
    pub request_id: Option<String>,
}

impl Context {
    /// The context of an action taken on the command line (no request, no session).
    pub fn cli() -> Self {
        Self {
            client: Some("cli".to_owned()),
            ..Self::default()
        }
    }

    /// This context with `user` as the actor.
    #[must_use]
    pub fn with_actor(mut self, user: &str) -> Self {
        self.actor = Some(user.to_owned());
        self
    }
}

impl fmt::Debug for Context {
    /// The session, the address and the user agent are personal or secret: never printed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = |o: &Option<String>| o.as_ref().map(|_| "<redacted>");
        f.debug_struct("Context")
            .field("actor", &self.actor)
            .field("session_hash", &redacted(&self.session_hash))
            .field("address", &redacted(&self.address))
            .field("user_agent", &redacted(&self.user_agent))
            .field("client", &self.client)
            .field("request_id", &self.request_id)
            .finish()
    }
}

/// Why an extension refuses a request. Made from a string it is the old plain refusal: 402 with
/// the text as the `detail`. Made with [`Refusal::new`] it answers its own status with `detail`
/// `{"code", "message", "url"?}`, and is kept within bounds whatever the extension gave: a status
/// outside 400 to 499 answers 402; a code that is not `^[a-z][a-z0-9_]{0,63}$` is `refused`; a
/// message is cut to [`REFUSAL_MESSAGE_MAX`] characters; a link over [`REFUSAL_URL_MAX`] bytes, or
/// not `http://` or `https://`, is left out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub status: StatusCode,
    pub code: String,
    pub message: String,
    pub url: Option<String>,
    plain: bool,
}

impl Refusal {
    pub fn new(status: StatusCode, code: &str, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.to_owned(),
            message: message.into(),
            url: None,
            plain: false,
        }
        .clamped()
    }

    /// Where the person can go about this (a sign-in page, a billing page).
    #[must_use]
    pub fn with_url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self.clamped()
    }

    /// Whether this is the old plain refusal (from a string).
    pub(crate) fn is_plain(&self) -> bool {
        self.plain
    }

    /// The same, held to the bounds above (fields are public, so this is applied again when the
    /// refusal is answered).
    #[must_use]
    pub fn clamped(mut self) -> Self {
        if !self.status.is_client_error() {
            self.status = StatusCode::PAYMENT_REQUIRED;
        }
        if !valid_code(&self.code) {
            self.code = "refused".to_owned();
        }
        if self.message.chars().count() > REFUSAL_MESSAGE_MAX {
            self.message = self.message.chars().take(REFUSAL_MESSAGE_MAX).collect();
        }
        if self.url.as_deref().is_some_and(|u| !valid_url(u)) {
            self.url = None;
        }
        self
    }
}

fn valid_code(code: &str) -> bool {
    let mut chars = code.chars();
    code.len() <= 64
        && chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn valid_url(url: &str) -> bool {
    url.len() <= REFUSAL_URL_MAX
        && (url.starts_with("http://") || url.starts_with("https://"))
        && !url.bytes().any(|b| b <= b' ' || b == 0x7f)
}

impl From<String> for Refusal {
    fn from(message: String) -> Self {
        Self {
            status: StatusCode::PAYMENT_REQUIRED,
            code: "refused".to_owned(),
            message,
            url: None,
            plain: true,
        }
    }
}

impl From<&str> for Refusal {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}

/// A group of an extension's routes ([`Extensions::routes`]) with its own limits.
pub struct ExtRoutes {
    pub router: axum::Router,
    /// The largest request body, in bytes (at most [`EXT_BODY_LIMIT_MAX`]).
    pub body_limit: usize,
    /// The time to answer in, from [`EXT_TIMEOUT_MIN`] to [`EXT_TIMEOUT_MAX`]; `None`: the
    /// server's `request_timeout`.
    pub timeout: Option<Duration>,
}

impl ExtRoutes {
    /// The routes with the default body limit ([`crate::routes::DEFAULT_BODY_LIMIT`]) and time
    /// limit.
    pub fn new(router: axum::Router) -> Self {
        Self {
            router,
            body_limit: crate::routes::DEFAULT_BODY_LIMIT,
            timeout: None,
        }
    }

    /// Takes bodies up to `bytes`. Panics over [`EXT_BODY_LIMIT_MAX`]: that is a mistake in the
    /// extension, found when the server starts.
    #[must_use]
    pub fn body_limit(mut self, bytes: usize) -> Self {
        self.body_limit = bytes;
        self.checked()
    }

    /// Answers within `d` (held to [`EXT_TIMEOUT_MIN`] to [`EXT_TIMEOUT_MAX`]).
    #[must_use]
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
        self.checked()
    }

    /// The group, with its limits held to their bounds: a body limit over the largest panics, a
    /// time limit outside its range is moved to the nearest end.
    #[must_use]
    pub(crate) fn checked(mut self) -> Self {
        assert!(
            self.body_limit <= EXT_BODY_LIMIT_MAX,
            "an extension's routes ask for a body limit over {EXT_BODY_LIMIT_MAX} bytes"
        );
        self.timeout = self
            .timeout
            .map(|d| d.clamp(EXT_TIMEOUT_MIN, EXT_TIMEOUT_MAX));
        self
    }
}

/// What the server knows of the account `GET /api/me` answers for, for [`Extensions::me_info`].
#[derive(Debug, Clone, Copy)]
pub struct MeView<'a> {
    pub user: &'a Id,
    pub is_server_admin: bool,
    /// Whether the account owns an organisation.
    pub owns_an_org: bool,
}

/// What an organisation is about to have one more of ([`Extensions::quota`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Quota {
    /// A member.
    Members,
    /// A project.
    Projects,
    /// A document.
    Documents,
    /// Stored blob bytes: this many more.
    BlobBytes(u64),
    /// This many more documents at once (a project copy), at most the copy's cap of 1000. An
    /// edition that limits documents must judge it: a `_ => Ok(())` arm lets a copy past the limit.
    MoreDocuments(u64),
}

#[async_trait]
pub trait Extensions: Send + Sync + 'static {
    /// How long the server waits for one call of any hook below ([`HOOK_TIMEOUT`] by default).
    fn hook_timeout(&self) -> Duration {
        HOOK_TIMEOUT
    }

    /// May this organisation take one more member? `current_members` is how many it has now.
    /// Asked (before the transaction) when an invite is made and when one is accepted by someone not
    /// yet a member; `Err(reason)` refuses (a string: 402 and the reason, or "this organisation has
    /// no free seats" if it is empty).
    async fn may_add_member(
        &self,
        _ctx: &Context,
        _org: &Id,
        _current_members: usize,
    ) -> Result<(), Refusal> {
        Ok(())
    }

    /// Someone joined the organisation (after the commit).
    async fn member_added(&self, _ctx: &Context, _org: &Id, _user: &Id) {}

    /// Someone left the organisation or was removed (after the commit, once their open documents
    /// are closed).
    async fn member_removed(&self, _ctx: &Context, _org: &Id, _user: &Id) {}

    /// Asked before an organisation is deleted (before the transaction); `Err(reason)` refuses
    /// (it still has a paid subscription, say).
    async fn before_org_delete(&self, _ctx: &Context, _org: &Id) -> Result<(), Refusal> {
        Ok(())
    }

    /// Extra routes, in groups that each have their own body limit and time limit
    /// ([`ExtRoutes`]), merged into the app. They must not set a fallback, and must not repeat a
    /// route the server has.
    fn routes(&self, _state: AppState) -> Vec<ExtRoutes> {
        Vec::new()
    }

    /// SQL migrations for the extension's own tables ([`Migration`]: an id, a scope and the SQL in
    /// the words of the database `dialect`), applied in order after the server's own. They must
    /// never touch the server's tables.
    ///
    /// **The same steps, in the same order, for both dialects**: migration *n* is one step of
    /// the extension's schema, written twice under one id and one scope. The database records
    /// which steps it has had by their place in the list, so a step that one database does not
    /// need is still there for it, as a statement that changes nothing (`SELECT 1`). A released
    /// migration is never edited or removed, and its scope never changes (it says which half of
    /// a split server has had it); a new one goes at the end. [`check_migrations`]
    /// checks what can be checked of this without a database (the server does, before it
    /// connects; call it from a test of the extension too).
    fn migrations(&self, _dialect: Dialect) -> Vec<Migration> {
        Vec::new()
    }

    /// Whether [`Extensions::on_event`] is wanted: when not, nothing is written to the outbox and
    /// its job does not run. Synchronous and without I/O.
    fn wants_events(&self) -> bool {
        true
    }

    /// Something happened (an audit sink). Delivered after the change is committed, by the node
    /// that holds the job, in id order among the rows committed when a run reads them
    /// ([`crate::outbox`]). An `Err` (or a panic, or no answer within
    /// [`Extensions::hook_timeout`]) is tried again, and later events wait; a delivery can also
    /// be repeated after a crash, with the same [`Delivery::id`].
    ///
    /// A call is aborted when its time is up or its run ends (the node drains, stops or is out of
    /// place), but that takes effect only where the call awaits: in a failure, two deliveries of
    /// one id can overlap. Recognise a repeat with a unique key (an insert that cannot be made
    /// twice), not with a check followed by an insert.
    ///
    /// The server does not log the error this returns (it could say what was in the event): log
    /// your own reason, without personal data.
    async fn on_event(&self, _delivery: &Delivery) -> anyhow::Result<()> {
        Ok(())
    }

    /// May this organisation have one more of `what`? Asked before the transaction; `Err(reason)`
    /// refuses.
    async fn quota(&self, _ctx: &Context, _org: &Id, _what: Quota) -> Result<(), Refusal> {
        Ok(())
    }

    /// Merged into `GET /api/server`; its keys win over the server's own (e.g. `edition`).
    /// Synchronous and without I/O; a panic is caught and answers nothing.
    fn server_info(&self) -> Value {
        serde_json::json!({})
    }

    /// Merged into `GET /api/me` where the server has no key of its own (the server's keys win).
    /// Synchronous and without I/O; a panic is caught and answers nothing.
    fn me_info(&self, _me: &MeView<'_>) -> Value {
        serde_json::json!({})
    }

    /// A message another node (or this one) published for the extension on the bus
    /// ([`crate::bus`]); at most once. At most [`crate::everywhere::EXT_AT_ONCE`] are handled at
    /// once per node; beyond that a message is dropped and [`Extensions::on_bus_gap`] follows.
    async fn on_bus(&self, _topic: &str, _payload: &Value) {}

    /// The node may have missed bus messages: drop what is cached from them. (The extension must
    /// still poll as its own backstop.)
    async fn on_bus_gap(&self) {}

    /// The server has started (its state is complete); an extension begins its own tasks here.
    fn start(&self, _state: AppState) {}
}

/// No extensions: the open-source server.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoExtensions;

impl Extensions for NoExtensions {
    fn wants_events(&self) -> bool {
        false
    }
}

/// Why a hook call gave no answer.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Unanswered {
    Panicked,
    TimedOut(Duration),
}

impl Unanswered {
    /// Logs it, with the hook's name and the organisation's id, if any.
    pub(crate) fn log(self, hook: &'static str, org: &str) {
        match self {
            Self::Panicked => tracing::error!(hook, org, "an extension hook panicked"),
            Self::TimedOut(timeout) => tracing::error!(
                hook,
                org,
                ?timeout,
                "an extension hook did not answer in time"
            ),
        }
    }
}

/// How a hook call ended.
enum Outcome<T> {
    Answered(T),
    /// Timed out or panicked (already logged).
    Failed,
}

/// Runs one hook call on a task of its own and waits at most the extension's timeout for it. A
/// call that takes longer is aborted (where it next awaits). A timeout or panic is logged (with
/// the hook's name and the organisation's id, if any) and reported as [`Outcome::Failed`]. The
/// call goes on if this future is dropped.
async fn run<T, F, Fut>(
    ext: &Arc<dyn Extensions>,
    hook: &'static str,
    org: &str,
    call: F,
) -> Outcome<T>
where
    T: Send + 'static,
    F: FnOnce(Arc<dyn Extensions>) -> Fut,
    Fut: Future<Output = T> + Send + 'static,
{
    let mut task = tokio::spawn(call(ext.clone()));
    match wait(ext.hook_timeout(), &mut task).await {
        Ok(answer) => Outcome::Answered(answer),
        Err(why) => {
            why.log(hook, org);
            Outcome::Failed
        }
    }
}

/// Waits at most `timeout` for a hook call's task, and aborts one that takes longer.
async fn wait<T>(timeout: Duration, task: &mut JoinHandle<T>) -> Result<T, Unanswered> {
    match tokio::time::timeout(timeout, &mut *task).await {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(_)) => Err(Unanswered::Panicked),
        Err(_) => {
            task.abort();
            Err(Unanswered::TimedOut(timeout))
        }
    }
}

/// A refusing hook's answer as a client sees it: the refusal, held to its bounds (an empty
/// message becomes `default`); 409 [`HOOK_FAILED`] when it timed out or panicked.
async fn ask<F, Fut>(
    ext: &Arc<dyn Extensions>,
    hook: &'static str,
    org: &str,
    default: &str,
    call: F,
) -> Result<(), ApiError>
where
    F: FnOnce(Arc<dyn Extensions>) -> Fut,
    Fut: Future<Output = Result<(), Refusal>> + Send + 'static,
{
    match run(ext, hook, org, call).await {
        Outcome::Answered(Ok(())) => Ok(()),
        Outcome::Answered(Err(refusal)) => {
            let mut refusal = refusal.clamped();
            if refusal.message.is_empty() {
                default.clone_into(&mut refusal.message);
            }
            Err(ApiError::Refused(refusal))
        }
        Outcome::Failed => Err(ApiError::Conflict(HOOK_FAILED.to_owned())),
    }
}

/// [`Extensions::may_add_member`]: may `org`, with `current_members` members, take one more? And
/// if so, [`Extensions::quota`] for [`Quota::Members`]. Call before the transaction.
pub async fn check_seat(
    ext: &Arc<dyn Extensions>,
    ctx: &Context,
    org: &Id,
    current_members: u64,
) -> Result<(), ApiError> {
    let n = usize::try_from(current_members).unwrap_or(usize::MAX);
    let (org_id, c) = (org.clone(), ctx.clone());
    ask(
        ext,
        "may_add_member",
        org,
        "this organisation has no free seats",
        move |e| async move { e.may_add_member(&c, &org_id, n).await },
    )
    .await?;
    check_quota(ext, ctx, org, Quota::Members).await
}

/// [`Extensions::quota`]: may `org` have one more of `what`? Call before the transaction.
pub async fn check_quota(
    ext: &Arc<dyn Extensions>,
    ctx: &Context,
    org: &Id,
    what: Quota,
) -> Result<(), ApiError> {
    let (org_id, c) = (org.clone(), ctx.clone());
    ask(
        ext,
        "quota",
        org,
        "this organisation has reached a limit of its plan",
        move |e| async move { e.quota(&c, &org_id, what).await },
    )
    .await
}

/// [`Extensions::before_org_delete`]: may `org` be deleted? Call before the transaction.
pub async fn check_org_delete(
    ext: &Arc<dyn Extensions>,
    ctx: &Context,
    org: &Id,
) -> Result<(), ApiError> {
    let (org_id, c) = (org.clone(), ctx.clone());
    ask(
        ext,
        "before_org_delete",
        org,
        "this organisation cannot be deleted now",
        move |e| async move { e.before_org_delete(&c, &org_id).await },
    )
    .await
}

/// [`Extensions::member_added`], after the commit.
pub async fn notify_member_added(ext: &Arc<dyn Extensions>, ctx: &Context, org: &Id, user: &Id) {
    let (org_id, user, c) = (org.clone(), user.clone(), ctx.clone());
    run(ext, "member_added", org, move |e| async move {
        e.member_added(&c, &org_id, &user).await;
    })
    .await;
}

/// [`Extensions::member_removed`], after the commit and after the hub has closed the member's
/// open documents.
pub async fn notify_member_removed(ext: &Arc<dyn Extensions>, ctx: &Context, org: &Id, user: &Id) {
    let (org_id, user, c) = (org.clone(), user.clone(), ctx.clone());
    run(ext, "member_removed", org, move |e| async move {
        e.member_removed(&c, &org_id, &user).await;
    })
    .await;
}

/// One call of [`Extensions::on_event`], on a task of its own, which is aborted when its time is
/// up and when this future is dropped (the run ended: another node may deliver the same event).
/// Errs when the extension did not take the delivery: with `None` when it answered an error,
/// which is not passed on (it could say what was in the event). Nothing is logged here: the
/// caller, which tries again, says it ([`crate::outbox`]).
pub(crate) async fn deliver(
    ext: &Arc<dyn Extensions>,
    delivery: Delivery,
) -> Result<(), Option<Unanswered>> {
    let e = ext.clone();
    let mut task = AbortOnDrop(tokio::spawn(async move { e.on_event(&delivery).await }));
    match wait(ext.hook_timeout(), &mut task.0).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(None),
        Err(why) => Err(Some(why)),
    }
}

/// [`Extensions::me_info`]: what the extension adds to `GET /api/me`. A panic is logged (its
/// kind only) and answers `{}`.
pub fn me_info(ext: &Arc<dyn Extensions>, me: &MeView<'_>) -> Value {
    caught("me_info", || ext.me_info(me))
}

/// [`Extensions::server_info`]: what the extension adds to `GET /api/server`. A panic is logged
/// and answers `{}`.
pub fn server_info(ext: &Arc<dyn Extensions>) -> Value {
    caught("server_info", || ext.server_info())
}

fn caught(hook: &'static str, call: impl FnOnce() -> Value) -> Value {
    std::panic::catch_unwind(AssertUnwindSafe(call)).unwrap_or_else(|_| {
        tracing::error!(hook, "an extension hook panicked");
        serde_json::json!({})
    })
}

/// [`Extensions::on_bus`], for a message that arrived on the bus.
pub async fn deliver_bus(ext: &Arc<dyn Extensions>, topic: String, payload: Value) {
    run(ext, "on_bus", "", move |e| async move {
        e.on_bus(&topic, &payload).await;
    })
    .await;
}

/// [`Extensions::on_bus_gap`], when the node may have missed bus messages.
pub async fn deliver_bus_gap(ext: &Arc<dyn Extensions>) {
    run(ext, "on_bus_gap", "", |e| async move {
        e.on_bus_gap().await;
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One value of each variant: the match has no wildcard arm, so a new variant does not
    /// compile until it is added to the chain.
    fn every_event() -> Vec<Event> {
        let id = || Id::from("an_id");
        let next = |event: &Event| -> Option<Event> {
            use Event as E;
            Some(match event {
                E::Registered { .. } => E::SignedIn { user: id() },
                E::SignedIn { .. } => E::RegisteredWithProvider {
                    user: id(),
                    provider: "google".into(),
                },
                E::RegisteredWithProvider { .. } => E::SignedInWithProvider { user: id() },
                E::SignedInWithProvider { .. } => E::ProviderLinked {
                    user: id(),
                    provider: "google".into(),
                },
                E::ProviderLinked { .. } => E::ProviderUnlinked {
                    user: id(),
                    provider: "google".into(),
                },
                E::ProviderUnlinked { .. } => E::SignedOut { user: id() },
                E::SignedOut { .. } => E::PasswordChanged { user: id() },
                E::PasswordChanged { .. } => E::PasswordResetRequested { user: id() },
                E::PasswordResetRequested { .. } => E::PasswordResetCompleted { user: id() },
                E::PasswordResetCompleted { .. } => E::OrgCreated {
                    org: id(),
                    by: id(),
                },
                E::OrgCreated { .. } => E::OrgRenamed {
                    org: id(),
                    by: id(),
                },
                E::OrgRenamed { .. } => E::MemberAdded {
                    org: id(),
                    user: id(),
                    role: "member".into(),
                },
                E::MemberAdded { .. } => E::MemberRemoved {
                    org: id(),
                    user: id(),
                    by: id(),
                },
                E::MemberRemoved { .. } => E::MemberRoleChanged {
                    org: id(),
                    user: id(),
                    role: "member".into(),
                    by: id(),
                },
                E::MemberRoleChanged { .. } => E::InviteCreated {
                    org: id(),
                    invite: id(),
                    by: id(),
                },
                E::InviteCreated { .. } => E::InviteAccepted {
                    org: id(),
                    invite: id(),
                    by: id(),
                },
                E::InviteAccepted { .. } => E::InviteRevoked {
                    org: id(),
                    invite: id(),
                    by: id(),
                },
                E::InviteRevoked { .. } => E::ProjectCreated {
                    org: id(),
                    project: id(),
                    by: id(),
                },
                E::ProjectCreated { .. } => E::ProjectCopied {
                    org: id(),
                    project: id(),
                    from: id(),
                    documents: 7,
                    by: id(),
                },
                E::ProjectCopied { .. } => E::ProjectRenamed {
                    org: id(),
                    project: id(),
                    by: id(),
                },
                E::ProjectRenamed { .. } => E::ProjectKindChanged {
                    org: id(),
                    project: id(),
                    kind: "member".into(),
                    by: id(),
                },
                E::ProjectKindChanged { .. } => E::ProjectDeleted {
                    org: id(),
                    project: id(),
                    by: id(),
                },
                E::ProjectDeleted { .. } => E::ProjectMemberSet {
                    org: id(),
                    project: id(),
                    user: id(),
                    role: "member".into(),
                    by: id(),
                },
                E::ProjectMemberSet { .. } => E::ProjectMemberRemoved {
                    org: id(),
                    project: id(),
                    user: id(),
                    by: id(),
                },
                E::ProjectMemberRemoved { .. } => E::DocumentCreated {
                    org: id(),
                    project: id(),
                    document: id(),
                    by: id(),
                },
                E::DocumentCreated { .. } => E::DocumentRenamed {
                    org: id(),
                    project: id(),
                    document: id(),
                    by: id(),
                },
                E::DocumentRenamed { .. } => E::DocumentMoved {
                    org: id(),
                    project: id(),
                    document: id(),
                    folder: Some(id()),
                    by: id(),
                },
                E::DocumentMoved { .. } => E::DocumentDeleted {
                    org: id(),
                    project: id(),
                    document: id(),
                    by: id(),
                },
                E::DocumentDeleted { .. } => E::DocumentRestored {
                    org: id(),
                    project: id(),
                    document: id(),
                    seq: 7,
                    by: id(),
                },
                E::DocumentRestored { .. } => E::VersionCreated {
                    org: id(),
                    project: id(),
                    document: id(),
                    version: id(),
                    by: id(),
                },
                E::VersionCreated { .. } => E::VersionDeleted {
                    org: id(),
                    project: id(),
                    document: id(),
                    version: id(),
                    by: id(),
                },
                E::VersionDeleted { .. } => E::FolderCreated {
                    org: id(),
                    project: id(),
                    folder: id(),
                    by: id(),
                },
                E::FolderCreated { .. } => E::FolderRenamed {
                    org: id(),
                    project: id(),
                    folder: id(),
                    by: id(),
                },
                E::FolderRenamed { .. } => E::FolderMoved {
                    org: id(),
                    project: id(),
                    folder: id(),
                    parent: Some(id()),
                    by: id(),
                },
                E::FolderMoved { .. } => E::FolderDeleted {
                    org: id(),
                    project: id(),
                    folder: id(),
                    by: id(),
                },
                E::FolderDeleted { .. } => E::AccountDeleted { user: id() },
                E::AccountDeleted { .. } => E::AccountExported { user: id() },
                E::AccountExported { .. } => E::AccountDisabled {
                    user: id(),
                    by: Some(id()),
                },
                E::AccountDisabled { .. } => E::AccountEnabled {
                    user: id(),
                    by: Some(id()),
                },
                E::AccountEnabled { .. } => E::ServerAdminGranted {
                    user: id(),
                    by: Some(id()),
                },
                E::ServerAdminGranted { .. } => E::PasswordSetByOperator { user: id() },
                E::PasswordSetByOperator { .. } => E::OrgDeleted {
                    org: id(),
                    by: id(),
                },
                E::OrgDeleted { .. } => E::OrgExported {
                    org: id(),
                    by: id(),
                },
                E::OrgExported { .. } => E::OwnerPromoted {
                    org: id(),
                    user: id(),
                },
                E::OwnerPromoted { .. } => E::OrgOwnerless { org: id() },
                E::OrgOwnerless { .. } => return None,
            })
        };
        std::iter::successors(Some(Event::Registered { user: id() }), next).collect()
    }

    /// Rows written by earlier versions are still read: these strings are as they were written,
    /// and are not changed when a type is.
    #[test]
    fn stored_events_and_contexts_are_still_read() {
        let event = |text: &str| serde_json::from_str::<Event>(text).unwrap();
        assert_eq!(
            event(
                r#"{"type":"project_member_set","org":"o","project":"p","user":"u","role":"viewer","by":"a"}"#
            ),
            Event::ProjectMemberSet {
                org: "o".into(),
                project: "p".into(),
                user: "u".into(),
                role: "viewer".into(),
                by: "a".into(),
            }
        );
        assert_eq!(
            event(
                r#"{"type":"project_kind_changed","org":"o","project":"p","kind":"library","by":"a"}"#
            ),
            Event::ProjectKindChanged {
                org: "o".into(),
                project: "p".into(),
                kind: "library".into(),
                by: "a".into(),
            }
        );
        assert_eq!(
            event(r#"{"type":"account_disabled","user":"u","by":null}"#),
            Event::AccountDisabled {
                user: "u".into(),
                by: None,
            }
        );
        let context: Context = serde_json::from_str(
            r#"{"actor":"u","session_hash":"h","address":"192.0.2.1","user_agent":"agent","client":null,"request_id":"r"}"#,
        )
        .unwrap();
        assert_eq!(context.actor.as_deref(), Some("u"));
        assert_eq!(context.session_hash.as_deref(), Some("h"));
        assert_eq!(context.address.as_deref(), Some("192.0.2.1"));
        assert_eq!(context.user_agent.as_deref(), Some("agent"));
        assert_eq!(context.client, None);
        assert_eq!(context.request_id.as_deref(), Some("r"));
    }

    #[test]
    fn every_event_survives_the_round_trip() {
        let events = every_event();
        assert_eq!(events.len(), 46);
        for event in events {
            let text = serde_json::to_string(&event).unwrap();
            assert_eq!(serde_json::from_str::<Event>(&text).unwrap(), event);
        }
    }

    /// A migration of the scope `both`.
    fn m(id: &'static str, sql: &'static str) -> Migration {
        Migration {
            id,
            scope: Scope::Both,
            sql,
        }
    }

    #[test]
    fn events_carry_ids_and_a_type() {
        let e = Event::ProjectMemberSet {
            org: "o".into(),
            project: "p".into(),
            user: "u".into(),
            role: "viewer".into(),
            by: "a".into(),
        };
        assert_eq!(
            serde_json::to_value(&e).unwrap(),
            serde_json::json!({"type": "project_member_set", "org": "o", "project": "p",
                               "user": "u", "role": "viewer", "by": "a"})
        );
    }

    #[tokio::test]
    async fn no_extensions_allows_everything() {
        let ext = NoExtensions;
        let org: Id = "o".into();
        let ctx = Context::default();
        assert_eq!(ext.may_add_member(&ctx, &org, 1_000_000).await, Ok(()));
        assert_eq!(
            ext.quota(&ctx, &org, Quota::BlobBytes(u64::MAX)).await,
            Ok(())
        );
        assert_eq!(ext.before_org_delete(&ctx, &org).await, Ok(()));
        assert!(ext.migrations(Dialect::Sqlite).is_empty());
        assert!(ext.migrations(Dialect::Postgres).is_empty());
        assert_eq!(check_migrations(&ext), Ok(()));
    }

    /// Never answers, panics in the notifications, and waits 50 ms at most.
    struct Broken;

    #[async_trait]
    impl Extensions for Broken {
        fn hook_timeout(&self) -> Duration {
            Duration::from_millis(50)
        }

        async fn may_add_member(
            &self,
            _ctx: &Context,
            _org: &Id,
            _n: usize,
        ) -> Result<(), Refusal> {
            std::future::pending().await
        }

        async fn quota(&self, _ctx: &Context, _org: &Id, _what: Quota) -> Result<(), Refusal> {
            panic!("a broken quota hook")
        }

        async fn member_added(&self, _ctx: &Context, _org: &Id, _user: &Id) {
            panic!("a broken notification")
        }

        async fn on_event(&self, _delivery: &Delivery) -> anyhow::Result<()> {
            std::future::pending().await
        }
    }

    /// An extension with these migrations for SQLite and those for PostgreSQL.
    struct Migrating(Vec<Migration>, Vec<Migration>);

    impl Extensions for Migrating {
        fn migrations(&self, dialect: Dialect) -> Vec<Migration> {
            match dialect {
                Dialect::Sqlite => self.0.clone(),
                Dialect::Postgres => self.1.clone(),
            }
        }
    }

    #[test]
    fn both_dialects_must_have_the_same_steps_and_none_empty() {
        let ok = Migrating(
            vec![m("a", "CREATE TABLE a (x BLOB)"), m("a_index", "SELECT 1")],
            vec![
                m("a", "CREATE TABLE a (x BYTEA)"),
                m("a_index", "CREATE INDEX i ON a (x)"),
            ],
        );
        assert_eq!(check_migrations(&ok), Ok(()));
        let one_more = Migrating(
            vec![m("a", "SELECT 1")],
            vec![m("a", "SELECT 1"), m("b", "SELECT 2")],
        );
        assert_eq!(
            check_migrations(&one_more),
            Err(MigrationsError::Counts {
                sqlite: 1,
                postgres: 2
            })
        );
        assert_eq!(
            check_migrations(&Migrating(vec![], vec![m("a", "SELECT 1")])),
            Err(MigrationsError::Counts {
                sqlite: 0,
                postgres: 1
            })
        );
        let empty = Migrating(
            vec![m("a", "SELECT 1"), m("b", "SELECT 1")],
            vec![m("a", "SELECT 1"), m("b", " \n ")],
        );
        assert_eq!(
            check_migrations(&empty),
            Err(MigrationsError::Empty {
                dialect: Dialect::Postgres,
                version: 2
            })
        );
    }

    #[test]
    fn a_step_has_an_id_given_once_and_the_same_in_both_dialects() {
        // The same number of migrations, but different steps at one place.
        let crossed = Migrating(
            vec![m("seats", "SELECT 1"), m("audit", "SELECT 2")],
            vec![m("audit", "SELECT 2"), m("seats", "SELECT 1")],
        );
        assert_eq!(
            check_migrations(&crossed),
            Err(MigrationsError::Ids {
                version: 1,
                sqlite: "seats",
                postgres: "audit"
            })
        );
        let renamed = Migrating(
            vec![m("seats", "SELECT 1"), m("audit", "SELECT 2")],
            vec![m("seats", "SELECT 1"), m("audit_log", "SELECT 2")],
        );
        assert!(matches!(
            check_migrations(&renamed),
            Err(MigrationsError::Ids { version: 2, .. })
        ));
        let twice = Migrating(
            vec![m("seats", "SELECT 1"), m("seats", "SELECT 2")],
            vec![m("seats", "SELECT 1"), m("seats", "SELECT 2")],
        );
        assert_eq!(
            check_migrations(&twice),
            Err(MigrationsError::Repeated { id: "seats" })
        );
        let nameless = Migrating(vec![m(" ", "SELECT 1")], vec![m(" ", "SELECT 1")]);
        assert_eq!(
            check_migrations(&nameless),
            Err(MigrationsError::NoId {
                dialect: Dialect::Sqlite,
                version: 1
            })
        );
    }

    #[tokio::test]
    async fn a_hook_that_hangs_or_panics_refuses_or_is_ignored() {
        let ext: Arc<dyn Extensions> = Arc::new(Broken);
        let org: Id = "o".into();
        let started = std::time::Instant::now();
        let e = check_seat(&ext, &Context::default(), &org, 1)
            .await
            .unwrap_err();
        assert_eq!((e.status().as_u16(), e.detail()), (409, HOOK_FAILED));
        let e = check_quota(&ext, &Context::default(), &org, Quota::Projects)
            .await
            .unwrap_err();
        assert_eq!((e.status().as_u16(), e.detail()), (409, HOOK_FAILED));
        notify_member_added(&ext, &Context::default(), &org, &"u".to_owned()).await;
        let delivery = Delivery {
            id: 1,
            created_at: 0.0,
            source_id: None,
            ctx: Context::default(),
            event: Event::SignedIn { user: "u".into() },
        };
        assert!(deliver(&ext, delivery).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    struct Refuses;

    #[async_trait]
    impl Extensions for Refuses {
        async fn may_add_member(
            &self,
            _ctx: &Context,
            _org: &Id,
            _n: usize,
        ) -> Result<(), Refusal> {
            Err(String::new().into())
        }

        async fn quota(&self, _ctx: &Context, _org: &Id, _what: Quota) -> Result<(), Refusal> {
            Err("no more".into())
        }
    }

    #[tokio::test]
    async fn a_refusal_is_402_with_the_reason_or_a_default() {
        let ext: Arc<dyn Extensions> = Arc::new(Refuses);
        let org: Id = "o".into();
        let e = check_seat(&ext, &Context::default(), &org, 1)
            .await
            .unwrap_err();
        assert_eq!(
            (e.status().as_u16(), e.detail()),
            (402, "this organisation has no free seats")
        );
        let e = check_quota(&ext, &Context::default(), &org, Quota::Projects)
            .await
            .unwrap_err();
        assert_eq!((e.status().as_u16(), e.detail()), (402, "no more"));
        let ext: Arc<dyn Extensions> = Arc::new(NoExtensions);
        assert!(
            check_org_delete(&ext, &Context::default(), &org)
                .await
                .is_ok()
        );
    }

    #[test]
    fn scopes_must_match_across_dialects() {
        let one = |scope| {
            vec![Migration {
                id: "0001_x",
                scope,
                sql: "SELECT 1",
            }]
        };
        assert_eq!(
            check_migrations(&Migrating(one(Scope::Directory), one(Scope::Directory))),
            Ok(())
        );
        assert_eq!(
            check_migrations(&Migrating(one(Scope::Directory), one(Scope::Region))),
            Err(MigrationsError::Scopes {
                id: "0001_x",
                sqlite: Scope::Directory,
                postgres: Scope::Region
            })
        );
        assert_eq!(Scope::Both.as_str(), "both");
        assert_eq!(
            serde_json::to_string(&Scope::Directory).unwrap(),
            "\"directory\""
        );
        assert_eq!(
            serde_json::from_str::<Scope>("\"region\"").unwrap(),
            Scope::Region
        );
    }

    #[test]
    #[should_panic(expected = "body limit")]
    fn an_extension_route_group_over_the_limit_is_refused() {
        let _ = ExtRoutes::new(axum::Router::new()).body_limit(65 << 20);
    }

    #[test]
    fn a_route_group_takes_the_largest_limit_and_holds_its_timeout_in_range() {
        let group = ExtRoutes::new(axum::Router::new())
            .body_limit(EXT_BODY_LIMIT_MAX)
            .timeout(Duration::from_millis(1));
        assert_eq!(group.body_limit, 64 << 20);
        assert_eq!(group.timeout, Some(EXT_TIMEOUT_MIN));
        let group = ExtRoutes::new(axum::Router::new()).timeout(Duration::from_secs(9_999));
        assert_eq!(group.timeout, Some(EXT_TIMEOUT_MAX));
        assert_eq!(ExtRoutes::new(axum::Router::new()).timeout, None);
    }

    #[test]
    fn context_debug_redacts_the_session() {
        let ctx = Context {
            actor: Some("ada".into()),
            session_hash: Some("0123abcdsecrethash".into()),
            address: Some("203.0.113.7".into()),
            user_agent: Some("a-browser/1.0".into()),
            client: Some("openswx/0.9".into()),
            request_id: Some("req1".into()),
        };
        let shown = format!("{ctx:?}");
        for secret in ["0123abcdsecrethash", "203.0.113.7", "a-browser"] {
            assert!(!shown.contains(secret), "{shown}");
        }
        assert!(shown.contains("<redacted>"));
        assert!(shown.contains("ada") && shown.contains("openswx/0.9") && shown.contains("req1"));
        // (The serialised form, for an audit row, is whole.)
        assert_eq!(
            serde_json::to_value(&ctx).unwrap()["address"],
            "203.0.113.7"
        );
        // Nothing to hide, nothing shown.
        assert!(!format!("{:?}", Context::default()).contains("redacted"));
        assert_eq!(Context::cli().client.as_deref(), Some("cli"));
        assert_eq!(Context::cli().with_actor("u").actor.as_deref(), Some("u"));
    }

    #[test]
    fn a_refusal_is_held_to_its_bounds() {
        let r = Refusal::new(StatusCode::OK, "Bad", "m").with_url("javascript:1");
        assert_eq!(
            (r.status, r.code.as_str(), r.url.clone()),
            (StatusCode::PAYMENT_REQUIRED, "refused", None)
        );
        let r = Refusal::new(StatusCode::GONE, "gone_for_good", "m").with_url("https://a.example");
        assert_eq!(
            (r.status, r.code.as_str(), r.url.as_deref()),
            (StatusCode::GONE, "gone_for_good", Some("https://a.example"))
        );
        // Fields are public: what is set after the fact is held to the bounds when answered.
        let mut r = Refusal::new(StatusCode::FORBIDDEN, "ok", "m");
        r.status = StatusCode::BAD_GATEWAY;
        r.message = "x".repeat(900);
        r.url = Some("file:///etc/passwd".into());
        let r = r.clamped();
        assert_eq!(r.status, StatusCode::PAYMENT_REQUIRED);
        assert_eq!(r.message.len(), REFUSAL_MESSAGE_MAX);
        assert_eq!(r.url, None);
        assert!(Refusal::from("no").is_plain());
        assert!(!Refusal::new(StatusCode::FORBIDDEN, "a", "no").is_plain());
    }

    /// Panics in `me_info`, and in `server_info`.
    struct Panics;

    impl Extensions for Panics {
        fn me_info(&self, _me: &MeView<'_>) -> Value {
            panic!("a broken me_info")
        }

        fn server_info(&self) -> Value {
            panic!("a broken server_info")
        }
    }

    #[test]
    fn a_panicking_info_hook_answers_nothing() {
        let ext: Arc<dyn Extensions> = Arc::new(Panics);
        let user: Id = "u".into();
        let me = MeView {
            user: &user,
            is_server_admin: false,
            owns_an_org: false,
        };
        assert_eq!(me_info(&ext, &me), serde_json::json!({}));
        assert_eq!(server_info(&ext), serde_json::json!({}));
    }
}
