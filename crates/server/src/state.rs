//! What every handler can reach.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::blobs::{self, Blobs, LocalBlobs, S3Blobs, S3Config};
use crate::clock::Clock;
use crate::cluster::STOPPED;
use crate::config::{Settings, Storage};
use crate::directory::{Directory, RegionRow};
use crate::error::ApiError;
use crate::export::Exports;
use crate::ext::{Extensions, NoExtensions};
use crate::hub::Hub;
use crate::journal::{self, JournalWriter};
use crate::mail::{MailSends, Mailer, MemoryMailer, SmtpMailer};
use crate::metrics::HttpStats;
use crate::oauth::{HttpProviders, NoProviders, OAuthHttp};
use crate::org_queue::{OrgQueue, OrgTurn};
use crate::purge::Purger;
use crate::sessions::Sessions;
use crate::store::{AccountStore, AccountTx, Id, PgStore, Store, Tx, User, WholeTx, new_id};
use crate::uploads::Uploads;

/// The server's shared state. Cloning is cheap: every field is shared.
#[derive(Clone)]
pub struct AppState {
    pub store: Arc<dyn Store>,
    /// Accounts, sessions and sign-in ([`AccountStore`]): with one database, the same store as
    /// `store`; on a split server, the directory's ([`AppState::use_directory`]). A request that
    /// changes both takes [`AppState::begin_pair`].
    pub accounts: Arc<dyn AccountStore>,
    /// The directory of a split server, beside which `store` is this region's database; `None`
    /// with one database.
    pub directory: Option<Arc<Directory>>,
    pub blobs: Arc<dyn Blobs>,
    pub hub: Hub,
    /// Who is online in the documents the other nodes hold ([`crate::online`]).
    pub online_board: Arc<crate::online::OnlineBoard>,
    pub mailer: Arc<dyn Mailer>,
    pub ext: Arc<dyn Extensions>,
    pub settings: Arc<Settings>,
    pub sessions: Sessions,
    pub clock: Clock,
    /// The bus to the other nodes, how they keep time (heartbeats, liveness; its own clock) and
    /// whether this node's task runs.
    pub cluster: crate::cluster::Cluster,
    /// Google and GitHub, for browser sign-in ([`HttpProviders`] in a running server).
    pub oauth: Arc<dyn OAuthHttp>,
    /// Makes accepted changes durable; started on `store` by [`AppState::new`].
    pub journal: JournalWriter,
    /// This process, as room leases name it: random per process.
    pub node_id: String,
    /// The heartbeat task, ended by [`AppState::shutdown`] before the node is marked stopped.
    #[doc(hidden)]
    pub node_task: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>,
    /// Knobs of the rooms that tests turn (defaults otherwise).
    #[doc(hidden)]
    pub room_hooks: Arc<crate::room::Hooks>,
    /// The steps after REST commits still running ([`AppState::commit_then`]).
    pub after_commits: Arc<InFlight>,
    /// How many exports run at once, and how patient they are ([`Exports`]).
    pub exports: Arc<Exports>,
    /// Removes what was marked deleted, in the background ([`crate::purge`]).
    pub purger: Purger,
    /// Whose turn it is to change each organisation ([`crate::org_queue`]).
    pub org_queue: OrgQueue,
    /// How many blob uploads run at once ([`Uploads`]). Made for the `blobs` the state was built
    /// with: one that replaces `blobs` and holds more for an upload replaces this too.
    pub uploads: Arc<Uploads>,
    /// What the serving loop counts ([`crate::serve`]).
    pub http: Arc<HttpStats>,
    /// The emails on their way to the mail server ([`MailSends`]).
    pub mail: Arc<MailSends>,
    /// How long an answer of `/api/ready` is given again ([`crate::routes::meta::READY_CACHE`];
    /// tests change it).
    pub ready_cache: Duration,
    /// The sign-in, reset and OAuth-start limits, counted in the database ([`crate::limits`]).
    pub limits: Arc<crate::limits::Limits>,
    /// The background jobs this node runs when it holds their leases ([`crate::jobs`]); ended by
    /// [`AppState::shutdown`], which then releases the leases.
    pub job_set: Arc<crate::jobs::JobSet>,
    /// What this node remembers of the outbox's deliveries ([`crate::outbox`]).
    pub outbox: Arc<crate::outbox::Status>,
    /// The same of the job that applies the outbox's rows to the directory's index
    /// ([`crate::directory::index`]).
    pub directory_index: Arc<crate::outbox::Status>,
    /// What this node remembers of its region's reading of the directory's events
    /// ([`crate::directory::tail`]).
    pub directory_tail: Arc<crate::directory::tail::Status>,
    /// How many project copies run at once ([`crate::project_copy::COPIES_AT_ONCE`] permits).
    pub copies: Arc<tokio::sync::Semaphore>,
    /// The organisations with a copy running: each has at most one ([`crate::project_copy::OrgCopy`]).
    pub copying_orgs: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
}

/// What the revoking steps of [`AppState::commit_then`] know of the commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Committed {
    /// It took effect.
    Yes,
    /// It reported an error: it may or may not have taken effect. A step that closes connections
    /// then says "reconnect" (4410) rather than "sign in again": the sessions may still be valid.
    Uncertain,
}

impl Committed {
    /// The close code and reason for connections whose sessions the commit ended: 4401 `sign in
    /// again` when it took effect, 4410 `reconnect` when that is uncertain (a reconnect finds out).
    pub fn session_close(self) -> (u16, &'static str) {
        match self {
            Self::Yes => (crate::room::close::SIGN_IN, "sign in again"),
            Self::Uncertain => (crate::room::close::MOVED, "reconnect"),
        }
    }
}

/// The transaction of a request that changes both accounts and organisations
/// ([`AppState::begin_pair`]).
pub enum PairTx {
    /// One database: one transaction over both.
    One(Box<dyn WholeTx>),
    /// The accounts and the organisations are in two databases.
    Two {
        accounts: Box<dyn AccountTx>,
        region: Box<dyn Tx>,
    },
}

/// What [`PairTx::commit`] made permanent, when it did not fail.
#[derive(Debug)]
pub enum PairCommitted {
    Both,
    /// Two databases: the accounts committed and the region's commit failed (with its error; a
    /// lost connection leaves it uncertain whether the region's took effect).
    AccountsOnly(anyhow::Error),
}

impl PairTx {
    /// The side that writes the account tables.
    pub fn accounts(&mut self) -> &mut dyn AccountTx {
        match self {
            Self::One(tx) => &mut **tx,
            Self::Two { accounts, .. } => &mut **accounts,
        }
    }

    /// The side that writes the organisations' tables.
    pub fn region(&mut self) -> &mut dyn Tx {
        match self {
            Self::One(tx) => &mut **tx,
            Self::Two { region, .. } => &mut **region,
        }
    }

    /// Commits, the accounts first: an account without its membership can ask for it again, a
    /// membership without its account cannot.
    ///
    /// # Errors
    ///
    /// The accounts' commit (or the one transaction's) reported an error; the region's is then
    /// not committed.
    pub async fn commit(self) -> anyhow::Result<PairCommitted> {
        match self {
            Self::One(tx) => AccountTx::commit(tx).await?,
            Self::Two { accounts, region } => {
                accounts.commit().await?;
                if let Err(e) = region.commit().await {
                    return Ok(PairCommitted::AccountsOnly(e));
                }
            }
        }
        Ok(PairCommitted::Both)
    }
}

/// What [`AppState::commit_then`] commits: a transaction, and the turn of the organisation it
/// changes if the request took one. Made from `tx`, `(tx, turn)` or `(tx, Option<turn>)`; a
/// transaction of the accounts from `tx` alone.
pub struct Commit {
    tx: Pending,
    turn: Option<OrgTurn>,
    /// Released once `tx` has committed.
    held: Option<HeldAccount>,
    /// The new account whose gains in the region depend on it ([`Commit::rechecking`]).
    recheck: Option<Id>,
}

impl Commit {
    fn new(tx: Pending, turn: Option<OrgTurn>) -> Self {
        Self {
            tx,
            turn,
            held: None,
            recheck: None,
        }
    }

    /// Keeps the account locked in the directory until the transaction has committed
    /// ([`AppState::hold_account`]).
    pub(crate) fn holding(mut self, held: Option<HeldAccount>) -> Self {
        self.held = held;
        self
    }

    /// For [`AppState::commit_joining`] with a pair that makes the account `user` and gives it
    /// something in the region: on a split server the region commits only if, after the accounts
    /// did, the account can still be locked and may still sign in.
    pub(crate) fn rechecking(mut self, user: &str) -> Self {
        self.recheck = Some(user.to_owned());
        self
    }
}

/// An account's row, locked in a split server's directory until this is dropped or released.
pub(crate) struct HeldAccount {
    tx: Box<dyn AccountTx>,
    /// The account as read under the lock.
    pub(crate) account: User,
}

impl HeldAccount {
    async fn release(self) {
        // (Nothing was written: a failure ends the transaction and with it the lock.)
        if let Err(e) = self.tx.commit().await {
            tracing::debug!("the lock on an account ended with an error: {e:#}");
        }
    }
}

/// Commits the pair of a new account that gains something in the region: the accounts first
/// (until then nobody else sees the account), then the region's under the account's lock, if it
/// may still sign in. The region's transaction holds organisations' locks here, so nothing of the
/// directory is waited for: the lock is only tried (who has it may be waiting for one of them),
/// and the transaction that tries it is on the connection the accounts committed on (who holds
/// the pool's others may be waiting for a connection of the region's).
async fn commit_new_account(
    mut accounts: Box<dyn AccountTx>,
    region: Box<dyn Tx>,
    user: &str,
) -> anyhow::Result<PairCommitted> {
    accounts.commit_and_chain().await?;
    let held = async {
        let locked = accounts.try_lock_user(user).await?;
        let account = accounts.user_by_id(user).await?;
        anyhow::ensure!(
            locked && account.is_some_and(|account| account.active()),
            "the new account is in use or may no longer sign in"
        );
        Ok(())
    };
    // (Dropping the region's transaction undoes it.)
    if let Err(e) = held.await {
        return Ok(PairCommitted::AccountsOnly(e));
    }
    let done = region.commit().await;
    if let Err(e) = accounts.commit().await {
        tracing::debug!("the lock on an account ended with an error: {e:#}");
    }
    Ok(match done {
        Ok(()) => PairCommitted::Both,
        Err(e) => PairCommitted::AccountsOnly(e),
    })
}

/// The transaction of a [`Commit`].
enum Pending {
    Region(Box<dyn Tx>),
    Accounts(Box<dyn AccountTx>),
    Pair(PairTx),
}

impl Pending {
    /// Commits. Only a pair can have made less permanent than it holds.
    async fn commit(self) -> anyhow::Result<PairCommitted> {
        match self {
            Self::Region(tx) => tx.commit().await?,
            Self::Accounts(tx) => tx.commit().await?,
            Self::Pair(pair) => return pair.commit().await,
        }
        Ok(PairCommitted::Both)
    }
}

impl From<Box<dyn Tx>> for Commit {
    fn from(tx: Box<dyn Tx>) -> Self {
        Self::new(Pending::Region(tx), None)
    }
}

impl From<Box<dyn AccountTx>> for Commit {
    fn from(tx: Box<dyn AccountTx>) -> Self {
        Self::new(Pending::Accounts(tx), None)
    }
}

impl From<PairTx> for Commit {
    fn from(tx: PairTx) -> Self {
        Self::new(Pending::Pair(tx), None)
    }
}

impl From<(PairTx, Option<OrgTurn>)> for Commit {
    fn from((tx, turn): (PairTx, Option<OrgTurn>)) -> Self {
        Self::new(Pending::Pair(tx), turn)
    }
}

impl From<(Box<dyn Tx>, OrgTurn)> for Commit {
    fn from((tx, turn): (Box<dyn Tx>, OrgTurn)) -> Self {
        Self::new(Pending::Region(tx), Some(turn))
    }
}

impl From<(Box<dyn Tx>, Option<OrgTurn>)> for Commit {
    fn from((tx, turn): (Box<dyn Tx>, Option<OrgTurn>)) -> Self {
        Self::new(Pending::Region(tx), turn)
    }
}

/// How long shutdown waits for the purger to end by itself before it is aborted.
const PURGER_WAIT: Duration = Duration::from_secs(2);
/// How long shutdown waits to mark the node stopped.
const NODE_STOP_WAIT: Duration = Duration::from_secs(2);

/// How long the stop waits for the online publisher's last retractions to be sent.
const RETRACT_WAIT: Duration = Duration::from_secs(2);

/// How long the stop waits for what this node published on the bus to be sent.
const BUS_FLUSH_WAIT: Duration = Duration::from_secs(2);

/// How long beginning a drain waits for the node's row to say `draining`.
const DRAIN_ROW_WAIT: Duration = Duration::from_secs(2);

/// How long shutdown waits for the steps after REST commits that are still running.
const AFTER_COMMIT_WAIT: Duration = Duration::from_secs(10);

/// How long shutdown waits, once the journal is written out, for emails on their way.
const MAIL_WAIT_AT_STOP: Duration = Duration::from_secs(5);

/// Counts work that runs detached from whoever started it, so that shutdown can wait for it.
#[derive(Debug, Default)]
pub struct InFlight {
    running: AtomicUsize,
    idle: tokio::sync::Notify,
}

impl InFlight {
    /// How many are running.
    pub fn running(&self) -> usize {
        self.running.load(Ordering::SeqCst)
    }

    /// Counts one more as running, until what this answers is dropped.
    pub(crate) fn start(self: &Arc<Self>) -> Running {
        self.running.fetch_add(1, Ordering::SeqCst);
        Running(self.clone())
    }

    /// Waits until none is running.
    pub async fn idle(&self) {
        loop {
            let idle = self.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.running() == 0 {
                return;
            }
            idle.await;
        }
    }
}

/// One running piece of [`InFlight`] work; it ends when this is dropped.
pub(crate) struct Running(Arc<InFlight>);

impl Drop for Running {
    fn drop(&mut self) {
        if self.0.running.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

impl AppState {
    /// State over a store and blob storage, with no extensions, the system clock, no sign-in
    /// providers ([`NoProviders`]: every call to one fails) and a
    /// [`MemoryMailer`] (which keeps messages rather than sending them; it reports itself as
    /// configured exactly when the settings name a mail server and a sender). Replace any public
    /// field afterwards to change it (after replacing `store`, start a new `journal` on it and
    /// replace `accounts`; on a split server `accounts` comes with the directory,
    /// [`AppState::use_directory`]). A running server is built with [`AppState::from_settings`].
    ///
    /// Starts the journal writer, so it must be called inside a tokio runtime.
    pub fn new(settings: Settings, store: Arc<dyn Store>, blobs: Arc<dyn Blobs>) -> Self {
        let mailer = Arc::new(MemoryMailer::new(settings.email_configured()));
        let journal = JournalWriter::start(store.clone(), journal::MAX_BATCH, journal::MAX_WAIT);
        let uploads = Uploads::new(
            settings.upload_memory,
            blobs.upload_memory(),
            settings.max_blob_uploads_per_org,
            settings.max_blob_uploads_per_user,
        );
        let exports = Arc::new(Exports::from_settings(&settings));
        let limits = Arc::new(crate::limits::Limits::with_secret(
            settings.sign_in_alarm,
            settings.limits_secret(),
        ));
        let cluster = crate::cluster::Cluster::new(
            crate::bus::LocalBus::new(),
            crate::cluster::ClusterTiming::for_dead_after(settings.node_dead_after),
        );
        let (hub, sessions) = (Hub::default(), Sessions::default());
        hub.tell(sessions.clone());
        Self {
            uploads: Arc::new(uploads),
            http: Arc::default(),
            mail: Arc::new(MailSends::new(settings.max_mail_sends)),
            journal,
            node_id: new_id(),
            node_task: Arc::default(),
            accounts: store.clone().account_store(),
            directory: None,
            store,
            blobs,
            hub,
            online_board: Arc::default(),
            mailer,
            ext: Arc::new(NoExtensions),
            settings: Arc::new(settings),
            sessions,
            clock: Clock::system(),
            cluster,
            oauth: Arc::new(NoProviders),
            room_hooks: Arc::default(),
            after_commits: Arc::default(),
            exports,
            purger: Purger::default(),
            org_queue: OrgQueue::default(),
            ready_cache: crate::routes::meta::READY_CACHE,
            limits,
            job_set: Arc::default(),
            outbox: Arc::default(),
            directory_index: Arc::default(),
            directory_tail: Arc::default(),
            copies: Arc::new(tokio::sync::Semaphore::new(
                crate::project_copy::COPIES_AT_ONCE,
            )),
            copying_orgs: Arc::default(),
        }
    }

    /// The turn to change something in the organisation `org`, taken before the request opens
    /// its transaction: requests that change one organisation run their transactions one at a
    /// time, and those that wait hold no database connection ([`crate::org_queue`]). 503 when too
    /// many already wait, or the turn does not come in time.
    ///
    /// Hand it to [`AppState::commit_then`] with the transaction (`(tx, turn)`): it is given up as
    /// soon as the commit has been made, **before** the steps that follow it (closing
    /// connections, mail, extension hooks, which may take seconds), so the next request's
    /// transaction does not wait for them. A request that ends before it commits gives the turn
    /// up by dropping it.
    pub async fn org_turn(&self, org: &str) -> Result<OrgTurn, ApiError> {
        self.org_queue.turn(org).await
    }

    /// The transaction of a request that changes both accounts and organisations (registering,
    /// a browser sign-in, deleting an account). One that changes one side opens one of that side
    /// ([`AccountStore::begin_accounts`] or [`Store::begin`]).
    ///
    /// # Errors
    ///
    /// The database's.
    pub async fn begin_pair(&self) -> anyhow::Result<PairTx> {
        if self.directory.is_none() {
            return Ok(PairTx::One(self.store.begin_whole().await?));
        }
        // (The accounts first, as they are committed.)
        Ok(PairTx::Two {
            accounts: self.accounts.begin_accounts().await?,
            region: self.store.begin().await?,
        })
    }

    /// Makes this the state of a split server whose directory is `db`: the accounts are its, and
    /// `store` is the database of the settings' region.
    pub fn use_directory(&mut self, db: PgStore) {
        let db = db.into_directory();
        self.accounts = Arc::new(db.clone()).account_store();
        self.directory = Some(Arc::new(Directory::new(self.settings.region.clone(), db)));
        self.sessions.split(self.settings.directory_grace);
        self.hub.tell(self.sessions.clone());
    }

    /// The regions of the directory (as read within the last minute); none with one database.
    ///
    /// # Errors
    ///
    /// The directory's database's.
    pub async fn regions(&self) -> anyhow::Result<Vec<RegionRow>> {
        match &self.directory {
            Some(directory) => directory.regions().await,
            None => Ok(Vec::new()),
        }
    }

    /// The extension's access to the database for `scope`: the directory's for
    /// [`Scope::Directory`](crate::ext::Scope::Directory) on a split server, else the region's
    /// (with one database, every scope is it).
    pub fn ext_db(&self, scope: crate::ext::Scope) -> crate::ext_db::ExtDb {
        match &self.directory {
            Some(directory) if scope == crate::ext::Scope::Directory => {
                Store::ext_db(directory.db()).with_scope(scope)
            }
            _ => self.store.ext_db().with_scope(scope),
        }
    }

    /// Tells the purger that something was marked deleted (or that the server has just started).
    pub fn wake_purger(&self) {
        self.purger.wake(self.store.clone(), self.blobs.clone());
    }

    /// [`AppState::commit_then`] with no steps after the commit: for a request that revokes
    /// nothing and has nothing to tell beyond what `tx` itself holds (its events among it).
    pub(crate) async fn commit(&self, tx: impl Into<Commit>) -> Result<(), ApiError> {
        self.commit_then(tx, |_| async {}, async {}).await
    }

    /// Commits a request's transaction and runs what follows it, all in a task of its own that
    /// the request awaits but does not own: if the request is dropped (its client went away)
    /// once this is called, the commit and every step after it still run. Shutdown waits (a
    /// while) for such tasks.
    ///
    /// The steps come in two kinds, in this order:
    ///
    /// - `revoking`: forgetting sessions and the hub's drops and closes, made from what the commit
    ///   was ([`Committed`]). They run after the commit **whether it succeeded or reported an
    ///   error** (an error can come after the commit
    ///   took effect: a connection lost during `COMMIT`). That is safe: [`Hub::drop_user`] reads
    ///   the roles again and drops nobody whose role did not change, and the other drops cost at
    ///   worst a reconnect.
    /// - `announcing`: notices to open rooms, mail and the extension's member hooks. They run only
    ///   after a commit that succeeded; their answer is the request's. (Events are not among them:
    ///   they are written in `tx` itself, [`crate::outbox`].)
    ///
    /// A commit error is answered as the error (500) after the revoking steps.
    ///
    /// `tx` is the transaction, or the transaction and the organisation's turn the request holds
    /// ([`AppState::org_turn`]), which is given up between the commit and the steps.
    ///
    /// # Which hub call a route makes
    ///
    /// Every route whose commit takes away access calls one of these among its revoking steps,
    /// always through [`AppState::everywhere`] (which does it on this node and tells the others
    /// over the bus), never on the hub or the session cache directly:
    ///
    /// | the commit | revoking step |
    /// |---|---|
    /// | ends every session of an account (password changed or reset, account disabled or deleted, signed out everywhere) | `everywhere().forget_user`, then `everywhere().drop_account_with` |
    /// | ends one session (sign-out) | `everywhere().forget_token`, then `everywhere().drop_session_with` |
    /// | changes or removes a role in an organisation or one of its projects (member role, member removal, project member set or removed) | `everywhere().drop_user` for that user and organisation |
    /// | turns a library into a project | `everywhere().drop_user`, in a task of its own, for each member who has no row in it and is below admin |
    /// | deletes a document, or a project or organisation with its documents | `everywhere().close_document` for each document |
    ///
    /// Files in storage that a commit orphans (an organisation's blobs and snapshots) are removed
    /// among the `announcing` steps, never the `revoking` ones: only a commit known to have taken
    /// effect may remove them.
    ///
    /// # Panics
    ///
    /// If the steps panic (the panic is passed on to the request).
    pub async fn commit_then<T, F, R, A>(
        &self,
        tx: impl Into<Commit>,
        revoking: F,
        announcing: A,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(Committed) -> R + Send + 'static,
        R: Future<Output = ()> + Send + 'static,
        A: Future<Output = T> + Send + 'static,
    {
        let gate = self.room_hooks.after_commit.clone();
        let Commit { tx, turn, held, .. } = tx.into();
        self.detached(async move {
            // (A pair of which only the accounts committed is an error too.)
            let committed = tx.commit().await.and_then(|committed| match committed {
                PairCommitted::Both => Ok(()),
                PairCommitted::AccountsOnly(e) => {
                    Err(e.context("the accounts committed; the region's commit failed"))
                }
            });
            // The account and then the organisation's next request are free: what follows
            // holds no transaction.
            if let Some(held) = held {
                held.release().await;
            }
            drop(turn);
            gate.pass().await;
            let outcome = if committed.is_ok() {
                Committed::Yes
            } else {
                Committed::Uncertain
            };
            revoking(outcome).await;
            match committed {
                Ok(()) => Ok(announcing.await),
                Err(e) => Err(ApiError::Internal(e)),
            }
        })
        .await
    }

    /// [`AppState::commit_then`] for a request whose account counts with or without what it
    /// gains in the region (registering, a browser sign-in), and which revokes nothing: when, on
    /// a split server, the accounts commit and the region's does not, that is a success too.
    /// `announcing` is told whether the region's part was committed, and that is the answer.
    ///
    /// `false` (which a client is told as `"joined": false`) can be wrong when only the answer to
    /// the region's commit was lost: a client should then read the list of its organisations.
    pub(crate) async fn commit_joining<F, A>(
        &self,
        tx: impl Into<Commit>,
        announcing: F,
    ) -> Result<bool, ApiError>
    where
        F: FnOnce(bool) -> A + Send + 'static,
        A: Future<Output = ()> + Send + 'static,
    {
        let gate = self.room_hooks.after_commit.clone();
        let Commit {
            tx, turn, recheck, ..
        } = tx.into();
        self.detached(async move {
            let committed = match (tx, recheck) {
                // (Two databases: a split server's.)
                (Pending::Pair(PairTx::Two { accounts, region }), Some(user)) => {
                    commit_new_account(accounts, region, &user).await
                }
                (tx, _) => tx.commit().await,
            };
            drop(turn);
            gate.pass().await;
            let joined = match committed? {
                PairCommitted::Both => true,
                PairCommitted::AccountsOnly(e) => {
                    tracing::warn!(
                        "an account was made or signed in, but the region's commit failed; an \
                         invite it carried can be used again: {e:#}"
                    );
                    false
                }
            };
            announcing(joined).await;
            Ok(joined)
        })
        .await
    }

    /// On a split server, locks the account's row in the directory and reads it there anew; 401
    /// if it may no longer sign in. `None` with one database, where the request's own
    /// transaction locks the row. Taken after the organisation's turn and before the region's
    /// transaction (the lock order of [`crate::directory`]).
    pub(crate) async fn hold_account(&self, user: &str) -> Result<Option<HeldAccount>, ApiError> {
        if self.directory.is_none() {
            return Ok(None);
        }
        let mut tx = self.accounts.begin_accounts().await?;
        tx.lock_user(user).await?;
        match tx.user_by_id(user).await? {
            Some(account) if account.active() => Ok(Some(HeldAccount { tx, account })),
            _ => Err(ApiError::Unauthorized),
        }
    }

    /// Runs `work` in a tracked task of its own, which a dropped caller does not cancel.
    async fn detached<T, F>(&self, work: F) -> T
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let running = self.after_commits.start();
        let task = tokio::spawn(async move {
            let _running = running;
            work.await
        });
        match task.await {
            Ok(answer) => answer,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(_) => panic!("the steps after a commit were cancelled"),
        }
    }

    /// The state of a running server: the database `settings.database_url` names (opened, and its
    /// schema brought up to date as [`SqliteStore::open`] and [`PgStore::open`] do; on a split
    /// server the directory too, [`crate::admin`]), the blob storage
    /// `settings.storage_url` names (a folder, [`LocalBlobs`], whose abandoned temporary files are
    /// swept now and every hour; or a bucket, [`S3Blobs`], which must take a write, a read and a
    /// removal before the server starts), mail through the operator's SMTP server ([`SmtpMailer`]) and the real Google and GitHub
    /// ([`HttpProviders`]).
    pub async fn from_settings(settings: Settings) -> anyhow::Result<Self> {
        Self::from_settings_with(settings, Arc::new(NoExtensions)).await
    }

    /// [`AppState::from_settings`] for a server with the extension `ext`: its migrations are
    /// applied after the server's own (as `auto_migrate` allows; [`crate::admin::Db::open`]), and
    /// it is the state's `ext`.
    pub async fn from_settings_with(
        settings: Settings,
        ext: Arc<dyn Extensions>,
    ) -> anyhow::Result<Self> {
        let opened = crate::admin::open_server(&settings, ext.as_ref()).await?;
        let store = opened.region.store();
        let blobs: Arc<dyn Blobs> = match settings.storage()? {
            Storage::Local(folder) => {
                let local = Arc::new(LocalBlobs::new(folder)?);
                // (Detached: the sweeper ends by itself once the storage is dropped.)
                drop(local.start_sweeper(blobs::TEMP_SWEEP_EVERY, blobs::TEMP_MAX_AGE));
                local
            }
            Storage::S3 { .. } => {
                let config =
                    S3Config::from_settings(&settings)?.expect("the storage URL names a bucket");
                Arc::new(S3Blobs::open(config).await?)
            }
        };
        let mailer = Arc::new(SmtpMailer::new(&settings)?);
        let oauth = Arc::new(HttpProviders::new(&settings)?);
        let mut state = Self::new(settings, store, blobs);
        if let Some(directory) = opened.directory {
            state.use_directory(directory);
        }
        // (A server that shares its database with others talks to them through it.)
        if !crate::cluster::one_server_only(&state.settings)
            && let Ok(crate::config::Database::Postgres(url)) = state.settings.database()
        {
            let bus = crate::pgbus::PgBus::start(&url, crate::pgbus::PG_CHANNEL);
            bus.listening(crate::pgbus::LISTEN_WAIT)
                .await
                .map_err(|e| anyhow::anyhow!("the bus could not listen: {e:#}"))?;
            state.cluster = crate::cluster::Cluster::new(bus, state.cluster.timing().clone());
        }
        state.mailer = mailer;
        state.oauth = oauth;
        state.ext = ext;
        // (After the store opens, before the listener: a second writer on the database is refused.)
        crate::cluster::may_start(
            state.store.as_ref(),
            &state.settings,
            &state.node_id,
            state.cluster.timing(),
        )
        .await?;
        Ok(state)
    }

    /// The orderly end of a server, once it has stopped accepting requests: tells the purger to
    /// stop (without waiting for it: it may be inside a slow storage call), closes the rooms and
    /// connections (each room waits briefly for the journal's answers to its changes in flight,
    /// closes its sockets with 1001 and writes a final snapshot of its durable head), waits (a
    /// while) for the steps after REST commits still running, writes what the journal still has
    /// queued and stops it, and last waits a moment for the purger and aborts it if it has not
    /// ended (what it has not removed stays marked, for the next start). Calling it again does
    /// no harm.
    ///
    /// Requests waiting for their mail stop waiting at once (an invite then says `emailed:
    /// false`); the messages on their way are waited for (a while) only after the journal is
    /// written out.
    pub async fn shutdown(&self) {
        self.shutdown_with(
            AFTER_COMMIT_WAIT,
            PURGER_WAIT,
            MAIL_WAIT_AT_STOP,
            NODE_STOP_WAIT,
        )
        .await;
    }

    /// [`AppState::shutdown`] for a server that has `bound` to stop in ([`crate::serve`]): the
    /// same steps in the same order, with the waits for others' work cut to fit, so that the
    /// journal is still written out and stopped inside `bound`: the steps after REST commits get
    /// at most half of it, the purger and the mail on its way at most a tenth each. (Closing the
    /// rooms is not cut short here; the caller's own clock runs beside this.)
    pub async fn shutdown_within(&self, bound: Duration) {
        self.shutdown_with(
            AFTER_COMMIT_WAIT.min(bound / 2),
            PURGER_WAIT.min(bound / 10),
            MAIL_WAIT_AT_STOP.min(bound / 10),
            NODE_STOP_WAIT.min(bound / 10),
        )
        .await;
    }

    /// Begins the drain of a server that is about to stop: the hub opens no room it does not hold,
    /// the node's row says `draining` (the others still count it alive and relay to it, but a
    /// client is not sent here for a document nobody holds), and `/api/ready` says 503. Answers
    /// `false`, and does nothing, on a server with no cluster secret (it has no one to hand its
    /// documents to). The row is written within [`DRAIN_ROW_WAIT`], after a registration that is
    /// writing it (one that read the node as not draining must not say `live` over this); a failure
    /// is a warning (the heartbeat's re-registration, or the stop's `stopped`, says it later).
    pub async fn begin_drain(&self) -> bool {
        if self.settings.cluster_secret.is_empty() {
            return false;
        }
        self.cluster.set_draining();
        self.hub.begin_drain();
        // (The jobs are handed over: another node takes them at its next tick, rather than after
        // the drain, which may be long.)
        self.job_set.stop().await;
        self.outbox.not_holding();
        self.directory_index.not_holding();
        self.directory_tail.not_holding();
        // One deadline for both writes, so the accept loop is held for `DRAIN_ROW_WAIT` at most.
        let both = tokio::time::timeout(DRAIN_ROW_WAIT, async {
            tokio::join!(
                crate::jobs::release_all(self.store.as_ref(), &self.node_id),
                self.cluster
                    .write_draining(self.store.as_ref(), &self.node_id),
            )
        })
        .await;
        match both {
            Ok((released, drained)) => {
                if let Err(e) = released {
                    tracing::warn!("the node's job leases could not be released: {e:#}");
                }
                if let Err(e) = drained {
                    tracing::warn!("the node's row could not be marked draining: {e:#}");
                }
            }
            Err(_) => tracing::warn!(
                "the node's job leases could not be released, or its row marked draining, in time"
            ),
        }
        true
    }

    async fn shutdown_with(
        &self,
        after_commit_wait: Duration,
        purger_wait: Duration,
        mail_wait: Duration,
        stop_wait: Duration,
    ) {
        self.purger.signal_stop();
        self.limits.stop();
        // (No job starts a run from here on; the leases are released with the node's last writes.)
        self.job_set.stop().await;
        // (So that no step after a commit waits for a mail server while the journal waits.)
        self.mail.stop_waiting();
        self.hub.shutdown().await;
        // (What this node told the others of who is online is taken back, and sent, before it
        // goes.)
        self.online_board.wait_retracted(RETRACT_WAIT).await;
        self.cluster.bus().flush(BUS_FLUSH_WAIT).await;
        // (The task ends first: it must not register the node live again after it is stopped.)
        let task = self
            .node_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        if tokio::time::timeout(after_commit_wait, self.after_commits.idle())
            .await
            .is_err()
        {
            tracing::warn!(
                "{} requests were still finishing after their commits at shutdown",
                self.after_commits.running()
            );
        }
        self.journal.close().await;
        // (A job another node may take at once: bounded like the next write.)
        match tokio::time::timeout(
            stop_wait,
            crate::jobs::release_all(self.store.as_ref(), &self.node_id),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!("the node's job leases could not be released: {e:#}"),
            Err(_) => tracing::warn!("the node's job leases could not be released in time"),
        }
        // (Last of the writes, and bounded: a stuck database must not use up the stop's time.)
        // (A STOPPED that is skipped costs the others only `dead_after` seconds of waiting.)
        match tokio::time::timeout(stop_wait, self.store.set_node_state(&self.node_id, STOPPED))
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!("the node's row could not be marked stopped: {e:#}"),
            Err(_) => tracing::warn!("the node's row could not be marked stopped in time"),
        }
        if tokio::time::timeout(mail_wait, self.mail.idle())
            .await
            .is_err()
        {
            tracing::warn!(
                "{} emails were still on their way to the mail server at shutdown; they may not \
                 have been sent",
                self.mail.sending()
            );
        }
        self.purger.stop(purger_wait).await;
    }
}

/// The whole HTTP application for this state.
///
/// Serve it with [`crate::serve::serve`], which gives every request its peer's address (sign-in
/// and password reset limits are kept per client address, and without it every client shares
/// one), cuts off clients that stop sending or reading, and stops in order.
///
/// Building it also wakes the purger ([`crate::purge`]), which goes on with whatever an earlier
/// run of the server marked deleted and did not finish removing; so it must be called inside a
/// tokio runtime.
pub fn app(state: AppState) -> axum::Router {
    state.wake_purger();
    crate::cluster::start_node(&state);
    crate::online::start_publisher(&state);
    crate::limits::start(&state);
    // Last, so that the extension finds a complete node. (Its panic is logged and never stops
    // the server.)
    let ext = state.ext.clone();
    let started = state.clone();
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| ext.start(started))).is_err() {
        tracing::error!("an extension hook panicked: start");
    }
    // After `start`: rows left from before a restart are delivered only to an extension that has
    // had the chance to make itself ready.
    crate::outbox::start(&state);
    crate::directory::start(&state);
    crate::routes::router(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::SqliteStore;

    /// Two databases, each with its own account and organisation table rows to tell them apart.
    async fn two() -> (tempfile::TempDir, SqliteStore, SqliteStore) {
        let dir = tempfile::TempDir::new().unwrap();
        let url = |name: &str| {
            let dir = dir.path().to_string_lossy().replace('\\', "/");
            format!("sqlite://{dir}/{name}.db")
        };
        let accounts = SqliteStore::open(&url("accounts"), true).await.unwrap();
        let region = SqliteStore::open(&url("region"), true).await.unwrap();
        (dir, accounts, region)
    }

    /// A pair over two databases, each side with one write that a commit keeps. `fail` names the
    /// side whose commit the database refuses (a deferred foreign key with no parent).
    async fn written(accounts: &SqliteStore, region: &SqliteStore, fail: &str) -> PairTx {
        let mut pair = PairTx::Two {
            accounts: accounts.begin_accounts().await.unwrap(),
            region: region.begin().await.unwrap(),
        };
        pair.accounts()
            .ext()
            .execute("INSERT INTO server_locks (name) VALUES ('pair')", &[])
            .await
            .unwrap();
        pair.region()
            .ext()
            .execute("INSERT INTO server_locks (name) VALUES ('pair')", &[])
            .await
            .unwrap();
        let ext = match fail {
            "accounts" => pair.accounts().ext(),
            "region" => pair.region().ext(),
            _ => return pair,
        };
        for statement in [
            "PRAGMA defer_foreign_keys = ON",
            "INSERT INTO sessions (token_hash, user_id, created_at, expires_at, label) \
             VALUES ('t', 'nobody', 1.0, 2.0, '')",
        ] {
            ext.execute(statement, &[]).await.unwrap();
        }
        pair
    }

    async fn kept(store: &SqliteStore) -> bool {
        crate::store::Store::ext_db(store)
            .fetch_optional("SELECT name FROM server_locks WHERE name = 'pair'", &[])
            .await
            .unwrap()
            .is_some()
    }

    #[tokio::test]
    async fn a_pair_of_two_databases_commits_both() {
        let (_dir, accounts, region) = two().await;
        let pair = written(&accounts, &region, "neither").await;
        assert!(matches!(pair.commit().await, Ok(PairCommitted::Both)));
        assert!(kept(&accounts).await && kept(&region).await);
    }

    #[tokio::test]
    async fn a_failed_accounts_commit_commits_nothing() {
        let (_dir, accounts, region) = two().await;
        let pair = written(&accounts, &region, "accounts").await;
        assert!(pair.commit().await.is_err());
        assert!(!kept(&accounts).await && !kept(&region).await);
    }

    #[tokio::test]
    async fn a_failed_region_commit_leaves_the_accounts_committed() {
        let (_dir, accounts, region) = two().await;
        let pair = written(&accounts, &region, "region").await;
        assert!(matches!(
            pair.commit().await,
            Ok(PairCommitted::AccountsOnly(_))
        ));
        assert!(kept(&accounts).await && !kept(&region).await);
    }
}
