//! SQL text shared by the SQLite and PostgreSQL stores: `$n` placeholders and nothing dialect
//! specific.
//!
//! One constant per query, named after the [`super::Store`] / [`super::Tx`] method that runs it.
//!
//! The statements the two databases cannot share are at the end of this file, each under one name
//! in [`sqlite`] and in [`postgres`]: the catalogue queries, and the row locks (`SELECT … FOR
//! UPDATE` on PostgreSQL; a plain read on SQLite, whose one write transaction at a time already
//! excludes every other writer). Nothing else in the server knows which database it runs on.

/// [`super::Store::health`].
pub const HEALTH: &str = "SELECT 1";

/// The versions and checksums recorded by sqlx's migrator, which both stores share (bind `true`).
pub const APPLIED_MIGRATIONS: &str =
    "SELECT version, checksum FROM _sqlx_migrations WHERE success = $1 ORDER BY version";

/// [`super::AccountStore::user_count`]: every account, deleted and disabled ones included.
pub const USER_COUNT: &str = "SELECT COUNT(*) FROM users";

/// The columns of a [`super::User`], in order.
macro_rules! user_columns {
    () => {
        "id, email, name, password_hash, is_server_admin, disabled, email_verified, created_at, deleted_at"
    };
}

/// [`super::AccountTx::insert_user`].
pub const INSERT_USER: &str = concat!(
    "INSERT INTO users (",
    user_columns!(),
    ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"
);

/// [`super::AccountStore::user_by_id`], [`super::AccountTx::user_by_id`],
/// [`super::Store::person_by_id`], [`super::Tx::person_by_id`].
pub const USER_BY_ID: &str = concat!("SELECT ", user_columns!(), " FROM users WHERE id = $1");

/// [`super::AccountStore::user_by_email`], [`super::AccountTx::user_by_email`].
pub const USER_BY_EMAIL: &str = concat!("SELECT ", user_columns!(), " FROM users WHERE email = $1");

/// [`super::AccountTx::set_user_name`].
pub const SET_USER_NAME: &str = "UPDATE users SET name = $2 WHERE id = $1";

/// [`super::AccountTx::set_user_password`].
pub const SET_USER_PASSWORD: &str = "UPDATE users SET password_hash = $2 WHERE id = $1";

/// [`super::AccountTx::set_user_email_verified`].
pub const SET_USER_EMAIL_VERIFIED: &str = "UPDATE users SET email_verified = $2 WHERE id = $1";

/// [`super::AccountTx::set_user_disabled`].
pub const SET_USER_DISABLED: &str = "UPDATE users SET disabled = $2 WHERE id = $1";

/// [`super::AccountTx::set_user_admin`].
pub const SET_USER_ADMIN: &str = "UPDATE users SET is_server_admin = $2 WHERE id = $1";

/// The extension's migrations a database has had, in order.
pub const EXTENSION_MIGRATIONS: &str =
    "SELECT version, checksum, scope FROM extension_migrations ORDER BY version";

/// [`EXTENSION_MIGRATIONS`] of a database without migration 0005, which added the scope (and gave
/// the rows there were this one).
pub const EXTENSION_MIGRATIONS_UNSCOPED: &str =
    "SELECT version, checksum, 'both' FROM extension_migrations ORDER BY version";

/// Records one extension migration as applied, with the scope it declared.
pub const INSERT_EXTENSION_MIGRATION: &str = "INSERT INTO extension_migrations (version, checksum, \
     applied_at, scope) VALUES ($1, $2, $3, $4)";

/// [`crate::directory`]: every region, by id.
pub const REGIONS: &str = "SELECT id, name, api_base, accepting FROM regions ORDER BY id";

/// A new region; no row when there is one with this id.
pub const INSERT_REGION: &str = "INSERT INTO regions (id, name, api_base, accepting) VALUES \
     ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING";

/// Changes a region: what is NULL stays.
pub const UPDATE_REGION: &str = "UPDATE regions SET name = COALESCE($2, name), api_base = $3, \
     accepting = COALESCE($4, accepting) WHERE id = $1";

/// How far a region has read the directory's events, from the start when it is new.
pub const INSERT_REGION_CURSOR: &str = "INSERT INTO region_cursors (region, last_id, moved_at) \
     VALUES ($1, 0, $2) ON CONFLICT (region) DO NOTHING";

/// The regions a database holds the cursor of (a region's own database: its one region).
pub const DIRECTORY_CURSOR_REGIONS: &str = "SELECT region FROM directory_cursor ORDER BY region";

/// Whether a database holds accounts of its own: what only a server with one database, or a
/// directory, writes. (A region's copies of members have no password, session or identity.)
pub const HAS_OWN_ACCOUNTS: &str = "SELECT EXISTS (SELECT 1 FROM users WHERE password_hash IS NOT NULL) \
     OR EXISTS (SELECT 1 FROM sessions) OR EXISTS (SELECT 1 FROM oauth_identities)";

/// Whether a database holds organisations of its own, which a directory never does.
pub const HAS_OWN_ORGS: &str = "SELECT EXISTS (SELECT 1 FROM orgs)";

/// (PostgreSQL only, as a split server is.) Held while a database is claimed for a region.
pub const LOCK_DIRECTORY_CURSOR: &str = "LOCK TABLE directory_cursor IN EXCLUSIVE MODE";

/// A region's cursor, from the start.
pub const INSERT_DIRECTORY_CURSOR: &str = "INSERT INTO directory_cursor (region, last_id) VALUES \
     ($1, 0) ON CONFLICT (region) DO NOTHING";

/// (PostgreSQL only.) The two halves of the question whether two connections are to one database.
pub const HOLD_DATABASE_LOCK: &str = "SELECT pg_advisory_xact_lock($1)";
pub const TRY_DATABASE_LOCK: &str = "SELECT pg_try_advisory_xact_lock($1)";
/// (PostgreSQL only.) The schema a connection's unqualified tables are made in.
pub const CURRENT_SCHEMA: &str = "SELECT CAST(current_schema() AS text)";

/// [`super::Store::job_lease`].
pub const JOB_LEASE: &str =
    "SELECT name, node_id, epoch, expires_at FROM job_leases WHERE name = $1";

/// [`super::Tx::insert_job_lease`]: nothing when the job has a row.
pub const INSERT_JOB_LEASE: &str = "INSERT INTO job_leases (name, node_id, epoch, expires_at) \
     VALUES ($1, $2, $3, $4) ON CONFLICT (name) DO NOTHING";

/// [`super::Tx::set_job_lease`].
pub const SET_JOB_LEASE: &str =
    "UPDATE job_leases SET node_id = $2, epoch = $3, expires_at = $4 WHERE name = $1";

/// [`super::Tx::release_job_leases`]: the epoch stays, so that the next holder's is higher.
pub const RELEASE_JOB_LEASES: &str = "UPDATE job_leases SET node_id = $2 WHERE node_id = $1";

/// [`super::Store::outbox_after`], completed by [`outbox_after`].
const OUTBOX_AFTER: &str =
    "SELECT id, created_at, org_id, kind, payload, source_id FROM event_outbox WHERE kind IN ";

/// [`OUTBOX_AFTER`] for `n` kinds (`$1` to `$n`), then the id to start after and the limit.
pub fn outbox_after(n: usize) -> String {
    let (after, limit) = (n + 1, n + 2);
    format!(
        "{} AND id > ${after} ORDER BY id LIMIT ${limit}",
        in_list(OUTBOX_AFTER, n)
    )
}

/// [`super::Tx::insert_outbox`].
pub const INSERT_OUTBOX: &str = "INSERT INTO event_outbox \
     (created_at, org_id, kind, payload, source_id) VALUES ($1, $2, $3, $4, $5) \
     ON CONFLICT (source_id) DO NOTHING";

/// [`super::Tx::delete_outbox`], completed by [`in_list`] with one placeholder per id.
pub const DELETE_OUTBOX: &str = "DELETE FROM event_outbox WHERE id IN ";

// ------------------------------------------------------------------ the directory's index

/// [`super::Tx::apply_index`]: a member.
pub const PUT_ACCOUNT_ORG: &str = "INSERT INTO account_orgs (user_id, org_id, role) \
     VALUES ($1, $2, $3) ON CONFLICT (user_id, org_id) DO UPDATE SET role = excluded.role";

/// ... one removed ...
pub const DELETE_ACCOUNT_ORG: &str = "DELETE FROM account_orgs WHERE user_id = $1 AND org_id = $2";

/// ... an organisation with its name and state ...
pub const PUT_ORG_DIRECTORY: &str = "INSERT INTO org_directory (org_id, region, name, state, \
     created_at) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (org_id) \
     DO UPDATE SET name = excluded.name, state = excluded.state";

/// ... its name alone ...
pub const SET_ORG_DIRECTORY_NAME: &str = "UPDATE org_directory SET name = $2 WHERE org_id = $1";

/// ... its state alone ...
pub const SET_ORG_DIRECTORY_STATE: &str = "UPDATE org_directory SET state = $2 WHERE org_id = $1";

/// ... and one deleted: its members' rows and its own.
pub const DELETE_ACCOUNT_ORGS_OF_ORG: &str = "DELETE FROM account_orgs WHERE org_id = $1";
pub const DELETE_ORG_DIRECTORY: &str = "DELETE FROM org_directory WHERE org_id = $1";

/// [`super::AccountTx::activate_org`].
pub const ACTIVATE_ORG: &str =
    "UPDATE org_directory SET state = 'active' WHERE org_id = $1 AND state = 'creating'";

/// [`super::AccountTx::forget_creating_org`].
pub const DELETE_CREATING_ORG: &str =
    "DELETE FROM org_directory WHERE org_id = $1 AND state = 'creating'";

/// [`super::AccountStore::creating_orgs`].
pub const CREATING_ORGS: &str = "SELECT org_id FROM org_directory WHERE state = 'creating' \
     AND region = $1 AND created_at < $2 AND org_id > $3 ORDER BY org_id LIMIT $4";

/// [`super::AccountStore::directory_orgs`].
pub const DIRECTORY_ORGS: &str = "SELECT o.org_id AS id, o.name, mine.role, o.region, \
     COUNT(everyone.user_id) AS members \
     FROM org_directory o \
     JOIN account_orgs mine ON mine.org_id = o.org_id \
     JOIN account_orgs everyone ON everyone.org_id = o.org_id \
     WHERE mine.user_id = $1 AND o.state <> 'creating' \
     GROUP BY o.org_id, o.name, mine.role, o.region \
     ORDER BY o.name, o.org_id";

/// [`super::AccountStore::member_org_region`]. The membership is read first (the inner query
/// runs once, before the outer): without one no organisation's row is looked at.
pub const MEMBER_ORG_REGION: &str = "SELECT region FROM org_directory \
     WHERE org_id = (SELECT org_id FROM account_orgs WHERE user_id = $1 AND org_id = $2) \
     AND state <> 'creating'";

/// [`super::AccountStore::account_regions`].
pub const ACCOUNT_REGIONS: &str =
    "SELECT region FROM account_regions WHERE user_id = $1 ORDER BY region";

/// [`super::AccountTx::add_account_region`].
pub const INSERT_ACCOUNT_REGION: &str =
    "INSERT INTO account_regions (user_id, region) VALUES ($1, $2) ON CONFLICT DO NOTHING";

/// [`super::AccountTx::set_region_cursor`].
pub const SET_REGION_CURSOR: &str = "UPDATE region_cursors SET last_id = $2, moved_at = $3 \
     WHERE region = $1 AND last_id < $2";

/// [`super::AccountTx::prune_directory_events`].
pub const PRUNE_DIRECTORY_EVENTS: &str = "DELETE FROM directory_events WHERE id IN \
     (SELECT id FROM directory_events WHERE created_at < $1 \
     AND id <= (SELECT COALESCE(MIN(last_id), 0) FROM region_cursors) ORDER BY id LIMIT $2)";

/// [`super::AccountTx::orgs_owned_alone_indexed`]. (`users` is the accounts' own table here: a
/// deleted owner still in the index is not counted.)
pub const ORGS_OWNED_ALONE_INDEXED: &str = "SELECT o.org_id AS id, o.name, o.state, o.region \
     FROM org_directory o \
     JOIN account_orgs mine ON mine.org_id = o.org_id \
     WHERE mine.user_id = $1 AND mine.role = $2 \
     AND NOT EXISTS (SELECT 1 FROM account_orgs other JOIN users u ON u.id = other.user_id \
     WHERE other.org_id = o.org_id AND other.role = $2 AND other.user_id <> $1 \
     AND u.deleted_at IS NULL) \
     ORDER BY o.name, o.org_id";

/// [`super::Store::directory_cursor`].
pub const DIRECTORY_CURSOR: &str = "SELECT last_id FROM directory_cursor WHERE region = $1";

/// [`super::Tx::move_directory_cursor`].
pub const MOVE_DIRECTORY_CURSOR: &str =
    "UPDATE directory_cursor SET last_id = $3 WHERE region = $1 AND last_id = $2";

/// [`super::Tx::next_owner`].
pub const NEXT_OWNER: &str = "SELECT m.user_id FROM org_members m \
     JOIN users u ON u.id = m.user_id \
     WHERE m.org_id = $1 AND m.role = $2 AND u.deleted_at IS NULL \
     ORDER BY u.disabled, m.created_at, m.user_id LIMIT 1";

/// [`super::Tx::free_address_of_other_copies`].
pub const FREE_COPY_ADDRESS: &str = "UPDATE users \
     SET email = 'stale-' || id || '@deleted.invalid' WHERE email = $2 AND id <> $1";

/// [`super::Tx::put_user_copy`]: the row, if there is none (two that copy one account at once
/// make one) ...
pub const INSERT_USER_COPY: &str = "INSERT INTO users (id, email, name, password_hash, \
     is_server_admin, disabled, email_verified, created_at, deleted_at) \
     VALUES ($1, $2, $3, NULL, $4, $5, $4, $6, $7) ON CONFLICT DO NOTHING";

/// ... and what it says now.
pub const UPDATE_USER_COPY: &str = "UPDATE users \
     SET email = $2, name = $3, disabled = $4, deleted_at = $5 \
     WHERE id = $1 AND deleted_at IS NULL";

/// [`super::AccountTx::insert_session`].
pub const INSERT_SESSION: &str = "INSERT INTO sessions (token_hash, user_id, created_at, expires_at, label) \
     VALUES ($1, $2, $3, $4, $5)";

/// [`super::AccountStore::session_by_hash`].
pub const SESSION_BY_HASH: &str = "SELECT token_hash, user_id, created_at, expires_at, label FROM sessions \
     WHERE token_hash = $1";

/// [`super::AccountTx::delete_session`].
pub const DELETE_SESSION: &str = "DELETE FROM sessions WHERE token_hash = $1";

/// [`super::AccountTx::delete_user_sessions`].
pub const DELETE_USER_SESSIONS: &str =
    "DELETE FROM sessions WHERE user_id = $1 RETURNING token_hash";

/// [`super::AccountTx::delete_other_user_sessions`].
pub const DELETE_OTHER_USER_SESSIONS: &str =
    "DELETE FROM sessions WHERE user_id = $1 AND token_hash <> $2 RETURNING token_hash";

/// [`super::AccountTx::delete_expired_user_sessions`].
pub const DELETE_EXPIRED_USER_SESSIONS: &str =
    "DELETE FROM sessions WHERE user_id = $1 AND expires_at < $2";

/// [`super::AccountTx::insert_password_reset`].
pub const INSERT_PASSWORD_RESET: &str =
    "INSERT INTO password_resets (token_hash, user_id, expires_at) VALUES ($1, $2, $3)";

/// [`super::AccountStore::password_reset_by_hash`].
pub const PASSWORD_RESET_BY_HASH: &str =
    "SELECT token_hash, user_id, expires_at FROM password_resets WHERE token_hash = $1";

/// [`super::AccountTx::take_password_reset`]: deletes the row and answers it (`RETURNING` is in both
/// SQLite 3.35+ and PostgreSQL).
pub const TAKE_PASSWORD_RESET: &str = "DELETE FROM password_resets WHERE token_hash = $1 \
     RETURNING token_hash, user_id, expires_at";

/// [`super::AccountTx::delete_user_password_resets`].
pub const DELETE_USER_PASSWORD_RESETS: &str = "DELETE FROM password_resets WHERE user_id = $1";

/// [`super::AccountTx::delete_expired_password_resets`].
pub const DELETE_EXPIRED_PASSWORD_RESETS: &str =
    "DELETE FROM password_resets WHERE expires_at < $1";

// ------------------------------------------------------------------ sign-in through a provider

/// [`super::AccountStore::oauth_identity`], [`super::AccountTx::oauth_identity`].
pub const OAUTH_IDENTITY: &str = "SELECT provider, subject, user_id FROM oauth_identities \
     WHERE provider = $1 AND subject = $2";

/// [`super::AccountStore::user_identities`], [`super::AccountTx::user_identities`].
pub const USER_IDENTITIES: &str = "SELECT provider, subject, user_id FROM oauth_identities \
     WHERE user_id = $1 ORDER BY provider, subject";

/// [`super::AccountTx::insert_oauth_identity`].
pub const INSERT_OAUTH_IDENTITY: &str =
    "INSERT INTO oauth_identities (provider, subject, user_id) VALUES ($1, $2, $3)";

/// [`super::AccountTx::delete_user_identities`].
pub const DELETE_USER_IDENTITIES: &str =
    "DELETE FROM oauth_identities WHERE user_id = $1 AND provider = $2";

/// [`super::AccountTx::insert_oauth_state`].
pub const INSERT_OAUTH_STATE: &str = "INSERT INTO oauth_states \
     (state_hash, provider, redirect_uri, invite, challenge, link_user_id, expires_at) \
     VALUES ($1, $2, $3, $4, $5, $6, $7)";

/// [`super::AccountTx::take_oauth_state`].
pub const TAKE_OAUTH_STATE: &str = "DELETE FROM oauth_states WHERE state_hash = $1 \
     RETURNING state_hash, provider, redirect_uri, invite, challenge, link_user_id, expires_at";

/// [`super::AccountTx::delete_expired_oauth_states`].
pub const DELETE_EXPIRED_OAUTH_STATES: &str = "DELETE FROM oauth_states WHERE expires_at < $1";

/// [`super::AccountTx::insert_login_code`].
pub const INSERT_LOGIN_CODE: &str = "INSERT INTO login_codes \
     (code_hash, user_id, challenge, link_provider, link_subject, link_email, expires_at) \
     VALUES ($1, $2, $3, $4, $5, $6, $7)";

/// [`super::AccountTx::take_login_code`].
pub const TAKE_LOGIN_CODE: &str = "DELETE FROM login_codes WHERE code_hash = $1 \
     RETURNING code_hash, user_id, challenge, link_provider, link_subject, link_email, expires_at";

/// [`super::AccountTx::delete_expired_login_codes`].
pub const DELETE_EXPIRED_LOGIN_CODES: &str = "DELETE FROM login_codes WHERE expires_at < $1";

// ------------------------------------------------------------------ organisations

/// [`super::Tx::insert_org`].
pub const INSERT_ORG: &str =
    "INSERT INTO orgs (id, name, created_at, deleted_at) VALUES ($1, $2, $3, NULL)";

/// [`super::Tx::set_org_name`].
pub const SET_ORG_NAME: &str = "UPDATE orgs SET name = $2 WHERE id = $1";

/// [`super::Store::org_by_id`], [`super::Tx::org_by_id`].
pub const ORG_BY_ID: &str =
    "SELECT id, name, created_at FROM orgs WHERE id = $1 AND deleted_at IS NULL";

/// [`super::Store::org_member`], [`super::Tx::org_member`].
pub const ORG_MEMBER: &str = "SELECT org_id, user_id, role, created_at FROM org_members \
     WHERE org_id = $1 AND user_id = $2";

/// [`super::Store::orgs_of_user`]: one query, whatever the number of organisations.
pub const ORGS_OF_USER: &str = "SELECT o.id, o.name, mine.role, COUNT(everyone.user_id) AS members \
     FROM orgs o \
     JOIN org_members mine ON mine.org_id = o.id \
     JOIN org_members everyone ON everyone.org_id = o.id \
     WHERE mine.user_id = $1 \
     GROUP BY o.id, o.name, mine.role \
     ORDER BY o.name, o.id";

/// [`super::Store::org_members`].
pub const ORG_MEMBERS: &str = "SELECT u.id, u.email, u.name, m.role FROM users u \
     JOIN org_members m ON m.user_id = u.id WHERE m.org_id = $1 ORDER BY u.name, u.id";

/// [`super::Tx::insert_org_member`].
pub const INSERT_ORG_MEMBER: &str =
    "INSERT INTO org_members (org_id, user_id, role, created_at) VALUES ($1, $2, $3, $4)";

/// [`super::Tx::set_org_member_role`].
pub const SET_ORG_MEMBER_ROLE: &str =
    "UPDATE org_members SET role = $3 WHERE org_id = $1 AND user_id = $2";

/// [`super::Tx::delete_org_member`].
pub const DELETE_ORG_MEMBER: &str = "DELETE FROM org_members WHERE org_id = $1 AND user_id = $2";

/// [`super::Store::org_member_count`], [`super::Tx::org_member_count`].
pub const ORG_MEMBER_COUNT: &str = "SELECT COUNT(*) FROM org_members WHERE org_id = $1";

/// [`super::Tx::org_owner_count`] (bind `"owner"`).
pub const ORG_OWNER_COUNT: &str =
    "SELECT COUNT(*) FROM org_members WHERE org_id = $1 AND role = $2";

/// [`super::Tx::delete_project_members_in_org`].
pub const DELETE_PROJECT_MEMBERS_IN_ORG: &str = "DELETE FROM project_members WHERE user_id = $2 \
     AND project_id IN (SELECT id FROM projects WHERE org_id = $1)";

// ------------------------------------------------------------------ invites

/// The columns of a [`super::Invite`], in order.
macro_rules! invite_columns {
    () => {
        "id, token_hash, org_id, email, role, projects, created_by, created_at, expires_at, accepted_by"
    };
}

/// [`super::Tx::insert_invite`].
pub const INSERT_INVITE: &str = concat!(
    "INSERT INTO invites (",
    invite_columns!(),
    ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
);

/// [`super::Store::invite_by_id`].
pub const INVITE_BY_ID: &str = concat!("SELECT ", invite_columns!(), " FROM invites WHERE id = $1");

/// [`super::Store::invite_by_hash`], [`super::Tx::invite_by_hash`].
pub const INVITE_BY_HASH: &str = concat!(
    "SELECT ",
    invite_columns!(),
    " FROM invites WHERE token_hash = $1"
);

/// [`super::Store::open_invites`].
pub const OPEN_INVITES: &str = concat!(
    "SELECT ",
    invite_columns!(),
    " FROM invites WHERE org_id = $1 AND accepted_by IS NULL AND expires_at > $2 \
     ORDER BY created_at, id"
);

/// [`super::Tx::open_invite_count`].
pub const OPEN_INVITE_COUNT: &str =
    "SELECT COUNT(*) FROM invites WHERE org_id = $1 AND accepted_by IS NULL AND expires_at > $2";

/// [`super::Tx::claim_invite`].
pub const CLAIM_INVITE: &str =
    "UPDATE invites SET accepted_by = $2 WHERE id = $1 AND accepted_by IS NULL";

/// [`super::Tx::delete_invite`].
pub const DELETE_INVITE: &str = "DELETE FROM invites WHERE org_id = $1 AND id = $2";

// ------------------------------------------------------------------ projects

/// [`super::Tx::insert_project`].
pub const INSERT_PROJECT: &str = "INSERT INTO projects (id, org_id, name, created_at, kind, org_visible, deleted_at) \
     VALUES ($1, $2, $3, $4, $5, $6, NULL)";

/// [`super::Tx::set_project_kind`].
pub const SET_PROJECT_KIND: &str = "UPDATE projects SET kind = $2 WHERE id = $1";

/// [`super::Tx::set_project_name`].
pub const SET_PROJECT_NAME: &str = "UPDATE projects SET name = $2 WHERE id = $1";

/// [`super::Store::project_by_id`], [`super::Tx::project_by_id`].
pub const PROJECT_BY_ID: &str = "SELECT id, org_id, name, created_at, kind, org_visible FROM projects \
     WHERE id = $1 AND deleted_at IS NULL";

/// [`super::Store::projects_in_org`].
pub const PROJECTS_IN_ORG: &str = "SELECT id, org_id, name, created_at, kind, org_visible \
     FROM projects WHERE org_id = $1 AND deleted_at IS NULL ORDER BY name, id";

/// [`super::Store::org_libraries`].
pub const ORG_LIBRARIES: &str = "SELECT id, org_id, name, created_at, kind, org_visible \
     FROM projects WHERE org_id = $1 AND kind = 'library' AND deleted_at IS NULL ORDER BY name, id";

/// [`super::Store::member_projects`].
pub const MEMBER_PROJECTS: &str = "SELECT p.id, p.name, p.org_id, pm.role, p.kind, p.org_visible FROM projects p \
     JOIN project_members pm ON pm.project_id = p.id \
     WHERE p.org_id = $1 AND pm.user_id = $2 AND p.deleted_at IS NULL ORDER BY p.name, p.id";

/// [`super::Store::project_member`], [`super::Tx::project_member`].
pub const PROJECT_MEMBER: &str = "SELECT project_id, user_id, role FROM project_members \
     WHERE project_id = $1 AND user_id = $2";

/// [`super::Store::project_members`].
pub const PROJECT_MEMBERS: &str = "SELECT u.id, u.email, u.name, pm.role FROM users u \
     JOIN project_members pm ON pm.user_id = u.id WHERE pm.project_id = $1 ORDER BY u.name, u.id";

/// [`super::Tx::insert_project_member`].
pub const INSERT_PROJECT_MEMBER: &str =
    "INSERT INTO project_members (project_id, user_id, role) VALUES ($1, $2, $3)";

/// [`super::Tx::set_project_member_role`].
pub const SET_PROJECT_MEMBER_ROLE: &str =
    "UPDATE project_members SET role = $3 WHERE project_id = $1 AND user_id = $2";

/// [`super::Tx::delete_project_member`].
pub const DELETE_PROJECT_MEMBER: &str =
    "DELETE FROM project_members WHERE project_id = $1 AND user_id = $2";

/// [`super::Tx::project_document_ids`].
pub const PROJECT_DOCUMENT_IDS: &str = "SELECT id FROM documents WHERE project_id = $1 ORDER BY id";

/// [`super::Tx::mark_project_documents_deleted`], after the dialect's `LOCK_PROJECT_DOCUMENTS`:
/// every document of the project that is not yet deleted, in one statement.
pub const MARK_PROJECT_DOCUMENTS_DELETED: &str =
    "UPDATE documents SET deleted_at = $2 WHERE project_id = $1 AND deleted_at IS NULL";

/// [`super::Tx::mark_project_deleted`].
pub const MARK_PROJECT_DELETED: &str =
    "UPDATE projects SET deleted_at = $2 WHERE id = $1 AND deleted_at IS NULL";

// ------------------------------------------------------------------ deleting an organisation

/// [`super::Tx::mark_org_deleted`]: the organisation itself ...
pub const MARK_ORG_DELETED: &str =
    "UPDATE orgs SET deleted_at = $2 WHERE id = $1 AND deleted_at IS NULL";

/// ... its documents (after the dialect's `LOCK_ORG_DOCUMENTS`) ...
pub const MARK_ORG_DOCUMENTS_DELETED: &str = "UPDATE documents SET deleted_at = $2 \
     WHERE deleted_at IS NULL AND project_id IN (SELECT id FROM projects WHERE org_id = $1)";

/// ... its projects ...
pub const MARK_ORG_PROJECTS_DELETED: &str =
    "UPDATE projects SET deleted_at = $2 WHERE org_id = $1 AND deleted_at IS NULL";

/// ... and what gave anyone a way in: roles in its projects, its invites, its members.
pub const DELETE_ORG_PROJECT_MEMBERS: &str = "DELETE FROM project_members \
     WHERE project_id IN (SELECT id FROM projects WHERE org_id = $1)";

pub const DELETE_ORG_INVITES: &str = "DELETE FROM invites WHERE org_id = $1";

pub const DELETE_ORG_MEMBERS: &str = "DELETE FROM org_members WHERE org_id = $1";

// ------------------------------------------------------------------ removing what was deleted

/// [`super::Store::deleted_projects`]: by id, after `$1`, at most `$2`.
pub const DELETED_PROJECTS: &str =
    "SELECT id FROM projects WHERE deleted_at IS NOT NULL AND id > $1 ORDER BY id LIMIT $2";

/// [`super::Store::deleted_orgs`]: by id, after `$1`, at most `$2`.
pub const DELETED_ORGS: &str =
    "SELECT id FROM orgs WHERE deleted_at IS NOT NULL AND id > $1 ORDER BY id LIMIT $2";

/// [`super::Store::documents_of_deleted_project`]: by id, after `$2`, at most `$3`; none unless
/// the project is marked deleted.
pub const DOCUMENTS_OF_DELETED_PROJECT: &str = "SELECT d.id FROM documents d \
     JOIN projects p ON p.id = d.project_id \
     WHERE d.project_id = $1 AND d.id > $2 AND p.deleted_at IS NOT NULL ORDER BY d.id LIMIT $3";

/// [`super::Tx::purge_document_rows`], one after another until `$2` rows are gone: the journal ...
pub const PURGE_CHANGES: &str = "DELETE FROM changes WHERE document_id = $1 AND seq IN \
     (SELECT seq FROM changes WHERE document_id = $1 ORDER BY seq LIMIT $2)";

/// ... the snapshot rows ...
pub const PURGE_SNAPSHOTS: &str = "DELETE FROM snapshots WHERE document_id = $1 \
     AND (epoch, seq) IN (SELECT epoch, seq FROM snapshots WHERE document_id = $1 LIMIT $2)";

/// ... the named versions ...
pub const PURGE_VERSIONS: &str = "DELETE FROM versions WHERE document_id = $1 AND id IN \
     (SELECT id FROM versions WHERE document_id = $1 LIMIT $2)";

/// ... an assembly's references ...
pub const PURGE_ASSEMBLY_REFS: &str = "DELETE FROM assembly_refs WHERE assembly_id = $1 \
     AND component_id IN \
     (SELECT component_id FROM assembly_refs WHERE assembly_id = $1 LIMIT $2)";

/// ... and their history.
pub const PURGE_ASSEMBLY_REF_HISTORY: &str = "DELETE FROM assembly_ref_history \
     WHERE assembly_id = $1 AND (component_id, from_seq) IN \
     (SELECT component_id, from_seq FROM assembly_ref_history WHERE assembly_id = $1 LIMIT $2)";

/// [`super::Tx::purge_document`]: the row of a document whose project is marked deleted (and, by
/// the schema, the little that still refers to it: its lease).
pub const PURGE_DOCUMENT: &str = "DELETE FROM documents WHERE id = $1 AND EXISTS \
     (SELECT 1 FROM projects p WHERE p.id = documents.project_id AND p.deleted_at IS NOT NULL)";

/// [`super::Tx::purge_project_rows`]: a deleted project's folders, at most `$2` at a time (a
/// folder takes the folders inside it with it) ...
pub const PURGE_FOLDERS: &str = "DELETE FROM folders WHERE project_id = $1 AND id IN \
     (SELECT id FROM folders WHERE project_id = $1 LIMIT $2)";

/// [`super::Tx::purge_project`]: the row of a project marked deleted that has no document left
/// (and, by the schema, its role rows).
pub const PURGE_PROJECT: &str = "DELETE FROM projects WHERE id = $1 AND deleted_at IS NOT NULL \
     AND NOT EXISTS (SELECT 1 FROM documents d WHERE d.project_id = $1)";

/// [`super::Tx::purge_org`]: the row of an organisation marked deleted that has no project left.
pub const PURGE_ORG: &str = "DELETE FROM orgs WHERE id = $1 AND deleted_at IS NOT NULL \
     AND NOT EXISTS (SELECT 1 FROM projects p WHERE p.org_id = $1)";

// ------------------------------------------------------------------ documents

/// The columns of [`super::Document`], in order.
macro_rules! document_columns {
    () => {
        "id, project_id, folder_id, name, kind, format_version, head_seq, created_by, created_at, \
         updated_at, deleted_at"
    };
}

/// [`super::Tx::insert_document`].
pub const INSERT_DOCUMENT: &str = concat!(
    "INSERT INTO documents (",
    document_columns!(),
    ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)"
);

/// [`super::Store::document_by_id`], [`super::Tx::document_by_id`].
pub const DOCUMENT_BY_ID: &str = concat!(
    "SELECT ",
    document_columns!(),
    " FROM documents WHERE id = $1"
);

/// [`super::Store::documents_in_project`].
pub const DOCUMENTS_IN_PROJECT: &str = concat!(
    "SELECT ",
    document_columns!(),
    " FROM documents WHERE project_id = $1 AND deleted_at IS NULL ORDER BY name, id"
);

/// [`super::Tx::set_document_name`].
pub const SET_DOCUMENT_NAME: &str = "UPDATE documents SET name = $2 WHERE id = $1";

/// [`super::Tx::set_document_folder`].
pub const SET_DOCUMENT_FOLDER: &str = "UPDATE documents SET folder_id = $2 WHERE id = $1";

/// [`super::Tx::mark_document_deleted`].
pub const MARK_DOCUMENT_DELETED: &str =
    "UPDATE documents SET deleted_at = $2 WHERE id = $1 AND deleted_at IS NULL";

/// [`super::Tx::live_documents_in_folders`], completed by [`in_list`].
pub const LIVE_DOCUMENTS_IN_FOLDERS: &str =
    "SELECT id FROM documents WHERE deleted_at IS NULL AND folder_id IN ";

/// [`super::Tx::insert_snapshot`].
pub const INSERT_SNAPSHOT: &str = "INSERT INTO snapshots (document_id, epoch, seq, key, size, \
     created_at) VALUES ($1, $2, $3, $4, $5, $6)";

/// [`super::Store::latest_snapshot`].
pub const LATEST_SNAPSHOT: &str = "SELECT document_id, epoch, seq, key, size, created_at \
     FROM snapshots WHERE document_id = $1 ORDER BY seq DESC, epoch DESC LIMIT 1";

// ------------------------------------------------------------------ folders

/// [`super::Tx::insert_folder`].
pub const INSERT_FOLDER: &str = "INSERT INTO folders (id, project_id, parent_id, name, created_at) \
     VALUES ($1, $2, $3, $4, $5)";

/// [`super::Store::folder_by_id`], [`super::Tx::folder_by_id`].
pub const FOLDER_BY_ID: &str =
    "SELECT id, project_id, parent_id, name, created_at FROM folders WHERE id = $1";

/// [`super::Store::project_sizes`].
pub const PROJECT_SIZES: &str = "SELECT \
     (SELECT COUNT(*) FROM documents WHERE project_id = $1 AND deleted_at IS NULL), \
     (SELECT COUNT(*) FROM folders WHERE project_id = $1)";

/// [`super::Store::folders_in_project`], [`super::Tx::folders_in_project`].
pub const FOLDERS_IN_PROJECT: &str = "SELECT id, project_id, parent_id, name, created_at \
     FROM folders WHERE project_id = $1 ORDER BY name, id";

/// [`super::Tx::set_folder_name`].
pub const SET_FOLDER_NAME: &str = "UPDATE folders SET name = $2 WHERE id = $1";

/// [`super::Tx::set_folder_parent`].
pub const SET_FOLDER_PARENT: &str = "UPDATE folders SET parent_id = $2 WHERE id = $1";

/// [`super::Tx::move_child_folders`].
pub const MOVE_CHILD_FOLDERS: &str = "UPDATE folders SET parent_id = $2 WHERE parent_id = $1";

/// [`super::Tx::move_folder_documents`].
pub const MOVE_FOLDER_DOCUMENTS: &str = "UPDATE documents SET folder_id = $2 WHERE folder_id = $1";

/// [`super::Tx::delete_folder`].
pub const DELETE_FOLDER: &str = "DELETE FROM folders WHERE id = $1";

// ------------------------------------------------------------------ journal

/// The columns of [`super::ChangeRow`], in order.
macro_rules! change_columns {
    () => {
        "document_id, seq, parent_seq, branch_id, epoch, author_id, client_id, change_id, \
         created_at, command, ops, inverse, paths, reads, undo_of, reverts, reverted_by, broke"
    };
}

/// [`super::Tx::insert_change`]. A row with the same `(document_id, client_id, change_id)` makes
/// it insert nothing (and say so) instead of failing the transaction.
pub const INSERT_CHANGE: &str = concat!(
    "INSERT INTO changes (",
    change_columns!(),
    ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18) \
     ON CONFLICT (document_id, client_id, change_id) DO NOTHING"
);

/// How many rows one [`insert_changes`] statement carries at most: 18 parameters a row, far below
/// SQLite's 32,766 and PostgreSQL's 65,535 parameters a statement.
pub const CHANGES_PER_INSERT: usize = 512;

/// [`super::Tx::insert_changes`]: [`INSERT_CHANGE`] for `rows` rows in one statement (`rows >= 1`;
/// at most [`CHANGES_PER_INSERT`]). Rows whose `(document_id, client_id, change_id)` is taken are
/// left out; the statement's row count says how many went in.
pub fn insert_changes(rows: usize) -> String {
    const COLUMNS: usize = 18;
    let mut text = String::from(concat!(
        "INSERT INTO changes (",
        change_columns!(),
        ") VALUES "
    ));
    for row in 0..rows.max(1) {
        text.push_str(if row == 0 { "(" } else { ", (" });
        for column in 1..=COLUMNS {
            if column > 1 {
                text.push_str(", ");
            }
            text.push('$');
            text.push_str(&(row * COLUMNS + column).to_string());
        }
        text.push(')');
    }
    text.push_str(" ON CONFLICT (document_id, client_id, change_id) DO NOTHING");
    text
}

/// [`super::Store::changes_between`].
pub const CHANGES_BETWEEN: &str = concat!(
    "SELECT ",
    change_columns!(),
    " FROM changes WHERE document_id = $1 AND seq > $2 AND seq <= $3 ORDER BY seq LIMIT $4"
);

/// [`super::Store::change_by_seq`].
pub const CHANGE_BY_SEQ: &str = concat!(
    "SELECT ",
    change_columns!(),
    " FROM changes WHERE document_id = $1 AND seq = $2"
);

/// [`super::Store::change_events_between`]: what a change event carries, with the author's name
/// and, for an undo, the change id of the change it undoes.
pub const CHANGE_EVENTS_BETWEEN: &str = "SELECT c.seq, c.author_id, u.name AS author_name, \
     c.client_id, c.change_id, c.command, c.ops, c.reverts, uc.change_id AS undo_of \
     FROM changes c LEFT JOIN users u ON u.id = c.author_id \
     LEFT JOIN changes uc ON uc.document_id = c.document_id AND uc.seq = c.undo_of \
     WHERE c.document_id = $1 AND c.seq > $2 AND c.seq <= $3 ORDER BY c.seq LIMIT $4";

/// [`super::Store::undo_target`].
pub const UNDO_TARGET: &str = "SELECT seq, inverse, reverted_by FROM changes \
     WHERE document_id = $1 AND client_id = $2 AND change_id = $3";

/// [`super::Store::change_sizes`]: newest first, `after < seq < before`, the stored size of each
/// row's `ops` (read without the bytes).
pub const CHANGE_SIZES: &str = "SELECT seq, CAST(LENGTH(ops) AS BIGINT) AS size FROM changes \
     WHERE document_id = $1 AND seq < $2 AND seq > $3 ORDER BY seq DESC LIMIT $4";

/// [`super::Store::change_sizes_after`]: oldest first, `after < seq <= upto`, the stored size of
/// each row's `ops` (read without the bytes).
pub const CHANGE_SIZES_AFTER: &str = "SELECT seq, CAST(LENGTH(ops) AS BIGINT) AS size FROM changes \
     WHERE document_id = $1 AND seq > $2 AND seq <= $3 ORDER BY seq LIMIT $4";

/// [`super::Store::history`]: newest first, `after < seq < before`.
pub const HISTORY: &str = "SELECT c.seq, c.author_id, u.name AS author_name, c.client_id, \
     c.change_id, c.created_at, c.command, c.ops, c.reverts, c.reverted_by, c.broke \
     FROM changes c LEFT JOIN users u ON u.id = c.author_id \
     WHERE c.document_id = $1 AND c.seq < $2 AND c.seq > $3 ORDER BY c.seq DESC LIMIT $4";

/// [`super::Tx::set_change_broke`].
pub const SET_CHANGE_BROKE: &str =
    "UPDATE changes SET broke = $3 WHERE document_id = $1 AND seq = $2";

// ------------------------------------------------------------------ versions

/// [`super::Store::versions`]: newest seq first, then newest first.
pub const VERSIONS: &str = "SELECT v.id, v.document_id, v.seq, v.name, v.note, v.author_id, \
     u.name AS author_name, v.created_at FROM versions v LEFT JOIN users u ON u.id = v.author_id \
     WHERE v.document_id = $1 ORDER BY v.seq DESC, v.created_at DESC, v.id";

/// [`super::Store::version_by_name`].
pub const VERSION_BY_NAME: &str = "SELECT id, document_id, seq, name, note, author_id, created_at \
     FROM versions WHERE document_id = $1 AND name = $2";

/// [`super::Tx::insert_version`]: nothing when the document has a version of that name.
pub const INSERT_VERSION: &str = "INSERT INTO versions (id, document_id, seq, name, note, \
     author_id, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7) \
     ON CONFLICT (document_id, name) DO NOTHING";

/// [`super::Tx::delete_version`].
pub const DELETE_VERSION: &str = "DELETE FROM versions WHERE document_id = $1 AND id = $2";

/// [`super::Store::change_seq_by_client`].
pub const CHANGE_SEQ_BY_CLIENT: &str =
    "SELECT seq FROM changes WHERE document_id = $1 AND client_id = $2 AND change_id = $3";

/// [`super::Store::recent_change_ids`].
pub const RECENT_CHANGE_IDS: &str = "SELECT change_id, seq FROM changes \
     WHERE document_id = $1 AND client_id = $2 AND change_id IS NOT NULL ORDER BY seq DESC LIMIT $3";

/// [`super::Tx::set_document_head`].
pub const SET_DOCUMENT_HEAD: &str =
    "UPDATE documents SET head_seq = $2, updated_at = $3 WHERE id = $1";

/// [`super::Tx::set_format_version`].
pub const SET_FORMAT_VERSION: &str = "UPDATE documents SET format_version = $2 WHERE id = $1";

/// [`super::Tx::set_reverted_by`]: only a row not yet reverted.
pub const SET_REVERTED_BY: &str = "UPDATE changes SET reverted_by = $3 \
     WHERE document_id = $1 AND seq = $2 AND reverted_by IS NULL";

/// [`super::Tx::replace_assembly_refs`], first statement.
pub const DELETE_ASSEMBLY_REFS: &str = "DELETE FROM assembly_refs WHERE assembly_id = $1";

/// [`super::Tx::replace_assembly_refs`], once per row.
pub const INSERT_ASSEMBLY_REF: &str = "INSERT INTO assembly_refs (assembly_id, component_id, \
     part_id, seq) VALUES ($1, $2, $3, $4)";

/// [`super::Tx::replace_assembly_refs`], once per old row the new ones no longer have: its open
/// history row ends at `$3`.
pub const CLOSE_ASSEMBLY_REF_HISTORY: &str = "UPDATE assembly_ref_history SET to_seq = $3 \
     WHERE assembly_id = $1 AND component_id = $2 AND to_seq IS NULL";

/// [`super::Tx::replace_assembly_refs`], once per new row the old ones did not have.
pub const OPEN_ASSEMBLY_REF_HISTORY: &str = "INSERT INTO assembly_ref_history (assembly_id, \
     component_id, document_id, document_seq, from_seq, to_seq) VALUES ($1, $2, $3, $4, $5, NULL)";

/// [`super::Store::nested_states`], completed by [`states_list`]: the history rows that pin an
/// assembly (deleted ones included).
pub const NESTED_STATES: &str = "SELECT h.assembly_id, h.from_seq, h.to_seq, h.document_id, \
     h.document_seq FROM assembly_ref_history h JOIN documents d ON d.id = h.document_id \
     WHERE d.kind = 'assembly' AND ";

/// [`super::Store::assembly_refs`].
pub const ASSEMBLY_REFS: &str = "SELECT assembly_id, component_id, part_id, seq FROM assembly_refs \
     WHERE assembly_id = $1 ORDER BY component_id";

/// [`super::Tx::lock_documents`], completed by [`in_list`] and then the dialect's
/// `IN_ID_ORDER_LOCKED`: the rows are locked in ascending id order.
pub const LOCK_DOCUMENTS: &str = "SELECT id FROM documents WHERE id IN ";

/// [`super::Store::parts_by_ids`], completed by [`in_list`] with one placeholder per id.
pub const PARTS_BY_IDS: &str = "SELECT d.id, d.project_id, p.org_id, d.name, d.kind, d.head_seq, \
     d.deleted_at FROM documents d JOIN projects p ON p.id = d.project_id WHERE d.id IN ";

/// `prefix` followed by `($1, $2, ..., $n)`: an `IN` list of `n` placeholders (`n >= 1`), in
/// portable SQL.
pub fn in_list(prefix: &str, n: usize) -> String {
    let marks: Vec<String> = (1..=n.max(1)).map(|i| format!("${i}")).collect();
    format!("{prefix}({})", marks.join(", "))
}

/// `prefix` followed by `(c1 OR c2 ... OR cn)`: one condition per `(assembly, seq)` state
/// (`n >= 1`), true of the history rows valid at that state; `$1` and `$2` for the first state,
/// `$3` and `$4` for the second, and so on.
pub fn states_list(prefix: &str, n: usize) -> String {
    let conditions: Vec<String> = (0..n.max(1))
        .map(|i| {
            let (a, s) = (2 * i + 1, 2 * i + 2);
            format!(
                "(h.assembly_id = ${a} AND h.from_seq <= ${s} \
                 AND (h.to_seq IS NULL OR h.to_seq > ${s}))"
            )
        })
        .collect();
    format!("{prefix}({})", conditions.join(" OR "))
}

/// [`super::Store::assemblies_using`], [`super::Tx::assemblies_using`].
pub const ASSEMBLIES_USING: &str = "SELECT d.id, d.name, d.project_id, p.org_id FROM documents d \
     JOIN projects p ON p.id = d.project_id \
     WHERE d.deleted_at IS NULL AND d.id IN \
     (SELECT r.assembly_id FROM assembly_refs r WHERE r.part_id = $1) ORDER BY d.name, d.id";

/// [`super::Tx::assemblies_using_project`].
pub const ASSEMBLIES_USING_PROJECT: &str = "SELECT d.id, d.name, d.project_id, p.org_id \
     FROM documents d JOIN projects p ON p.id = d.project_id \
     WHERE d.deleted_at IS NULL AND d.project_id <> $1 AND d.id IN \
     (SELECT r.assembly_id FROM assembly_refs r JOIN documents part ON part.id = r.part_id \
     WHERE part.project_id = $1) ORDER BY d.name, d.id";

/// [`super::Store::versions_of`], completed by [`in_list`] (the order is the caller's).
pub const VERSIONS_OF: &str = "SELECT v.id, v.document_id, v.seq, v.name, v.note, v.author_id, \
     u.name AS author_name, v.created_at FROM versions v LEFT JOIN users u ON u.id = v.author_id \
     WHERE v.document_id IN ";

/// [`super::Store::refs_to_part`].
pub const REFS_TO_PART: &str = "SELECT assembly_id, component_id, part_id, seq FROM assembly_refs \
     WHERE part_id = $1 ORDER BY assembly_id, component_id";

/// [`super::Store::pinned_before`].
pub const PINNED_BEFORE: &str = "SELECT assembly_id, component_id FROM assembly_refs \
     WHERE part_id = $1 AND seq < $2 ORDER BY assembly_id, component_id";

/// [`super::Store::snapshot_at_or_before`]: the highest seq not above `$2`, then the highest epoch.
pub const SNAPSHOT_AT_OR_BEFORE: &str = "SELECT document_id, epoch, seq, key, size, created_at \
     FROM snapshots WHERE document_id = $1 AND seq <= $2 ORDER BY seq DESC, epoch DESC LIMIT 1";

/// [`super::Store::snapshot_row`], [`super::Tx::snapshot_row`].
pub const SNAPSHOT_ROW: &str = "SELECT document_id, epoch, seq, key, size, created_at \
     FROM snapshots WHERE document_id = $1 AND epoch = $2 AND seq = $3";

// ------------------------------------------------------------------ room leases

/// [`super::Store::room_lease`], [`super::Tx::room_lease`].
pub const ROOM_LEASE: &str =
    "SELECT document_id, node_id, epoch, expires_at FROM room_leases WHERE document_id = $1";

/// [`super::Tx::insert_room_lease`]: nothing when the document already has a lease row (on
/// PostgreSQL the statement first waits for a transaction that is inserting one).
pub const INSERT_ROOM_LEASE: &str = "INSERT INTO room_leases (document_id, node_id, epoch, \
     expires_at) VALUES ($1, $2, $3, $4) ON CONFLICT (document_id) DO NOTHING";

/// [`super::Tx::take_room_lease`]: the next epoch, for `$2` until `$3`.
pub const TAKE_ROOM_LEASE: &str = "UPDATE room_leases SET node_id = $2, epoch = epoch + 1, \
     expires_at = $3 WHERE document_id = $1 RETURNING epoch";

/// [`super::Store::release_room_lease`]: the lease is free (no holder), its epoch kept.
pub const RELEASE_ROOM_LEASE: &str = "UPDATE room_leases SET node_id = '' \
     WHERE document_id = $1 AND node_id = $2 AND epoch = $3";

// ------------------------------------------------------------------ nodes

/// [`super::Store::register_node`].
pub const REGISTER_NODE: &str = "INSERT INTO nodes (node_id, address, state, started_at, seen_at, \
     dead_after) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (node_id) DO UPDATE SET \
     address = $2, state = $3, started_at = $4, seen_at = $5, dead_after = $6";

/// [`super::Store::heartbeat_node`].
pub const HEARTBEAT_NODE: &str = "UPDATE nodes SET seen_at = $2 WHERE node_id = $1 \
     AND state <> 'stopped' AND seen_at >= $3";

/// [`super::Store::set_node_state`].
pub const SET_NODE_STATE: &str = "UPDATE nodes SET state = $2 WHERE node_id = $1";

/// [`super::Store::live_nodes`].
pub const LIVE_NODES: &str = "SELECT node_id, address, state, started_at, seen_at, dead_after \
     FROM nodes WHERE state <> 'stopped' AND seen_at >= $1 ORDER BY node_id";

/// [`super::Store::forget_old_nodes`].
pub const FORGET_OLD_NODES: &str = "DELETE FROM nodes WHERE seen_at < $1";

/// [`super::AccountTx::add_rate_count`]: one more attempt in a bucket (bind kind, key, bucket).
pub const ADD_RATE_COUNT: &str = "INSERT INTO rate_counts (kind, key, bucket, count) \
     VALUES ($1, $2, $3, 1) \
     ON CONFLICT (kind, key, bucket) DO UPDATE SET count = rate_counts.count + 1";

/// [`super::AccountTx::rate_buckets`]: the buckets of a key from one on, oldest first.
pub const RATE_BUCKETS: &str = "SELECT bucket, count FROM rate_counts \
     WHERE kind = $1 AND key = $2 AND bucket >= $3 AND count > 0 ORDER BY bucket";

/// [`super::AccountStore::take_back_rate_count`].
pub const TAKE_BACK_RATE_COUNT: &str = "UPDATE rate_counts SET count = count - 1 \
     WHERE kind = $1 AND key = $2 AND bucket = $3 AND count > 0";

/// [`super::AccountStore::delete_rate_key`].
pub const DELETE_RATE_KEY: &str = "DELETE FROM rate_counts WHERE kind = $1 AND key = $2";

/// [`super::AccountStore::rate_total`].
pub const RATE_TOTAL: &str = "SELECT CAST(COALESCE(SUM(count), 0) AS BIGINT) FROM rate_counts \
     WHERE kind = $1 AND bucket >= $2";

/// [`super::AccountStore::sweep_rate_counts`].
pub const SWEEP_RATE_COUNTS: &str = "DELETE FROM rate_counts WHERE kind = $1 AND bucket < $2";

/// [`super::AccountStore::rate_count_rows`].
pub const RATE_COUNT_ROWS: &str = "SELECT COUNT(*) FROM rate_counts";

/// [`super::AccountTx::count_failed_sign_in`]: one more failure unless the account is at its ceiling
/// (bind the id, the ceiling).
pub const COUNT_FAILED_SIGN_IN: &str = "UPDATE users SET failed_sign_ins = failed_sign_ins + 1 \
     WHERE id = $1 AND failed_sign_ins < $2";

/// [`super::AccountTx::clear_failed_sign_ins`].
pub const CLEAR_FAILED_SIGN_INS: &str = "UPDATE users SET failed_sign_ins = 0 WHERE id = $1";

/// [`super::AccountStore::failed_sign_ins`].
pub const FAILED_SIGN_INS: &str = "SELECT failed_sign_ins FROM users WHERE id = $1";

/// [`super::AccountTx::remember_sign_in_network`]: the upsert (bind user, network, time) ...
pub const REMEMBER_SIGN_IN_NETWORK: &str = "INSERT INTO sign_in_networks \
     (user_id, network, last_success_at) VALUES ($1, $2, $3) \
     ON CONFLICT (user_id, network) DO UPDATE SET last_success_at = $3";

/// ... the account's rows older than a time (bind user, time) ...
pub const FORGET_USER_NETWORKS_BEFORE: &str =
    "DELETE FROM sign_in_networks WHERE user_id = $1 AND last_success_at < $2";

/// ... and its rows beyond the most recent few (bind user, how many to keep).
pub const KEEP_RECENT_NETWORKS: &str = "DELETE FROM sign_in_networks WHERE user_id = $1 \
     AND network NOT IN (SELECT network FROM sign_in_networks WHERE user_id = $1 \
     ORDER BY last_success_at DESC, network LIMIT $2)";

/// [`super::AccountStore::sign_in_network_known`] (bind user, network, since).
pub const SIGN_IN_NETWORK_KNOWN: &str = "SELECT COUNT(*) FROM sign_in_networks \
     WHERE user_id = $1 AND network = $2 AND last_success_at >= $3";

/// [`super::AccountStore::forget_sign_in_networks`].
pub const FORGET_SIGN_IN_NETWORKS: &str = "DELETE FROM sign_in_networks WHERE last_success_at < $1";

/// [`super::Tx::node`].
pub const NODE: &str = "SELECT node_id, address, state, started_at, seen_at, dead_after \
     FROM nodes WHERE node_id = $1";

// ------------------------------------------------------------------ leaving

/// [`super::Tx::orgs_owned_alone`] (bind the account, then `"owner"`).
pub const ORGS_OWNED_ALONE: &str = "SELECT o.id, o.name, o.created_at FROM orgs o \
     JOIN org_members m ON m.org_id = o.id \
     WHERE m.user_id = $1 AND m.role = $2 \
     AND (SELECT COUNT(*) FROM org_members w WHERE w.org_id = o.id AND w.role = $2) <= 1 \
     ORDER BY o.name, o.id";

/// [`super::AccountTx::active_admin_count`] (bind `true`, `false`).
pub const ACTIVE_ADMIN_COUNT: &str =
    "SELECT COUNT(*) FROM users WHERE is_server_admin = $1 AND disabled = $2";

/// [`super::AccountTx::other_active_user_count`] (bind the account, then `false`).
pub const OTHER_ACTIVE_USER_COUNT: &str =
    "SELECT COUNT(*) FROM users WHERE disabled = $2 AND id <> $1";

/// [`super::Tx::user_org_ids`].
pub const USER_ORG_IDS: &str = "SELECT org_id FROM org_members WHERE user_id = $1 ORDER BY org_id";

/// [`super::AccountTx::empty_account`]: the account's sign-in providers ...
pub const DELETE_ALL_USER_IDENTITIES: &str = "DELETE FROM oauth_identities WHERE user_id = $1";

/// ... its unused login codes ...
pub const DELETE_USER_LOGIN_CODES: &str = "DELETE FROM login_codes WHERE user_id = $1";

/// ... the networks it signed in from (personal data; the row stays, so no cascade) ...
pub const DELETE_USER_SIGN_IN_NETWORKS: &str = "DELETE FROM sign_in_networks WHERE user_id = $1";

/// ... its memberships ...
pub const DELETE_USER_ORG_MEMBERS: &str =
    "DELETE FROM org_members WHERE user_id = $1 RETURNING org_id";

/// ... its project roles ...
pub const DELETE_USER_PROJECT_MEMBERS: &str = "DELETE FROM project_members WHERE user_id = $1";

/// ... and the row itself, emptied (bind the id, the new address, the new name, `false`, `true`,
/// the time).
pub const ERASE_USER: &str = "UPDATE users SET email = $2, name = $3, password_hash = NULL, \
     email_verified = $4, is_server_admin = $4, disabled = $5, \
     deleted_at = COALESCE(deleted_at, $6) WHERE id = $1";

/// [`super::Tx::org_document_ids`]: deleted documents included.
pub const ORG_DOCUMENT_IDS: &str = "SELECT d.id FROM documents d \
     JOIN projects p ON p.id = d.project_id WHERE p.org_id = $1 ORDER BY d.id";

/// [`super::Tx::org_member_ids`].
pub const ORG_MEMBER_IDS: &str =
    "SELECT user_id FROM org_members WHERE org_id = $1 ORDER BY user_id";

/// [`super::Tx::org_view_only_ids`].
pub const ORG_VIEW_ONLY_IDS: &str = "SELECT m.user_id FROM org_members m WHERE m.org_id = $1 \
     AND m.role = 'member' AND NOT EXISTS (SELECT 1 FROM project_members pm \
     WHERE pm.project_id = $2 AND pm.user_id = m.user_id) ORDER BY m.user_id";

/// [`super::Store::user_memberships`].
pub const USER_MEMBERSHIPS: &str = "SELECT o.id, o.name, m.role, m.created_at AS since \
     FROM orgs o JOIN org_members m ON m.org_id = o.id WHERE m.user_id = $1 ORDER BY o.name, o.id";

/// [`super::Store::user_project_roles`].
pub const USER_PROJECT_ROLES: &str = "SELECT p.id, p.name, p.org_id, pm.role, p.kind, p.org_visible FROM projects p \
     JOIN project_members pm ON pm.project_id = p.id \
     WHERE pm.user_id = $1 AND p.deleted_at IS NULL ORDER BY p.name, p.id";

/// [`super::AccountStore::user_sessions`].
pub const USER_SESSIONS: &str = "SELECT token_hash, user_id, created_at, expires_at, label \
     FROM sessions WHERE user_id = $1 ORDER BY created_at, token_hash";

/// [`super::Store::changes_by_author`]: in the order of the journal's primary key, from just after
/// `(document, seq)`, so that reading every page walks the journal once.
pub const CHANGES_BY_AUTHOR: &str = "SELECT document_id, seq, created_at, command FROM changes \
     WHERE author_id = $1 AND (document_id, seq) > ($2, $3) ORDER BY document_id, seq LIMIT $4";

/// [`super::Store::versions_by_author`]: by id, from just after `$2`.
pub const VERSIONS_BY_AUTHOR: &str = "SELECT id, document_id, seq, name, note, author_id, \
     created_at FROM versions WHERE author_id = $1 AND id > $2 ORDER BY id LIMIT $3";

// ------------------------------------------------------------------ what the dialects do not share

/// Declares each statement under one name in [`sqlite`] and in [`postgres`], with its text for
/// each.
macro_rules! dialects {
    ($($(#[$doc:meta])* $name:ident: $sqlite:expr, $postgres:expr;)*) => {
        /// The statements with SQLite's text. One write transaction runs at a time there, so a
        /// "lock" is a plain read.
        pub mod sqlite {
            $($(#[$doc])* pub const $name: &str = $sqlite;)*
        }
        /// The statements with PostgreSQL's text.
        pub mod postgres {
            $($(#[$doc])* pub const $name: &str = $postgres;)*
        }
    };
}

dialects! {
    /// Whether sqlx's migration record exists (a count: 0 or 1).
    MIGRATION_RECORD_EXISTS:
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = '_sqlx_migrations'",
        "SELECT COUNT(*) FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_name = '_sqlx_migrations'";

    /// How many tables there are besides the database's own and the migration record (on
    /// PostgreSQL: in the schema in use).
    OTHER_TABLES:
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' \
         AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND name <> '_sqlx_migrations'",
        "SELECT COUNT(*) FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' \
         AND table_name <> '_sqlx_migrations'";

    /// [`crate::store::AccountTx::lock_accounts`]: on PostgreSQL an advisory lock held until the
    /// transaction ends (the key is the bytes of `oswxacct`).
    LOCK_ACCOUNTS:
        "SELECT 1",
        "SELECT pg_advisory_xact_lock(8030893919445410676)";

    /// [`crate::store::AccountTx::lock_user`], [`crate::store::Tx::lock_person`]. `NO KEY`: a row
    /// that only refers to the account (a session, a membership) can still be inserted meanwhile.
    LOCK_USER:
        "SELECT id FROM users WHERE id = $1",
        "SELECT id FROM users WHERE id = $1 FOR NO KEY UPDATE";

    /// [`crate::store::AccountTx::commit_and_chain`]. (On PostgreSQL the next transaction has
    /// the characteristics of the last; the timeouts are the session's.)
    COMMIT_AND_CHAIN:
        "COMMIT; BEGIN IMMEDIATE",
        "COMMIT AND CHAIN";

    /// [`crate::store::AccountTx::try_lock_user`].
    TRY_LOCK_USER:
        "SELECT id FROM users WHERE id = $1",
        "SELECT id FROM users WHERE id = $1 FOR NO KEY UPDATE SKIP LOCKED";

    /// [`crate::store::AccountTx::lock_region_cursor`].
    LOCK_REGION_CURSOR:
        "SELECT region FROM region_cursors WHERE region = $1",
        "SELECT region FROM region_cursors WHERE region = $1 FOR NO KEY UPDATE";

    /// [`crate::store::AccountTx::insert_directory_events`]: one statement, so that the lock is held
    /// for no round trip before the commit's. On PostgreSQL the row of `server_locks` is locked
    /// first: no row of the insert exists, and no id is taken for one, until the materialized
    /// query has answered. `$3` is a JSON array of `[kind, payload]` pairs.
    INSERT_DIRECTORY_EVENTS:
        "INSERT INTO directory_events (region, kind, payload, created_at) \
         SELECT $1, json_extract(value, '$[0]'), json_extract(value, '$[1]'), $2 \
         FROM json_each($3) ORDER BY key",
        "WITH held AS MATERIALIZED \
         (SELECT name FROM server_locks WHERE name = 'directory_events' FOR UPDATE) \
         INSERT INTO directory_events (region, kind, payload, created_at) \
         SELECT $1, e.pair ->> 0, e.pair ->> 1, $2 \
         FROM held, json_array_elements($3::json) WITH ORDINALITY AS e (pair, n) ORDER BY e.n";

    /// [`crate::store::AccountStore::directory_events_after`]: one row for each event, or one of
    /// nulls when there is none, each with the last id the sequence has given out. (The sequence
    /// itself: `pg_sequence_last_value` says nothing after `RESTART WITH`.)
    DIRECTORY_EVENTS_AFTER:
        "SELECT s.given, e.id, e.region, e.kind, e.payload, e.created_at FROM \
         (SELECT COALESCE(MAX(seq), 0) AS given FROM sqlite_sequence \
         WHERE name = 'directory_events') s \
         LEFT JOIN (SELECT id, region, kind, payload, created_at FROM directory_events \
         WHERE id > $1 ORDER BY id LIMIT $2) e ON TRUE ORDER BY e.id",
        "SELECT s.given, e.id, e.region, e.kind, e.payload, e.created_at FROM \
         (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END AS given \
         FROM directory_events_id_seq) s \
         LEFT JOIN (SELECT id, region, kind, payload, created_at FROM directory_events \
         WHERE id > $1 ORDER BY id LIMIT $2) e ON TRUE ORDER BY e.id";

    /// [`crate::store::Tx::lock_org`].
    LOCK_ORG:
        "SELECT id FROM orgs WHERE id = $1",
        "SELECT id FROM orgs WHERE id = $1 FOR UPDATE";

    /// What follows [`LOCK_DOCUMENTS`](super::LOCK_DOCUMENTS)'s id list. `NO KEY`: rows that only
    /// refer to the document (a journal row, a snapshot, a lease) can still be inserted meanwhile.
    IN_ID_ORDER_LOCKED:
        " ORDER BY id",
        " ORDER BY id FOR NO KEY UPDATE";

    /// [`crate::store::Tx::mark_project_documents_deleted`], first statement: the project's
    /// documents, locked in ascending id order before they are marked together.
    LOCK_PROJECT_DOCUMENTS:
        "SELECT id FROM documents WHERE project_id = $1 ORDER BY id",
        "SELECT id FROM documents WHERE project_id = $1 ORDER BY id FOR NO KEY UPDATE";

    /// [`crate::store::Tx::mark_org_deleted`]: the organisation's documents, locked in ascending
    /// id order before they are marked together.
    LOCK_ORG_DOCUMENTS:
        "SELECT d.id FROM documents d JOIN projects p ON p.id = d.project_id \
         WHERE p.org_id = $1 ORDER BY d.id",
        "SELECT d.id FROM documents d JOIN projects p ON p.id = d.project_id \
         WHERE p.org_id = $1 ORDER BY d.id FOR NO KEY UPDATE OF d";

    /// [`crate::store::Tx::move_folder_documents`], first statement: the documents in the folder, locked
    /// in ascending id order before they are updated together.
    LOCK_FOLDER_DOCUMENTS:
        "SELECT id FROM documents WHERE folder_id = $1 ORDER BY id",
        "SELECT id FROM documents WHERE folder_id = $1 ORDER BY id FOR NO KEY UPDATE";

    /// [`crate::store::Tx::lock_live_document`]: matches only a document that is not deleted (on
    /// PostgreSQL, as it is once any transaction that was changing the row has ended).
    LOCK_LIVE_DOCUMENT:
        "SELECT id FROM documents WHERE id = $1 AND deleted_at IS NULL",
        "SELECT id FROM documents WHERE id = $1 AND deleted_at IS NULL FOR NO KEY UPDATE";

    /// [`crate::store::Tx::lock_room_lease`], answering the epoch.
    LOCK_ROOM_LEASE:
        "SELECT epoch FROM room_leases WHERE document_id = $1",
        "SELECT epoch FROM room_leases WHERE document_id = $1 FOR UPDATE";

    /// [`crate::store::Tx::lock_room_lease_row`], answering the whole row.
    LOCK_ROOM_LEASE_ROW:
        "SELECT document_id, node_id, epoch, expires_at FROM room_leases WHERE document_id = $1",
        "SELECT document_id, node_id, epoch, expires_at FROM room_leases \
         WHERE document_id = $1 FOR UPDATE";

    /// [`crate::store::Tx::lock_job_lease`], answering the whole row.
    LOCK_JOB_LEASE:
        "SELECT name, node_id, epoch, expires_at FROM job_leases WHERE name = $1",
        "SELECT name, node_id, epoch, expires_at FROM job_leases WHERE name = $1 FOR UPDATE";

    /// [`crate::store::Tx::change_broke`], answering the column.
    CHANGE_BROKE:
        "SELECT broke FROM changes WHERE document_id = $1 AND seq = $2",
        "SELECT broke FROM changes WHERE document_id = $1 AND seq = $2 FOR UPDATE";
}
