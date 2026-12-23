//! The [`Store`](super::Store), [`Tx`](super::Tx), [`AccountStore`](super::AccountStore) and
//! [`AccountTx`](super::AccountTx) implementations, written once for both databases.
//!
//! [`store_impl!`] expands, in `sqlite.rs` and in `postgres.rs`, to the four trait implementations
//! (one line per method) and to the `q` module: one `async fn` per query, taking the database's
//! connection type, which binds the arguments of the shared SQL text in [`super::sql`]. The few
//! statements the dialects cannot share (row locks, the catalogue) are named
//! `sql::<dialect>::NAME`; there is no other dialect switch.
//!
//! What a store brings itself: its struct with a `migrator` field, `reader()` (a connection for
//! reads), `begin_tx()`, and its transaction type with `conn()`, `commit_tx()`, `rollback_tx()` and
//! `savepoint_tx()`.

/// A row of `DIRECTORY_EVENTS_AFTER`: the last id given, and the event's columns, all null when
/// there is none.
pub(super) type EventRead = (
    i64,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<f64>,
);

/// See the module documentation. `$Store` and `$Tx` are the store and its transaction type,
/// `$Conn` its connection type, `$dialect` the module of [`super::sql`] with its own statements.
macro_rules! store_impl {
    ($Store:ident, $Tx:ident, $Conn:ty, $dialect:ident) => {
        impl $Store {
            /// Brings the schema up to date as `open` promises: an empty database is always built;
            /// an older one is upgraded only when `auto_migrate` is true, and is otherwise an error
            /// telling the operator to run `migrate`; a newer one, or one this server did not
            /// write, is always an error ([`SchemaError`]).
            ///
            /// Then the same for the `extension` migrations
            /// ([`crate::ext::Extensions::migrations`]), which come after the server's own: all
            /// of them are applied to a database that was empty; the ones an older database has
            /// not had, only when `auto_migrate` is true
            /// ([`SchemaError::ExtensionOutdated`] otherwise).
            pub(crate) async fn bring_up_to_date(
                &self,
                auto_migrate: bool,
                extension: &[crate::ext::Migration],
            ) -> Result<()> {
                self.check_usable(auto_migrate, extension).await?;
                if !self.schema_status().await?.is_current() {
                    self.migrate().await?;
                }
                self.migrate_extension(extension).await?;
                Ok(())
            }

            /// Refuses, without writing anything, a database that
            /// [`Self::bring_up_to_date`] is not to change ([`SchemaError`]): what that starts
            /// with, and what a server with two databases asks of both before it upgrades either.
            pub(crate) async fn check_usable(
                &self,
                auto_migrate: bool,
                extension: &[crate::ext::Migration],
            ) -> Result<()> {
                self.check_unchanged().await?;
                let status = self.schema_status().await?;
                if !status.unknown.is_empty() {
                    bail!(SchemaError::Newer {
                        unknown: status.unknown,
                        latest: status.latest,
                    });
                }
                if status.current.is_none() {
                    // (An empty database is built whole, whatever `auto_migrate` says.)
                    if q::has_tables(&mut *self.reader().await?).await? {
                        bail!(SchemaError::Foreign);
                    }
                    return Ok(());
                }
                if !status.pending.is_empty() && !auto_migrate {
                    bail!(SchemaError::Outdated {
                        current: status.current,
                        latest: status.latest,
                    });
                }
                let ours = self.extension_schema(extension).await?;
                if ours.pending() > 0 && !auto_migrate {
                    bail!(SchemaError::ExtensionOutdated {
                        applied: ours.applied,
                        known: ours.known,
                    });
                }
                Ok(())
            }

            /// Which of the `extension` migrations the database has had (its own schema must
            /// be in place). Refuses a database whose applied ones differ from these
            /// ([`SchemaError::ExtensionChanged`]), or that has had more of them than a
            /// non-empty `extension` carries ([`SchemaError::ExtensionNewer`]). A binary with
            /// no extension (the open-source server) takes a database that has had some: their
            /// tables are none of its business.
            pub async fn extension_schema(
                &self,
                extension: &[crate::ext::Migration],
            ) -> Result<ExtensionSchema> {
                let applied = q::extension_migrations(&mut *self.reader().await?).await?;
                let holds = self.holds();
                let steps = $crate::store::steps(extension);
                let schema = ExtensionSchema::compare_held(&applied, &steps, holds)?;
                if schema.unknown() > 0 && !extension.is_empty() {
                    bail!(SchemaError::ExtensionNewer {
                        applied: schema.applied,
                        known: schema.known,
                    });
                }
                Ok(schema)
            }

            /// Applies the `extension` migrations the database has not had, in order and in one
            /// transaction (all of them or none), after [`Self::migrate`] has put the server's
            /// own schema in place; answers the status afterwards.
            pub async fn migrate_extension(
                &self,
                extension: &[crate::ext::Migration],
            ) -> Result<ExtensionSchema> {
                if self.extension_schema(extension).await?.pending() > 0 {
                    self.refuse_nested()?;
                    self.run_extension_migrations(extension)
                        .await
                        .context("applying the extension's migrations")?;
                }
                self.extension_schema(extension).await
            }

            /// Applies the migrations this binary carries that the database has not had, and
            /// answers the schema status afterwards. Refuses a database written by a newer server,
            /// or not by this one.
            pub async fn migrate(&self) -> Result<SchemaStatus> {
                self.refuse_nested()?;
                self.check_unchanged().await?;
                let status = self.schema_status().await?;
                if !status.unknown.is_empty() {
                    bail!(SchemaError::Newer {
                        unknown: status.unknown,
                        latest: status.latest,
                    });
                }
                if status.current.is_none() && q::has_tables(&mut *self.reader().await?).await? {
                    bail!(SchemaError::Foreign);
                }
                if !status.pending.is_empty() {
                    self.run_migrations()
                        .await
                        .context("migrating the database")?;
                }
                let after = self.schema_status().await?;
                // A newer server may have migrated since the look above. On a whole database sqlx
                // refuses that under its lock; a half's run ignores what it does not carry.
                if self.holds() != $crate::store::Holds::All && !after.unknown.is_empty() {
                    bail!(SchemaError::Newer {
                        unknown: after.unknown,
                        latest: after.latest,
                    });
                }
                Ok(after)
            }

            /// Fails when a migration the database has had differs from the one this binary
            /// carries under the same version (sqlx checks this only when it has something to
            /// apply).
            async fn check_unchanged(&self) -> Result<()> {
                for (version, checksum) in q::applied_checksums(&mut *self.reader().await?).await? {
                    let changed = self.migrator.iter().any(|m| {
                        m.version == version
                            && !m.migration_type.is_down_migration()
                            && *m.checksum != *checksum
                    });
                    if changed {
                        bail!(SchemaError::Changed { version });
                    }
                }
                Ok(())
            }
        }

        #[async_trait]
        impl AccountStore for $Store {
            async fn begin_accounts(&self) -> Result<Box<dyn AccountTx>> {
                Ok(Box::new(self.begin_tx().await?))
            }

            fn ext_db(&self) -> $crate::ext_db::ExtDb {
                $crate::ext_db::ExtDb::new(self.ext_backend())
            }

            async fn user_count(&self) -> Result<u64> {
                q::user_count(&mut *self.reader().await?).await
            }

            async fn user_by_id(&self, id: &str) -> Result<Option<User>> {
                q::user_by_id(&mut *self.reader().await?, id).await
            }

            async fn user_by_email(&self, email: &str) -> Result<Option<User>> {
                q::user_by_email(&mut *self.reader().await?, email).await
            }

            async fn session_by_hash(&self, token_hash: &str) -> Result<Option<Session>> {
                q::session_by_hash(&mut *self.reader().await?, token_hash).await
            }

            async fn password_reset_by_hash(
                &self,
                token_hash: &str,
            ) -> Result<Option<PasswordReset>> {
                q::password_reset_by_hash(&mut *self.reader().await?, token_hash).await
            }

            async fn oauth_identity(
                &self,
                provider: &str,
                subject: &str,
            ) -> Result<Option<OAuthIdentity>> {
                q::oauth_identity(&mut *self.reader().await?, provider, subject).await
            }

            async fn user_identities(&self, user_id: &str) -> Result<Vec<OAuthIdentity>> {
                q::user_identities(&mut *self.reader().await?, user_id).await
            }

            async fn take_back_rate_count(&self, kind: &str, key: &str, bucket: i64) -> Result<()> {
                let mut tx = self.begin_tx().await?;
                q::take_back_rate_count(tx.conn(), kind, key, bucket).await?;
                tx.commit_tx().await
            }

            async fn delete_rate_key(&self, kind: &str, key: &str) -> Result<u64> {
                let mut tx = self.begin_tx().await?;
                let done = q::delete_rate_key(tx.conn(), kind, key).await?;
                tx.commit_tx().await?;
                Ok(done)
            }

            async fn forget_rate_counts(
                &self,
                clears: &[(&str, &str)],
                take_backs: &[(&str, &str, i64)],
            ) -> Result<()> {
                let mut tx = self.begin_tx().await?;
                for (kind, key) in clears {
                    q::delete_rate_key(tx.conn(), kind, key).await?;
                }
                for (kind, key, bucket) in take_backs {
                    q::take_back_rate_count(tx.conn(), kind, key, *bucket).await?;
                }
                tx.commit_tx().await
            }

            async fn add_rate_count(&self, kind: &str, key: &str, bucket: i64) -> Result<()> {
                let mut tx = self.begin_tx().await?;
                q::add_rate_count(tx.conn(), kind, key, bucket).await?;
                tx.commit_tx().await
            }

            async fn rate_total(&self, kind: &str, from_bucket: i64) -> Result<i64> {
                q::rate_total(&mut *self.reader().await?, kind, from_bucket).await
            }

            async fn sweep_rate_counts(&self, kind: &str, before_bucket: i64) -> Result<u64> {
                let mut tx = self.begin_tx().await?;
                let done = q::sweep_rate_counts(tx.conn(), kind, before_bucket).await?;
                tx.commit_tx().await?;
                Ok(done)
            }

            async fn rate_count_rows(&self) -> Result<u64> {
                q::rate_count_rows(&mut *self.reader().await?).await
            }

            async fn sign_in_network_known(
                &self,
                user_id: &str,
                network: &str,
                since: f64,
            ) -> Result<bool> {
                q::sign_in_network_known(&mut *self.reader().await?, user_id, network, since).await
            }

            async fn forget_sign_in_networks(&self, before: f64) -> Result<u64> {
                let mut tx = self.begin_tx().await?;
                let done = q::forget_sign_in_networks(tx.conn(), before).await?;
                tx.commit_tx().await?;
                Ok(done)
            }

            async fn failed_sign_ins(&self, user_id: &str) -> Result<i64> {
                q::failed_sign_ins(&mut *self.reader().await?, user_id).await
            }

            async fn user_sessions(&self, user_id: &str) -> Result<Vec<Session>> {
                q::user_sessions(&mut *self.reader().await?, user_id).await
            }

            async fn directory_orgs(&self, user_id: &str) -> Result<Vec<DirectoryOrg>> {
                q::directory_orgs(&mut *self.reader().await?, user_id).await
            }

            async fn member_org_region(
                &self,
                user_id: &str,
                org_id: &str,
            ) -> Result<Option<String>> {
                q::member_org_region(&mut *self.reader().await?, user_id, org_id).await
            }

            async fn account_regions(&self, user_id: &str) -> Result<Vec<String>> {
                q::account_regions(&mut *self.reader().await?, user_id).await
            }

            async fn creating_orgs(
                &self,
                region: &str,
                before: f64,
                after: &str,
                limit: i64,
            ) -> Result<Vec<Id>> {
                q::creating_orgs(&mut *self.reader().await?, region, before, after, limit).await
            }

            async fn directory_events_after(
                &self,
                after: i64,
                limit: i64,
            ) -> Result<DirectoryEvents> {
                q::directory_events_after(&mut *self.reader().await?, after, limit).await
            }
        }

        #[async_trait]
        impl AccountTx for $Tx<'_> {
            async fn commit(self: Box<Self>) -> Result<()> {
                self.commit_tx().await
            }

            async fn commit_and_chain(&mut self) -> Result<()> {
                sqlx::raw_sql(sql::$dialect::COMMIT_AND_CHAIN)
                    .execute(self.conn())
                    .await?;
                Ok(())
            }

            async fn rollback(self: Box<Self>) -> Result<()> {
                self.rollback_tx().await
            }

            fn ext(&mut self) -> &mut dyn $crate::ext_db::ExtConn {
                self
            }

            async fn insert_outbox(&mut self, row: &NewOutboxRow) -> Result<bool> {
                q::insert_outbox(self.conn(), row).await
            }

            async fn apply_index(
                &mut self,
                change: &IndexChange,
                region: Option<&str>,
                now: f64,
            ) -> Result<()> {
                q::apply_index(self.conn(), change, region, now).await
            }

            async fn add_account_region(&mut self, user_id: &str, region: &str) -> Result<()> {
                q::add_account_region(self.conn(), user_id, region).await
            }

            async fn lock_region_cursor(&mut self, region: &str) -> Result<bool> {
                q::lock_region_cursor(self.conn(), region).await
            }

            async fn set_region_cursor(
                &mut self,
                region: &str,
                last_id: i64,
                now: f64,
            ) -> Result<()> {
                q::set_region_cursor(self.conn(), region, last_id, now).await
            }

            async fn prune_directory_events(&mut self, before: f64, limit: i64) -> Result<u64> {
                q::prune_directory_events(self.conn(), before, limit).await
            }

            async fn orgs_owned_alone_indexed(&mut self, user_id: &str) -> Result<Vec<OwnedOrg>> {
                q::orgs_owned_alone_indexed(self.conn(), user_id).await
            }

            async fn insert_directory_events(
                &mut self,
                region: Option<&str>,
                events: &[(&str, String)],
                now: f64,
            ) -> Result<()> {
                q::insert_directory_events(self.conn(), region, events, now).await
            }

            async fn activate_org(&mut self, org_id: &str) -> Result<()> {
                q::activate_org(self.conn(), org_id).await
            }

            async fn forget_creating_org(&mut self, org_id: &str) -> Result<()> {
                q::forget_creating_org(self.conn(), org_id).await
            }

            async fn user_count(&mut self) -> Result<u64> {
                let n = q::user_count(self.conn()).await?;
                if n > 0 {
                    return Ok(n);
                }
                // Nobody yet: whoever goes on to make the first account holds the accounts lock
                // while it does, and counts under it.
                q::lock_accounts(self.conn()).await?;
                q::user_count(self.conn()).await
            }

            async fn user_by_id(&mut self, id: &str) -> Result<Option<User>> {
                q::user_by_id(self.conn(), id).await
            }

            async fn user_by_email(&mut self, email: &str) -> Result<Option<User>> {
                q::user_by_email(self.conn(), email).await
            }

            async fn insert_user(&mut self, user: &User) -> Result<()> {
                q::insert_user(self.conn(), user).await
            }

            async fn set_user_name(&mut self, id: &str, name: &str) -> Result<()> {
                q::set_user_name(self.conn(), id, name).await
            }

            async fn set_user_password(
                &mut self,
                id: &str,
                password_hash: Option<&str>,
            ) -> Result<()> {
                q::set_user_password(self.conn(), id, password_hash).await
            }

            async fn set_user_email_verified(&mut self, id: &str, verified: bool) -> Result<()> {
                q::set_user_email_verified(self.conn(), id, verified).await
            }

            async fn set_user_disabled(&mut self, id: &str, disabled: bool) -> Result<()> {
                q::set_user_disabled(self.conn(), id, disabled).await
            }

            async fn set_user_admin(&mut self, id: &str, admin: bool) -> Result<()> {
                q::set_user_admin(self.conn(), id, admin).await
            }

            async fn insert_session(&mut self, session: &Session) -> Result<()> {
                q::insert_session(self.conn(), session).await
            }

            async fn delete_session(&mut self, token_hash: &str) -> Result<()> {
                q::delete_session(self.conn(), token_hash).await
            }

            async fn delete_user_sessions(&mut self, user_id: &str) -> Result<Vec<String>> {
                q::delete_user_sessions(self.conn(), user_id).await
            }

            async fn delete_other_user_sessions(
                &mut self,
                user_id: &str,
                keep: &str,
            ) -> Result<Vec<String>> {
                q::delete_other_user_sessions(self.conn(), user_id, keep).await
            }

            async fn delete_expired_user_sessions(
                &mut self,
                user_id: &str,
                now: f64,
            ) -> Result<()> {
                q::delete_expired_user_sessions(self.conn(), user_id, now).await
            }

            async fn insert_password_reset(&mut self, reset: &PasswordReset) -> Result<()> {
                q::insert_password_reset(self.conn(), reset).await
            }

            async fn take_password_reset(
                &mut self,
                token_hash: &str,
            ) -> Result<Option<PasswordReset>> {
                q::take_password_reset(self.conn(), token_hash).await
            }

            async fn delete_user_password_resets(&mut self, user_id: &str) -> Result<()> {
                q::delete_user_password_resets(self.conn(), user_id).await
            }

            async fn delete_expired_password_resets(&mut self, now: f64) -> Result<()> {
                q::delete_expired_password_resets(self.conn(), now).await
            }

            async fn oauth_identity(
                &mut self,
                provider: &str,
                subject: &str,
            ) -> Result<Option<OAuthIdentity>> {
                q::oauth_identity(self.conn(), provider, subject).await
            }

            async fn user_identities(&mut self, user_id: &str) -> Result<Vec<OAuthIdentity>> {
                q::user_identities(self.conn(), user_id).await
            }

            async fn insert_oauth_identity(&mut self, identity: &OAuthIdentity) -> Result<()> {
                q::insert_oauth_identity(self.conn(), identity).await
            }

            async fn delete_user_identities(
                &mut self,
                user_id: &str,
                provider: &str,
            ) -> Result<()> {
                q::delete_user_identities(self.conn(), user_id, provider).await
            }

            async fn insert_oauth_state(&mut self, state: &OAuthState) -> Result<()> {
                q::insert_oauth_state(self.conn(), state).await
            }

            async fn take_oauth_state(&mut self, state_hash: &str) -> Result<Option<OAuthState>> {
                q::take_oauth_state(self.conn(), state_hash).await
            }

            async fn delete_expired_oauth_states(&mut self, now: f64) -> Result<()> {
                q::delete_expired_oauth_states(self.conn(), now).await
            }

            async fn insert_login_code(&mut self, code: &LoginCode) -> Result<()> {
                q::insert_login_code(self.conn(), code).await
            }

            async fn take_login_code(&mut self, code_hash: &str) -> Result<Option<LoginCode>> {
                q::take_login_code(self.conn(), code_hash).await
            }

            async fn delete_expired_login_codes(&mut self, now: f64) -> Result<()> {
                q::delete_expired_login_codes(self.conn(), now).await
            }

            async fn lock_accounts(&mut self) -> Result<()> {
                q::lock_accounts(self.conn()).await
            }

            async fn lock_user(&mut self, id: &str) -> Result<bool> {
                q::lock_user(self.conn(), id).await
            }

            async fn try_lock_user(&mut self, id: &str) -> Result<bool> {
                q::try_lock_user(self.conn(), id).await
            }

            async fn active_admin_count(&mut self) -> Result<u64> {
                q::active_admin_count(self.conn()).await
            }

            async fn other_active_user_count(&mut self, user_id: &str) -> Result<u64> {
                q::other_active_user_count(self.conn(), user_id).await
            }

            async fn add_rate_count(&mut self, kind: &str, key: &str, bucket: i64) -> Result<()> {
                q::add_rate_count(self.conn(), kind, key, bucket).await
            }

            async fn rate_buckets(
                &mut self,
                kind: &str,
                key: &str,
                from_bucket: i64,
            ) -> Result<Vec<(i64, i64)>> {
                q::rate_buckets(self.conn(), kind, key, from_bucket).await
            }

            async fn count_failed_sign_in(&mut self, user_id: &str, max: i64) -> Result<bool> {
                q::count_failed_sign_in(self.conn(), user_id, max).await
            }

            async fn clear_failed_sign_ins(&mut self, user_id: &str) -> Result<()> {
                q::clear_failed_sign_ins(self.conn(), user_id).await
            }

            async fn remember_sign_in_network(
                &mut self,
                user_id: &str,
                network: &str,
                now: f64,
                keep: i64,
                forget_before: f64,
            ) -> Result<()> {
                q::remember_sign_in_network(self.conn(), user_id, network, now, keep, forget_before)
                    .await
            }

            async fn empty_account(
                &mut self,
                id: &str,
                email: &str,
                name: &str,
                now: f64,
            ) -> Result<()> {
                q::empty_account(self.conn(), id, email, name, now).await
            }
        }

        #[async_trait]
        impl Store for $Store {
            async fn health(&self) -> Result<()> {
                q::health(&mut *self.reader().await?).await
            }

            async fn schema_status(&self) -> Result<SchemaStatus> {
                let applied: Vec<i64> = q::applied_checksums(&mut *self.reader().await?)
                    .await?
                    .into_iter()
                    .map(|(version, _)| version)
                    .collect();
                let versions = |holds| -> Result<Vec<i64>> {
                    let held = $crate::store::held(self.migrator, holds)?;
                    Ok(held.into_iter().map(|m| m.version).collect())
                };
                Ok(SchemaStatus::compare_held(
                    &applied,
                    &versions(self.holds())?,
                    &versions($crate::store::Holds::All)?,
                ))
            }

            fn ext_db(&self) -> $crate::ext_db::ExtDb {
                $crate::ext_db::ExtDb::new(self.ext_backend())
            }

            async fn job_lease(&self, name: &str) -> Result<Option<JobLeaseRow>> {
                q::job_lease(&mut *self.reader().await?, name).await
            }

            async fn outbox_after(
                &self,
                kinds: &[&str],
                after: i64,
                limit: i64,
            ) -> Result<Vec<OutboxRow>> {
                q::outbox_after(&mut *self.reader().await?, kinds, after, limit).await
            }

            async fn begin(&self) -> Result<Box<dyn Tx>> {
                Ok(Box::new(self.begin_tx().await?))
            }

            async fn begin_whole(&self) -> Result<Box<dyn WholeTx>> {
                Ok(Box::new(self.begin_tx().await?))
            }

            fn account_store(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn AccountStore> {
                self
            }

            async fn person_by_id(&self, id: &str) -> Result<Option<User>> {
                q::user_by_id(&mut *self.reader().await?, id).await
            }

            async fn begin_journal(&self) -> Result<Box<dyn Tx>> {
                Ok(Box::new(self.begin_journal_tx().await?))
            }

            async fn deleted_projects(&self, after: &str, limit: i64) -> Result<Vec<Id>> {
                q::deleted_projects(&mut *self.reader().await?, after, limit).await
            }

            async fn deleted_orgs(&self, after: &str, limit: i64) -> Result<Vec<Id>> {
                q::deleted_orgs(&mut *self.reader().await?, after, limit).await
            }

            async fn documents_of_deleted_project(
                &self,
                project_id: &str,
                after: &str,
                limit: i64,
            ) -> Result<Vec<Id>> {
                let mut c = self.reader().await?;
                q::documents_of_deleted_project(&mut c, project_id, after, limit).await
            }

            async fn org_by_id(&self, id: &str) -> Result<Option<Org>> {
                q::org_by_id(&mut *self.reader().await?, id).await
            }

            async fn directory_cursor(&self, region: &str) -> Result<Option<i64>> {
                q::directory_cursor(&mut *self.reader().await?, region).await
            }

            async fn org_member(&self, org_id: &str, user_id: &str) -> Result<Option<OrgMember>> {
                q::org_member(&mut *self.reader().await?, org_id, user_id).await
            }

            async fn orgs_of_user(&self, user_id: &str) -> Result<Vec<OrgSummary>> {
                q::orgs_of_user(&mut *self.reader().await?, user_id).await
            }

            async fn org_members(&self, org_id: &str) -> Result<Vec<Member>> {
                q::org_members(&mut *self.reader().await?, org_id).await
            }

            async fn org_member_count(&self, org_id: &str) -> Result<u64> {
                q::org_member_count(&mut *self.reader().await?, org_id).await
            }

            async fn project_by_id(&self, id: &str) -> Result<Option<Project>> {
                q::project_by_id(&mut *self.reader().await?, id).await
            }

            async fn project_member(
                &self,
                project_id: &str,
                user_id: &str,
            ) -> Result<Option<ProjectMember>> {
                q::project_member(&mut *self.reader().await?, project_id, user_id).await
            }

            async fn projects_in_org(&self, org_id: &str) -> Result<Vec<Project>> {
                q::projects_in_org(&mut *self.reader().await?, org_id).await
            }

            async fn org_libraries(&self, org_id: &str) -> Result<Vec<Project>> {
                q::org_libraries(&mut *self.reader().await?, org_id).await
            }

            async fn member_projects(
                &self,
                org_id: &str,
                user_id: &str,
            ) -> Result<Vec<ProjectWithRole>> {
                q::member_projects(&mut *self.reader().await?, org_id, user_id).await
            }

            async fn project_members(&self, project_id: &str) -> Result<Vec<Member>> {
                q::project_members(&mut *self.reader().await?, project_id).await
            }

            async fn invite_by_id(&self, id: &str) -> Result<Option<Invite>> {
                q::invite_by_id(&mut *self.reader().await?, id).await
            }

            async fn invite_by_hash(&self, token_hash: &str) -> Result<Option<Invite>> {
                q::invite_by_hash(&mut *self.reader().await?, token_hash).await
            }

            async fn open_invites(&self, org_id: &str, now: f64) -> Result<Vec<Invite>> {
                q::open_invites(&mut *self.reader().await?, org_id, now).await
            }

            async fn document_by_id(&self, id: &str) -> Result<Option<Document>> {
                q::document_by_id(&mut *self.reader().await?, id).await
            }

            async fn documents_in_project(&self, project_id: &str) -> Result<Vec<Document>> {
                q::documents_in_project(&mut *self.reader().await?, project_id).await
            }

            async fn project_sizes(&self, project_id: &str) -> Result<(i64, i64)> {
                q::project_sizes(&mut *self.reader().await?, project_id).await
            }

            async fn latest_snapshot(&self, document_id: &str) -> Result<Option<SnapshotRow>> {
                q::latest_snapshot(&mut *self.reader().await?, document_id).await
            }

            async fn folder_by_id(&self, id: &str) -> Result<Option<Folder>> {
                q::folder_by_id(&mut *self.reader().await?, id).await
            }

            async fn folders_in_project(&self, project_id: &str) -> Result<Vec<Folder>> {
                q::folders_in_project(&mut *self.reader().await?, project_id).await
            }

            async fn changes_between(
                &self,
                document_id: &str,
                after: i64,
                upto: i64,
                limit: i64,
            ) -> Result<Vec<ChangeRow>> {
                q::changes_between(&mut *self.reader().await?, document_id, after, upto, limit)
                    .await
            }

            async fn change_by_seq(
                &self,
                document_id: &str,
                seq: i64,
            ) -> Result<Option<ChangeRow>> {
                q::change_by_seq(&mut *self.reader().await?, document_id, seq).await
            }

            async fn change_events_between(
                &self,
                document_id: &str,
                after: i64,
                upto: i64,
                limit: i64,
            ) -> Result<Vec<ChangeEventRow>> {
                q::change_events_between(
                    &mut *self.reader().await?,
                    document_id,
                    after,
                    upto,
                    limit,
                )
                .await
            }

            async fn change_seq_by_client(
                &self,
                document_id: &str,
                client_id: &str,
                change_id: &str,
            ) -> Result<Option<i64>> {
                q::change_seq_by_client(
                    &mut *self.reader().await?,
                    document_id,
                    client_id,
                    change_id,
                )
                .await
            }

            async fn recent_change_ids(
                &self,
                document_id: &str,
                client_id: &str,
                limit: i64,
            ) -> Result<Vec<(String, i64)>> {
                q::recent_change_ids(&mut *self.reader().await?, document_id, client_id, limit)
                    .await
            }

            async fn undo_target(
                &self,
                document_id: &str,
                client_id: &str,
                change_id: &str,
            ) -> Result<Option<UndoTarget>> {
                q::undo_target(
                    &mut *self.reader().await?,
                    document_id,
                    client_id,
                    change_id,
                )
                .await
            }

            async fn change_sizes(
                &self,
                document_id: &str,
                before: i64,
                after: i64,
                limit: i64,
            ) -> Result<Vec<ChangeSize>> {
                q::change_sizes(
                    &mut *self.reader().await?,
                    document_id,
                    before,
                    after,
                    limit,
                )
                .await
            }

            async fn change_sizes_after(
                &self,
                document_id: &str,
                after: i64,
                upto: i64,
                limit: i64,
            ) -> Result<Vec<ChangeSize>> {
                let mut c = self.reader().await?;
                q::change_sizes_after(&mut c, document_id, after, upto, limit).await
            }

            async fn history(
                &self,
                document_id: &str,
                before: i64,
                after: i64,
                limit: i64,
            ) -> Result<Vec<HistoryRow>> {
                q::history(
                    &mut *self.reader().await?,
                    document_id,
                    before,
                    after,
                    limit,
                )
                .await
            }

            async fn versions(&self, document_id: &str) -> Result<Vec<VersionWithAuthor>> {
                q::versions(&mut *self.reader().await?, document_id).await
            }

            async fn version_by_name(
                &self,
                document_id: &str,
                name: &str,
            ) -> Result<Option<Version>> {
                q::version_by_name(&mut *self.reader().await?, document_id, name).await
            }

            async fn snapshot_at_or_before(
                &self,
                document_id: &str,
                seq: i64,
            ) -> Result<Option<SnapshotRow>> {
                q::snapshot_at_or_before(&mut *self.reader().await?, document_id, seq).await
            }

            async fn snapshot_row(
                &self,
                document_id: &str,
                epoch: i64,
                seq: i64,
            ) -> Result<Option<SnapshotRow>> {
                q::snapshot_row(&mut *self.reader().await?, document_id, epoch, seq).await
            }

            async fn room_lease(&self, document_id: &str) -> Result<Option<RoomLease>> {
                q::room_lease(&mut *self.reader().await?, document_id).await
            }

            async fn register_node(&self, node: &NodeRow) -> Result<()> {
                let mut tx = self.begin_node_tx().await?;
                q::register_node(tx.conn(), node).await?;
                tx.commit_tx().await
            }

            async fn refresh_node(
                &self,
                node: &NodeRow,
                clock: &crate::clock::Clock,
            ) -> Result<f64> {
                let mut tx = self.begin_node_tx().await?;
                // (After the connection is in hand: a wait for it must not age the time.)
                let mut row = node.clone();
                row.seen_at = clock.now();
                q::register_node(tx.conn(), &row).await?;
                tx.commit_tx().await?;
                Ok(row.seen_at)
            }

            async fn heartbeat_node(
                &self,
                node_id: &str,
                clock: &crate::clock::Clock,
                lapsed_after: f64,
            ) -> Result<Option<f64>> {
                let mut tx = self.begin_node_tx().await?;
                // (After the connection is in hand: a wait for it must not age the time.)
                let now = clock.now();
                let lapsed_before = now - lapsed_after;
                let beat = q::heartbeat_node(tx.conn(), node_id, now, lapsed_before).await?;
                tx.commit_tx().await?;
                Ok(beat.then_some(now))
            }

            async fn release_room_lease(
                &self,
                document_id: &str,
                node_id: &str,
                epoch: i64,
            ) -> Result<bool> {
                let mut tx = self.begin_journal_tx().await?;
                let done = q::release_room_lease(tx.conn(), document_id, node_id, epoch).await?;
                tx.commit_tx().await?;
                Ok(done)
            }

            async fn set_node_state(&self, node_id: &str, state: &str) -> Result<()> {
                let mut tx = self.begin_node_tx().await?;
                q::set_node_state(tx.conn(), node_id, state).await?;
                tx.commit_tx().await
            }

            async fn live_nodes(&self, alive_since: f64) -> Result<Vec<NodeRow>> {
                q::live_nodes(&mut *self.reader().await?, alive_since).await
            }

            async fn forget_old_nodes(&self, before: f64) -> Result<u64> {
                let mut tx = self.begin_journal_tx().await?;
                let forgotten = q::forget_old_nodes(tx.conn(), before).await?;
                tx.commit_tx().await?;
                Ok(forgotten)
            }

            async fn assembly_refs(&self, assembly_id: &str) -> Result<Vec<AssemblyRefRow>> {
                q::assembly_refs(&mut *self.reader().await?, assembly_id).await
            }

            async fn nested_states(&self, states: &[(Id, i64)]) -> Result<Vec<NestedRef>> {
                q::nested_states(&mut *self.reader().await?, states).await
            }

            async fn parts_by_ids(&self, ids: &[Id]) -> Result<Vec<PartRow>> {
                q::parts_by_ids(&mut *self.reader().await?, ids).await
            }

            async fn assemblies_using(&self, part_id: &str) -> Result<Vec<AssemblyUse>> {
                q::assemblies_using(&mut *self.reader().await?, part_id).await
            }

            async fn versions_of(&self, ids: &[Id]) -> Result<Vec<VersionWithAuthor>> {
                q::versions_of(&mut *self.reader().await?, ids).await
            }

            async fn refs_to_part(&self, part_id: &str) -> Result<Vec<AssemblyRefRow>> {
                q::refs_to_part(&mut *self.reader().await?, part_id).await
            }

            async fn pinned_before(&self, part_id: &str, seq: i64) -> Result<Vec<PinnedComponent>> {
                q::pinned_before(&mut *self.reader().await?, part_id, seq).await
            }

            async fn user_memberships(&self, user_id: &str) -> Result<Vec<Membership>> {
                q::user_memberships(&mut *self.reader().await?, user_id).await
            }

            async fn user_project_roles(&self, user_id: &str) -> Result<Vec<ProjectWithRole>> {
                q::user_project_roles(&mut *self.reader().await?, user_id).await
            }

            async fn changes_by_author(
                &self,
                user_id: &str,
                after_document: &str,
                after_seq: i64,
                limit: i64,
            ) -> Result<Vec<AuthoredChange>> {
                let mut c = self.reader().await?;
                q::changes_by_author(&mut c, user_id, after_document, after_seq, limit).await
            }

            async fn versions_by_author(
                &self,
                user_id: &str,
                after: &str,
                limit: i64,
            ) -> Result<Vec<Version>> {
                q::versions_by_author(&mut *self.reader().await?, user_id, after, limit).await
            }
        }

        #[async_trait]
        impl Tx for $Tx<'_> {
            async fn commit(self: Box<Self>) -> Result<()> {
                self.commit_tx().await
            }

            async fn rollback(self: Box<Self>) -> Result<()> {
                self.rollback_tx().await
            }

            async fn savepoint(&mut self) -> Result<Box<dyn Tx + '_>> {
                Ok(Box::new(self.savepoint_tx().await?))
            }

            async fn person_by_id(&mut self, id: &str) -> Result<Option<User>> {
                q::user_by_id(self.conn(), id).await
            }

            async fn lock_person(&mut self, id: &str) -> Result<bool> {
                q::lock_user(self.conn(), id).await
            }

            async fn insert_org(&mut self, org: &Org) -> Result<()> {
                q::insert_org(self.conn(), org).await
            }

            async fn set_org_name(&mut self, id: &str, name: &str) -> Result<()> {
                q::set_org_name(self.conn(), id, name).await
            }

            async fn org_by_id(&mut self, id: &str) -> Result<Option<Org>> {
                q::org_by_id(self.conn(), id).await
            }

            async fn org_member(
                &mut self,
                org_id: &str,
                user_id: &str,
            ) -> Result<Option<OrgMember>> {
                q::org_member(self.conn(), org_id, user_id).await
            }

            async fn insert_org_member(&mut self, member: &OrgMember) -> Result<()> {
                q::insert_org_member(self.conn(), member).await
            }

            async fn set_org_member_role(
                &mut self,
                org_id: &str,
                user_id: &str,
                role: &str,
            ) -> Result<()> {
                q::set_org_member_role(self.conn(), org_id, user_id, role).await
            }

            async fn delete_org_member(&mut self, org_id: &str, user_id: &str) -> Result<()> {
                q::delete_org_member(self.conn(), org_id, user_id).await
            }

            async fn org_member_count(&mut self, org_id: &str) -> Result<u64> {
                q::org_member_count(self.conn(), org_id).await
            }

            async fn org_owner_count(&mut self, org_id: &str) -> Result<u64> {
                q::org_owner_count(self.conn(), org_id).await
            }

            async fn delete_project_members_in_org(
                &mut self,
                org_id: &str,
                user_id: &str,
            ) -> Result<()> {
                q::delete_project_members_in_org(self.conn(), org_id, user_id).await
            }

            async fn invite_by_hash(&mut self, token_hash: &str) -> Result<Option<Invite>> {
                q::invite_by_hash(self.conn(), token_hash).await
            }

            async fn insert_invite(&mut self, invite: &Invite) -> Result<()> {
                q::insert_invite(self.conn(), invite).await
            }

            async fn open_invite_count(&mut self, org_id: &str, now: f64) -> Result<u64> {
                q::open_invite_count(self.conn(), org_id, now).await
            }

            async fn claim_invite(&mut self, id: &str, user_id: &str) -> Result<bool> {
                q::claim_invite(self.conn(), id, user_id).await
            }

            async fn delete_invite(&mut self, org_id: &str, id: &str) -> Result<bool> {
                q::delete_invite(self.conn(), org_id, id).await
            }

            async fn insert_project(&mut self, project: &Project) -> Result<()> {
                q::insert_project(self.conn(), project).await
            }

            async fn set_project_kind(&mut self, id: &str, kind: ProjectKind) -> Result<()> {
                q::set_project_kind(self.conn(), id, kind).await
            }

            async fn set_project_name(&mut self, id: &str, name: &str) -> Result<()> {
                q::set_project_name(self.conn(), id, name).await
            }

            async fn project_by_id(&mut self, id: &str) -> Result<Option<Project>> {
                q::project_by_id(self.conn(), id).await
            }

            async fn project_member(
                &mut self,
                project_id: &str,
                user_id: &str,
            ) -> Result<Option<ProjectMember>> {
                q::project_member(self.conn(), project_id, user_id).await
            }

            async fn insert_project_member(&mut self, member: &ProjectMember) -> Result<()> {
                q::insert_project_member(self.conn(), member).await
            }

            async fn set_project_member_role(
                &mut self,
                project_id: &str,
                user_id: &str,
                role: &str,
            ) -> Result<()> {
                q::set_project_member_role(self.conn(), project_id, user_id, role).await
            }

            async fn delete_project_member(
                &mut self,
                project_id: &str,
                user_id: &str,
            ) -> Result<bool> {
                q::delete_project_member(self.conn(), project_id, user_id).await
            }

            async fn project_document_ids(&mut self, project_id: &str) -> Result<Vec<Id>> {
                q::project_document_ids(self.conn(), project_id).await
            }

            async fn mark_project_documents_deleted(
                &mut self,
                project_id: &str,
                now: f64,
            ) -> Result<()> {
                q::mark_project_documents_deleted(self.conn(), project_id, now).await
            }

            async fn mark_project_deleted(&mut self, id: &str, now: f64) -> Result<bool> {
                q::mark_project_deleted(self.conn(), id, now).await
            }

            async fn mark_org_deleted(&mut self, id: &str, now: f64) -> Result<bool> {
                q::mark_org_deleted(self.conn(), id, now).await
            }

            async fn purge_document_rows(&mut self, document_id: &str, limit: i64) -> Result<u64> {
                q::purge_document_rows(self.conn(), document_id, limit).await
            }

            async fn purge_document(&mut self, id: &str) -> Result<bool> {
                q::purge_document(self.conn(), id).await
            }

            async fn purge_project_rows(&mut self, project_id: &str, limit: i64) -> Result<u64> {
                q::purge_project_rows(self.conn(), project_id, limit).await
            }

            async fn purge_project(&mut self, id: &str) -> Result<bool> {
                q::purge_project(self.conn(), id).await
            }

            async fn purge_org(&mut self, id: &str) -> Result<bool> {
                q::purge_org(self.conn(), id).await
            }

            async fn insert_document(&mut self, document: &Document) -> Result<()> {
                q::insert_document(self.conn(), document).await
            }

            async fn insert_snapshot(&mut self, snapshot: &SnapshotRow) -> Result<()> {
                q::insert_snapshot(self.conn(), snapshot).await
            }

            async fn document_by_id(&mut self, id: &str) -> Result<Option<Document>> {
                q::document_by_id(self.conn(), id).await
            }

            async fn set_document_name(&mut self, id: &str, name: &str) -> Result<()> {
                q::set_document_name(self.conn(), id, name).await
            }

            async fn set_document_folder(
                &mut self,
                id: &str,
                folder_id: Option<&str>,
            ) -> Result<()> {
                q::set_document_folder(self.conn(), id, folder_id).await
            }

            async fn mark_document_deleted(&mut self, id: &str, now: f64) -> Result<bool> {
                q::mark_document_deleted(self.conn(), id, now).await
            }

            async fn live_documents_in_folders(&mut self, folder_ids: &[Id]) -> Result<Vec<Id>> {
                q::live_documents_in_folders(self.conn(), folder_ids).await
            }

            async fn insert_folder(&mut self, folder: &Folder) -> Result<()> {
                q::insert_folder(self.conn(), folder).await
            }

            async fn folder_by_id(&mut self, id: &str) -> Result<Option<Folder>> {
                q::folder_by_id(self.conn(), id).await
            }

            async fn folders_in_project(&mut self, project_id: &str) -> Result<Vec<Folder>> {
                q::folders_in_project(self.conn(), project_id).await
            }

            async fn set_folder_name(&mut self, id: &str, name: &str) -> Result<()> {
                q::set_folder_name(self.conn(), id, name).await
            }

            async fn set_folder_parent(&mut self, id: &str, parent_id: Option<&str>) -> Result<()> {
                q::set_folder_parent(self.conn(), id, parent_id).await
            }

            async fn move_child_folders(
                &mut self,
                folder_id: &str,
                parent_id: Option<&str>,
            ) -> Result<()> {
                q::move_child_folders(self.conn(), folder_id, parent_id).await
            }

            async fn move_folder_documents(
                &mut self,
                folder_id: &str,
                parent_id: Option<&str>,
            ) -> Result<()> {
                q::move_folder_documents(self.conn(), folder_id, parent_id).await
            }

            async fn delete_folder(&mut self, id: &str) -> Result<()> {
                q::delete_folder(self.conn(), id).await
            }

            async fn insert_change(&mut self, change: &NewChange<'_>) -> Result<bool> {
                q::insert_change(self.conn(), change).await
            }

            async fn insert_changes(&mut self, changes: &[NewChange<'_>]) -> Result<u64> {
                q::insert_changes(self.conn(), changes).await
            }

            async fn set_document_head(
                &mut self,
                id: &str,
                head_seq: i64,
                updated_at: f64,
            ) -> Result<()> {
                q::set_document_head(self.conn(), id, head_seq, updated_at).await
            }

            async fn set_format_version(&mut self, id: &str, version: i64) -> Result<()> {
                q::set_format_version(self.conn(), id, version).await
            }

            async fn set_reverted_by(
                &mut self,
                document_id: &str,
                seq: i64,
                by: i64,
            ) -> Result<bool> {
                q::set_reverted_by(self.conn(), document_id, seq, by).await
            }

            async fn change_broke(
                &mut self,
                document_id: &str,
                seq: i64,
            ) -> Result<Option<Option<String>>> {
                q::change_broke(self.conn(), document_id, seq).await
            }

            async fn set_change_broke(
                &mut self,
                document_id: &str,
                seq: i64,
                broke: &str,
            ) -> Result<()> {
                q::set_change_broke(self.conn(), document_id, seq, broke).await
            }

            async fn insert_version(&mut self, version: &Version) -> Result<bool> {
                q::insert_version(self.conn(), version).await
            }

            async fn delete_version(&mut self, document_id: &str, id: &str) -> Result<bool> {
                q::delete_version(self.conn(), document_id, id).await
            }

            async fn replace_assembly_refs(
                &mut self,
                assembly_id: &str,
                rows: &[AssemblyRefRow],
                at_seq: i64,
            ) -> Result<()> {
                q::replace_assembly_refs(self.conn(), assembly_id, rows, at_seq).await
            }

            async fn lock_live_document(&mut self, id: &str) -> Result<bool> {
                q::lock_live_document(self.conn(), id).await
            }

            async fn lock_org(&mut self, id: &str) -> Result<bool> {
                q::lock_org(self.conn(), id).await
            }

            async fn lock_documents(&mut self, ids: &[Id]) -> Result<()> {
                q::lock_documents(self.conn(), ids).await
            }

            async fn assemblies_using(&mut self, part_id: &str) -> Result<Vec<AssemblyUse>> {
                q::assemblies_using(self.conn(), part_id).await
            }

            async fn assemblies_using_project(
                &mut self,
                project_id: &str,
            ) -> Result<Vec<AssemblyUse>> {
                q::assemblies_using_project(self.conn(), project_id).await
            }

            async fn snapshot_row(
                &mut self,
                document_id: &str,
                epoch: i64,
                seq: i64,
            ) -> Result<Option<SnapshotRow>> {
                q::snapshot_row(self.conn(), document_id, epoch, seq).await
            }

            async fn room_lease(&mut self, document_id: &str) -> Result<Option<RoomLease>> {
                q::room_lease(self.conn(), document_id).await
            }

            async fn node(&mut self, node_id: &str) -> Result<Option<NodeRow>> {
                q::node(self.conn(), node_id).await
            }

            fn ext(&mut self) -> &mut dyn $crate::ext_db::ExtConn {
                self
            }

            async fn insert_job_lease(&mut self, name: &str) -> Result<bool> {
                q::insert_job_lease(self.conn(), name).await
            }

            async fn lock_job_lease(&mut self, name: &str) -> Result<Option<JobLeaseRow>> {
                q::lock_job_lease(self.conn(), name).await
            }

            async fn set_job_lease(&mut self, row: &JobLeaseRow) -> Result<()> {
                q::set_job_lease(self.conn(), row).await
            }

            async fn release_job_leases(&mut self, node_id: &str) -> Result<()> {
                q::release_job_leases(self.conn(), node_id).await
            }

            async fn insert_outbox(&mut self, row: &NewOutboxRow) -> Result<bool> {
                q::insert_outbox(self.conn(), row).await
            }

            async fn apply_index(
                &mut self,
                change: &IndexChange,
                region: Option<&str>,
                now: f64,
            ) -> Result<()> {
                q::apply_index(self.conn(), change, region, now).await
            }

            async fn free_address_of_other_copies(
                &mut self,
                user_id: &str,
                email: &str,
            ) -> Result<()> {
                q::free_address_of_other_copies(self.conn(), user_id, email).await
            }

            async fn put_user_copy(&mut self, account: &User) -> Result<()> {
                q::put_user_copy(self.conn(), account).await
            }

            async fn update_user_copy(&mut self, account: &User) -> Result<()> {
                q::update_user_copy(self.conn(), account).await
            }

            async fn empty_user_copy(
                &mut self,
                id: &str,
                email: &str,
                name: &str,
                now: f64,
            ) -> Result<()> {
                q::empty_user_copy(self.conn(), id, email, name, now).await
            }

            async fn move_directory_cursor(
                &mut self,
                region: &str,
                from: i64,
                to: i64,
            ) -> Result<bool> {
                q::move_directory_cursor(self.conn(), region, from, to).await
            }

            async fn next_owner(&mut self, org_id: &str) -> Result<Option<Id>> {
                q::next_owner(self.conn(), org_id).await
            }

            async fn delete_outbox(&mut self, ids: &[i64]) -> Result<u64> {
                q::delete_outbox(self.conn(), ids).await
            }

            async fn lock_room_lease(&mut self, document_id: &str) -> Result<Option<i64>> {
                q::lock_room_lease(self.conn(), document_id).await
            }

            async fn lock_room_lease_row(
                &mut self,
                document_id: &str,
            ) -> Result<Option<RoomLease>> {
                q::lock_room_lease_row(self.conn(), document_id).await
            }

            async fn insert_room_lease(&mut self, lease: &RoomLease) -> Result<bool> {
                q::insert_room_lease(self.conn(), lease).await
            }

            async fn take_room_lease(
                &mut self,
                document_id: &str,
                node_id: &str,
                expires_at: f64,
            ) -> Result<Option<i64>> {
                q::take_room_lease(self.conn(), document_id, node_id, expires_at).await
            }

            async fn orgs_owned_alone(&mut self, user_id: &str) -> Result<Vec<Org>> {
                q::orgs_owned_alone(self.conn(), user_id).await
            }

            async fn user_org_ids(&mut self, user_id: &str) -> Result<Vec<Id>> {
                q::user_org_ids(self.conn(), user_id).await
            }

            async fn remove_memberships(&mut self, user_id: &str) -> Result<Vec<Id>> {
                q::remove_memberships(self.conn(), user_id).await
            }

            async fn org_document_ids(&mut self, org_id: &str) -> Result<Vec<Id>> {
                q::org_document_ids(self.conn(), org_id).await
            }

            async fn org_member_ids(&mut self, org_id: &str) -> Result<Vec<Id>> {
                q::org_member_ids(self.conn(), org_id).await
            }

            async fn org_view_only_ids(
                &mut self,
                org_id: &str,
                project_id: &str,
            ) -> Result<Vec<Id>> {
                q::org_view_only_ids(self.conn(), org_id, project_id).await
            }
        }

        /// One function per query; the trait methods call these with a reader or the transaction's
        /// connection.
        mod q {
            use std::collections::HashSet;

            use super::*;

            pub async fn health(c: &mut $Conn) -> Result<()> {
                sqlx::query(sql::HEALTH).execute(c).await?;
                Ok(())
            }

            /// Versions and checksums recorded in `_sqlx_migrations`; none when the table does not exist.
            pub async fn applied_checksums(c: &mut $Conn) -> Result<Vec<(i64, Vec<u8>)>> {
                let exists: i64 = sqlx::query_scalar(sql::$dialect::MIGRATION_RECORD_EXISTS)
                    .fetch_one(&mut *c)
                    .await?;
                if exists == 0 {
                    return Ok(Vec::new());
                }
                Ok(sqlx::query_as(sql::APPLIED_MIGRATIONS)
                    .bind(true)
                    .fetch_all(c)
                    .await?)
            }

            /// Whether the database (on PostgreSQL: the schema in use) has any table besides the
            /// database's own and the migration record.
            pub async fn has_tables(c: &mut $Conn) -> Result<bool> {
                let n: i64 = sqlx::query_scalar(sql::$dialect::OTHER_TABLES)
                    .fetch_one(c)
                    .await?;
                Ok(n > 0)
            }

            pub async fn user_count(c: &mut $Conn) -> Result<u64> {
                let n: i64 = sqlx::query_scalar(sql::USER_COUNT).fetch_one(c).await?;
                Ok(u64::try_from(n)?)
            }

            pub async fn user_by_id(c: &mut $Conn, id: &str) -> Result<Option<User>> {
                Ok(sqlx::query_as(sql::USER_BY_ID)
                    .bind(id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn user_by_email(c: &mut $Conn, email: &str) -> Result<Option<User>> {
                Ok(sqlx::query_as(sql::USER_BY_EMAIL)
                    .bind(email)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn insert_user(c: &mut $Conn, u: &User) -> Result<()> {
                sqlx::query(sql::INSERT_USER)
                    .bind(&u.id)
                    .bind(&u.email)
                    .bind(&u.name)
                    .bind(&u.password_hash)
                    .bind(u.is_server_admin)
                    .bind(u.disabled)
                    .bind(u.email_verified)
                    .bind(u.created_at)
                    .bind(u.deleted_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_user_name(c: &mut $Conn, id: &str, name: &str) -> Result<()> {
                sqlx::query(sql::SET_USER_NAME)
                    .bind(id)
                    .bind(name)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_user_password(
                c: &mut $Conn,
                id: &str,
                password_hash: Option<&str>,
            ) -> Result<()> {
                sqlx::query(sql::SET_USER_PASSWORD)
                    .bind(id)
                    .bind(password_hash)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_user_email_verified(
                c: &mut $Conn,
                id: &str,
                verified: bool,
            ) -> Result<()> {
                sqlx::query(sql::SET_USER_EMAIL_VERIFIED)
                    .bind(id)
                    .bind(verified)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_user_disabled(c: &mut $Conn, id: &str, disabled: bool) -> Result<()> {
                sqlx::query(sql::SET_USER_DISABLED)
                    .bind(id)
                    .bind(disabled)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_user_admin(c: &mut $Conn, id: &str, admin: bool) -> Result<()> {
                sqlx::query(sql::SET_USER_ADMIN)
                    .bind(id)
                    .bind(admin)
                    .execute(c)
                    .await?;
                Ok(())
            }

            /// The extension migrations the database has had: version, checksum and scope, by
            /// version.
            pub async fn extension_migrations(c: &mut $Conn) -> Result<Vec<(i64, String, String)>> {
                let scoped = applied_checksums(&mut *c).await?.iter().any(|m| m.0 == 5);
                let query = if scoped {
                    sql::EXTENSION_MIGRATIONS
                } else {
                    sql::EXTENSION_MIGRATIONS_UNSCOPED
                };
                Ok(sqlx::query_as(query).fetch_all(c).await?)
            }

            /// Inside a transaction that nobody else can be running beside: applies the
            /// `extension` migrations the database has not had (read again here: another
            /// server may have applied them meanwhile) and records each, under its place in the
            /// whole list. A database that `holds` one half gets only the steps of its scope.
            pub async fn apply_extension_migrations(
                c: &mut $Conn,
                extension: &[crate::ext::Migration],
                holds: $crate::store::Holds,
            ) -> Result<()> {
                let applied = extension_migrations(&mut *c).await?;
                let steps = $crate::store::steps(extension);
                ExtensionSchema::compare_held(&applied, &steps, holds)?;
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0.0, |d| d.as_secs_f64());
                for (place, step) in extension.iter().enumerate() {
                    let version = i64::try_from(place + 1)?;
                    if !holds.includes(step.scope) || applied.iter().any(|a| a.0 == version) {
                        continue;
                    }
                    let migration = step.sql;
                    // (Its text is never put in the error: only which one it was.)
                    sqlx::raw_sql(sqlx::AssertSqlSafe(migration.to_owned()))
                        .execute(&mut *c)
                        .await
                        .with_context(|| format!("extension migration {version} failed"))?;
                    sqlx::query(sql::INSERT_EXTENSION_MIGRATION)
                        .bind(version)
                        .bind(ExtensionSchema::checksum(migration))
                        .bind(now)
                        .bind(step.scope.as_str())
                        .execute(&mut *c)
                        .await?;
                }
                Ok(())
            }

            pub async fn insert_session(c: &mut $Conn, s: &Session) -> Result<()> {
                sqlx::query(sql::INSERT_SESSION)
                    .bind(&s.token_hash)
                    .bind(&s.user_id)
                    .bind(s.created_at)
                    .bind(s.expires_at)
                    .bind(&s.label)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn session_by_hash(
                c: &mut $Conn,
                token_hash: &str,
            ) -> Result<Option<Session>> {
                Ok(sqlx::query_as(sql::SESSION_BY_HASH)
                    .bind(token_hash)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn delete_session(c: &mut $Conn, token_hash: &str) -> Result<()> {
                sqlx::query(sql::DELETE_SESSION)
                    .bind(token_hash)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn delete_user_sessions(c: &mut $Conn, user_id: &str) -> Result<Vec<String>> {
                Ok(sqlx::query_scalar(sql::DELETE_USER_SESSIONS)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn delete_other_user_sessions(
                c: &mut $Conn,
                user_id: &str,
                keep: &str,
            ) -> Result<Vec<String>> {
                Ok(sqlx::query_scalar(sql::DELETE_OTHER_USER_SESSIONS)
                    .bind(user_id)
                    .bind(keep)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn delete_expired_user_sessions(
                c: &mut $Conn,
                user_id: &str,
                now: f64,
            ) -> Result<()> {
                sqlx::query(sql::DELETE_EXPIRED_USER_SESSIONS)
                    .bind(user_id)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn insert_password_reset(c: &mut $Conn, r: &PasswordReset) -> Result<()> {
                sqlx::query(sql::INSERT_PASSWORD_RESET)
                    .bind(&r.token_hash)
                    .bind(&r.user_id)
                    .bind(r.expires_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn password_reset_by_hash(
                c: &mut $Conn,
                token_hash: &str,
            ) -> Result<Option<PasswordReset>> {
                Ok(sqlx::query_as(sql::PASSWORD_RESET_BY_HASH)
                    .bind(token_hash)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn take_password_reset(
                c: &mut $Conn,
                token_hash: &str,
            ) -> Result<Option<PasswordReset>> {
                Ok(sqlx::query_as(sql::TAKE_PASSWORD_RESET)
                    .bind(token_hash)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn delete_user_password_resets(c: &mut $Conn, user_id: &str) -> Result<()> {
                sqlx::query(sql::DELETE_USER_PASSWORD_RESETS)
                    .bind(user_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn delete_expired_password_resets(c: &mut $Conn, now: f64) -> Result<()> {
                sqlx::query(sql::DELETE_EXPIRED_PASSWORD_RESETS)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn oauth_identity(
                c: &mut $Conn,
                provider: &str,
                subject: &str,
            ) -> Result<Option<OAuthIdentity>> {
                Ok(sqlx::query_as(sql::OAUTH_IDENTITY)
                    .bind(provider)
                    .bind(subject)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn user_identities(
                c: &mut $Conn,
                user_id: &str,
            ) -> Result<Vec<OAuthIdentity>> {
                Ok(sqlx::query_as(sql::USER_IDENTITIES)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn insert_oauth_identity(c: &mut $Conn, i: &OAuthIdentity) -> Result<()> {
                sqlx::query(sql::INSERT_OAUTH_IDENTITY)
                    .bind(&i.provider)
                    .bind(&i.subject)
                    .bind(&i.user_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn delete_user_identities(
                c: &mut $Conn,
                user_id: &str,
                provider: &str,
            ) -> Result<()> {
                sqlx::query(sql::DELETE_USER_IDENTITIES)
                    .bind(user_id)
                    .bind(provider)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn insert_oauth_state(c: &mut $Conn, s: &OAuthState) -> Result<()> {
                sqlx::query(sql::INSERT_OAUTH_STATE)
                    .bind(&s.state_hash)
                    .bind(&s.provider)
                    .bind(&s.redirect_uri)
                    .bind(&s.invite)
                    .bind(&s.challenge)
                    .bind(&s.link_user_id)
                    .bind(s.expires_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn take_oauth_state(
                c: &mut $Conn,
                state_hash: &str,
            ) -> Result<Option<OAuthState>> {
                Ok(sqlx::query_as(sql::TAKE_OAUTH_STATE)
                    .bind(state_hash)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn delete_expired_oauth_states(c: &mut $Conn, now: f64) -> Result<()> {
                sqlx::query(sql::DELETE_EXPIRED_OAUTH_STATES)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn insert_login_code(c: &mut $Conn, l: &LoginCode) -> Result<()> {
                sqlx::query(sql::INSERT_LOGIN_CODE)
                    .bind(&l.code_hash)
                    .bind(&l.user_id)
                    .bind(&l.challenge)
                    .bind(&l.link_provider)
                    .bind(&l.link_subject)
                    .bind(&l.link_email)
                    .bind(l.expires_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn take_login_code(
                c: &mut $Conn,
                code_hash: &str,
            ) -> Result<Option<LoginCode>> {
                Ok(sqlx::query_as(sql::TAKE_LOGIN_CODE)
                    .bind(code_hash)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn delete_expired_login_codes(c: &mut $Conn, now: f64) -> Result<()> {
                sqlx::query(sql::DELETE_EXPIRED_LOGIN_CODES)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn insert_org(c: &mut $Conn, o: &Org) -> Result<()> {
                sqlx::query(sql::INSERT_ORG)
                    .bind(&o.id)
                    .bind(&o.name)
                    .bind(o.created_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_org_name(c: &mut $Conn, id: &str, name: &str) -> Result<()> {
                sqlx::query(sql::SET_ORG_NAME)
                    .bind(id)
                    .bind(name)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn org_by_id(c: &mut $Conn, id: &str) -> Result<Option<Org>> {
                Ok(sqlx::query_as(sql::ORG_BY_ID)
                    .bind(id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn org_member(
                c: &mut $Conn,
                org_id: &str,
                user_id: &str,
            ) -> Result<Option<OrgMember>> {
                Ok(sqlx::query_as(sql::ORG_MEMBER)
                    .bind(org_id)
                    .bind(user_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn orgs_of_user(c: &mut $Conn, user_id: &str) -> Result<Vec<OrgSummary>> {
                Ok(sqlx::query_as(sql::ORGS_OF_USER)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn org_members(c: &mut $Conn, org_id: &str) -> Result<Vec<Member>> {
                Ok(sqlx::query_as(sql::ORG_MEMBERS)
                    .bind(org_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn insert_org_member(c: &mut $Conn, m: &OrgMember) -> Result<()> {
                sqlx::query(sql::INSERT_ORG_MEMBER)
                    .bind(&m.org_id)
                    .bind(&m.user_id)
                    .bind(&m.role)
                    .bind(m.created_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_org_member_role(
                c: &mut $Conn,
                org_id: &str,
                user_id: &str,
                role: &str,
            ) -> Result<()> {
                sqlx::query(sql::SET_ORG_MEMBER_ROLE)
                    .bind(org_id)
                    .bind(user_id)
                    .bind(role)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn delete_org_member(
                c: &mut $Conn,
                org_id: &str,
                user_id: &str,
            ) -> Result<()> {
                sqlx::query(sql::DELETE_ORG_MEMBER)
                    .bind(org_id)
                    .bind(user_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn org_member_count(c: &mut $Conn, org_id: &str) -> Result<u64> {
                let n: i64 = sqlx::query_scalar(sql::ORG_MEMBER_COUNT)
                    .bind(org_id)
                    .fetch_one(c)
                    .await?;
                Ok(u64::try_from(n)?)
            }

            pub async fn org_owner_count(c: &mut $Conn, org_id: &str) -> Result<u64> {
                let n: i64 = sqlx::query_scalar(sql::ORG_OWNER_COUNT)
                    .bind(org_id)
                    .bind("owner")
                    .fetch_one(c)
                    .await?;
                Ok(u64::try_from(n)?)
            }

            pub async fn delete_project_members_in_org(
                c: &mut $Conn,
                org_id: &str,
                user_id: &str,
            ) -> Result<()> {
                sqlx::query(sql::DELETE_PROJECT_MEMBERS_IN_ORG)
                    .bind(org_id)
                    .bind(user_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn insert_invite(c: &mut $Conn, i: &Invite) -> Result<()> {
                sqlx::query(sql::INSERT_INVITE)
                    .bind(&i.id)
                    .bind(&i.token_hash)
                    .bind(&i.org_id)
                    .bind(&i.email)
                    .bind(&i.role)
                    .bind(&i.projects)
                    .bind(&i.created_by)
                    .bind(i.created_at)
                    .bind(i.expires_at)
                    .bind(&i.accepted_by)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn open_invite_count(c: &mut $Conn, org_id: &str, now: f64) -> Result<u64> {
                let n: i64 = sqlx::query_scalar(sql::OPEN_INVITE_COUNT)
                    .bind(org_id)
                    .bind(now)
                    .fetch_one(c)
                    .await?;
                Ok(u64::try_from(n)?)
            }

            pub async fn invite_by_id(c: &mut $Conn, id: &str) -> Result<Option<Invite>> {
                Ok(sqlx::query_as(sql::INVITE_BY_ID)
                    .bind(id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn invite_by_hash(c: &mut $Conn, token_hash: &str) -> Result<Option<Invite>> {
                Ok(sqlx::query_as(sql::INVITE_BY_HASH)
                    .bind(token_hash)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn open_invites(
                c: &mut $Conn,
                org_id: &str,
                now: f64,
            ) -> Result<Vec<Invite>> {
                Ok(sqlx::query_as(sql::OPEN_INVITES)
                    .bind(org_id)
                    .bind(now)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn claim_invite(c: &mut $Conn, id: &str, user_id: &str) -> Result<bool> {
                let done = sqlx::query(sql::CLAIM_INVITE)
                    .bind(id)
                    .bind(user_id)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn delete_invite(c: &mut $Conn, org_id: &str, id: &str) -> Result<bool> {
                let done = sqlx::query(sql::DELETE_INVITE)
                    .bind(org_id)
                    .bind(id)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() > 0)
            }

            pub async fn insert_project(c: &mut $Conn, p: &Project) -> Result<()> {
                sqlx::query(sql::INSERT_PROJECT)
                    .bind(&p.id)
                    .bind(&p.org_id)
                    .bind(&p.name)
                    .bind(p.created_at)
                    .bind(&p.kind)
                    .bind(p.org_visible)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_project_kind(
                c: &mut $Conn,
                id: &str,
                kind: ProjectKind,
            ) -> Result<()> {
                sqlx::query(sql::SET_PROJECT_KIND)
                    .bind(id)
                    .bind(kind.as_str())
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_project_name(c: &mut $Conn, id: &str, name: &str) -> Result<()> {
                sqlx::query(sql::SET_PROJECT_NAME)
                    .bind(id)
                    .bind(name)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn project_by_id(c: &mut $Conn, id: &str) -> Result<Option<Project>> {
                Ok(sqlx::query_as(sql::PROJECT_BY_ID)
                    .bind(id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn projects_in_org(c: &mut $Conn, org_id: &str) -> Result<Vec<Project>> {
                Ok(sqlx::query_as(sql::PROJECTS_IN_ORG)
                    .bind(org_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn org_libraries(c: &mut $Conn, org_id: &str) -> Result<Vec<Project>> {
                Ok(sqlx::query_as(sql::ORG_LIBRARIES)
                    .bind(org_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn member_projects(
                c: &mut $Conn,
                org_id: &str,
                user_id: &str,
            ) -> Result<Vec<ProjectWithRole>> {
                Ok(sqlx::query_as(sql::MEMBER_PROJECTS)
                    .bind(org_id)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn project_member(
                c: &mut $Conn,
                project_id: &str,
                user_id: &str,
            ) -> Result<Option<ProjectMember>> {
                Ok(sqlx::query_as(sql::PROJECT_MEMBER)
                    .bind(project_id)
                    .bind(user_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn project_members(c: &mut $Conn, project_id: &str) -> Result<Vec<Member>> {
                Ok(sqlx::query_as(sql::PROJECT_MEMBERS)
                    .bind(project_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn insert_project_member(c: &mut $Conn, m: &ProjectMember) -> Result<()> {
                sqlx::query(sql::INSERT_PROJECT_MEMBER)
                    .bind(&m.project_id)
                    .bind(&m.user_id)
                    .bind(&m.role)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_project_member_role(
                c: &mut $Conn,
                project_id: &str,
                user_id: &str,
                role: &str,
            ) -> Result<()> {
                sqlx::query(sql::SET_PROJECT_MEMBER_ROLE)
                    .bind(project_id)
                    .bind(user_id)
                    .bind(role)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn delete_project_member(
                c: &mut $Conn,
                project_id: &str,
                user_id: &str,
            ) -> Result<bool> {
                let done = sqlx::query(sql::DELETE_PROJECT_MEMBER)
                    .bind(project_id)
                    .bind(user_id)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() > 0)
            }

            pub async fn project_document_ids(c: &mut $Conn, project_id: &str) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::PROJECT_DOCUMENT_IDS)
                    .bind(project_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn mark_project_documents_deleted(
                c: &mut $Conn,
                project_id: &str,
                now: f64,
            ) -> Result<()> {
                // Locked in ascending id order (the lock order of `crate::store`), then marked
                // in one statement.
                sqlx::query(sql::$dialect::LOCK_PROJECT_DOCUMENTS)
                    .bind(project_id)
                    .execute(&mut *c)
                    .await?;
                sqlx::query(sql::MARK_PROJECT_DOCUMENTS_DELETED)
                    .bind(project_id)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn mark_project_deleted(c: &mut $Conn, id: &str, now: f64) -> Result<bool> {
                let done = sqlx::query(sql::MARK_PROJECT_DELETED)
                    .bind(id)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn mark_org_deleted(c: &mut $Conn, id: &str, now: f64) -> Result<bool> {
                let done = sqlx::query(sql::MARK_ORG_DELETED)
                    .bind(id)
                    .bind(now)
                    .execute(&mut *c)
                    .await?;
                if done.rows_affected() != 1 {
                    return Ok(false);
                }
                // Document rows in ascending id order before they are marked (the lock order).
                sqlx::query(sql::$dialect::LOCK_ORG_DOCUMENTS)
                    .bind(id)
                    .execute(&mut *c)
                    .await?;
                for statement in [
                    sql::MARK_ORG_DOCUMENTS_DELETED,
                    sql::MARK_ORG_PROJECTS_DELETED,
                ] {
                    sqlx::query(statement)
                        .bind(id)
                        .bind(now)
                        .execute(&mut *c)
                        .await?;
                }
                for statement in [
                    sql::DELETE_ORG_PROJECT_MEMBERS,
                    sql::DELETE_ORG_INVITES,
                    sql::DELETE_ORG_MEMBERS,
                ] {
                    sqlx::query(statement).bind(id).execute(&mut *c).await?;
                }
                Ok(true)
            }

            pub async fn deleted_projects(
                c: &mut $Conn,
                after: &str,
                limit: i64,
            ) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::DELETED_PROJECTS)
                    .bind(after)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn deleted_orgs(c: &mut $Conn, after: &str, limit: i64) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::DELETED_ORGS)
                    .bind(after)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn documents_of_deleted_project(
                c: &mut $Conn,
                project_id: &str,
                after: &str,
                limit: i64,
            ) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::DOCUMENTS_OF_DELETED_PROJECT)
                    .bind(project_id)
                    .bind(after)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn purge_document_rows(
                c: &mut $Conn,
                document_id: &str,
                limit: i64,
            ) -> Result<u64> {
                let mut gone = 0;
                for statement in [
                    sql::PURGE_CHANGES,
                    sql::PURGE_SNAPSHOTS,
                    sql::PURGE_VERSIONS,
                    sql::PURGE_ASSEMBLY_REFS,
                    sql::PURGE_ASSEMBLY_REF_HISTORY,
                ] {
                    let left = limit - i64::try_from(gone)?;
                    if left <= 0 {
                        break;
                    }
                    gone += sqlx::query(statement)
                        .bind(document_id)
                        .bind(left)
                        .execute(&mut *c)
                        .await?
                        .rows_affected();
                }
                Ok(gone)
            }

            pub async fn purge_document(c: &mut $Conn, id: &str) -> Result<bool> {
                let done = sqlx::query(sql::PURGE_DOCUMENT).bind(id).execute(c).await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn purge_project_rows(
                c: &mut $Conn,
                project_id: &str,
                limit: i64,
            ) -> Result<u64> {
                let done = sqlx::query(sql::PURGE_FOLDERS)
                    .bind(project_id)
                    .bind(limit)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected())
            }

            pub async fn purge_project(c: &mut $Conn, id: &str) -> Result<bool> {
                let done = sqlx::query(sql::PURGE_PROJECT).bind(id).execute(c).await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn purge_org(c: &mut $Conn, id: &str) -> Result<bool> {
                let done = sqlx::query(sql::PURGE_ORG).bind(id).execute(c).await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn insert_document(c: &mut $Conn, d: &Document) -> Result<()> {
                sqlx::query(sql::INSERT_DOCUMENT)
                    .bind(&d.id)
                    .bind(&d.project_id)
                    .bind(&d.folder_id)
                    .bind(&d.name)
                    .bind(&d.kind)
                    .bind(d.format_version)
                    .bind(d.head_seq)
                    .bind(&d.created_by)
                    .bind(d.created_at)
                    .bind(d.updated_at)
                    .bind(d.deleted_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn document_by_id(c: &mut $Conn, id: &str) -> Result<Option<Document>> {
                Ok(sqlx::query_as(sql::DOCUMENT_BY_ID)
                    .bind(id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn documents_in_project(
                c: &mut $Conn,
                project_id: &str,
            ) -> Result<Vec<Document>> {
                Ok(sqlx::query_as(sql::DOCUMENTS_IN_PROJECT)
                    .bind(project_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn project_sizes(c: &mut $Conn, project_id: &str) -> Result<(i64, i64)> {
                Ok(sqlx::query_as(sql::PROJECT_SIZES)
                    .bind(project_id)
                    .fetch_one(c)
                    .await?)
            }

            pub async fn set_document_name(c: &mut $Conn, id: &str, name: &str) -> Result<()> {
                sqlx::query(sql::SET_DOCUMENT_NAME)
                    .bind(id)
                    .bind(name)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_document_folder(
                c: &mut $Conn,
                id: &str,
                folder_id: Option<&str>,
            ) -> Result<()> {
                sqlx::query(sql::SET_DOCUMENT_FOLDER)
                    .bind(id)
                    .bind(folder_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn mark_document_deleted(c: &mut $Conn, id: &str, now: f64) -> Result<bool> {
                let done = sqlx::query(sql::MARK_DOCUMENT_DELETED)
                    .bind(id)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn live_documents_in_folders(
                c: &mut $Conn,
                folder_ids: &[Id],
            ) -> Result<Vec<Id>> {
                let mut out = Vec::new();
                for chunk in folder_ids.chunks(IDS_PER_QUERY) {
                    let text = sql::in_list(sql::LIVE_DOCUMENTS_IN_FOLDERS, chunk.len());
                    let mut query = sqlx::query_scalar::<_, Id>(sqlx::AssertSqlSafe(text.as_str()))
                        .persistent(false);
                    for id in chunk {
                        query = query.bind(id);
                    }
                    out.extend(query.fetch_all(&mut *c).await?);
                }
                out.sort_unstable();
                Ok(out)
            }

            pub async fn insert_snapshot(c: &mut $Conn, s: &SnapshotRow) -> Result<()> {
                sqlx::query(sql::INSERT_SNAPSHOT)
                    .bind(&s.document_id)
                    .bind(s.epoch)
                    .bind(s.seq)
                    .bind(&s.key)
                    .bind(s.size)
                    .bind(s.created_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn latest_snapshot(
                c: &mut $Conn,
                document_id: &str,
            ) -> Result<Option<SnapshotRow>> {
                Ok(sqlx::query_as(sql::LATEST_SNAPSHOT)
                    .bind(document_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn insert_folder(c: &mut $Conn, f: &Folder) -> Result<()> {
                sqlx::query(sql::INSERT_FOLDER)
                    .bind(&f.id)
                    .bind(&f.project_id)
                    .bind(&f.parent_id)
                    .bind(&f.name)
                    .bind(f.created_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn folder_by_id(c: &mut $Conn, id: &str) -> Result<Option<Folder>> {
                Ok(sqlx::query_as(sql::FOLDER_BY_ID)
                    .bind(id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn folders_in_project(
                c: &mut $Conn,
                project_id: &str,
            ) -> Result<Vec<Folder>> {
                Ok(sqlx::query_as(sql::FOLDERS_IN_PROJECT)
                    .bind(project_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn set_folder_name(c: &mut $Conn, id: &str, name: &str) -> Result<()> {
                sqlx::query(sql::SET_FOLDER_NAME)
                    .bind(id)
                    .bind(name)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_folder_parent(
                c: &mut $Conn,
                id: &str,
                parent_id: Option<&str>,
            ) -> Result<()> {
                sqlx::query(sql::SET_FOLDER_PARENT)
                    .bind(id)
                    .bind(parent_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn move_child_folders(
                c: &mut $Conn,
                folder_id: &str,
                parent_id: Option<&str>,
            ) -> Result<()> {
                sqlx::query(sql::MOVE_CHILD_FOLDERS)
                    .bind(folder_id)
                    .bind(parent_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn move_folder_documents(
                c: &mut $Conn,
                folder_id: &str,
                parent_id: Option<&str>,
            ) -> Result<()> {
                // Document rows are locked in ascending id order (the lock order of `crate::store`).
                sqlx::query(sql::$dialect::LOCK_FOLDER_DOCUMENTS)
                    .bind(folder_id)
                    .execute(&mut *c)
                    .await?;
                sqlx::query(sql::MOVE_FOLDER_DOCUMENTS)
                    .bind(folder_id)
                    .bind(parent_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn delete_folder(c: &mut $Conn, id: &str) -> Result<()> {
                sqlx::query(sql::DELETE_FOLDER).bind(id).execute(c).await?;
                Ok(())
            }

            pub async fn insert_change(c: &mut $Conn, r: &NewChange<'_>) -> Result<bool> {
                let done = sqlx::query(sql::INSERT_CHANGE)
                    .bind(r.document_id)
                    .bind(r.seq)
                    .bind(r.parent_seq)
                    .bind(r.branch_id)
                    .bind(r.epoch)
                    .bind(r.author_id)
                    .bind(r.client_id)
                    .bind(r.change_id)
                    .bind(r.created_at)
                    .bind(r.command)
                    .bind(r.ops)
                    .bind(r.inverse)
                    .bind(r.paths)
                    .bind(r.reads)
                    .bind(r.undo_of)
                    .bind(r.reverts)
                    .bind(r.reverted_by)
                    .bind(r.broke)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn insert_changes(c: &mut $Conn, rows: &[NewChange<'_>]) -> Result<u64> {
                let mut inserted = 0;
                for chunk in rows.chunks(sql::CHANGES_PER_INSERT) {
                    if let [one] = chunk {
                        inserted += u64::from(insert_change(&mut *c, one).await?);
                        continue;
                    }
                    // Not kept prepared: its text differs with every row count.
                    let text = sql::insert_changes(chunk.len());
                    let mut query =
                        sqlx::query(sqlx::AssertSqlSafe(text.as_str())).persistent(false);
                    for r in chunk {
                        query = query
                            .bind(r.document_id)
                            .bind(r.seq)
                            .bind(r.parent_seq)
                            .bind(r.branch_id)
                            .bind(r.epoch)
                            .bind(r.author_id)
                            .bind(r.client_id)
                            .bind(r.change_id)
                            .bind(r.created_at)
                            .bind(r.command)
                            .bind(r.ops)
                            .bind(r.inverse)
                            .bind(r.paths)
                            .bind(r.reads)
                            .bind(r.undo_of)
                            .bind(r.reverts)
                            .bind(r.reverted_by)
                            .bind(r.broke);
                    }
                    inserted += query.execute(&mut *c).await?.rows_affected();
                }
                Ok(inserted)
            }

            pub async fn changes_between(
                c: &mut $Conn,
                document_id: &str,
                after: i64,
                upto: i64,
                limit: i64,
            ) -> Result<Vec<ChangeRow>> {
                Ok(sqlx::query_as(sql::CHANGES_BETWEEN)
                    .bind(document_id)
                    .bind(after)
                    .bind(upto)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn change_by_seq(
                c: &mut $Conn,
                document_id: &str,
                seq: i64,
            ) -> Result<Option<ChangeRow>> {
                Ok(sqlx::query_as(sql::CHANGE_BY_SEQ)
                    .bind(document_id)
                    .bind(seq)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn change_events_between(
                c: &mut $Conn,
                document_id: &str,
                after: i64,
                upto: i64,
                limit: i64,
            ) -> Result<Vec<ChangeEventRow>> {
                Ok(sqlx::query_as(sql::CHANGE_EVENTS_BETWEEN)
                    .bind(document_id)
                    .bind(after)
                    .bind(upto)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn change_seq_by_client(
                c: &mut $Conn,
                document_id: &str,
                client_id: &str,
                change_id: &str,
            ) -> Result<Option<i64>> {
                // (No stored change has such an id: the journal refuses the zero character, which
                // PostgreSQL could not even be asked about.)
                if client_id.contains('\0') || change_id.contains('\0') {
                    return Ok(None);
                }
                Ok(sqlx::query_scalar(sql::CHANGE_SEQ_BY_CLIENT)
                    .bind(document_id)
                    .bind(client_id)
                    .bind(change_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn recent_change_ids(
                c: &mut $Conn,
                document_id: &str,
                client_id: &str,
                limit: i64,
            ) -> Result<Vec<(String, i64)>> {
                if client_id.contains('\0') {
                    return Ok(Vec::new()); // (as above)
                }
                Ok(sqlx::query_as(sql::RECENT_CHANGE_IDS)
                    .bind(document_id)
                    .bind(client_id)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn set_document_head(
                c: &mut $Conn,
                id: &str,
                head_seq: i64,
                updated_at: f64,
            ) -> Result<()> {
                sqlx::query(sql::SET_DOCUMENT_HEAD)
                    .bind(id)
                    .bind(head_seq)
                    .bind(updated_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_format_version(c: &mut $Conn, id: &str, version: i64) -> Result<()> {
                sqlx::query(sql::SET_FORMAT_VERSION)
                    .bind(id)
                    .bind(version)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn set_reverted_by(
                c: &mut $Conn,
                document_id: &str,
                seq: i64,
                by: i64,
            ) -> Result<bool> {
                let done = sqlx::query(sql::SET_REVERTED_BY)
                    .bind(document_id)
                    .bind(seq)
                    .bind(by)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn undo_target(
                c: &mut $Conn,
                document_id: &str,
                client_id: &str,
                change_id: &str,
            ) -> Result<Option<UndoTarget>> {
                // (No stored change has such an id: the journal refuses the zero character, which
                // PostgreSQL could not even be asked about.)
                if client_id.contains('\0') || change_id.contains('\0') {
                    return Ok(None);
                }
                Ok(sqlx::query_as(sql::UNDO_TARGET)
                    .bind(document_id)
                    .bind(client_id)
                    .bind(change_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn change_sizes(
                c: &mut $Conn,
                document_id: &str,
                before: i64,
                after: i64,
                limit: i64,
            ) -> Result<Vec<ChangeSize>> {
                Ok(sqlx::query_as(sql::CHANGE_SIZES)
                    .bind(document_id)
                    .bind(before)
                    .bind(after)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn change_sizes_after(
                c: &mut $Conn,
                document_id: &str,
                after: i64,
                upto: i64,
                limit: i64,
            ) -> Result<Vec<ChangeSize>> {
                Ok(sqlx::query_as(sql::CHANGE_SIZES_AFTER)
                    .bind(document_id)
                    .bind(after)
                    .bind(upto)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn history(
                c: &mut $Conn,
                document_id: &str,
                before: i64,
                after: i64,
                limit: i64,
            ) -> Result<Vec<HistoryRow>> {
                Ok(sqlx::query_as(sql::HISTORY)
                    .bind(document_id)
                    .bind(before)
                    .bind(after)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn change_broke(
                c: &mut $Conn,
                document_id: &str,
                seq: i64,
            ) -> Result<Option<Option<String>>> {
                Ok(sqlx::query_scalar(sql::$dialect::CHANGE_BROKE)
                    .bind(document_id)
                    .bind(seq)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn set_change_broke(
                c: &mut $Conn,
                document_id: &str,
                seq: i64,
                broke: &str,
            ) -> Result<()> {
                sqlx::query(sql::SET_CHANGE_BROKE)
                    .bind(document_id)
                    .bind(seq)
                    .bind(broke)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn versions(
                c: &mut $Conn,
                document_id: &str,
            ) -> Result<Vec<VersionWithAuthor>> {
                Ok(sqlx::query_as(sql::VERSIONS)
                    .bind(document_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn version_by_name(
                c: &mut $Conn,
                document_id: &str,
                name: &str,
            ) -> Result<Option<Version>> {
                Ok(sqlx::query_as(sql::VERSION_BY_NAME)
                    .bind(document_id)
                    .bind(name)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn insert_version(c: &mut $Conn, v: &Version) -> Result<bool> {
                let done = sqlx::query(sql::INSERT_VERSION)
                    .bind(&v.id)
                    .bind(&v.document_id)
                    .bind(v.seq)
                    .bind(&v.name)
                    .bind(&v.note)
                    .bind(&v.author_id)
                    .bind(v.created_at)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn delete_version(
                c: &mut $Conn,
                document_id: &str,
                id: &str,
            ) -> Result<bool> {
                let done = sqlx::query(sql::DELETE_VERSION)
                    .bind(document_id)
                    .bind(id)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn replace_assembly_refs(
                c: &mut $Conn,
                assembly_id: &str,
                rows: &[AssemblyRefRow],
                at_seq: i64,
            ) -> Result<()> {
                let old = assembly_refs(&mut *c, assembly_id).await?;
                let pin = |r: &AssemblyRefRow| (r.component_id.clone(), r.part_id.clone(), r.seq);
                let old_pins: HashSet<_> = old.iter().map(pin).collect();
                let new_pins: HashSet<_> = rows.iter().map(pin).collect();
                sqlx::query(sql::DELETE_ASSEMBLY_REFS)
                    .bind(assembly_id)
                    .execute(&mut *c)
                    .await?;
                for r in rows {
                    sqlx::query(sql::INSERT_ASSEMBLY_REF)
                        .bind(&r.assembly_id)
                        .bind(&r.component_id)
                        .bind(&r.part_id)
                        .bind(r.seq)
                        .execute(&mut *c)
                        .await?;
                }
                // The history: what ended first (a component re-pinned ends one row and starts
                // another at the same seq), then what started.
                for r in old.iter().filter(|r| !new_pins.contains(&pin(r))) {
                    sqlx::query(sql::CLOSE_ASSEMBLY_REF_HISTORY)
                        .bind(assembly_id)
                        .bind(&r.component_id)
                        .bind(at_seq)
                        .execute(&mut *c)
                        .await?;
                }
                for r in rows.iter().filter(|r| !old_pins.contains(&pin(r))) {
                    sqlx::query(sql::OPEN_ASSEMBLY_REF_HISTORY)
                        .bind(assembly_id)
                        .bind(&r.component_id)
                        .bind(&r.part_id)
                        .bind(r.seq)
                        .bind(at_seq)
                        .execute(&mut *c)
                        .await?;
                }
                Ok(())
            }

            /// `(assembly, seq)` states per statement of [`nested_states`] (two placeholders each).
            const STATES_PER_QUERY: usize = 128;

            pub async fn nested_states(
                c: &mut $Conn,
                states: &[(Id, i64)],
            ) -> Result<Vec<NestedRef>> {
                let mut out = Vec::new();
                for chunk in states.chunks(STATES_PER_QUERY) {
                    let text = sql::states_list(sql::NESTED_STATES, chunk.len());
                    let mut query =
                        sqlx::query_as::<_, NestedRef>(sqlx::AssertSqlSafe(text.as_str()))
                            .persistent(false);
                    for (assembly, seq) in chunk {
                        query = query.bind(assembly).bind(*seq);
                    }
                    out.extend(query.fetch_all(&mut *c).await?);
                }
                // (A row valid at states of two statements comes back from each.)
                let mut seen = HashSet::new();
                out.retain(|r| seen.insert(r.clone()));
                Ok(out)
            }

            pub async fn assembly_refs(
                c: &mut $Conn,
                assembly_id: &str,
            ) -> Result<Vec<AssemblyRefRow>> {
                Ok(sqlx::query_as(sql::ASSEMBLY_REFS)
                    .bind(assembly_id)
                    .fetch_all(c)
                    .await?)
            }

            /// Ids per statement of [`parts_by_ids`] (far below SQLite's and PostgreSQL's limits).
            const IDS_PER_QUERY: usize = 256;

            pub async fn parts_by_ids(c: &mut $Conn, ids: &[Id]) -> Result<Vec<PartRow>> {
                let mut out = Vec::new();
                for chunk in ids.chunks(IDS_PER_QUERY) {
                    let text = sql::in_list(sql::PARTS_BY_IDS, chunk.len());
                    let mut query =
                        sqlx::query_as::<_, PartRow>(sqlx::AssertSqlSafe(text.as_str()))
                            .persistent(false);
                    for id in chunk {
                        query = query.bind(id);
                    }
                    out.extend(query.fetch_all(&mut *c).await?);
                }
                Ok(out)
            }

            pub async fn versions_of(c: &mut $Conn, ids: &[Id]) -> Result<Vec<VersionWithAuthor>> {
                let mut out: Vec<VersionWithAuthor> = Vec::new();
                for chunk in ids.chunks(IDS_PER_QUERY) {
                    let text = sql::in_list(sql::VERSIONS_OF, chunk.len());
                    let mut query =
                        sqlx::query_as::<_, VersionWithAuthor>(sqlx::AssertSqlSafe(text.as_str()))
                            .persistent(false);
                    for id in chunk {
                        query = query.bind(id);
                    }
                    out.extend(query.fetch_all(&mut *c).await?);
                }
                // As `sql::VERSIONS` orders one document's (newest seq, then newest, then id).
                out.sort_by(|a, b| {
                    a.document_id
                        .cmp(&b.document_id)
                        .then(b.seq.cmp(&a.seq))
                        .then(b.created_at.total_cmp(&a.created_at))
                        .then(a.id.cmp(&b.id))
                });
                Ok(out)
            }

            pub async fn refs_to_part(c: &mut $Conn, part_id: &str) -> Result<Vec<AssemblyRefRow>> {
                Ok(sqlx::query_as(sql::REFS_TO_PART)
                    .bind(part_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn assemblies_using(
                c: &mut $Conn,
                part_id: &str,
            ) -> Result<Vec<AssemblyUse>> {
                Ok(sqlx::query_as(sql::ASSEMBLIES_USING)
                    .bind(part_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn assemblies_using_project(
                c: &mut $Conn,
                project_id: &str,
            ) -> Result<Vec<AssemblyUse>> {
                Ok(sqlx::query_as(sql::ASSEMBLIES_USING_PROJECT)
                    .bind(project_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn pinned_before(
                c: &mut $Conn,
                part_id: &str,
                seq: i64,
            ) -> Result<Vec<PinnedComponent>> {
                Ok(sqlx::query_as(sql::PINNED_BEFORE)
                    .bind(part_id)
                    .bind(seq)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn lock_live_document(c: &mut $Conn, id: &str) -> Result<bool> {
                let found: Option<Id> = sqlx::query_scalar(sql::$dialect::LOCK_LIVE_DOCUMENT)
                    .bind(id)
                    .fetch_optional(c)
                    .await?;
                Ok(found.is_some())
            }

            pub async fn lock_accounts(c: &mut $Conn) -> Result<()> {
                sqlx::query(sql::$dialect::LOCK_ACCOUNTS).execute(c).await?;
                Ok(())
            }

            pub async fn try_lock_user(c: &mut $Conn, id: &str) -> Result<bool> {
                let found: Option<Id> = sqlx::query_scalar(sql::$dialect::TRY_LOCK_USER)
                    .bind(id)
                    .fetch_optional(c)
                    .await?;
                Ok(found.is_some())
            }

            pub async fn lock_user(c: &mut $Conn, id: &str) -> Result<bool> {
                let found: Option<Id> = sqlx::query_scalar(sql::$dialect::LOCK_USER)
                    .bind(id)
                    .fetch_optional(c)
                    .await?;
                Ok(found.is_some())
            }

            pub async fn lock_org(c: &mut $Conn, id: &str) -> Result<bool> {
                let found: Option<Id> = sqlx::query_scalar(sql::$dialect::LOCK_ORG)
                    .bind(id)
                    .fetch_optional(c)
                    .await?;
                Ok(found.is_some())
            }

            pub async fn lock_documents(c: &mut $Conn, ids: &[Id]) -> Result<()> {
                // Ascending, each once: chunk after chunk keeps the order over all of them.
                let mut ids: Vec<&Id> = ids.iter().collect();
                ids.sort_unstable();
                ids.dedup();
                for chunk in ids.chunks(IDS_PER_QUERY) {
                    let mut text = sql::in_list(sql::LOCK_DOCUMENTS, chunk.len());
                    text.push_str(sql::$dialect::IN_ID_ORDER_LOCKED);
                    let mut query =
                        sqlx::query(sqlx::AssertSqlSafe(text.as_str())).persistent(false);
                    for id in chunk {
                        query = query.bind(*id);
                    }
                    query.execute(&mut *c).await?;
                }
                Ok(())
            }

            pub async fn snapshot_at_or_before(
                c: &mut $Conn,
                document_id: &str,
                seq: i64,
            ) -> Result<Option<SnapshotRow>> {
                Ok(sqlx::query_as(sql::SNAPSHOT_AT_OR_BEFORE)
                    .bind(document_id)
                    .bind(seq)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn snapshot_row(
                c: &mut $Conn,
                document_id: &str,
                epoch: i64,
                seq: i64,
            ) -> Result<Option<SnapshotRow>> {
                Ok(sqlx::query_as(sql::SNAPSHOT_ROW)
                    .bind(document_id)
                    .bind(epoch)
                    .bind(seq)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn room_lease(c: &mut $Conn, document_id: &str) -> Result<Option<RoomLease>> {
                Ok(sqlx::query_as(sql::ROOM_LEASE)
                    .bind(document_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn register_node(c: &mut $Conn, n: &NodeRow) -> Result<()> {
                sqlx::query(sql::REGISTER_NODE)
                    .bind(&n.node_id)
                    .bind(&n.address)
                    .bind(&n.state)
                    .bind(n.started_at)
                    .bind(n.seen_at)
                    .bind(n.dead_after)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn heartbeat_node(
                c: &mut $Conn,
                node_id: &str,
                now: f64,
                lapsed_before: f64,
            ) -> Result<bool> {
                let done = sqlx::query(sql::HEARTBEAT_NODE)
                    .bind(node_id)
                    .bind(now)
                    .bind(lapsed_before)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn set_node_state(c: &mut $Conn, node_id: &str, state: &str) -> Result<()> {
                sqlx::query(sql::SET_NODE_STATE)
                    .bind(node_id)
                    .bind(state)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn live_nodes(c: &mut $Conn, alive_since: f64) -> Result<Vec<NodeRow>> {
                Ok(sqlx::query_as(sql::LIVE_NODES)
                    .bind(alive_since)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn forget_old_nodes(c: &mut $Conn, before: f64) -> Result<u64> {
                let done = sqlx::query(sql::FORGET_OLD_NODES)
                    .bind(before)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected())
            }

            pub async fn job_lease(c: &mut $Conn, name: &str) -> Result<Option<JobLeaseRow>> {
                Ok(sqlx::query_as(sql::JOB_LEASE)
                    .bind(name)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn insert_job_lease(c: &mut $Conn, name: &str) -> Result<bool> {
                let done = sqlx::query(sql::INSERT_JOB_LEASE)
                    .bind(name)
                    .bind("")
                    .bind(0_i64)
                    .bind(0.0_f64)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn lock_job_lease(c: &mut $Conn, name: &str) -> Result<Option<JobLeaseRow>> {
                Ok(sqlx::query_as(sql::$dialect::LOCK_JOB_LEASE)
                    .bind(name)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn set_job_lease(c: &mut $Conn, row: &JobLeaseRow) -> Result<()> {
                sqlx::query(sql::SET_JOB_LEASE)
                    .bind(&row.name)
                    .bind(&row.node_id)
                    .bind(row.epoch)
                    .bind(row.expires_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn apply_index(
                c: &mut $Conn,
                change: &IndexChange,
                region: Option<&str>,
                now: f64,
            ) -> Result<()> {
                match change {
                    IndexChange::Member { org, user, role } => {
                        let query = match role {
                            Some(role) => sqlx::query(sql::PUT_ACCOUNT_ORG)
                                .bind(user)
                                .bind(org)
                                .bind(role.as_str()),
                            None => sqlx::query(sql::DELETE_ACCOUNT_ORG).bind(user).bind(org),
                        };
                        query.execute(c).await?;
                    }
                    IndexChange::Org { org, name, state } => match (name, state) {
                        (Some(name), Some(state)) => {
                            sqlx::query(sql::PUT_ORG_DIRECTORY)
                                .bind(org)
                                .bind(region)
                                .bind(name)
                                .bind(state.as_str())
                                .bind(now)
                                .execute(c)
                                .await?;
                        }
                        (Some(name), None) => {
                            sqlx::query(sql::SET_ORG_DIRECTORY_NAME)
                                .bind(org)
                                .bind(name)
                                .execute(c)
                                .await?;
                        }
                        (None, Some(state)) => {
                            sqlx::query(sql::SET_ORG_DIRECTORY_STATE)
                                .bind(org)
                                .bind(state.as_str())
                                .execute(c)
                                .await?;
                        }
                        // (The organisation's row first, as [`forget_creating_org`] takes them.)
                        (None, None) => {
                            sqlx::query(sql::DELETE_ORG_DIRECTORY)
                                .bind(org)
                                .execute(&mut *c)
                                .await?;
                            sqlx::query(sql::DELETE_ACCOUNT_ORGS_OF_ORG)
                                .bind(org)
                                .execute(c)
                                .await?;
                        }
                    },
                    IndexChange::AccountRegion { .. } => {}
                }
                Ok(())
            }

            pub async fn member_org_region(
                c: &mut $Conn,
                user_id: &str,
                org_id: &str,
            ) -> Result<Option<String>> {
                let region: Option<Option<String>> = sqlx::query_scalar(sql::MEMBER_ORG_REGION)
                    .bind(user_id)
                    .bind(org_id)
                    .fetch_optional(c)
                    .await?;
                Ok(region.flatten())
            }

            pub async fn account_regions(c: &mut $Conn, user_id: &str) -> Result<Vec<String>> {
                Ok(sqlx::query_scalar(sql::ACCOUNT_REGIONS)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn directory_orgs(c: &mut $Conn, user_id: &str) -> Result<Vec<DirectoryOrg>> {
                Ok(sqlx::query_as(sql::DIRECTORY_ORGS)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn creating_orgs(
                c: &mut $Conn,
                region: &str,
                before: f64,
                after: &str,
                limit: i64,
            ) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::CREATING_ORGS)
                    .bind(region)
                    .bind(before)
                    .bind(after)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn add_account_region(
                c: &mut $Conn,
                user_id: &str,
                region: &str,
            ) -> Result<()> {
                sqlx::query(sql::INSERT_ACCOUNT_REGION)
                    .bind(user_id)
                    .bind(region)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn lock_region_cursor(c: &mut $Conn, region: &str) -> Result<bool> {
                let found: Option<String> = sqlx::query_scalar(sql::$dialect::LOCK_REGION_CURSOR)
                    .bind(region)
                    .fetch_optional(c)
                    .await?;
                Ok(found.is_some())
            }

            pub async fn insert_directory_events(
                c: &mut $Conn,
                region: Option<&str>,
                events: &[(&str, String)],
                now: f64,
            ) -> Result<()> {
                let added = sqlx::query(sql::$dialect::INSERT_DIRECTORY_EVENTS)
                    .bind(region)
                    .bind(now)
                    .bind(serde_json::to_string(events)?)
                    .execute(c)
                    .await?;
                // (Without the lock's row nothing would be inserted, and nothing said.)
                anyhow::ensure!(
                    added.rows_affected() == u64::try_from(events.len())?,
                    "the directory's events were not all written: is the row `directory_events` \
                     of `server_locks` there?"
                );
                Ok(())
            }

            pub async fn activate_org(c: &mut $Conn, org_id: &str) -> Result<()> {
                sqlx::query(sql::ACTIVATE_ORG)
                    .bind(org_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn forget_creating_org(c: &mut $Conn, org_id: &str) -> Result<()> {
                let removed = sqlx::query(sql::DELETE_CREATING_ORG)
                    .bind(org_id)
                    .execute(&mut *c)
                    .await?
                    .rows_affected();
                if removed > 0 {
                    sqlx::query(sql::DELETE_ACCOUNT_ORGS_OF_ORG)
                        .bind(org_id)
                        .execute(c)
                        .await?;
                }
                Ok(())
            }

            pub async fn free_address_of_other_copies(
                c: &mut $Conn,
                user_id: &str,
                email: &str,
            ) -> Result<()> {
                sqlx::query(sql::FREE_COPY_ADDRESS)
                    .bind(user_id)
                    .bind(email)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn update_user_copy(c: &mut $Conn, u: &User) -> Result<()> {
                sqlx::query(sql::UPDATE_USER_COPY)
                    .bind(&u.id)
                    .bind(&u.email)
                    .bind(&u.name)
                    .bind(u.disabled)
                    .bind(u.deleted_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn empty_user_copy(
                c: &mut $Conn,
                id: &str,
                email: &str,
                name: &str,
                now: f64,
            ) -> Result<()> {
                sqlx::query(sql::ERASE_USER)
                    .bind(id)
                    .bind(email)
                    .bind(name)
                    .bind(false)
                    .bind(true)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn directory_events_after(
                c: &mut $Conn,
                after: i64,
                limit: i64,
            ) -> Result<DirectoryEvents> {
                let rows: Vec<crate::store::shared::EventRead> =
                    sqlx::query_as(sql::$dialect::DIRECTORY_EVENTS_AFTER)
                        .bind(after)
                        .bind(limit)
                        .fetch_all(c)
                        .await?;
                let given = rows.first().map_or(0, |row| row.0);
                let events = rows
                    .into_iter()
                    .filter_map(|(_, id, region, kind, payload, created_at)| {
                        Some(DirectoryEventRow {
                            id: id?,
                            region,
                            kind: kind?,
                            payload: payload?,
                            created_at: created_at?,
                        })
                    })
                    .collect();
                Ok(DirectoryEvents { given, events })
            }

            pub async fn set_region_cursor(
                c: &mut $Conn,
                region: &str,
                last_id: i64,
                now: f64,
            ) -> Result<()> {
                sqlx::query(sql::SET_REGION_CURSOR)
                    .bind(region)
                    .bind(last_id)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn prune_directory_events(
                c: &mut $Conn,
                before: f64,
                limit: i64,
            ) -> Result<u64> {
                Ok(sqlx::query(sql::PRUNE_DIRECTORY_EVENTS)
                    .bind(before)
                    .bind(limit)
                    .execute(c)
                    .await?
                    .rows_affected())
            }

            pub async fn orgs_owned_alone_indexed(
                c: &mut $Conn,
                user_id: &str,
            ) -> Result<Vec<OwnedOrg>> {
                Ok(sqlx::query_as(sql::ORGS_OWNED_ALONE_INDEXED)
                    .bind(user_id)
                    .bind("owner")
                    .fetch_all(c)
                    .await?)
            }

            pub async fn directory_cursor(c: &mut $Conn, region: &str) -> Result<Option<i64>> {
                Ok(sqlx::query_scalar(sql::DIRECTORY_CURSOR)
                    .bind(region)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn move_directory_cursor(
                c: &mut $Conn,
                region: &str,
                from: i64,
                to: i64,
            ) -> Result<bool> {
                let done = sqlx::query(sql::MOVE_DIRECTORY_CURSOR)
                    .bind(region)
                    .bind(from)
                    .bind(to)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn next_owner(c: &mut $Conn, org_id: &str) -> Result<Option<Id>> {
                Ok(sqlx::query_scalar(sql::NEXT_OWNER)
                    .bind(org_id)
                    .bind("admin")
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn put_user_copy(c: &mut $Conn, u: &User) -> Result<()> {
                // (A copy says nothing of being an admin or of a confirmed address: `false`.)
                sqlx::query(sql::INSERT_USER_COPY)
                    .bind(&u.id)
                    .bind(&u.email)
                    .bind(&u.name)
                    .bind(false)
                    .bind(u.disabled)
                    .bind(u.created_at)
                    .bind(u.deleted_at)
                    .execute(&mut *c)
                    .await?;
                sqlx::query(sql::UPDATE_USER_COPY)
                    .bind(&u.id)
                    .bind(&u.email)
                    .bind(&u.name)
                    .bind(u.disabled)
                    .bind(u.deleted_at)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn outbox_after(
                c: &mut $Conn,
                kinds: &[&str],
                after: i64,
                limit: i64,
            ) -> Result<Vec<OutboxRow>> {
                if kinds.is_empty() {
                    return Ok(Vec::new());
                }
                let text = sql::outbox_after(kinds.len());
                let mut query = sqlx::query_as::<_, OutboxRow>(sqlx::AssertSqlSafe(text.as_str()))
                    .persistent(false);
                for kind in kinds {
                    query = query.bind(*kind);
                }
                Ok(query.bind(after).bind(limit).fetch_all(c).await?)
            }

            pub async fn insert_outbox(c: &mut $Conn, row: &NewOutboxRow) -> Result<bool> {
                let done = sqlx::query(sql::INSERT_OUTBOX)
                    .bind(row.created_at)
                    .bind(&row.org_id)
                    .bind(row.kind)
                    .bind(&row.payload)
                    .bind(row.source_id)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn delete_outbox(c: &mut $Conn, ids: &[i64]) -> Result<u64> {
                let mut removed = 0;
                for chunk in ids.chunks(IDS_PER_QUERY) {
                    let text = sql::in_list(sql::DELETE_OUTBOX, chunk.len());
                    let mut query =
                        sqlx::query(sqlx::AssertSqlSafe(text.as_str())).persistent(false);
                    for id in chunk {
                        query = query.bind(*id);
                    }
                    removed += query.execute(&mut *c).await?.rows_affected();
                }
                Ok(removed)
            }

            pub async fn release_job_leases(c: &mut $Conn, node_id: &str) -> Result<()> {
                sqlx::query(sql::RELEASE_JOB_LEASES)
                    .bind(node_id)
                    .bind("")
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn node(c: &mut $Conn, node_id: &str) -> Result<Option<NodeRow>> {
                Ok(sqlx::query_as(sql::NODE)
                    .bind(node_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn lock_room_lease(c: &mut $Conn, document_id: &str) -> Result<Option<i64>> {
                Ok(sqlx::query_scalar(sql::$dialect::LOCK_ROOM_LEASE)
                    .bind(document_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn lock_room_lease_row(
                c: &mut $Conn,
                document_id: &str,
            ) -> Result<Option<RoomLease>> {
                Ok(sqlx::query_as(sql::$dialect::LOCK_ROOM_LEASE_ROW)
                    .bind(document_id)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn release_room_lease(
                c: &mut $Conn,
                document_id: &str,
                node_id: &str,
                epoch: i64,
            ) -> Result<bool> {
                let done = sqlx::query(sql::RELEASE_ROOM_LEASE)
                    .bind(document_id)
                    .bind(node_id)
                    .bind(epoch)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn insert_room_lease(c: &mut $Conn, l: &RoomLease) -> Result<bool> {
                let done = sqlx::query(sql::INSERT_ROOM_LEASE)
                    .bind(&l.document_id)
                    .bind(&l.node_id)
                    .bind(l.epoch)
                    .bind(l.expires_at)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn take_room_lease(
                c: &mut $Conn,
                document_id: &str,
                node_id: &str,
                expires_at: f64,
            ) -> Result<Option<i64>> {
                Ok(sqlx::query_scalar(sql::TAKE_ROOM_LEASE)
                    .bind(document_id)
                    .bind(node_id)
                    .bind(expires_at)
                    .fetch_optional(c)
                    .await?)
            }

            pub async fn orgs_owned_alone(c: &mut $Conn, user_id: &str) -> Result<Vec<Org>> {
                Ok(sqlx::query_as(sql::ORGS_OWNED_ALONE)
                    .bind(user_id)
                    .bind("owner")
                    .fetch_all(c)
                    .await?)
            }

            pub async fn active_admin_count(c: &mut $Conn) -> Result<u64> {
                let n: i64 = sqlx::query_scalar(sql::ACTIVE_ADMIN_COUNT)
                    .bind(true)
                    .bind(false)
                    .fetch_one(c)
                    .await?;
                Ok(u64::try_from(n)?)
            }

            pub async fn other_active_user_count(c: &mut $Conn, user_id: &str) -> Result<u64> {
                let n: i64 = sqlx::query_scalar(sql::OTHER_ACTIVE_USER_COUNT)
                    .bind(user_id)
                    .bind(false)
                    .fetch_one(c)
                    .await?;
                Ok(u64::try_from(n)?)
            }

            pub async fn user_org_ids(c: &mut $Conn, user_id: &str) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::USER_ORG_IDS)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn remove_memberships(c: &mut $Conn, id: &str) -> Result<Vec<Id>> {
                let mut orgs: Vec<Id> = sqlx::query_scalar(sql::DELETE_USER_ORG_MEMBERS)
                    .bind(id)
                    .fetch_all(&mut *c)
                    .await?;
                orgs.sort();
                sqlx::query(sql::DELETE_USER_PROJECT_MEMBERS)
                    .bind(id)
                    .execute(c)
                    .await?;
                Ok(orgs)
            }

            pub async fn empty_account(
                c: &mut $Conn,
                id: &str,
                email: &str,
                name: &str,
                now: f64,
            ) -> Result<()> {
                for statement in [
                    sql::DELETE_USER_SESSIONS,
                    sql::DELETE_ALL_USER_IDENTITIES,
                    sql::DELETE_USER_LOGIN_CODES,
                    sql::DELETE_USER_PASSWORD_RESETS,
                    sql::DELETE_USER_SIGN_IN_NETWORKS,
                ] {
                    sqlx::query(statement).bind(id).execute(&mut *c).await?;
                }
                sqlx::query(sql::ERASE_USER)
                    .bind(id)
                    .bind(email)
                    .bind(name)
                    .bind(false)
                    .bind(true)
                    .bind(now)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn add_rate_count(
                c: &mut $Conn,
                kind: &str,
                key: &str,
                bucket: i64,
            ) -> Result<()> {
                sqlx::query(sql::ADD_RATE_COUNT)
                    .bind(kind)
                    .bind(key)
                    .bind(bucket)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn rate_buckets(
                c: &mut $Conn,
                kind: &str,
                key: &str,
                from_bucket: i64,
            ) -> Result<Vec<(i64, i64)>> {
                Ok(sqlx::query_as(sql::RATE_BUCKETS)
                    .bind(kind)
                    .bind(key)
                    .bind(from_bucket)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn take_back_rate_count(
                c: &mut $Conn,
                kind: &str,
                key: &str,
                bucket: i64,
            ) -> Result<()> {
                sqlx::query(sql::TAKE_BACK_RATE_COUNT)
                    .bind(kind)
                    .bind(key)
                    .bind(bucket)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn delete_rate_key(c: &mut $Conn, kind: &str, key: &str) -> Result<u64> {
                let done = sqlx::query(sql::DELETE_RATE_KEY)
                    .bind(kind)
                    .bind(key)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected())
            }

            pub async fn rate_total(c: &mut $Conn, kind: &str, from_bucket: i64) -> Result<i64> {
                Ok(sqlx::query_scalar(sql::RATE_TOTAL)
                    .bind(kind)
                    .bind(from_bucket)
                    .fetch_one(c)
                    .await?)
            }

            pub async fn sweep_rate_counts(
                c: &mut $Conn,
                kind: &str,
                before_bucket: i64,
            ) -> Result<u64> {
                let done = sqlx::query(sql::SWEEP_RATE_COUNTS)
                    .bind(kind)
                    .bind(before_bucket)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected())
            }

            pub async fn rate_count_rows(c: &mut $Conn) -> Result<u64> {
                let n: i64 = sqlx::query_scalar(sql::RATE_COUNT_ROWS)
                    .fetch_one(c)
                    .await?;
                Ok(u64::try_from(n)?)
            }

            pub async fn count_failed_sign_in(
                c: &mut $Conn,
                user_id: &str,
                max: i64,
            ) -> Result<bool> {
                let done = sqlx::query(sql::COUNT_FAILED_SIGN_IN)
                    .bind(user_id)
                    .bind(max)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected() == 1)
            }

            pub async fn clear_failed_sign_ins(c: &mut $Conn, user_id: &str) -> Result<()> {
                sqlx::query(sql::CLEAR_FAILED_SIGN_INS)
                    .bind(user_id)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn failed_sign_ins(c: &mut $Conn, user_id: &str) -> Result<i64> {
                let n: Option<i64> = sqlx::query_scalar(sql::FAILED_SIGN_INS)
                    .bind(user_id)
                    .fetch_optional(c)
                    .await?;
                Ok(n.unwrap_or(0))
            }

            pub async fn remember_sign_in_network(
                c: &mut $Conn,
                user_id: &str,
                network: &str,
                now: f64,
                keep: i64,
                forget_before: f64,
            ) -> Result<()> {
                sqlx::query(sql::REMEMBER_SIGN_IN_NETWORK)
                    .bind(user_id)
                    .bind(network)
                    .bind(now)
                    .execute(&mut *c)
                    .await?;
                sqlx::query(sql::FORGET_USER_NETWORKS_BEFORE)
                    .bind(user_id)
                    .bind(forget_before)
                    .execute(&mut *c)
                    .await?;
                sqlx::query(sql::KEEP_RECENT_NETWORKS)
                    .bind(user_id)
                    .bind(keep)
                    .execute(c)
                    .await?;
                Ok(())
            }

            pub async fn sign_in_network_known(
                c: &mut $Conn,
                user_id: &str,
                network: &str,
                since: f64,
            ) -> Result<bool> {
                let n: i64 = sqlx::query_scalar(sql::SIGN_IN_NETWORK_KNOWN)
                    .bind(user_id)
                    .bind(network)
                    .bind(since)
                    .fetch_one(c)
                    .await?;
                Ok(n > 0)
            }

            pub async fn forget_sign_in_networks(c: &mut $Conn, before: f64) -> Result<u64> {
                let done = sqlx::query(sql::FORGET_SIGN_IN_NETWORKS)
                    .bind(before)
                    .execute(c)
                    .await?;
                Ok(done.rows_affected())
            }

            pub async fn org_document_ids(c: &mut $Conn, org_id: &str) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::ORG_DOCUMENT_IDS)
                    .bind(org_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn org_member_ids(c: &mut $Conn, org_id: &str) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::ORG_MEMBER_IDS)
                    .bind(org_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn org_view_only_ids(
                c: &mut $Conn,
                org_id: &str,
                project_id: &str,
            ) -> Result<Vec<Id>> {
                Ok(sqlx::query_scalar(sql::ORG_VIEW_ONLY_IDS)
                    .bind(org_id)
                    .bind(project_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn user_memberships(c: &mut $Conn, user_id: &str) -> Result<Vec<Membership>> {
                Ok(sqlx::query_as(sql::USER_MEMBERSHIPS)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn user_project_roles(
                c: &mut $Conn,
                user_id: &str,
            ) -> Result<Vec<ProjectWithRole>> {
                Ok(sqlx::query_as(sql::USER_PROJECT_ROLES)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn user_sessions(c: &mut $Conn, user_id: &str) -> Result<Vec<Session>> {
                Ok(sqlx::query_as(sql::USER_SESSIONS)
                    .bind(user_id)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn changes_by_author(
                c: &mut $Conn,
                user_id: &str,
                after_document: &str,
                after_seq: i64,
                limit: i64,
            ) -> Result<Vec<AuthoredChange>> {
                Ok(sqlx::query_as(sql::CHANGES_BY_AUTHOR)
                    .bind(user_id)
                    .bind(after_document)
                    .bind(after_seq)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }

            pub async fn versions_by_author(
                c: &mut $Conn,
                user_id: &str,
                after: &str,
                limit: i64,
            ) -> Result<Vec<Version>> {
                Ok(sqlx::query_as(sql::VERSIONS_BY_AUTHOR)
                    .bind(user_id)
                    .bind(after)
                    .bind(limit)
                    .fetch_all(c)
                    .await?)
            }
        }
    };
}

pub(super) use store_impl;
