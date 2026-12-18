//! The extension's access to the database: its own tables, in the server's database.
//!
//! An extension reads [`crate::AppState::ext_db`] for a handle ([`ExtDb`]) and writes SQL of its
//! own with `$1, $2, ...` placeholders, which the same text serves on both databases. Values go in
//! and out as [`Value`]s: a `Real` that is not finite and a `Text` holding the zero character are
//! refused before the database sees them. What the database says about a failed statement is
//! returned as it is, but the statement's arguments are never put in an error.
//!
//! Two ways in:
//!
//! - [`ExtDb::begin`] opens a transaction of the extension's own (on SQLite the one writer, with
//!   the same re-entrancy guard as the server's: a task that already holds a transaction and asks
//!   for another is refused; it passes the one it holds on, see [`crate::store::Tx::ext`]);
//! - [`crate::store::Tx::ext`] is the server's own transaction as an [`ExtConn`], so that an
//!   extension's rows commit or roll back with the server's change (a job's fenced write, say; no
//!   hook of the server runs inside a transaction of its own). The extension's connection has no
//!   savepoint of its own.
//!
//! [`ExtDb::fetch_all`] and [`ExtDb::fetch_optional`] read without a transaction.

use std::fmt;

use anyhow::{anyhow, bail};
use async_trait::async_trait;
use sqlx::Postgres;
use sqlx::postgres::{PgArgumentBuffer, PgTypeInfo};

use crate::ext::{Dialect, Scope};
use crate::store::{PgStore, PgTx, SqliteStore, SqliteTx};

type Result<T> = anyhow::Result<T>;

/// One value, as an extension's statement binds it or reads it.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Real(f64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Value {
    /// Refuses what the server never stores: NaN, infinity and the zero character.
    fn check(&self) -> Result<()> {
        match self {
            Self::Real(x) if !x.is_finite() => bail!("a Real argument must be finite"),
            Self::Text(t) if t.contains('\0') => bail!("a Text argument holds the zero character"),
            _ => Ok(()),
        }
    }
}

fn check_all(args: &[Value]) -> Result<()> {
    args.iter().try_for_each(Value::check)
}

/// One row of a result: its columns by name.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    columns: Vec<(String, Value)>,
}

impl Row {
    /// The value of a column (`None`: no such column).
    pub fn get(&self, column: &str) -> Option<&Value> {
        self.columns
            .iter()
            .find(|(n, _)| n == column)
            .map(|(_, v)| v)
    }

    fn need(&self, column: &str) -> Result<&Value> {
        self.get(column)
            .ok_or_else(|| anyhow!("the row has no column {column:?}"))
    }

    fn wrong(column: &str, wanted: &str) -> anyhow::Error {
        anyhow!("the column {column:?} is not {wanted}")
    }

    pub fn int(&self, column: &str) -> Result<i64> {
        match self.need(column)? {
            Value::Int(n) => Ok(*n),
            _ => Err(Self::wrong(column, "an integer")),
        }
    }

    pub fn real(&self, column: &str) -> Result<f64> {
        match self.need(column)? {
            Value::Real(x) => Ok(*x),
            _ => Err(Self::wrong(column, "a real number")),
        }
    }

    pub fn text(&self, column: &str) -> Result<&str> {
        match self.need(column)? {
            Value::Text(t) => Ok(t),
            _ => Err(Self::wrong(column, "text")),
        }
    }

    /// Text, or `None` for `NULL`.
    pub fn opt_text(&self, column: &str) -> Result<Option<&str>> {
        match self.need(column)? {
            Value::Text(t) => Ok(Some(t)),
            Value::Null => Ok(None),
            _ => Err(Self::wrong(column, "text or null")),
        }
    }

    /// A boolean: stored as one (PostgreSQL) or as 0 or 1 (SQLite).
    pub fn bool(&self, column: &str) -> Result<bool> {
        match self.need(column)? {
            Value::Bool(b) => Ok(*b),
            Value::Int(0) => Ok(false),
            Value::Int(1) => Ok(true),
            _ => Err(Self::wrong(column, "a boolean")),
        }
    }

    pub fn bytes(&self, column: &str) -> Result<&[u8]> {
        match self.need(column)? {
            Value::Bytes(b) => Ok(b),
            _ => Err(Self::wrong(column, "bytes")),
        }
    }
}

/// Statements on a connection: the extension's transaction, the server's own transaction
/// ([`crate::store::Tx::ext`]) or a savepoint.
#[async_trait]
pub trait ExtConn: Send {
    /// The database this runs on.
    fn dialect(&self) -> Dialect;

    /// Runs a statement; answers the rows it changed. `args` bind in order to `$1, $2, ...`.
    async fn execute(&mut self, sql: &str, args: &[Value]) -> Result<u64>;

    /// Runs a query; answers every row.
    async fn fetch_all(&mut self, sql: &str, args: &[Value]) -> Result<Vec<Row>>;

    /// Runs a query; answers its first row, if any.
    async fn fetch_optional(&mut self, sql: &str, args: &[Value]) -> Result<Option<Row>>;
}

/// A transaction of the extension's own ([`ExtDb::begin`]). Dropping it rolls it back.
#[async_trait]
pub trait ExtTx: ExtConn {
    async fn commit(self: Box<Self>) -> Result<()>;
    async fn rollback(self: Box<Self>) -> Result<()>;
}

/// Which database an [`ExtDb`] is on.
#[derive(Clone)]
pub(crate) enum Backend {
    Sqlite(SqliteStore),
    Postgres(PgStore),
}

/// The extension's handle on the server's database. Cloning is cheap.
#[derive(Clone)]
pub struct ExtDb {
    backend: Backend,
    scope: Scope,
}

impl fmt::Debug for ExtDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtDb")
            .field("dialect", &self.dialect())
            .field("scope", &self.scope)
            .finish()
    }
}

impl ExtDb {
    /// The handle for the directory scope (the default; see [`ExtDb::with_scope`]).
    pub(crate) fn new(backend: Backend) -> Self {
        Self {
            backend,
            scope: Scope::Directory,
        }
    }

    pub fn dialect(&self) -> Dialect {
        match self.backend {
            Backend::Sqlite(_) => Dialect::Sqlite,
            Backend::Postgres(_) => Dialect::Postgres,
        }
    }

    /// The scope this handle was asked for. (Until the directory and the regions are separate
    /// databases, every scope is the one database.)
    pub fn scope(&self) -> Scope {
        self.scope
    }

    #[must_use]
    pub fn with_scope(self, scope: Scope) -> Self {
        Self { scope, ..self }
    }

    /// Opens a transaction. On SQLite it waits while another write transaction is open, and is
    /// refused ("use savepoint()") when the calling task already holds one.
    pub async fn begin(&self) -> Result<Box<dyn ExtTx>> {
        Ok(match &self.backend {
            Backend::Sqlite(s) => Box::new(s.begin_tx().await?),
            Backend::Postgres(s) => Box::new(s.begin_tx().await?),
        })
    }

    /// [`ExtConn::fetch_all`] on a reader, outside any transaction.
    pub async fn fetch_all(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        check_all(args)?;
        match &self.backend {
            Backend::Sqlite(s) => sqlite::fetch_all(&mut *s.reader().await?, sql, args).await,
            Backend::Postgres(s) => pg::fetch_all(&mut *s.reader().await?, sql, args).await,
        }
    }

    /// [`ExtConn::fetch_optional`] on a reader, outside any transaction.
    pub async fn fetch_optional(&self, sql: &str, args: &[Value]) -> Result<Option<Row>> {
        check_all(args)?;
        match &self.backend {
            Backend::Sqlite(s) => sqlite::fetch_optional(&mut *s.reader().await?, sql, args).await,
            Backend::Postgres(s) => pg::fetch_optional(&mut *s.reader().await?, sql, args).await,
        }
    }
}

/// The statement text. (Written by the extension, never by a client: see the module
/// documentation.)
fn text(sql: &str) -> sqlx::AssertSqlSafe<String> {
    sqlx::AssertSqlSafe(sql.to_owned())
}

mod sqlite {
    use super::{Result, Row, Value, check_all, text};
    use sqlx::{Row as _, SqliteConnection, TypeInfo as _, ValueRef as _};

    fn bind<'q>(
        mut q: sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>,
        args: &'q [Value],
    ) -> sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments> {
        for a in args {
            q = match a {
                Value::Null => q.bind(None::<i64>),
                Value::Bool(b) => q.bind(*b),
                Value::Int(n) => q.bind(*n),
                Value::Real(x) => q.bind(*x),
                Value::Text(t) => q.bind(t.as_str()),
                Value::Bytes(b) => q.bind(b.as_slice()),
            };
        }
        q
    }

    pub async fn execute(c: &mut SqliteConnection, sql: &str, args: &[Value]) -> Result<u64> {
        check_all(args)?;
        Ok(bind(sqlx::query(text(sql)), args)
            .execute(c)
            .await?
            .rows_affected())
    }

    pub async fn fetch_all(
        c: &mut SqliteConnection,
        sql: &str,
        args: &[Value],
    ) -> Result<Vec<Row>> {
        check_all(args)?;
        let rows = bind(sqlx::query(text(sql)), args).fetch_all(c).await?;
        rows.iter().map(decode).collect()
    }

    /// The first row only: the rest are not read.
    pub async fn fetch_optional(
        c: &mut SqliteConnection,
        sql: &str,
        args: &[Value],
    ) -> Result<Option<Row>> {
        check_all(args)?;
        let row = bind(sqlx::query(text(sql)), args).fetch_optional(c).await?;
        row.as_ref().map(decode).transpose()
    }

    fn decode(row: &sqlx::sqlite::SqliteRow) -> Result<Row> {
        let mut columns = Vec::with_capacity(row.len());
        for (i, column) in row.columns().iter().enumerate() {
            let raw = row.try_get_raw(i)?;
            let value = if raw.is_null() {
                Value::Null
            } else {
                match raw.type_info().name() {
                    "INTEGER" | "BOOLEAN" | "INT8" => Value::Int(row.try_get(i)?),
                    "REAL" => Value::Real(row.try_get(i)?),
                    "TEXT" => Value::Text(row.try_get(i)?),
                    "BLOB" => Value::Bytes(row.try_get(i)?),
                    other => anyhow::bail!(
                        "the column {:?} has a type ({other}) this cannot read",
                        sqlx::Column::name(column)
                    ),
                }
            };
            columns.push((sqlx::Column::name(column).to_owned(), value));
        }
        Ok(Row { columns })
    }
}

mod pg {
    use super::{PgNull, Result, Row, Value, check_all, text};
    use sqlx::{PgConnection, Row as _, TypeInfo as _, ValueRef as _};

    fn bind<'q>(
        mut q: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
        args: &'q [Value],
    ) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
        for a in args {
            q = match a {
                Value::Null => q.bind(PgNull),
                Value::Bool(b) => q.bind(*b),
                Value::Int(n) => q.bind(*n),
                Value::Real(x) => q.bind(*x),
                Value::Text(t) => q.bind(t.as_str()),
                Value::Bytes(b) => q.bind(b.as_slice()),
            };
        }
        q
    }

    pub async fn execute(c: &mut PgConnection, sql: &str, args: &[Value]) -> Result<u64> {
        check_all(args)?;
        Ok(bind(sqlx::query(text(sql)), args)
            .execute(c)
            .await?
            .rows_affected())
    }

    pub async fn fetch_all(c: &mut PgConnection, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        check_all(args)?;
        let rows = bind(sqlx::query(text(sql)), args).fetch_all(c).await?;
        rows.iter().map(decode).collect()
    }

    /// The first row only: the rest are not read.
    pub async fn fetch_optional(
        c: &mut PgConnection,
        sql: &str,
        args: &[Value],
    ) -> Result<Option<Row>> {
        check_all(args)?;
        let row = bind(sqlx::query(text(sql)), args).fetch_optional(c).await?;
        row.as_ref().map(decode).transpose()
    }

    fn decode(row: &sqlx::postgres::PgRow) -> Result<Row> {
        let mut columns = Vec::with_capacity(row.len());
        for (i, column) in row.columns().iter().enumerate() {
            let name = sqlx::Column::name(column).to_owned();
            let raw = row.try_get_raw(i)?;
            let value = if raw.is_null() {
                Value::Null
            } else {
                match raw.type_info().name() {
                    "BOOL" => Value::Bool(row.try_get(i)?),
                    "INT2" => Value::Int(i64::from(row.try_get::<i16, _>(i)?)),
                    "INT4" => Value::Int(i64::from(row.try_get::<i32, _>(i)?)),
                    "INT8" => Value::Int(row.try_get(i)?),
                    "FLOAT4" => Value::Real(f64::from(row.try_get::<f32, _>(i)?)),
                    "FLOAT8" => Value::Real(row.try_get(i)?),
                    "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" => Value::Text(row.try_get(i)?),
                    "BYTEA" => Value::Bytes(row.try_get(i)?),
                    other => {
                        anyhow::bail!("the column {name:?} has a type ({other}) this cannot read")
                    }
                }
            };
            columns.push((name, value));
        }
        Ok(Row { columns })
    }
}

/// A `NULL` of no declared type: the server takes the type from where it is used (a typed
/// `None` would be refused in a column of another type).
struct PgNull;

impl sqlx::Type<Postgres> for PgNull {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_oid(sqlx::postgres::types::Oid(0))
    }
}

impl sqlx::Encode<'_, Postgres> for PgNull {
    fn encode_by_ref(
        &self,
        _buf: &mut PgArgumentBuffer,
    ) -> std::result::Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
        Ok(sqlx::encode::IsNull::Yes)
    }
}

macro_rules! ext_conn {
    ($Tx:ident, $dialect:expr, $module:ident) => {
        #[async_trait]
        impl ExtConn for $Tx<'_> {
            fn dialect(&self) -> Dialect {
                $dialect
            }

            async fn execute(&mut self, sql: &str, args: &[Value]) -> Result<u64> {
                $module::execute(self.conn(), sql, args).await
            }

            async fn fetch_all(&mut self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
                $module::fetch_all(self.conn(), sql, args).await
            }

            async fn fetch_optional(&mut self, sql: &str, args: &[Value]) -> Result<Option<Row>> {
                $module::fetch_optional(self.conn(), sql, args).await
            }
        }

        #[async_trait]
        impl ExtTx for $Tx<'static> {
            async fn commit(self: Box<Self>) -> Result<()> {
                (*self).commit_tx().await
            }

            async fn rollback(self: Box<Self>) -> Result<()> {
                (*self).rollback_tx().await
            }
        }
    };
}

ext_conn!(SqliteTx, Dialect::Sqlite, sqlite);
ext_conn!(PgTx, Dialect::Postgres, pg);
