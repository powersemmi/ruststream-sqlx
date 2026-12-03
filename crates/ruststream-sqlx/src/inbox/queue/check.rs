//! The startup check of a subscription: the server's version where its dialect asks for one, and
//! each of its statements prepared.

use std::sync::Arc;

use ruststream_sqlx_dialect::{ClaimShape, StatementError, TableSpec};
use sqlx::Pool;

use crate::inbox::FormDialect;
use crate::inbox::broker::Shared;
use crate::inbox::database::QueueDatabase;
use crate::inbox::engine::{Prepared, intern};
use crate::inbox::error::SqlxBrokerError;
#[cfg(feature = "testing")]
use crate::inbox::testing::{cancelled, off_clock};

/// Why the startup check failed: no connection, a version the server did not report, a server
/// the dialect refuses, or a statement the server refused.
pub(super) enum Unchecked {
    Acquire(sqlx::Error),
    Version(&'static str, sqlx::Error),
    Server(StatementError),
    Statement(&'static str, sqlx::Error),
}

impl Unchecked {
    /// The error of the subscription `name` to `table`, read as `row`.
    pub(super) fn named(self, name: &str, table: &str, row: &'static str) -> SqlxBrokerError {
        let (subscription, table) = (name.to_owned(), table.to_owned());
        match self {
            Self::Acquire(source) => SqlxBrokerError::Sqlx {
                subscription,
                table,
                row,
                statement: "acquire",
                source: Box::new(source),
            },
            Self::Version(statement, source) => SqlxBrokerError::Sqlx {
                subscription,
                table,
                row,
                statement,
                source: Box::new(source),
            },
            Self::Server(StatementError::ServerTooOld {
                server, required, ..
            }) => SqlxBrokerError::ServerTooOld {
                subscription,
                table,
                row,
                server,
                required,
            },
            Self::Server(source) => SqlxBrokerError::Dialect {
                subscription,
                table,
                row,
                source,
            },
            Self::Statement(statement, source) => SqlxBrokerError::Schema {
                subscription,
                table,
                row,
                statement,
                source: Box::new(source),
            },
        }
    }
}

/// The startup check: on one connection of the pool, the server's version where the dialect `form`
/// shows asks for it, then each of `prepared`'s statements prepared, off a paused clock where the
/// connection runs in process. The claim the crate builds in `claim`'s shape is built again for
/// the server that answered, and the statements come back with it.
pub(super) async fn check<DB: QueueDatabase>(
    shared: &Arc<Shared<DB>>,
    form: &FormDialect,
    spec: &TableSpec<'static>,
    claim: Option<ClaimShape>,
    prepared: &Prepared,
) -> Result<Prepared, Unchecked> {
    #[cfg(feature = "testing")]
    if shared.harness.in_process() {
        let shared = Arc::clone(shared);
        let form = form.clone();
        let (spec, prepared) = (*spec, *prepared);
        return off_clock(
            async move { verify(&shared.pool, &form, &spec, claim, &prepared).await },
        )
        .await
        .unwrap_or_else(|| Err(Unchecked::Acquire(cancelled())));
    }
    verify(&shared.pool, form, spec, claim, prepared).await
}

/// Checks the server's version against the floor for `spec` of the dialect `form` shows, where
/// the dialect has one, and builds the claim in `claim`'s shape for that server; then prepares
/// each of `prepared`'s statements, on one connection of `pool`.
async fn verify<DB: QueueDatabase>(
    pool: &Pool<DB>,
    form: &FormDialect,
    spec: &TableSpec<'_>,
    claim: Option<ClaimShape>,
    prepared: &Prepared,
) -> Result<Prepared, Unchecked> {
    let mut prepared = *prepared;
    let dialect = form.dialect();
    let mut conn = pool.acquire().await.map_err(Unchecked::Acquire)?;
    if let Some(query) = dialect.server_version() {
        let version = DB::fetch_text(&mut conn, query)
            .await
            .map_err(|source| Unchecked::Version(query, source))?;
        dialect
            .check_server(spec, &version)
            .map_err(Unchecked::Server)?;
        if let Some(shape) = claim {
            let statement = form
                .claim_on(spec, shape, &version)
                .map_err(Unchecked::Server)?;
            prepared.claim = Some(intern(&statement));
        }
    }
    for statement in prepared.statements() {
        DB::prepare(&mut conn, statement.sql)
            .await
            .map_err(|source| Unchecked::Statement(statement.sql, source))?;
    }
    Ok(prepared)
}
