//! The advisory lock form's text: how a dialect probes a key in use, the key a row's parts render,
//! the candidates of a claim and the row a take names.

use super::claim::CLAIMABLE;
use super::{BuiltIn, SqlWriter};
use crate::form::KeyPart;
use crate::spec::TableSpec;
use crate::statement::Param;

/// The name the advisory claim gives each candidate's lock key.
const LOCK_KEY: &str = "__lock";

/// The name of the sum of the key's text among the free rows of a claim on MySQL and MariaDB.
#[cfg(feature = "mysql")]
const KEY_SUM: &str = "__sum";

/// How the advisory claim leaves out the candidates whose key another session holds; each built-in
/// dialect has its own, so each variant exists with its dialect's feature.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Probe {
    /// The database cannot tell: the claim selects every claimable row.
    #[cfg(feature = "sqlite")]
    Blind,
    /// A condition on the key that takes nothing, beside the claim's other conditions: the text
    /// before the key and the text after it.
    #[cfg(feature = "mysql")]
    Check(&'static str, &'static str),
    /// A condition that takes a lock on the key until the select's transaction ends: the text
    /// before the key and the text after it.
    #[cfg(feature = "postgres")]
    Lock(&'static str, &'static str),
}

impl<D> SqlWriter<'_, D>
where
    D: BuiltIn + ?Sized,
{
    /// The parts of a lock key with `separator` between them: each literal quoted, each column as
    /// `column` writes it. A key of no parts is one empty literal.
    pub(crate) fn key_parts(
        &mut self,
        key: &[KeyPart<'_>],
        separator: &str,
        column: impl Fn(&mut Self, &str),
    ) -> &mut Self {
        if key.is_empty() {
            return self.literal("");
        }
        for (index, part) in key.iter().enumerate() {
            if index > 0 {
                self.push(separator);
            }
            match part {
                KeyPart::Literal(text) => {
                    self.literal(text);
                }
                KeyPart::Column(name) => column(self, name),
            }
        }
        self
    }

    /// The lock key of a row of `spec`'s table, as the dialect renders it from `key`'s parts.
    fn lock_key(&mut self, spec: &TableSpec<'_>, key: &[KeyPart<'_>]) -> &mut Self {
        let dialect = self.dialect;
        dialect.render_lock_key(self, spec.schema(), key);
        self
    }

    /// The row a take names: its id, while the row is still claimable.
    pub(super) fn taken_row(&mut self, spec: &TableSpec<'_>) -> &mut Self {
        self.push(" WHERE ")
            .ident(spec.id().name())
            .push(" = ")
            .param(Param::Id)
            .conditions(spec, &CLAIMABLE, " AND ")
    }

    /// The advisory claim: the id and the lock key, named `__lock`, of up to [`Param::Limit`]
    /// claimable rows in claim order, without the rows whose key another session holds where the
    /// dialect's [`Probe`] tells them. Where rows may share a key, it returns the rows of the keys
    /// that the first free rows have, so each key's rows come from its first claimable one on.
    ///
    /// The free rows and the returned rows are read in one snapshot: a key released while the
    /// probes run is held for one row and free for the next, and the held row is still returned
    /// first.
    pub(super) fn candidates(&mut self, spec: &TableSpec<'_>, key: &[KeyPart<'_>]) -> &mut Self {
        match D::PROBE {
            // Nothing is left out, so the claim meets a row in work itself.
            #[cfg(feature = "sqlite")]
            Probe::Blind => self.free_rows(spec, key),
            #[cfg(feature = "mysql")]
            Probe::Check(before, after) => {
                if shares_keys(spec, key) {
                    self.rows_of_free_sums(spec, key, before, after)
                } else {
                    self.free_rows(spec, key)
                }
            }
            #[cfg(feature = "postgres")]
            Probe::Lock(before, after) => {
                if shares_keys(spec, key) {
                    self.rows_of_free_keys(spec, key, before, after)
                } else {
                    self.free_rows(spec, key)
                }
            }
        }
    }

    /// The id and the lock key of up to [`Param::Limit`] claimable rows in claim order that the
    /// dialect's [`Probe`] finds free.
    fn free_rows(&mut self, spec: &TableSpec<'_>, key: &[KeyPart<'_>]) -> &mut Self {
        match D::PROBE {
            #[cfg(feature = "sqlite")]
            Probe::Blind => self.candidate_rows(spec, key, None).row_limit(),
            #[cfg(feature = "mysql")]
            Probe::Check(before, after) => self
                .candidate_rows(spec, key, Some((before, after)))
                .row_limit(),
            #[cfg(feature = "postgres")]
            Probe::Lock(before, after) => {
                let columns = [spec.id().name(), LOCK_KEY];
                self.locked_rows(spec, key, &columns, before, after)
            }
        }
    }

    /// The claim's limit of rows.
    fn row_limit(&mut self) -> &mut Self {
        self.push(" LIMIT ").param(Param::Limit)
    }

    /// `columns` of up to [`Param::Limit`] claimable rows in claim order whose key the lock probe
    /// takes: the text before the key and the text after it.
    ///
    /// A probe that takes a lock runs above the ordered select, on one row after another, until
    /// the limit is reached. In the select's own `WHERE` it would run on every claimable row
    /// before the sort, and a long queue would fill the database's lock table. `OFFSET 0` keeps
    /// the database from moving the probe into the select.
    #[cfg(feature = "postgres")]
    fn locked_rows(
        &mut self,
        spec: &TableSpec<'_>,
        key: &[KeyPart<'_>],
        columns: &[&str],
        before: &str,
        after: &str,
    ) -> &mut Self {
        self.push("SELECT ")
            .idents(columns)
            .push(" FROM (")
            .candidate_rows(spec, key, None)
            .push(" OFFSET 0) AS __candidates WHERE ")
            .push(before)
            .ident(LOCK_KEY)
            .push(after)
            .row_limit()
    }

    /// The claimable rows whose key is one of the keys of the free rows.
    #[cfg(feature = "postgres")]
    fn rows_of_free_keys(
        &mut self,
        spec: &TableSpec<'_>,
        key: &[KeyPart<'_>],
        before: &str,
        after: &str,
    ) -> &mut Self {
        // The lock is named by the key's text, so keys are compared byte by byte: a column's
        // collation may equate texts that name different locks.
        self.push("SELECT ")
            .idents(&[spec.id().name(), LOCK_KEY])
            .push(" FROM (")
            .candidate_rows(spec, key, None)
            .push(" OFFSET 0) AS __claimable WHERE ")
            .ident(LOCK_KEY)
            .push(" COLLATE \"C\" = ANY (ARRAY(")
            .locked_rows(spec, key, &[LOCK_KEY], before, after)
            .push("))")
            .row_limit()
    }

    /// The claimable rows whose key's text has the sum of a free row's text.
    #[cfg(feature = "mysql")]
    fn rows_of_free_sums(
        &mut self,
        spec: &TableSpec<'_>,
        key: &[KeyPart<'_>],
        before: &str,
        after: &str,
    ) -> &mut Self {
        let id = spec.id().name();
        self.push("SELECT ")
            .ident(id)
            .push(", ")
            .lock_key(spec, key)
            .push(" AS ")
            .ident(LOCK_KEY)
            .push(" FROM ")
            .table(spec);
        let keyword = self.conditions_then(spec, &CLAIMABLE, " WHERE ");
        // `CASE` keeps the server from turning `IN` into a join that reads the whole table before
        // it sorts. The hint makes MySQL build the set once; MariaDB reads it as a comment.
        self.push(keyword)
            .push("CASE WHEN ")
            .key_sum(key)
            .push(" IN (SELECT /*+ SUBQUERY(MATERIALIZATION) */ ")
            .ident(KEY_SUM)
            .push(" FROM (SELECT ")
            .key_sum(key)
            .push(" AS ")
            .ident(KEY_SUM)
            .push(" FROM ")
            .table(spec);
        let keyword = self.conditions_then(spec, &CLAIMABLE, " WHERE ");
        self.push(keyword)
            .push(before)
            .lock_key(spec, key)
            .push(after)
            .claim_order(spec, id)
            .row_limit()
            .push(") AS __free) THEN 1 ELSE 0 END = 1")
            .claim_order(spec, id)
            .row_limit()
    }

    /// The sum of the bytes of a row's key text: the text its lock is named by, without the
    /// database's name and the hash of a long name, whatever the columns' collations.
    #[cfg(feature = "mysql")]
    fn key_sum(&mut self, key: &[KeyPart<'_>]) -> &mut Self {
        // A number, not the text as bytes: with a `TEXT` column those are a BLOB, which keeps the
        // server from building the set of the `IN`, so it runs the subquery for every row. Two
        // keys with one sum only add candidates; the lock, named by the text, still decides.
        self.push("CRC32(CONCAT_WS('', ")
            .key_parts(key, ", ", |sql, column| {
                sql.ident(column);
            })
            .push("))")
    }

    /// `columns`, quoted, with a comma between them.
    #[cfg(feature = "postgres")]
    fn idents(&mut self, columns: &[&str]) -> &mut Self {
        for (index, column) in columns.iter().enumerate() {
            if index > 0 {
                self.push(", ");
            }
            self.ident(column);
        }
        self
    }

    /// The id and the lock key of the claimable rows in claim order, without the rows whose key
    /// fails `check`: the text before the key and the text after it.
    fn candidate_rows(
        &mut self,
        spec: &TableSpec<'_>,
        key: &[KeyPart<'_>],
        check: Option<(&str, &str)>,
    ) -> &mut Self {
        let id = spec.id().name();
        self.push("SELECT ")
            .ident(id)
            .push(", ")
            .lock_key(spec, key)
            .push(" AS ")
            .ident(LOCK_KEY)
            .push(" FROM ")
            .table(spec);
        let keyword = self.conditions_then(spec, &CLAIMABLE, " WHERE ");
        if let Some((before, after)) = check {
            self.push(keyword)
                .push(before)
                .lock_key(spec, key)
                .push(after);
        }
        self.claim_order(spec, id)
    }
}

/// Whether rows may share a key: a key that names the id column is each row's own.
#[cfg(any(feature = "postgres", feature = "mysql"))]
fn shares_keys(spec: &TableSpec<'_>, key: &[KeyPart<'_>]) -> bool {
    !key.iter()
        .any(|part| matches!(*part, KeyPart::Column(name) if name == spec.id().name()))
}
