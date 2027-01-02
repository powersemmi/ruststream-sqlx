//! A group of one lock key goes into work in its own order: a claim selects the rows of the keys
//! its first free rows have, each key's from its first claimable one, a claim refused a key leaves
//! the key's group to the next claim, and a claim whose row settled before its take goes on to the
//! next row of the group.

#![cfg(all(
    feature = "inbox",
    feature = "chrono",
    feature = "json",
    feature = "testing"
))]

use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;

use ruststream::prelude::*;
use ruststream::{
    BatchSlot, BatchSubscriber, Broker, ConnectedBroker, IncomingMessage, Settle, Subscriber,
    SubscriptionSource,
};
use ruststream_sqlx::{Inbox, InboxQueue, Lock, SqlxBroker, Unlock};
use sqlx::FromRow;

use super::POLL;
use crate::live::{NextBatch, handed_over};

/// The longest a test waits for a row its broker should claim at once.
const CLAIMED: Duration = Duration::from_secs(2);

/// A poll interval no test waits out: a claim that ends empty would wait it before the next one.
const AN_HOUR: Duration = Duration::from_secs(3600);

/// A job whose service's lock refuses the first attempt on a key, as if another session held it at
/// that moment, and takes it from then on.
#[derive(Debug, Inbox, FromRow)]
#[inbox(
    table = "plain_jobs",
    advisory_lock = "order-{tenant}",
    custom(lock, unlock)
)]
struct Refused {
    #[field(id, generated)]
    id: i64,
    #[field(attempt, generated)]
    attempt: i16,
    tenant: String,
    #[field(payload)]
    payload: Vec<u8>,
}

/// A job whose row `first` settles between a claim's select and its take: the service's lock
/// deletes it before it grants the key.
#[derive(Debug, Inbox, FromRow)]
#[inbox(
    table = "plain_jobs",
    advisory_lock = "order-{tenant}",
    custom(lock, unlock)
)]
pub(super) struct Settled {
    #[field(id, generated)]
    id: i64,
    #[field(attempt, generated)]
    attempt: i16,
    tenant: String,
    #[field(payload)]
    payload: Vec<u8>,
}

/// Postgres's session lock on the key's `hashtext`.
#[cfg(feature = "postgres")]
mod on_postgres {
    use sqlx::{PgConnection, Postgres};

    use super::*;

    async fn take(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
        sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext($1))")
            .bind(key)
            .fetch_one(conn)
            .await
    }

    async fn release(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
        sqlx::query_scalar("SELECT pg_advisory_unlock(hashtext($1))")
            .bind(key)
            .fetch_one(conn)
            .await
    }

    impl Lock<Postgres> for Refused {
        async fn lock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            let first = sqlx::query(
                "INSERT INTO lock_attempts (lock_key) VALUES ($1) ON CONFLICT DO NOTHING",
            )
            .bind(key)
            .execute(&mut *conn)
            .await?;
            if first.rows_affected() == 1 {
                return Ok(false);
            }
            take(conn, key).await
        }
    }

    impl Lock<Postgres> for Settled {
        async fn lock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            sqlx::query("DELETE FROM plain_jobs WHERE payload = $1")
                .bind(b"first".as_slice())
                .execute(&mut *conn)
                .await?;
            take(conn, key).await
        }
    }

    impl Unlock<Postgres> for Refused {
        async fn unlock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            release(conn, key).await
        }
    }

    impl Unlock<Postgres> for Settled {
        async fn unlock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            release(conn, key).await
        }
    }
}

/// The named lock of MySQL and MariaDB, under the test's database: the server keeps one namespace.
#[cfg(feature = "mysql")]
mod on_mysql {
    use sqlx::{MySql, MySqlConnection};

    use super::*;

    async fn take(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
        let taken: Option<i64> =
            sqlx::query_scalar("SELECT GET_LOCK(CONCAT(LOWER(DATABASE()), '.', ?), 0)")
                .bind(key)
                .fetch_one(conn)
                .await?;
        Ok(taken == Some(1))
    }

    async fn release(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
        let released: Option<i64> =
            sqlx::query_scalar("SELECT RELEASE_LOCK(CONCAT(LOWER(DATABASE()), '.', ?))")
                .bind(key)
                .fetch_one(conn)
                .await?;
        Ok(released == Some(1))
    }

    impl Lock<MySql> for Refused {
        async fn lock(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
            let first = sqlx::query("INSERT IGNORE INTO lock_attempts (lock_key) VALUES (?)")
                .bind(key)
                .execute(&mut *conn)
                .await?;
            if first.rows_affected() == 1 {
                return Ok(false);
            }
            take(conn, key).await
        }
    }

    impl Lock<MySql> for Settled {
        async fn lock(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
            sqlx::query("DELETE FROM plain_jobs WHERE payload = ?")
                .bind(b"first".as_slice())
                .execute(&mut *conn)
                .await?;
            take(conn, key).await
        }
    }

    impl Unlock<MySql> for Refused {
        async fn unlock(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
            release(conn, key).await
        }
    }

    impl Unlock<MySql> for Settled {
        async fn unlock(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
            release(conn, key).await
        }
    }
}

/// SQLite takes no advisory locks: the service's lock grants every key it does not refuse.
#[cfg(feature = "sqlite")]
mod on_sqlite {
    use std::future::{Future, ready};

    use sqlx::{Sqlite, SqliteConnection};

    use super::*;

    impl Lock<Sqlite> for Refused {
        async fn lock(conn: &mut SqliteConnection, key: &str) -> Result<bool, sqlx::Error> {
            let first = sqlx::query("INSERT OR IGNORE INTO lock_attempts (lock_key) VALUES (?)")
                .bind(key)
                .execute(conn)
                .await?;
            Ok(first.rows_affected() == 0)
        }
    }

    impl Lock<Sqlite> for Settled {
        async fn lock(conn: &mut SqliteConnection, _: &str) -> Result<bool, sqlx::Error> {
            sqlx::query("DELETE FROM plain_jobs WHERE payload = ?")
                .bind(b"first".as_slice())
                .execute(conn)
                .await?;
            Ok(true)
        }
    }

    impl Unlock<Sqlite> for Refused {
        fn unlock(
            _: &mut SqliteConnection,
            _: &str,
        ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send {
            ready(Ok(true))
        }
    }

    impl Unlock<Sqlite> for Settled {
        fn unlock(
            _: &mut SqliteConnection,
            _: &str,
        ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send {
            ready(Ok(true))
        }
    }
}

crate::live::advisory_stands! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_key_keeps_its_group_in_order() {
        let Some(db) = database().await else { return };
        sqlx::query("CREATE TABLE lock_attempts (lock_key VARCHAR(64) PRIMARY KEY)")
            .execute(&db.pool)
            .await
            .expect("the table of attempts creates");
        db.plain(&[b"first".as_slice(), b"second".as_slice()]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(POLL)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Refused>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
            for payload in [b"first".as_slice(), b"second".as_slice()] {
                let mut claimed = tokio::time::timeout(CLAIMED, batches.next())
                    .await
                    .expect("a later claim takes the row")
                    .expect("the stream goes on")
                    .expect("the claim");
                let claimed = handed_over(&mut claimed);
                let payloads: Vec<&[u8]> = claimed.iter().map(IncomingMessage::payload).collect();
                assert_eq!(payloads, [payload]);
                for delivery in claimed {
                    delivery.ack().await.expect("the row settles");
                }
            }
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }

    // The broker polls once an hour: a claim that left the rest of the group to the next one would
    // wait that long.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_settled_before_its_take_leaves_its_group_to_the_same_claim() {
        let Some(db) = database().await else { return };
        db.plain(&[b"first".as_slice(), b"second".as_slice()]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Settled>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
            let mut claimed = tokio::time::timeout(CLAIMED, batches.next())
                .await
                .expect("the claim goes on to the next row of the group")
                .expect("the stream goes on")
                .expect("the claim");
            let claimed = handed_over(&mut claimed);
            let payloads: Vec<&[u8]> = claimed.iter().map(IncomingMessage::payload).collect();
            assert_eq!(payloads, [b"second".as_slice()]);
            for delivery in claimed {
                delivery.ack().await.expect("the row settles");
            }
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }
}

/// A job whose lock key is its tenant, with the dialect's own lock events.
#[derive(Debug, Inbox, FromRow)]
#[inbox(table = "plain_jobs", advisory_lock = "order-{tenant}")]
pub(super) struct Grouped {
    #[field(id, generated)]
    id: i64,
    #[field(attempt, generated)]
    attempt: i16,
    tenant: String,
    #[field(payload)]
    payload: Vec<u8>,
}

/// A job of a table whose tenant may be NULL, which its lock key then leaves out.
#[derive(Debug, Inbox, FromRow)]
#[inbox(table = "nullable_jobs", advisory_lock = "order-{tenant}")]
struct Nullable {
    #[field(id, generated)]
    id: i64,
    #[field(attempt, generated)]
    attempt: i16,
    tenant: Option<String>,
    #[field(payload)]
    payload: Vec<u8>,
}

/// The next batch's payloads, each delivery of it acked.
async fn settled_batch<Slot>(batches: &mut impl NextBatch<Slot>) -> Vec<Vec<u8>>
where
    Slot: BatchSlot,
    Slot::Message: IncomingMessage + Settle,
{
    let mut claimed = tokio::time::timeout(CLAIMED, batches.next())
        .await
        .expect("a claim takes a row")
        .expect("the stream goes on")
        .unwrap_or_else(|_| panic!("the claim"));
    let mut payloads = Vec::new();
    for delivery in handed_over(&mut claimed) {
        payloads.push(delivery.payload().to_vec());
        delivery.ack().await.expect("the row settles");
    }
    payloads
}

/// Postgres's probe answers from a function of the test's own that the pool finds before the
/// server's: it refuses its first call and grants every later one, as when the key's holder settles
/// while a claim's select runs.
#[cfg(feature = "postgres")]
mod released_mid_claim_on_postgres {
    use sqlx::postgres::PgPoolOptions;

    use super::*;
    use crate::live::postgres::database;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_released_during_the_select_keeps_its_group_in_order() {
        let Some(db) = database().await else { return };
        sqlx::raw_sql(
            "CREATE SCHEMA answers; \
             CREATE SEQUENCE answers.probes; \
             CREATE FUNCTION answers.pg_try_advisory_xact_lock_shared(bigint) RETURNS boolean \
             LANGUAGE sql VOLATILE AS 'SELECT nextval(''answers.probes'') > 1'",
        )
        .execute(&db.pool)
        .await
        .expect("the probe is shadowed");
        db.plain(&[b"first".as_slice(), b"second".as_slice()]).await;
        let pool = PgPoolOptions::new()
            .connect_with(
                db.options()
                    .options([("search_path", "answers,pg_catalog,public")]),
            )
            .await
            .expect("the pool connects");
        let connected = SqlxBroker::new(pool.clone())
            .poll_interval(POLL)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Grouped>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
            assert_eq!(settled_batch(&mut batches).await, [b"first".to_vec()]);
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        pool.close().await;
        db.finish().await;
    }
}

/// MySQL's and MariaDB's probe cannot be shadowed, so the select is stopped between two rows: the
/// subscription reads a view whose second row waits, inside a function, until the first row's key
/// is released.
#[cfg(feature = "mysql")]
mod released_mid_claim_on_mysql {
    use sqlx::{AssertSqlSafe, MySqlPool};

    use super::*;

    /// A job of the view `gated_jobs`.
    #[derive(Debug, Inbox, FromRow)]
    #[inbox(table = "gated_jobs", advisory_lock = "order-{tenant}")]
    struct Gated {
        #[field(id, generated)]
        id: i64,
        #[field(attempt, generated)]
        attempt: i16,
        tenant: String,
        #[field(payload)]
        payload: Vec<u8>,
    }

    /// The view and its function: row 2's tenant comes once the test opens the gate, which it does
    /// after it releases the lock of tenant `g`. The gate has a name of its own, because the claim
    /// reads row 2 again to take it, while it may hold the lock of `g` itself.
    const GATE: [&str; 2] = [
        "CREATE FUNCTION gate(job BIGINT, tenant VARCHAR(64)) RETURNS VARCHAR(64) \
         NOT DETERMINISTIC READS SQL DATA \
         BEGIN \
           IF job = 2 THEN \
             WHILE IS_USED_LOCK(CONCAT(LOWER(DATABASE()), '.gate')) IS NOT NULL DO \
               DO SLEEP(0.01); \
             END WHILE; \
           END IF; \
           RETURN tenant; \
         END",
        "CREATE VIEW gated_jobs AS \
         SELECT id, attempt, gate(id, tenant) AS tenant, payload FROM plain_jobs",
    ];

    /// Waits until a session of the test's database sleeps: the claim inside the function.
    async fn asleep_in_the_gate(pool: &MySqlPool) {
        let wait = async {
            loop {
                let sleeping: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM information_schema.processlist \
                     WHERE db = DATABASE() AND state = 'User sleep'",
                )
                .fetch_one(pool)
                .await
                .expect("the process list reads");
                if sleeping > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(CLAIMED, wait)
            .await
            .expect("the claim reaches the second row");
    }

    async fn keeps_its_order(pool: MySqlPool) {
        for statement in GATE {
            sqlx::raw_sql(AssertSqlSafe(statement))
                .execute(&pool)
                .await
                .expect("the gate creates");
        }
        for (tenant, payload) in [("g", "first"), ("h", "other"), ("g", "second")] {
            sqlx::query("INSERT INTO plain_jobs (tenant, payload) VALUES (?, ?)")
                .bind(tenant)
                .bind(payload.as_bytes())
                .execute(&pool)
                .await
                .expect("the row writes");
        }
        let name = crate::live::mysql::lock_name(&pool, "order-g").await;
        let mut holder = pool.acquire().await.expect("a connection");
        let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
            .bind(&name)
            .fetch_one(&mut *holder)
            .await
            .expect("the lock is taken");
        assert_eq!(held, Some(1));
        let gate = crate::live::mysql::lock_name(&pool, "gate").await;
        let closed: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
            .bind(&gate)
            .fetch_one(&mut *holder)
            .await
            .expect("the gate closes");
        assert_eq!(closed, Some(1));

        let connected = SqlxBroker::new(pool.clone())
            .poll_interval(POLL)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Gated>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
            let release = async {
                asleep_in_the_gate(&pool).await;
                // The key first, then the gate.
                sqlx::query("DO RELEASE_LOCK(?), RELEASE_LOCK(?)")
                    .bind(&name)
                    .bind(&gate)
                    .execute(&mut *holder)
                    .await
                    .expect("the locks are released");
            };
            let (mut taken, ()) = tokio::join!(settled_batch(&mut batches), release);
            let of_g = |payload: &Vec<u8>| payload != b"other";
            while !taken.iter().any(of_g) {
                taken = settled_batch(&mut batches).await;
            }
            assert_eq!(
                taken.into_iter().find(of_g),
                Some(b"first".to_vec()),
                "`second` went into work before `first`"
            );
        }
        drop(holder);
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
    }

    crate::live::mysql_stands! {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_key_released_during_the_select_keeps_its_group_in_order() {
            let Some(db) = database().await else { return };
            keeps_its_order(db.pool.clone()).await;
            db.finish().await;
        }
    }
}

/// The table of jobs without a tenant, in a server stand's SQL.
trait NullableTenant: sqlx::Database {
    const TABLE: &str;
}

#[cfg(feature = "postgres")]
impl NullableTenant for sqlx::Postgres {
    const TABLE: &str = "CREATE TABLE nullable_jobs (id BIGSERIAL PRIMARY KEY, \
        attempt SMALLINT NOT NULL DEFAULT 1, tenant TEXT, payload BYTEA NOT NULL)";
}

#[cfg(feature = "mysql")]
impl NullableTenant for sqlx::MySql {
    const TABLE: &str = "CREATE TABLE nullable_jobs (id BIGINT AUTO_INCREMENT PRIMARY KEY, \
        attempt SMALLINT NOT NULL DEFAULT 1, tenant VARCHAR(64), payload LONGBLOB NOT NULL)";
}

/// Rows whose key column is NULL share the key the rest of the template renders, and go into work in
/// their order as any group does.
mod a_null_key_column {
    use super::*;

    crate::live::advisory_server_stands! {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn rows_without_a_tenant_go_in_order() {
            let Some(db) = database().await else { return };
            for statement in [
                <Db as NullableTenant>::TABLE,
                "INSERT INTO nullable_jobs (payload) VALUES ('first')",
                "INSERT INTO nullable_jobs (payload) VALUES ('second')",
            ] {
                sqlx::raw_sql(statement)
                    .execute(&db.pool)
                    .await
                    .expect("the table is written");
            }
            let connected = SqlxBroker::new(db.pool.clone())
                .poll_interval(POLL)
                .connect()
                .await
                .expect("the broker connects");
            let mut subscriber = InboxQueue::<Nullable>::new("order")
                .subscribe(&connected)
                .await
                .expect("the subscription opens");
            {
                let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
                assert_eq!(settled_batch(&mut batches).await, [b"first".to_vec()]);
                assert_eq!(settled_batch(&mut batches).await, [b"second".to_vec()]);
            }
            drop(subscriber);
            connected.shutdown().await.expect("the broker shuts down");
            db.finish().await;
        }
    }
}

/// MySQL and MariaDB compare a column by its collation, and name a lock by the key's text: tenants
/// equal by collation are still keys of their own.
#[cfg(feature = "mysql")]
mod tenants_equal_by_collation {
    use super::*;

    crate::live::mysql_stands! {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_held_key_does_not_stall_the_keys_equal_to_it_by_collation() {
            let Some(db) = database().await else { return };
            for (tenant, payload) in [("a", "a"), ("á", "á1"), ("á", "á2"), ("b", "b")] {
                sqlx::query("INSERT INTO plain_jobs (tenant, payload) VALUES (?, ?)")
                    .bind(tenant)
                    .bind(payload.as_bytes())
                    .execute(&db.pool)
                    .await
                    .expect("the row writes");
            }
            let name = crate::live::mysql::lock_name(&db.pool, "order-a").await;
            let mut holder = db.pool.acquire().await.expect("a connection");
            let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
                .bind(&name)
                .fetch_one(&mut *holder)
                .await
                .expect("the lock is taken");
            assert_eq!(held, Some(1));

            let connected = SqlxBroker::new(db.pool.clone())
                .poll_interval(POLL)
                .connect()
                .await
                .expect("the broker connects");
            let mut subscriber = InboxQueue::<Grouped>::new("order")
                .subscribe(&connected)
                .await
                .expect("the subscription opens");
            {
                let mut deliveries = pin!(subscriber.stream());
                let mut next = async || {
                    let delivery = tokio::time::timeout(CLAIMED, deliveries.next())
                        .await
                        .expect("a claim takes a row")
                        .expect("the stream goes on")
                        .expect("the claim");
                    let payload = delivery.payload().to_vec();
                    delivery.ack().await.expect("the row settles");
                    payload
                };
                for payload in ["á1", "á2", "b"] {
                    assert_eq!(next().await, payload.as_bytes());
                }
                sqlx::query("DO RELEASE_LOCK(?)")
                    .bind(&name)
                    .execute(&mut *holder)
                    .await
                    .expect("the lock is released");
                assert_eq!(next().await, b"a");
            }
            drop(holder);
            drop(subscriber);
            connected.shutdown().await.expect("the broker shuts down");
            db.finish().await;
        }
    }
}
