//! A group under a shared lock key does not wait out the poll interval: a settlement brings its next
//! row, and a claim that lost its candidate is followed by another one. A lock that only refuses is
//! tried once. A settlement does not put off a row the database stamped ahead of the host's clock.

#![cfg(all(
    feature = "inbox",
    feature = "chrono",
    feature = "json",
    feature = "testing"
))]

use std::future::poll_fn;
use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;

use ruststream::prelude::*;
use ruststream::testing::TestApp;
use ruststream::{
    BatchSlot, BatchStream, BatchSubscriber, Broker, ConnectedBroker, IncomingMessage,
    OutgoingMessage, PublishPolicy, Settle, Subscriber, SubscriptionSource,
};
use ruststream_sqlx::{Inbox, InboxQueue, Insert, Publish, QueueDatabase, Repository, SqlxBroker};
use sqlx::FromRow;
use sqlx::types::chrono::{DateTime, Utc};

use super::email;
use super::order::{Grouped, Settled};
use crate::live;
use crate::live::rows::Behind;

/// The longest a test waits for a row its broker should claim at once.
const CLAIMED: Duration = Duration::from_secs(2);

/// How long a test lets a claim come back empty and the subscription start to wait.
const MOMENT: Duration = Duration::from_millis(500);

/// A poll interval no test waits out: only a wake brings the next row in time.
const AN_HOUR: Duration = Duration::from_secs(3600);

/// A job whose service's lock refuses every attempt and writes each one down.
#[derive(Debug, Inbox, FromRow)]
#[inbox(
    table = "plain_jobs",
    advisory_lock = "order-{tenant}",
    custom(lock, unlock)
)]
struct Barred {
    #[field(id, generated)]
    id: i64,
    #[field(attempt, generated)]
    attempt: i16,
    tenant: String,
    #[field(payload)]
    payload: Vec<u8>,
}

/// A job whose service's unlock takes a while, as a slow server's would.
#[derive(Debug, Inbox, FromRow)]
#[inbox(
    table = "plain_jobs",
    advisory_lock = "order-{tenant}",
    custom(lock, unlock)
)]
struct SlowToUnlock {
    #[field(id, generated)]
    id: i64,
    #[field(attempt, generated)]
    attempt: i16,
    tenant: String,
    #[field(payload)]
    payload: Vec<u8>,
}

/// How long the unlock of [`SlowToUnlock`] takes: longer than the claim a drop would wake.
const UNLOCKING: Duration = Duration::from_millis(300);

#[cfg(feature = "postgres")]
mod on_postgres {
    use std::future::{Future, ready};

    use ruststream_sqlx::{Lock, Unlock};
    use sqlx::{PgConnection, Postgres};

    use super::{Barred, SlowToUnlock, UNLOCKING};

    impl Lock<Postgres> for SlowToUnlock {
        async fn lock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext($1))")
                .bind(key)
                .fetch_one(conn)
                .await
        }
    }

    impl Unlock<Postgres> for SlowToUnlock {
        async fn unlock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            tokio::time::sleep(UNLOCKING).await;
            sqlx::query_scalar("SELECT pg_advisory_unlock(hashtext($1))")
                .bind(key)
                .fetch_one(conn)
                .await
        }
    }

    impl Lock<Postgres> for Barred {
        async fn lock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            sqlx::query("INSERT INTO lock_tries (lock_key) VALUES ($1)")
                .bind(key)
                .execute(conn)
                .await?;
            Ok(false)
        }
    }

    impl Unlock<Postgres> for Barred {
        fn unlock(
            _: &mut PgConnection,
            _: &str,
        ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send {
            ready(Ok(true))
        }
    }
}

#[cfg(feature = "mysql")]
mod on_mysql {
    use std::future::{Future, ready};

    use ruststream_sqlx::{Lock, Unlock};
    use sqlx::{MySql, MySqlConnection};

    use super::{Barred, SlowToUnlock, UNLOCKING};

    impl Lock<MySql> for SlowToUnlock {
        async fn lock(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
            let taken: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
                .bind(key)
                .fetch_one(conn)
                .await?;
            Ok(taken == Some(1))
        }
    }

    impl Unlock<MySql> for SlowToUnlock {
        async fn unlock(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
            tokio::time::sleep(UNLOCKING).await;
            let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
                .bind(key)
                .fetch_one(conn)
                .await?;
            Ok(released == Some(1))
        }
    }

    impl Lock<MySql> for Barred {
        async fn lock(conn: &mut MySqlConnection, key: &str) -> Result<bool, sqlx::Error> {
            sqlx::query("INSERT INTO lock_tries (lock_key) VALUES (?)")
                .bind(key)
                .execute(conn)
                .await?;
            Ok(false)
        }
    }

    impl Unlock<MySql> for Barred {
        fn unlock(
            _: &mut MySqlConnection,
            _: &str,
        ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send {
            ready(Ok(true))
        }
    }
}

#[cfg(feature = "sqlite")]
mod on_sqlite {
    use std::future::{Future, ready};

    use ruststream_sqlx::{Lock, Unlock};
    use sqlx::{Sqlite, SqliteConnection};

    use super::Barred;

    impl Lock<Sqlite> for Barred {
        async fn lock(conn: &mut SqliteConnection, key: &str) -> Result<bool, sqlx::Error> {
            sqlx::query("INSERT INTO lock_tries (lock_key) VALUES (?)")
                .bind(key)
                .execute(conn)
                .await?;
            Ok(false)
        }
    }

    impl Unlock<Sqlite> for Barred {
        fn unlock(
            _: &mut SqliteConnection,
            _: &str,
        ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send {
            ready(Ok(true))
        }
    }
}

crate::live::advisory_stands! {
    // The first claim after the delivery comes back empty, its key held.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_settlement_brings_the_next_row_of_its_group() {
        let Some(db) = database().await else { return };
        db.plain(&[b"first".as_slice(), b"second".as_slice()]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Grouped>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut deliveries = pin!(subscriber.stream());
            let first = tokio::time::timeout(CLAIMED, deliveries.next())
                .await
                .expect("the first row is claimed")
                .expect("the stream goes on")
                .expect("the claim");
            assert_eq!(first.payload(), b"first");
            let held = tokio::time::timeout(MOMENT, deliveries.next()).await;
            assert!(held.is_err(), "a row came while its group's key was held");
            first.ack().await.expect("the row settles");
            let second = tokio::time::timeout(CLAIMED, deliveries.next())
                .await
                .expect("the settlement brings the next row of the group")
                .expect("the stream goes on")
                .expect("the claim");
            assert_eq!(second.payload(), b"second");
            second.ack().await.expect("the row settles");
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }

    // A batch takes one row of a key, and its settlement brings the next one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_settlement_brings_the_next_row_of_its_group() {
        let Some(db) = database().await else { return };
        db.plain(&[b"first".as_slice(), b"second".as_slice()]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Grouped>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut batches = pin!(subscriber.batches(nonzero!(4_usize)));
            let mut slot = <Vec<_> as BatchSlot>::with_capacity(nonzero!(4_usize));
            let mut payloads = Vec::new();
            while payloads.len() < 2 {
                tokio::time::timeout(
                    CLAIMED,
                    poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot)),
                )
                .await
                .expect("the settlement brings the next row of the group")
                .expect("the stream goes on")
                .expect("the claim");
                while let Some(delivery) = slot.pop() {
                    payloads.push(delivery.payload().to_vec());
                    delivery.ack().await.expect("the row settles");
                }
            }
            assert_eq!(payloads, [b"first".to_vec(), b"second".to_vec()]);
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }

    // A claim of one row, whose candidate is gone by its take.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_claim_that_lost_its_row_is_followed_by_another() {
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
            let mut deliveries = pin!(subscriber.stream());
            let second = tokio::time::timeout(CLAIMED, deliveries.next())
                .await
                .expect("another claim follows at once")
                .expect("the stream goes on")
                .expect("the claim");
            assert_eq!(second.payload(), b"second");
            second.ack().await.expect("the row settles");
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }

    #[subscriber(InboxQueue::<Grouped>::new("order"))]
    async fn handled(_n: &u32) -> HandlerOutcome {
        // The handler's work, long enough for the other workers to claim meanwhile.
        tokio::time::sleep(Duration::from_millis(5)).await;
        HandlerOutcome::ack()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_group_goes_through_workers_without_waiting_for_the_poll() {
        let Some(db) = database().await else { return };
        let payloads: Vec<String> = (1..=8).map(|n| n.to_string()).collect();
        db.plain(&payloads).await;
        let app = RustStream::new(AppInfo::new("advisory", "0.0.0"))
            .with_broker(SqlxBroker::new(db.pool.clone()).poll_interval(AN_HOUR), |b| {
                b.include(handled.workers(nonzero!(4)))
            });
        let tb = TestApp::start_live(app).await.expect("the app starts");
        live::called!(tb, SqlxBroker<Db>, "order", 8);
        let order = tb
            .broker::<SqlxBroker<Db>>()
            .subscriber("order")
            .received::<u32>();
        assert_eq!(order, (1..=8).collect::<Vec<_>>());
        tb.shutdown().await.expect("the app stops");
        db.finish().await;
    }

    // A service's lock that only refuses says nothing of who holds the key: no claim follows it at
    // once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refusing_lock_of_the_services_own_is_tried_once() {
        let Some(db) = database().await else { return };
        sqlx::query("CREATE TABLE lock_tries (lock_key VARCHAR(64))")
            .execute(&db.pool)
            .await
            .expect("the table of tries creates");
        db.plain(&[b"first".as_slice()]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Barred>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut deliveries = pin!(subscriber.stream());
            let refused = tokio::time::timeout(MOMENT, deliveries.next()).await;
            assert!(refused.is_err(), "a refused row was delivered");
        }
        let tries: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lock_tries")
            .fetch_one(&db.pool)
            .await
            .expect("the tries read");
        assert_eq!(tries, 1);
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }
}

/// A claim whose candidate's key was taken since the select is followed by another one. Postgres's
/// lock answers from a function of the test's own that the pool finds before the server's: it
/// refuses its first call, as when another claim takes the key in between.
#[cfg(feature = "postgres")]
mod refused_since_the_select {
    use sqlx::PgPool;
    use sqlx::postgres::PgPoolOptions;

    use super::*;
    use crate::live::postgres::{Db, database};
    use crate::live::{Database, NextBatch, handed_over};

    /// A pool whose first lock of a key is refused, over one row.
    async fn refusing_once(db: &Database<Db>) -> PgPool {
        sqlx::raw_sql(
            "CREATE SCHEMA answers; \
             CREATE SEQUENCE answers.locks; \
             CREATE FUNCTION answers.pg_try_advisory_lock(bigint) RETURNS boolean \
             LANGUAGE sql VOLATILE AS 'SELECT CASE WHEN nextval(''answers.locks'') > 1 \
             THEN pg_catalog.pg_try_advisory_lock($1) ELSE false END'",
        )
        .execute(&db.pool)
        .await
        .expect("the lock is shadowed");
        db.plain(&[b"first".as_slice()]).await;
        PgPoolOptions::new()
            .connect_with(
                db.options()
                    .options([("search_path", "answers,pg_catalog,public")]),
            )
            .await
            .expect("the pool connects")
    }

    /// Whether the lock was refused and then granted, not granted at once.
    async fn asserts_two_tries(db: &Database<Db>) {
        let tries: i64 = sqlx::query_scalar("SELECT last_value FROM answers.locks")
            .fetch_one(&db.pool)
            .await
            .expect("the tries read");
        assert_eq!(tries, 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_single_claim_is_followed_by_another() {
        let Some(db) = database().await else { return };
        let pool = refusing_once(&db).await;
        let connected = SqlxBroker::new(pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Grouped>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut deliveries = pin!(subscriber.stream());
            let first = tokio::time::timeout(CLAIMED, deliveries.next())
                .await
                .expect("another claim follows at once")
                .expect("the stream goes on")
                .expect("the claim");
            assert_eq!(first.payload(), b"first");
            first.ack().await.expect("the row settles");
        }
        asserts_two_tries(&db).await;
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        pool.close().await;
        db.finish().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_claim_is_followed_by_another() {
        let Some(db) = database().await else { return };
        let pool = refusing_once(&db).await;
        let connected = SqlxBroker::new(pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Grouped>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
            let mut claimed = tokio::time::timeout(CLAIMED, batches.next())
                .await
                .expect("another claim follows at once")
                .expect("the stream goes on")
                .expect("the claim");
            for delivery in handed_over(&mut claimed) {
                assert_eq!(delivery.payload(), b"first");
                delivery.ack().await.expect("the row settles");
            }
        }
        asserts_two_tries(&db).await;
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        pool.close().await;
        db.finish().await;
    }
}

/// An email as a host a second behind the database reads it, locked by its customer.
#[derive(Debug, Inbox, FromRow)]
#[inbox(table = "email_jobs", clock = Behind, advisory_lock = "email-{customer}")]
struct Ahead {
    #[field(id, generated)]
    job_id: i64,
    #[field(group)]
    name: String,
    customer: Option<String>,
    // The database stamps it and the claim reads it in SQL.
    #[allow(dead_code)]
    #[field(retry_after, generated)]
    retry_after: DateTime<Utc>,
    #[field(payload)]
    payload: Vec<u8>,
}

impl<DB> Publish<DB> for Ahead
where
    DB: QueueDatabase,
    Self: Insert<DB::Connection>,
{
    async fn publish(
        conn: &mut DB::Connection,
        message: &OutgoingMessage<'_>,
    ) -> Result<(), sqlx::Error> {
        let job = Self {
            job_id: 0,
            name: message.name().to_owned(),
            customer: None,
            // The database fills it in from its own clock.
            retry_after: Utc::now(),
            payload: message.payload().to_vec(),
        };
        job.insert(conn).await
    }
}

mod stamped_ahead {
    use super::*;

    /// The time between two settlements: all of them fall into the second the clocks differ by.
    const APART: Duration = Duration::from_millis(100);

    /// The longest the published row may take: a wait doubled by each settlement is longer.
    const SOON: Duration = Duration::from_secs(5);

    crate::live::advisory_server_stands! {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn settlements_do_not_put_off_a_row_the_database_stamped_ahead() {
            let Some(db) = database().await else { return };
            for insert in [
                "INSERT INTO email_jobs (name, customer, retry_after, payload) \
                 VALUES ('a', 'c1', '2020-01-01 00:00:00', 'old')",
                "INSERT INTO email_jobs (name, customer, retry_after, payload) \
                 VALUES ('a', 'c2', '2020-01-01 00:00:00', 'old')",
                "INSERT INTO email_jobs (name, customer, retry_after, payload) \
                 VALUES ('a', 'c3', '2020-01-01 00:00:00', 'old')",
                "INSERT INTO email_jobs (name, customer, retry_after, payload) \
                 VALUES ('a', 'c4', '2020-01-01 00:00:00', 'old')",
            ] {
                sqlx::query(insert)
                    .execute(&db.pool)
                    .await
                    .expect("the row writes");
            }
            let connected = SqlxBroker::new(db.pool.clone())
                .poll_interval(AN_HOUR)
                .connect()
                .await
                .expect("the broker connects");
            let publisher = Repository::<Ahead>::default()
                .pair(&connected)
                .await
                .expect("the publisher pairs");
            let mut subscriber = InboxQueue::<Ahead>::new("a")
                .subscribe(&connected)
                .await
                .expect("the subscription opens");
            {
                let mut deliveries = pin!(subscriber.stream());
                let mut in_work = Vec::new();
                for _ in 0..4 {
                    let delivery = tokio::time::timeout(CLAIMED, deliveries.next())
                        .await
                        .expect("a row is claimed")
                        .expect("the stream goes on")
                        .expect("the claim");
                    in_work.push(delivery);
                }
                publisher
                    .message(&email())
                    .to("a")
                    .publish()
                    .await
                    .expect("the row is published");
                let settlements = async {
                    for delivery in in_work {
                        tokio::time::sleep(APART).await;
                        delivery.ack().await.expect("the row settles");
                    }
                };
                let (next, ()) = tokio::join!(
                    tokio::time::timeout(SOON, deliveries.next()),
                    settlements,
                );
                let next = next
                    .expect("the row is claimed once it is due")
                    .expect("the stream goes on")
                    .expect("the claim");
                assert_ne!(next.payload(), b"old");
                next.ack().await.expect("the row settles");
            }
            drop(publisher);
            drop(subscriber);
            connected.shutdown().await.expect("the broker shuts down");
            db.finish().await;
        }
    }
}

/// Batches read from a subscription whose single stream waited before.
#[cfg(feature = "sqlite")]
mod batches_after_a_stream {
    use std::future::{Future, ready};

    use ruststream_sqlx::{Lock, Unlock};
    use sqlx::{Sqlite, SqliteConnection};

    use super::*;
    use crate::live::NextBatch;
    use crate::live::sqlite::database;

    /// A job whose service's lock grants the first attempt alone and writes each one down.
    #[derive(Debug, Inbox, FromRow)]
    #[inbox(
        table = "plain_jobs",
        advisory_lock = "order-{tenant}",
        custom(lock, unlock)
    )]
    struct GrantedOnce {
        #[field(id, generated)]
        id: i64,
        #[field(attempt, generated)]
        attempt: i16,
        tenant: String,
        #[field(payload)]
        payload: Vec<u8>,
    }

    impl Lock<Sqlite> for GrantedOnce {
        async fn lock(conn: &mut SqliteConnection, key: &str) -> Result<bool, sqlx::Error> {
            let tried = sqlx::query("INSERT INTO lock_tries (lock_key) VALUES (?)")
                .bind(key)
                .execute(conn)
                .await?;
            Ok(tried.last_insert_rowid() == 1)
        }
    }

    impl Unlock<Sqlite> for GrantedOnce {
        fn unlock(
            _: &mut SqliteConnection,
            _: &str,
        ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send {
            ready(Ok(true))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn they_wait_for_the_poll() {
        let Some(db) = database().await else { return };
        sqlx::query("CREATE TABLE lock_tries (lock_key TEXT)")
            .execute(&db.pool)
            .await
            .expect("the table of tries creates");
        db.plain(&[b"first".as_slice(), b"second".as_slice()]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<GrantedOnce>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut deliveries = pin!(subscriber.stream());
            let first = tokio::time::timeout(CLAIMED, deliveries.next())
                .await
                .expect("the first row is claimed")
                .expect("the stream goes on")
                .expect("the claim");
            let refused = tokio::time::timeout(MOMENT, deliveries.next()).await;
            assert!(refused.is_err(), "a refused row was delivered");
            first.ack().await.expect("the row settles");
        }
        {
            let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
            let refused = tokio::time::timeout(MOMENT, batches.next()).await;
            assert!(refused.is_err(), "a refused row was delivered");
        }
        // The row granted, then one claim of the stream and one of the batches.
        assert_eq!(db.count("lock_tries").await, 3);
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }
}

/// Two claims in flight: one loses its row, then the other one, which began while the first held
/// the key, ends with nothing.
#[cfg(feature = "postgres")]
mod lost_beside_another_claim {
    use ruststream_sqlx::{Lock, Unlock};
    use sqlx::{PgConnection, Postgres};

    use super::*;
    use crate::live::postgres::database;

    /// A job whose service's lock counts the attempts on the key of tenant `g`. The first one finds
    /// its row settled and the next one written, and the second is refused once the first claim has
    /// ended.
    #[derive(Debug, Inbox, FromRow)]
    #[inbox(
        table = "plain_jobs",
        advisory_lock = "order-{tenant}",
        custom(lock, unlock)
    )]
    struct Crossed {
        #[field(id, generated)]
        id: i64,
        #[field(attempt, generated)]
        attempt: i16,
        tenant: String,
        #[field(payload)]
        payload: Vec<u8>,
    }

    impl Lock<Postgres> for Crossed {
        async fn lock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            if key == "order-g" {
                let attempt: i64 = sqlx::query_scalar("SELECT nextval('lock_attempts')")
                    .fetch_one(&mut *conn)
                    .await?;
                if attempt == 1 {
                    sqlx::query(
                        "WITH settled AS (DELETE FROM plain_jobs WHERE payload = 'lost') \
                         INSERT INTO plain_jobs (tenant, payload) VALUES ('g', 'next')",
                    )
                    .execute(&mut *conn)
                    .await?;
                } else if attempt == 2 {
                    tokio::time::sleep(MOMENT).await;
                    return Ok(false);
                }
            }
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext($1))")
                .bind(key)
                .fetch_one(conn)
                .await
        }
    }

    impl Unlock<Postgres> for Crossed {
        async fn unlock(conn: &mut PgConnection, key: &str) -> Result<bool, sqlx::Error> {
            sqlx::query_scalar("SELECT pg_advisory_unlock(hashtext($1))")
                .bind(key)
                .fetch_one(conn)
                .await
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_loss_is_followed_by_another_claim() {
        let Some(db) = database().await else { return };
        sqlx::raw_sql(
            "CREATE SEQUENCE lock_attempts; \
             INSERT INTO plain_jobs (tenant, payload) VALUES ('a', 'a'), ('b', 'b')",
        )
        .execute(&db.pool)
        .await
        .expect("the rows write");
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Crossed>::new("order")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut deliveries = pin!(subscriber.stream());
            let mut next = async || {
                tokio::time::timeout(CLAIMED, deliveries.next())
                    .await
                    .expect("a row is claimed at once")
                    .expect("the stream goes on")
                    .expect("the claim")
            };
            // Two deliveries in work at once: the subscription claims for two workers from now on.
            let (a, b) = (next().await, next().await);
            sqlx::query("INSERT INTO plain_jobs (tenant, payload) VALUES ('g', 'lost')")
                .execute(&db.pool)
                .await
                .expect("the row writes");
            a.ack().await.expect("the row settles");
            b.ack().await.expect("the row settles");
            let after = next().await;
            assert_eq!(after.payload(), b"next");
            after.ack().await.expect("the row settles");
        }
        let attempts: i64 = sqlx::query_scalar("SELECT last_value FROM lock_attempts")
            .fetch_one(&db.pool)
            .await
            .expect("the attempts read");
        assert_eq!(attempts, 3, "two claims were in flight, and one followed");
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }
}

/// A delivery dropped unsettled, on a server whose session must unlock its key first.
mod dropped_unsettled {
    use super::*;

    crate::live::advisory_server_stands! {
        // The key goes only once the dropped delivery's session has unlocked it, and the claim that
        // follows the drop must come after that.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_dropped_delivery_brings_its_row_once_its_key_is_free() {
            let Some(db) = database().await else { return };
            db.plain(&[b"first".as_slice(), b"second".as_slice()]).await;
            let connected = SqlxBroker::new(db.pool.clone())
                .poll_interval(AN_HOUR)
                .connect()
                .await
                .expect("the broker connects");
            let mut subscriber = InboxQueue::<SlowToUnlock>::new("order")
                .subscribe(&connected)
                .await
                .expect("the subscription opens");
            {
                let mut deliveries = pin!(subscriber.stream());
                let first = tokio::time::timeout(CLAIMED, deliveries.next())
                    .await
                    .expect("the first row is claimed")
                    .expect("the stream goes on")
                    .expect("the claim");
                let held = tokio::time::timeout(MOMENT, deliveries.next()).await;
                assert!(held.is_err(), "a row came while its group's key was held");
                drop(first);
                let again = tokio::time::timeout(CLAIMED, deliveries.next())
                    .await
                    .expect("the dropped delivery's row comes again")
                    .expect("the stream goes on")
                    .expect("the claim");
                assert_eq!(again.payload(), b"first");
                again.ack().await.expect("the row settles");
            }
            drop(subscriber);
            connected.shutdown().await.expect("the broker shuts down");
            db.finish().await;
        }
    }
}
