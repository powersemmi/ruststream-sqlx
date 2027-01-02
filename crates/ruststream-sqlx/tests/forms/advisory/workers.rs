//! A group under a shared lock key does not wait out the poll interval: a settlement brings its next
//! row, and a claim that lost its candidate is followed by another one. A lock that only refuses is
//! tried once.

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
use ruststream::testing::TestApp;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, Settle, Subscriber, SubscriptionSource,
};
use ruststream_sqlx::{Inbox, InboxQueue, SqlxBroker};
use sqlx::FromRow;

use super::order::{Grouped, Settled};
use crate::live;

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

#[cfg(feature = "postgres")]
mod on_postgres {
    use std::future::{Future, ready};

    use ruststream_sqlx::{Lock, Unlock};
    use sqlx::{PgConnection, Postgres};

    use super::Barred;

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

    use super::Barred;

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
