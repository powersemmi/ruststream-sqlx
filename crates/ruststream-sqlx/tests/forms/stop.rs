//! A stop gives the rows of the lease form back: `shutdown` waits for the releases under way, each
//! within a limit of its own, and a row no handler received keeps its attempt.

use std::fmt::Debug;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{StreamExt, poll};
use ruststream::prelude::*;
use ruststream::testing::{InProcess, TestApp};
use ruststream::{
    BatchSlot, BatchStream, BatchSubscriber, Broker, ConnectedBroker, Settle, Subscriber,
    SubscriptionSource,
};
use ruststream_sqlx::keys::Attempt;
use ruststream_sqlx::{InboxQueue, SqlxBroker};
use serde::{Deserialize, Serialize};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata};

use crate::live;

/// The longest the suite waits for a stand: a hang becomes a failure.
const GUARD: Duration = Duration::from_secs(30);

#[derive(Debug, Serialize, Deserialize, Outgoing)]
struct Task {
    n: u32,
}

live::stands! {
    use crate::live::rows::lease::Plain;

    // A delivery a handler received and dropped unsettled: `shutdown` returns with its row
    // released, the attempt spent.
    #[tokio::test]
    async fn shutdown_waits_for_the_release_of_a_dropped_delivery() {
        let Some(db) = database().await else { return };
        db.plain(&[b"x".as_slice()]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .lease(Duration::from_secs(600))
            .connect()
            .await
            .expect("connects");
        let mut subscriber = InboxQueue::<Plain>::new("plain")
            .subscribe(&connected)
            .await
            .expect("opens");
        let delivery = {
            let mut deliveries = pin!(subscriber.stream());
            deliveries.next().await.expect("goes on").expect("claims")
        };
        drop(subscriber);
        drop(delivery);
        connected.shutdown().await.expect("stops");
        assert_eq!(db.count("plain_jobs WHERE locked_until IS NULL AND attempt = 2").await, 1);
        db.finish().await;
    }

    // A batch handed out keeps its attempts.
    #[tokio::test]
    async fn shutdown_waits_for_the_releases_of_a_dropped_batch() {
        let Some(db) = database().await else { return };
        db.plain(&[b"x".as_slice(), b"y".as_slice()]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .lease(Duration::from_secs(600))
            .connect()
            .await
            .expect("connects");
        let mut subscriber = InboxQueue::<Plain>::new("plain")
            .subscribe(&connected)
            .await
            .expect("opens");
        {
            let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
            let mut slot = <Vec<_> as BatchSlot>::with_capacity(nonzero!(2_usize));
            poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot))
                .await
                .expect("goes on")
                .expect("claims");
        }
        drop(subscriber);
        connected.shutdown().await.expect("stops");
        assert_eq!(db.count("plain_jobs WHERE locked_until IS NULL AND attempt = 2").await, 2);
        db.finish().await;
    }
}

/// Rows wait ahead of a free worker where one claim takes a row for every worker: on SQLite.
#[cfg(feature = "sqlite")]
mod rows_waiting_ahead {
    use super::*;
    use crate::live::rows::lease::Plain;
    use crate::live::sqlite::database;

    async fn rows(pool: &sqlx::SqlitePool) -> Vec<(i64, bool)> {
        sqlx::query_as("SELECT attempt, locked_until IS NOT NULL FROM plain_jobs ORDER BY id")
            .fetch_all(pool)
            .await
            .expect("the table reads")
    }

    /// Runs a subscription of `connected` until rows wait ahead in it and stops it: the fourth
    /// poll claims a row for each of four workers and hands out one. With `meanwhile` run on the
    /// waiting rows, returns the four deliveries received, which stay unsettled.
    macro_rules! stopped_with_rows_ahead {
        ($connected:expr, $meanwhile:block) => {{
            let mut subscriber = InboxQueue::<Plain>::new("plain")
                .subscribe(&$connected)
                .await
                .expect("opens");
            let mut received = Vec::new();
            {
                let mut deliveries = pin!(subscriber.stream());
                // Two polls leave one row ahead, the third takes it, the fourth leaves three.
                for _ in 0..4 {
                    received.push(deliveries.next().await.expect("goes on").expect("claims"));
                }
            }
            $meanwhile;
            drop(subscriber);
            received
        }};
    }

    #[tokio::test]
    async fn a_row_no_handler_received_keeps_its_attempt() {
        let Some(db) = database().await else { return };
        db.plain(&[b"x".as_slice(); 7]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .lease(Duration::from_secs(600))
            .connect()
            .await
            .expect("connects");
        let received = stopped_with_rows_ahead!(connected, {
            assert_eq!(
                rows(&db.pool).await,
                [(2, true); 7],
                "three rows wait ahead"
            );
        });
        connected.shutdown().await.expect("stops");
        let after = rows(&db.pool).await;
        assert_eq!(
            after[4..],
            [(1, false); 3],
            "the rows ahead are as never claimed"
        );
        assert_eq!(
            after[..4],
            [(2, true); 4],
            "the deliveries received are still held"
        );
        drop(received);
        db.finish().await;
    }

    #[tokio::test]
    async fn a_row_waiting_in_process_keeps_its_attempt() {
        let Some(db) = database().await else { return };
        db.plain(&[b"x".as_slice(); 7]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .lease(Duration::from_secs(600))
            .connect_in_process()
            .await
            .expect("connects");
        let received = stopped_with_rows_ahead!(connected, {});
        connected.shutdown().await.expect("stops");
        assert_eq!(rows(&db.pool).await[4..], [(1, false); 3]);
        drop(received);
        db.finish().await;
    }

    // Another's lease on a row that waited ahead: neither its lease nor its attempt changes.
    #[tokio::test]
    async fn a_waiting_row_another_holds_is_left_alone() {
        let Some(db) = database().await else { return };
        db.plain(&[b"x".as_slice(); 7]).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .lease(Duration::from_secs(600))
            .connect()
            .await
            .expect("connects");
        let received = stopped_with_rows_ahead!(connected, {
            sqlx::query(
                "UPDATE plain_jobs SET locked_until = '2999-01-01T00:00:00.000+00:00', \
                 attempt = 7 WHERE id > 4",
            )
            .execute(&db.pool)
            .await
            .expect("another takes the rows");
        });
        connected.shutdown().await.expect("stops");
        assert_eq!(rows(&db.pool).await[4..], [(7, true); 3]);
        drop(received);
        db.finish().await;
    }

    #[subscriber(InboxQueue::<Plain>::new("plain"))]
    async fn failing(_task: &Task, Ctx(_attempt): Ctx<Attempt>) -> HandlerOutcome {
        HandlerOutcome::retry()
    }

    // Three stops spend no attempt of a row that only ever waited: its handler gets all three.
    #[tokio::test]
    async fn three_stops_leave_a_waiting_row_its_attempts() {
        let Some(db) = database().await else { return };
        // The row under test sorts after the four each stop brings, so it waits every time.
        sqlx::query("INSERT INTO plain_jobs (id, payload) VALUES (100, CAST('{\"n\":0}' AS BLOB))")
            .execute(&db.pool)
            .await
            .expect("the row is written");
        for _ in 0..3 {
            sqlx::query(
                "INSERT INTO plain_jobs (id, payload) \
                 SELECT value, CAST('{\"n\":0}' AS BLOB) FROM json_each('[1,2,3,4]')",
            )
            .execute(&db.pool)
            .await
            .expect("the rows are written");
            let connected = SqlxBroker::new(db.pool.clone())
                .connect()
                .await
                .expect("connects");
            let received = stopped_with_rows_ahead!(connected, {});
            // The received ones are settled, so the row that waited is the only one left.
            for delivery in received {
                delivery.ack().await.expect("settles");
            }
            connected.shutdown().await.expect("stops");
        }
        assert_eq!(rows(&db.pool).await, [(1, false)]);
        let broker = SqlxBroker::new(db.pool.clone())
            .poll_interval(Duration::from_millis(20))
            .route::<Plain>("plain");
        let app = RustStream::new(AppInfo::new("stops", "0.0.0")).with_broker(broker, |b| {
            b.include(failing)
                .max_attempts(nonzero!(3u32))
                .dead_letter("plain_jobs_dead")
        });
        let tb = TestApp::start_live(app).await.expect("the app starts");
        live::called!(tb, SqlxBroker<sqlx::Sqlite>, "plain", 3);
        tb.broker::<SqlxBroker<sqlx::Sqlite>>()
            .subscriber("plain")
            .assert_called(3);
        tb.shutdown().await.expect("the app stops");
        assert_eq!(db.count("plain_jobs_dead").await, 1);
        db.finish().await;
    }
}

/// The messages of the warnings logged while it is the thread's subscriber.
#[derive(Clone, Default)]
pub(super) struct Warnings(pub(super) Arc<Mutex<Vec<String>>>);

struct Fields<'a>(&'a mut String);

impl Visit for Fields<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        use std::fmt::Write;
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "ruststream_sqlx"
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut line = String::new();
        event.record(&mut Fields(&mut line));
        self.0.lock().expect("the warnings").push(line);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// A database that holds the release: a transaction of the test's own keeps the table.
#[cfg(feature = "postgres")]
mod a_database_that_holds_the_release {
    use super::*;
    use crate::live::postgres::database;
    use crate::live::rows::lease::Plain;

    /// A delivery dropped with its table locked, and the transaction that holds the lock.
    macro_rules! dropped_under_a_lock {
        ($db:ident, $connected:ident) => {{
            $db.plain(&[b"x".as_slice()]).await;
            let mut subscriber = InboxQueue::<Plain>::new("plain")
                .subscribe(&$connected)
                .await
                .expect("opens");
            let delivery = {
                let mut deliveries = pin!(subscriber.stream());
                deliveries.next().await.expect("goes on").expect("claims")
            };
            drop(subscriber);
            let mut holder = $db.pool.begin().await.expect("a transaction");
            sqlx::raw_sql("LOCK TABLE plain_jobs IN ACCESS EXCLUSIVE MODE")
                .execute(&mut *holder)
                .await
                .expect("the table locks");
            drop(delivery);
            holder
        }};
    }

    #[tokio::test]
    async fn shutdown_waits_while_the_release_waits() {
        let Some(db) = database().await else { return };
        let connected = SqlxBroker::new(db.pool.clone())
            .connect()
            .await
            .expect("connects");
        let holder = dropped_under_a_lock!(db, connected);
        let mut shutdown = pin!(connected.shutdown());
        assert!(
            poll!(shutdown.as_mut()).is_pending(),
            "shutdown returned while the release waits on the server"
        );
        holder.rollback().await.expect("the table unlocks");
        tokio::time::timeout(GUARD, shutdown)
            .await
            .expect("shutdown ends once the release ended")
            .expect("stops");
        assert_eq!(db.count("plain_jobs WHERE locked_until IS NULL").await, 1);
        db.finish().await;
    }

    // The in-process mode waits as the database does.
    #[tokio::test]
    async fn shutdown_in_process_waits_while_the_release_waits() {
        let Some(db) = database().await else { return };
        let connected = SqlxBroker::new(db.pool.clone())
            .connect_in_process()
            .await
            .expect("connects");
        let holder = dropped_under_a_lock!(db, connected);
        let mut shutdown = pin!(connected.shutdown());
        assert!(
            poll!(shutdown.as_mut()).is_pending(),
            "shutdown returned while the release waits on the server"
        );
        holder.rollback().await.expect("the table unlocks");
        tokio::time::timeout(GUARD, shutdown)
            .await
            .expect("shutdown ends once the release ended")
            .expect("stops");
        assert_eq!(db.count("plain_jobs WHERE locked_until IS NULL").await, 1);
        db.finish().await;
    }

    #[tokio::test]
    async fn a_database_that_does_not_answer_cannot_hold_the_stop() {
        let Some(db) = database().await else { return };
        let warnings = Warnings::default();
        let _logging = tracing::subscriber::set_default(warnings.clone());
        // A second live dispatcher: with one alone, a callsite first reached on another test's
        // thread is cached as one nobody wants.
        let _second = tracing::Dispatch::new(warnings.clone());
        let connected = SqlxBroker::new(db.pool.clone())
            .connect()
            .await
            .expect("connects");
        let holder = dropped_under_a_lock!(db, connected);
        tokio::time::timeout(Duration::from_secs(15), connected.shutdown())
            .await
            .expect("shutdown returns within the release's limit")
            .expect("stops");
        let logged = warnings.0.lock().expect("the warnings").join("\n");
        assert!(
            logged.contains("could not release its row") && logged.contains("timed out"),
            "the warnings: {logged:?}"
        );
        holder.rollback().await.expect("the table unlocks");
        db.finish().await;
    }
}
