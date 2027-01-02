//! A claim of the lease form cut short, by a stop or by a stream that is dropped, commits the
//! leases it writes all the same: its rows go back with their attempts, and a claim dropped with
//! its future alone goes on where it stood.
//!
//! A trigger that waits for a lock of the test's own holds the claim's write on the server midway:
//! the statement is running, and it commits once the lock goes.

use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, poll};
use ruststream::prelude::*;
use ruststream::{
    BatchSlot, BatchStream, BatchSubscriber, Broker, ConnectedBroker, Settle, Subscriber,
    SubscriptionSource,
};
use ruststream_sqlx::{InboxQueue, InboxSettings, SqlxBroker};
use tokio::sync::Notify;

use super::stop::Warnings;
use crate::live::{GUARD, until};

#[derive(Deserialized)]
struct Frame<'a>(#[allow(dead_code)] &'a [u8]);

/// Makes every write of a row of `{}` wait while the test holds its lock.
const POSTGRES_HOLD: &str = "CREATE FUNCTION held() RETURNS trigger LANGUAGE plpgsql AS \
     $$ BEGIN PERFORM pg_advisory_xact_lock_shared(7); RETURN NEW; END $$; \
     CREATE TRIGGER held BEFORE UPDATE ON {} FOR EACH ROW EXECUTE FUNCTION held();";
const MYSQL_HOLD: &str = "CREATE TRIGGER held BEFORE UPDATE ON {} FOR EACH ROW \
     SET @held = GET_LOCK(CONCAT('cut_', DATABASE()), 60) + \
     RELEASE_LOCK(CONCAT('cut_', DATABASE()));";

const POLL: Duration = Duration::from_millis(50);

macro_rules! cut_claims {
    ($($stand:ident, $feature:literal, $db:ty, $hold_trigger:ident, $take:literal, $release:literal, $blocked:literal, $trigger:literal;)*) => {$(
        #[cfg(feature = $feature)]
        mod $stand {
            use sqlx::Pool;
            use sqlx::pool::PoolConnection;

            use super::*;
            use crate::live::rows::lease::{Entry, Plain};
            use crate::live::$stand::database;

            type Db = $db;

            /// A connection holding the lock every write of a row of `table` waits for.
            async fn hold(pool: &Pool<Db>, table: &str) -> PoolConnection<Db> {
                sqlx::raw_sql(sqlx::AssertSqlSafe($hold_trigger.replace("{}", table)))
                    .execute(pool)
                    .await
                    .expect("the trigger that waits");
                let mut conn = pool.acquire().await.expect("a connection");
                sqlx::raw_sql($take)
                    .execute(&mut *conn)
                    .await
                    .expect("the lock");
                conn
            }

            async fn release(mut conn: PoolConnection<Db>) {
                sqlx::raw_sql($release)
                    .execute(&mut *conn)
                    .await
                    .expect("the lock goes");
            }

            /// Whether a statement waits on the server for the lock.
            async fn blocked(pool: &Pool<Db>) -> bool {
                let waiting: i64 = sqlx::query_scalar($blocked)
                    .fetch_one(pool)
                    .await
                    .expect("the server reads");
                waiting > 0
            }

            /// Polls `stream` until its claim waits on the server, then returns with the claim
            /// still in flight.
            macro_rules! until_blocked {
                ($pool:expr, $next:expr) => {
                    tokio::select! {
                        _ = $next => panic!("the claim ended under the lock"),
                        () = until("the claim waits on the server", async || blocked($pool).await) => {}
                    }
                };
            }

            macro_rules! subscription {
                ($row:ty, $name:literal, $connected:expr) => {
                    InboxQueue::<$row>::new($name)
                        .subscribe(&$connected)
                        .await
                        .expect("opens")
                };
            }

            async fn connected(pool: &Pool<Db>) -> ruststream_sqlx::ConnectedSqlxBroker<Db> {
                SqlxBroker::new(pool.clone())
                    .lease(Duration::from_secs(600))
                    .poll_interval(POLL)
                    .connect()
                    .await
                    .expect("connects")
            }

            const FREE: &str = "plain_jobs WHERE locked_until IS NULL AND attempt = 1";

            #[tokio::test]
            async fn a_stop_gives_back_the_rows_of_a_claim_in_flight() {
                let Some(db) = database().await else { return };
                db.plain(&[b"x".as_slice(); 3]).await;
                let connected = connected(&db.pool).await;
                let mut subscriber = subscription!(Plain, "plain", connected);
                let holder = hold(&db.pool, "plain_jobs").await;
                {
                    let mut deliveries = pin!(subscriber.stream());
                    until_blocked!(&db.pool, deliveries.next());
                }
                drop(subscriber);
                let mut shutdown = pin!(connected.shutdown());
                assert!(poll!(shutdown.as_mut()).is_pending(), "the claim is waited for");
                release(holder).await;
                tokio::time::timeout(GUARD, shutdown)
                    .await
                    .expect("shutdown ends")
                    .expect("stops");
                assert_eq!(db.count(FREE).await, 3);
                db.finish().await;
            }

            // Claims for several workers run at once where the server's claim locks its rows.
            #[tokio::test]
            async fn a_stop_gives_back_the_rows_of_every_claim_in_flight() {
                let Some(db) = database().await else { return };
                db.plain(&[b"x".as_slice(); 7]).await;
                let connected = connected(&db.pool).await;
                let mut subscriber = subscription!(Plain, "plain", connected);
                let holder;
                {
                    let mut deliveries = pin!(subscriber.stream());
                    let mut received = Vec::new();
                    for _ in 0..3 {
                        received.push(deliveries.next().await.expect("goes on").expect("claims"));
                    }
                    for delivery in received {
                        delivery.ack().await.expect("settles");
                    }
                    holder = hold(&db.pool, "plain_jobs").await;
                    until_blocked!(&db.pool, deliveries.next());
                }
                drop(subscriber);
                let mut shutdown = pin!(connected.shutdown());
                assert!(poll!(shutdown.as_mut()).is_pending(), "the claims are waited for");
                release(holder).await;
                tokio::time::timeout(GUARD, shutdown)
                    .await
                    .expect("shutdown ends")
                    .expect("stops");
                assert_eq!(db.count(FREE).await, 4);
                db.finish().await;
            }

            #[tokio::test]
            async fn a_stop_gives_back_the_rows_of_a_batch_claim_in_flight() {
                let Some(db) = database().await else { return };
                db.plain(&[b"x".as_slice(); 3]).await;
                let connected = connected(&db.pool).await;
                let mut subscriber = subscription!(Plain, "plain", connected);
                let holder = hold(&db.pool, "plain_jobs").await;
                {
                    let mut batches = pin!(subscriber.batches(nonzero!(3_usize)));
                    let mut slot = <Vec<_> as BatchSlot>::with_capacity(nonzero!(3_usize));
                    until_blocked!(&db.pool, poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot)));
                }
                drop(subscriber);
                let mut shutdown = pin!(connected.shutdown());
                assert!(poll!(shutdown.as_mut()).is_pending(), "the claim is waited for");
                release(holder).await;
                tokio::time::timeout(GUARD, shutdown)
                    .await
                    .expect("shutdown ends")
                    .expect("stops");
                assert_eq!(db.count(FREE).await, 3);
                db.finish().await;
            }

            #[subscriber(InboxQueue::<Plain>::new("plain").lease(Duration::from_secs(600)))]
            async fn in_transaction(_row: &Frame<'_>) -> HandlerOutcome {
                HandlerOutcome::ack()
            }

            // A transactional claim opens a transaction for each row after it committed them.
            #[tokio::test]
            async fn a_service_stopped_mid_claim_in_transactional_mode_gives_the_row_back() {
                let Some(db) = database().await else { return };
                db.plain(&[b"x".as_slice(); 3]).await;
                let holder = hold(&db.pool, "plain_jobs").await;
                let stop = Arc::new(Notify::new());
                let app = RustStream::new(AppInfo::new("cut", "0.1.0")).with_broker(
                    SqlxBroker::new(db.pool.clone()),
                    |b| b.include(in_transaction.transactional()),
                );
                let signal = Arc::clone(&stop);
                let mut running = pin!(app.run_until(async move { signal.notified().await }));
                until_blocked!(&db.pool, &mut running);
                stop.notify_one();
                assert!(poll!(running.as_mut()).is_pending(), "the claim is waited for");
                release(holder).await;
                tokio::time::timeout(GUARD, running)
                    .await
                    .expect("the service stops")
                    .expect("cleanly");
                assert_eq!(db.count(FREE).await, 3);
                db.finish().await;
            }

            // The pool the broker built closes after the rows went back.
            #[tokio::test]
            async fn a_broker_with_its_own_pool_gives_back_before_it_closes_it() {
                let Some(db) = database().await else { return };
                db.plain(&[b"x".as_slice()]).await;
                let connected = SqlxBroker::from_url(db.url(), sqlx::pool::PoolOptions::<Db>::new())
                    .lease(Duration::from_secs(600))
                    .connect()
                    .await
                    .expect("connects");
                let mut subscriber = subscription!(Plain, "plain", connected);
                let holder = hold(&db.pool, "plain_jobs").await;
                {
                    let mut deliveries = pin!(subscriber.stream());
                    until_blocked!(&db.pool, deliveries.next());
                }
                drop(subscriber);
                let mut shutdown = pin!(connected.shutdown());
                assert!(poll!(shutdown.as_mut()).is_pending(), "the claim is waited for");
                release(holder).await;
                tokio::time::timeout(GUARD, shutdown)
                    .await
                    .expect("shutdown ends")
                    .expect("stops");
                assert_eq!(db.count(FREE).await, 1);
                db.finish().await;
            }

            // A trigger counts the writes of each row: the claim's, then the one that gives it back.
            #[tokio::test]
            async fn a_stream_dropped_while_the_broker_runs_gives_its_rows_back_at_once() {
                let Some(db) = database().await else { return };
                db.plain(&[b"x".as_slice(); 3]).await;
                sqlx::raw_sql($trigger).execute(&db.pool).await.expect("the trigger");
                let connected = connected(&db.pool).await;
                let mut subscriber = subscription!(Plain, "plain", connected);
                let holder = hold(&db.pool, "plain_jobs").await;
                {
                    let mut deliveries = pin!(subscriber.stream());
                    until_blocked!(&db.pool, deliveries.next());
                }
                release(holder).await;
                until("the claim's row goes back", async || db.count("updates").await == 2).await;
                assert_eq!(db.count(FREE).await, 3);
                {
                    let mut deliveries = pin!(subscriber.stream());
                    let next = deliveries.next().await.expect("goes on").expect("claims");
                    next.ack().await.expect("settles");
                }
                drop(subscriber);
                connected.shutdown().await.expect("stops");
                db.finish().await;
            }

            #[tokio::test]
            async fn next_cancelled_midway_hands_the_row_out_once_with_its_first_attempt() {
                let Some(db) = database().await else { return };
                db.plain(&[b"x".as_slice()]).await;
                sqlx::raw_sql($trigger).execute(&db.pool).await.expect("the trigger");
                let connected = connected(&db.pool).await;
                let mut subscriber = subscription!(Plain, "plain", connected);
                let holder = hold(&db.pool, "plain_jobs").await;
                {
                    let mut deliveries = pin!(subscriber.stream());
                    until_blocked!(&db.pool, deliveries.next());
                    release(holder).await;
                    let delivery = deliveries.next().await.expect("goes on").expect("claims");
                    assert_eq!(db.count("updates").await, 1, "claimed once");
                    assert_eq!(db.count("plain_jobs WHERE attempt = 2").await, 1);
                    delivery.ack().await.expect("settles");
                }
                drop(subscriber);
                connected.shutdown().await.expect("stops");
                db.finish().await;
            }

            #[tokio::test]
            async fn a_batch_cancelled_midway_arrives_once() {
                let Some(db) = database().await else { return };
                db.plain(&[b"x".as_slice(); 2]).await;
                sqlx::raw_sql($trigger).execute(&db.pool).await.expect("the trigger");
                let connected = connected(&db.pool).await;
                let mut subscriber = subscription!(Plain, "plain", connected);
                let holder = hold(&db.pool, "plain_jobs").await;
                {
                    let mut batches = pin!(subscriber.batches(nonzero!(2_usize)));
                    let mut slot = <Vec<_> as BatchSlot>::with_capacity(nonzero!(2_usize));
                    until_blocked!(&db.pool, poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot)));
                    release(holder).await;
                    poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot))
                        .await
                        .expect("goes on")
                        .expect("claims");
                    assert_eq!(slot.len(), 2);
                    assert_eq!(db.count("updates").await, 2, "each row claimed once");
                    for delivery in slot.drain(..) {
                        delivery.ack().await.expect("settles");
                    }
                }
                drop(subscriber);
                connected.shutdown().await.expect("stops");
                db.finish().await;
            }

            // A group in order: the head a cut claim took goes back and stays the head.
            #[tokio::test]
            async fn a_cut_claim_of_a_group_in_order_keeps_the_order() {
                let Some(db) = database().await else { return };
                for payload in [b"head", b"next"] {
                    let entry = Entry::new("acc", 1, chrono::Utc::now(), payload);
                    let mut conn = db.pool.acquire().await.expect("a connection");
                    ruststream_sqlx::Insert::insert(&entry, &mut *conn).await.expect("writes");
                }
                let connected = connected(&db.pool).await;
                let mut cut = subscription!(Entry, "acc", connected);
                let holder = hold(&db.pool, "ledger").await;
                {
                    let mut deliveries = pin!(cut.stream());
                    until_blocked!(&db.pool, deliveries.next());
                }
                drop(cut);
                let mut shutdown = pin!(connected.shutdown());
                assert!(poll!(shutdown.as_mut()).is_pending(), "the claim is waited for");
                release(holder).await;
                tokio::time::timeout(GUARD, shutdown)
                    .await
                    .expect("shutdown ends")
                    .expect("stops");
                assert_eq!(db.count("ledger WHERE locked_until IS NULL AND attempt = 1").await, 2);
                let other = self::connected(&db.pool).await;
                let mut subscriber = subscription!(Entry, "acc", other);
                {
                    let mut deliveries = pin!(subscriber.stream());
                    let head = deliveries.next().await.expect("goes on").expect("claims");
                    assert_eq!(head.payload(), b"head");
                    head.ack().await.expect("settles");
                }
                drop(subscriber);
                other.shutdown().await.expect("stops");
                db.finish().await;
            }

            #[tokio::test]
            async fn a_claim_that_never_ends_cannot_hold_the_stop() {
                let Some(db) = database().await else { return };
                let warnings = Warnings::default();
                let _logging = tracing::subscriber::set_default(warnings.clone());
                let _second = tracing::Dispatch::new(warnings.clone());
                db.plain(&[b"x".as_slice()]).await;
                let connected = connected(&db.pool).await;
                let mut subscriber = subscription!(Plain, "plain", connected);
                let holder = hold(&db.pool, "plain_jobs").await;
                {
                    let mut deliveries = pin!(subscriber.stream());
                    until_blocked!(&db.pool, deliveries.next());
                }
                drop(subscriber);
                tokio::time::timeout(Duration::from_secs(8), connected.shutdown())
                    .await
                    .expect("shutdown returns within the limit of a close")
                    .expect("stops");
                let logged = warnings.0.lock().expect("the warnings").join("\n");
                assert!(
                    logged.contains("did not end in time") && logged.contains("rows=1"),
                    "the warnings: {logged:?}"
                );
                release(holder).await;
                db.finish().await;
            }
        }
    )*};
}

cut_claims! {
    postgres, "postgres", sqlx::Postgres, POSTGRES_HOLD, "SELECT pg_advisory_lock(7)",
        "SELECT pg_advisory_unlock(7)",
        "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype = 'advisory' AND database = \
         (SELECT oid FROM pg_database WHERE datname = current_database())",
        "CREATE TABLE updates (id bigint); \
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN INSERT INTO updates VALUES (OLD.id); RETURN NEW; END $$; \
         CREATE TRIGGER noted AFTER UPDATE ON plain_jobs FOR EACH ROW EXECUTE FUNCTION note();";
    mysql, "mysql", sqlx::MySql, MYSQL_HOLD, "SELECT GET_LOCK(CONCAT('cut_', DATABASE()), 0)",
        "SELECT RELEASE_LOCK(CONCAT('cut_', DATABASE()))",
        "SELECT COUNT(*) FROM information_schema.processlist WHERE db = DATABASE() \
         AND state = 'User lock'",
        "CREATE TABLE updates (id BIGINT); \
         CREATE TRIGGER noted AFTER UPDATE ON plain_jobs FOR EACH ROW \
         INSERT INTO updates VALUES (OLD.id);";
    mariadb, "mysql", sqlx::MySql, MYSQL_HOLD, "SELECT GET_LOCK(CONCAT('cut_', DATABASE()), 0)",
        "SELECT RELEASE_LOCK(CONCAT('cut_', DATABASE()))",
        "SELECT COUNT(*) FROM information_schema.processlist WHERE db = DATABASE() \
         AND state = 'User lock'",
        "CREATE TABLE updates (id BIGINT); \
         CREATE TRIGGER noted AFTER UPDATE ON plain_jobs FOR EACH ROW \
         INSERT INTO updates VALUES (OLD.id);";
}
