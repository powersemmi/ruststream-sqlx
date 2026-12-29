//! A database whose clock is ahead of the service's: a woken claim that found nothing comes back
//! once the difference has passed, not after the poll interval.
//!
//! The rows are stamped by the database and claimed by the clock of a host a second behind it, so
//! the difference is the test's and not the stand's.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ruststream::OutgoingMessage;
use ruststream::runtime::PublishError;
use ruststream::testing::{TestApp, TestError};
use ruststream_sqlx::prelude::*;
use ruststream_sqlx::{Insert, Publish, QueueDatabase};
use serde::{Deserialize, Serialize};
use sqlx::types::chrono::{DateTime, Utc};
use sqlx::{Error, FromRow, Pool};

use super::INTERVAL;
use crate::live;

/// A job a test publishes.
#[derive(Debug, Serialize, Deserialize, PartialEq, Outgoing)]
struct Job {
    n: u32,
}

/// A job of the email table as the system clock reads it, the one a test's clock stands in for.
#[derive(Debug, Inbox, FromRow)]
#[inbox(table = "email_jobs")]
struct Stamped {
    #[field(id, generated)]
    job_id: i64,
    #[field(group)]
    name: String,
    // The database stamps it and the claim reads it in SQL.
    #[allow(dead_code)]
    #[field(retry_after, generated)]
    retry_after: DateTime<Utc>,
    #[field(payload)]
    payload: Vec<u8>,
}

impl<DB> Publish<DB> for Stamped
where
    DB: QueueDatabase,
    Self: Insert<DB::Connection>,
{
    async fn publish(
        conn: &mut DB::Connection,
        message: &OutgoingMessage<'_>,
    ) -> Result<(), Error> {
        let job = Self {
            job_id: 0,
            name: message.name().to_owned(),
            // The database fills it in from its own clock.
            retry_after: Utc::now(),
            payload: message.payload().to_vec(),
        };
        job.insert(conn).await
    }
}

/// How long a test waits for a job: the difference of the clocks several times over, and far below
/// the poll interval.
const HANDLED: Duration = Duration::from_secs(10);

/// How long after the first row a test writes the second: less than the difference of the clocks,
/// so the first is still not due.
const APART: Duration = Duration::from_millis(300);

macro_rules! cases {
    ($($matrix:ident)::+) => {
        $($matrix)::+! {
            fn broker(pool: &Pool<Db>) -> SqlxBroker<Db> {
                SqlxBroker::new(pool.clone())
                    .poll_interval(INTERVAL)
                    .route::<Skewed>("a")
                    .route::<SkewedEntry>("ledger")
                    .route::<Stamped>("stamped")
            }

            #[subscriber(InboxQueue::<Skewed>::new("a"))]
            async fn one(_job: &Job) -> HandlerOutcome {
                HandlerOutcome::ack()
            }

            #[subscriber(InboxQueue::<Skewed>::new("a"))]
            async fn several(jobs: &[Job]) -> Vec<HandlerOutcome> {
                jobs.iter().map(|_| HandlerOutcome::ack()).collect()
            }

            #[subscriber(InboxQueue::<SkewedEntry>::new("ledger"))]
            async fn entries(_job: &Job) -> HandlerOutcome {
                HandlerOutcome::ack()
            }

            #[subscriber(InboxQueue::<Stamped>::new("stamped"))]
            async fn stamped(_job: &Job) -> HandlerOutcome {
                HandlerOutcome::ack()
            }

            #[subscriber("stamped")]
            async fn stamped_by_name(_job: &Job) -> HandlerOutcome {
                HandlerOutcome::ack()
            }

            // The harness's own error, which carries the unsent message back.
            #[allow(clippy::result_large_err)]
            async fn publish(tb: &TestApp<()>, to: &str, n: u32) -> Result<(), PublishError<TestError>> {
                let job = Job { n };
                let published = tb.broker::<SqlxBroker<Db>>().message(&job).to(to).publish();
                tokio::time::timeout(HANDLED, published)
                    .await
                    .expect("the row is claimed once it is due, long before the poll")
            }

            /// Publishes two rows to `to`, the second while the first is still not due, and
            /// returns once both were handled.
            async fn two_apart(tb: &TestApp<()>, to: &str) {
                let (first, second) = tokio::join!(publish(tb, to, 1), async {
                    tokio::time::sleep(APART).await;
                    publish(tb, to, 2).await
                });
                first.expect("the first row is handled");
                second.expect("the second row is handled");
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn two_rows_stamped_ahead_do_not_wait_for_the_interval() {
                let Some(db) = database().await else { return };
                let app = RustStream::new(AppInfo::new("skewed", "0.0.0"))
                    .with_broker(broker(&db.pool), |b| b.include(one));
                let tb = TestApp::start(app).await.expect("the app starts");
                two_apart(&tb, "a").await;
                tb.broker::<SqlxBroker<Db>>().subscriber("a").assert_called(2);
                tb.shutdown().await.expect("the app stops");
                db.finish().await;
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn a_batch_of_rows_stamped_ahead_does_not_wait_for_the_interval() {
                let Some(db) = database().await else { return };
                let app = RustStream::new(AppInfo::new("skewed", "0.0.0"))
                    .with_broker(broker(&db.pool), |b| b.include(several.batch(nonzero!(4))));
                let tb = TestApp::start(app).await.expect("the app starts");
                two_apart(&tb, "a").await;
                tb.shutdown().await.expect("the app stops");
                db.finish().await;
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn rows_of_a_ledger_stamped_ahead_do_not_wait_for_the_interval() {
                let Some(db) = database().await else { return };
                let app = RustStream::new(AppInfo::new("skewed", "0.0.0"))
                    .with_broker(broker(&db.pool), |b| b.include(entries));
                let tb = TestApp::start(app).await.expect("the app starts");
                two_apart(&tb, "ledger").await;
                tb.broker::<SqlxBroker<Db>>().subscriber("ledger").assert_called(2);
                tb.shutdown().await.expect("the app stops");
                db.finish().await;
            }

            /// Publishes two rows to `stamped` on a paused clock, each stamped further ahead of it.
            async fn stamped_ahead_of_a_paused_clock(app: RustStream) {
                let tb = TestApp::start(app).await.expect("the app starts");
                tokio::time::pause();
                let started = tokio::time::Instant::now();
                for n in 1..=2 {
                    // Real time passes while the test's clock stands, so the database stamps the
                    // row ahead of it, further every time.
                    std::thread::sleep(APART * (4 * n - 3));
                    publish(&tb, "stamped", n).await.expect("the row is handled");
                }
                assert!(started.elapsed() < HANDLED, "the test waited the lead out, no more");
                tb.broker::<SqlxBroker<Db>>().subscriber("stamped").assert_called(2);
                tokio::time::resume();
                tb.shutdown().await.expect("the app stops");
            }

            #[tokio::test]
            async fn a_paused_test_handles_rows_the_database_stamps_without_advancing() {
                let Some(db) = database().await else { return };
                let app = RustStream::new(AppInfo::new("paused", "0.0.0"))
                    .with_broker(broker(&db.pool), |b| b.include(stamped));
                stamped_ahead_of_a_paused_clock(app).await;
                db.finish().await;
            }

            #[tokio::test]
            async fn a_subscription_by_name_handles_rows_stamped_ahead_too() {
                let Some(db) = database().await else { return };
                let app = RustStream::new(AppInfo::new("named", "0.0.0"))
                    .with_broker(broker(&db.pool), |b| b.include(stamped_by_name));
                stamped_ahead_of_a_paused_clock(app).await;
                db.finish().await;
            }
        }
    };
}

mod locked_and_leased {
    use super::*;
    cases!(live::server_matrix);
}

mod advisory {
    use super::*;
    cases!(live::advisory_server_stands);
}

/// The question the `MySQL` dialect asks reads UTC, whatever zone the session reads its own time in.
#[cfg(feature = "mysql")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_question_about_the_clock_does_not_read_the_sessions_zone() {
    use ruststream_sqlx::dialect::Dialect;
    use sqlx::AssertSqlSafe;

    let stands = [
        live::mysql::database().await,
        live::mariadb::database().await,
    ];
    for db in stands.into_iter().flatten() {
        let mut conn = db.pool.acquire().await.expect("a connection");
        sqlx::query("SET time_zone = '+05:00'")
            .execute(&mut *conn)
            .await
            .expect("the session takes the zone");
        let asked = live::mysql::DIALECT
            .database_now()
            .expect("MySQL asks its clock");
        let database: i64 = sqlx::query_scalar(AssertSqlSafe(asked.sql().to_owned()))
            .fetch_one(&mut *conn)
            .await
            .expect("the clock reads");
        let host = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("after the epoch");
        let apart = u128::from(database.unsigned_abs()).abs_diff(host.as_micros());
        assert!(apart < Duration::from_secs(60).as_micros(), "{apart} apart");
        drop(conn);
        db.finish().await;
    }
}

/// A test's clock that jumps between the wake and the question about the database's clock: the row
/// comes due at the time the database stamped it, wherever the test's clock was meanwhile.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn a_clock_moved_while_the_woken_claim_waits_does_not_leave_the_row_to_the_interval() {
    use live::postgres::{Db, database};
    use sqlx::postgres::PgPoolOptions;
    use tokio::task::spawn_blocking;

    /// How far the database is ahead when the row is written.
    const LEAD: Duration = Duration::from_millis(1200);
    /// How far the test's clock jumps: less than the lead, so the row is still not due.
    const JUMP: Duration = Duration::from_millis(800);

    #[subscriber(InboxQueue::<Stamped>::new("stamped"))]
    async fn handle(_job: &Job) -> HandlerOutcome {
        HandlerOutcome::ack()
    }

    /// Lets real time pass while the paused clock stands.
    async fn real(time: Duration) {
        spawn_blocking(move || std::thread::sleep(time))
            .await
            .expect("the thread slept");
    }

    let Some(db) = database().await else { return };
    // The insert keeps the pool's one connection long enough for the test to be next in line.
    for statement in [
        "CREATE FUNCTION slowly() RETURNS trigger LANGUAGE plpgsql \
         AS $$ BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END $$",
        "CREATE TRIGGER slowly AFTER INSERT ON email_jobs EXECUTE FUNCTION slowly()",
    ] {
        sqlx::query(statement)
            .execute(&db.pool)
            .await
            .expect("the insert is slowed");
    }
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(db.options())
        .await
        .expect("a pool of the test's own connects");
    let broker = SqlxBroker::<Db>::new(pool.clone())
        .poll_interval(INTERVAL)
        .route::<Stamped>("stamped");
    let app =
        RustStream::new(AppInfo::new("jumped", "0.0.0")).with_broker(broker, |b| b.include(handle));
    let tb = TestApp::start(app).await.expect("the app starts");
    tokio::time::pause();
    std::thread::sleep(LEAD);
    let job = Job { n: 1 };
    let published = tb
        .broker::<SqlxBroker<Db>>()
        .message(&job)
        .to("stamped")
        .publish();
    let (published, ()) = tokio::join!(tokio::time::timeout(HANDLED, published), async {
        real(Duration::from_millis(150)).await;
        let held = pool.acquire().await.expect("the insert's connection");
        // The wake is received, and its claim waits for the connection.
        real(Duration::from_millis(200)).await;
        tokio::time::advance(JUMP).await;
        drop(held);
    });
    published
        .expect("the row is claimed once it is due, long before the poll")
        .expect("the row is handled");
    tokio::time::resume();
    tb.shutdown().await.expect("the app stops");
    pool.close().await;
    db.finish().await;
}
