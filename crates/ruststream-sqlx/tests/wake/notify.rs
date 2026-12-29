//! `LISTEN/NOTIFY` on Postgres: a broker that listens claims a row another process announced with
//! `pg_notify` before its poll interval runs out, announces each row it publishes, keeps listening
//! across a lost connection, and leaves no session listening after `shutdown`.
//!
//! The subject is the transport, so the tests write and announce rows with the test's own SQL, and
//! read what the broker announces and which sessions listen through Postgres itself.

use std::any::type_name;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ruststream::testing::TestApp;
use ruststream_sqlx::prelude::*;
use ruststream_sqlx::{Claim, Clock, SystemClock};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgListener, PgPoolOptions};
use sqlx::{AssertSqlSafe, Error, PgConnection, PgPool, Pool};

use sqlx::types::chrono::{DateTime, Utc};

use super::{ASLEEP, IDLE, INTERVAL, WOKEN};
use crate::live;
use crate::live::postgres::{Db, database};
use crate::live::rows::row_lock::{SendEmail, Skewed};

/// A table whose name, qualified with its schema, is longer than the 63 bytes a Postgres channel
/// holds, though each part fits a Postgres name.
const LONG: &str = "notifications_of_a_long_schema.jobs_of_a_queue_whose_name_runs_long";

/// How long a test waits for a notification it expects.
const ANNOUNCED: Duration = Duration::from_secs(5);

/// A job a test writes.
#[derive(Debug, Serialize, Deserialize, PartialEq, Outgoing)]
struct Job {
    n: u32,
}

/// A row of the table [`LONG`] names.
#[derive(Debug, Inbox, sqlx::FromRow)]
#[inbox(
    table = "jobs_of_a_queue_whose_name_runs_long",
    schema = "notifications_of_a_long_schema"
)]
struct Long {
    #[field(id, generated)]
    id: i64,
    #[field(payload)]
    payload: Vec<u8>,
}

#[subscriber(InboxQueue::<Long>::new("long"))]
async fn long(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

fn broker(pool: &Pool<Db>) -> SqlxBroker<Db> {
    SqlxBroker::new(pool.clone())
        .poll_interval(INTERVAL)
        .route::<SendEmail>("a")
        .route::<SendEmail>("c")
        .listen_notify()
}

/// Defines a row of `email_jobs` that counts its claims in the sequence `claims`, claimed by the
/// clock given: the claim finds a row that is due and that no other holds.
macro_rules! counted {
    ($name:ident, $clock:ty, $group:literal, $handler:ident) => {
        #[derive(Debug, Inbox, sqlx::FromRow)]
        #[inbox(table = "email_jobs", custom(claim), clock = $clock)]
        struct $name {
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

        impl Claim<Db> for $name {
            async fn claim(
                conn: &mut PgConnection,
                queue: &str,
                limit: i64,
            ) -> Result<Vec<i64>, Error> {
                let ids = sqlx::query_scalar(
                    "SELECT job_id FROM email_jobs WHERE name = $1 AND retry_after <= now() \
                     ORDER BY retry_after LIMIT $2 FOR UPDATE SKIP LOCKED",
                )
                .bind(queue)
                .bind(limit)
                .fetch_all(&mut *conn)
                .await?;
                // Counted after the select: a counted claim has seen the queue.
                sqlx::query("SELECT nextval('claims')")
                    .execute(conn)
                    .await?;
                Ok(ids)
            }
        }

        #[subscriber(InboxQueue::<$name>::new($group))]
        async fn $handler(_job: &Job) -> HandlerOutcome {
            HandlerOutcome::ack()
        }
    };
}

counted!(First, SystemClock, "a", first);
counted!(Second, SystemClock, "b", second);

/// Waits until `subscriptions` subscriptions ran the claim each opens with. It found the queue
/// empty, so from then on only a wake, or an interval no test outlives, brings another.
async fn asleep(pool: &PgPool, subscriptions: i64) {
    live::until("the opening claims", async || {
        claims(pool).await >= subscriptions
    })
    .await;
}

fn app(pool: &PgPool) -> RustStream {
    RustStream::new(AppInfo::new("notified", "0.0.0"))
        .with_broker(broker(pool), |b| b.include(first).include(second))
}

/// Writes a job of the group `name` from a connection of the test's own, as another process
/// would, without a notification.
async fn write(pool: &PgPool, name: &str, n: u32) {
    let payload = serde_json::to_vec(&Job { n }).expect("json");
    sqlx::query("INSERT INTO email_jobs (name, payload) VALUES ($1, $2)")
        .bind(name)
        .bind(payload)
        .execute(pool)
        .await
        .expect("the row writes");
}

/// Announces a row of `email_jobs` with `payload`, as another process's publish would.
async fn announce(pool: &PgPool, payload: &str) {
    sqlx::query("SELECT pg_notify('email_jobs', $1)")
        .bind(payload)
        .execute(pool)
        .await
        .expect("the notification sends");
}

/// The sessions of the test's database whose last statement was a `LISTEN`.
async fn listening(pool: &PgPool) -> Vec<i32> {
    sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
         AND query LIKE 'LISTEN%'",
    )
    .fetch_all(pool)
    .await
    .expect("the sessions read")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notification_wakes_the_subscription_of_its_group() {
    let Some(db) = counting_database().await else {
        return;
    };
    let tb = TestApp::start_live_within(app(&db.pool), WOKEN)
        .await
        .expect("the app starts");
    asleep(&db.pool, 2).await;
    write(&db.pool, "b", 2).await;
    write(&db.pool, "a", 1).await;
    announce(&db.pool, "a").await;
    live::called!(tb, SqlxBroker<Db>, "a", 1);
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .assert_called_once()
        .with(&Job { n: 1 })
        .settled(HandlerOutcome::ack());
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("b")
        .assert_not_called();
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_nobody_announced_waits_for_the_interval() {
    let Some(db) = counting_database().await else {
        return;
    };
    let tb = TestApp::start_live_within(app(&db.pool), WOKEN)
        .await
        .expect("the app starts");
    asleep(&db.pool, 2).await;
    write(&db.pool, "a", 1).await;
    // Nothing tells that a claim is not coming: a slow database cannot fail this window.
    tb.advance(ASLEEP).await.expect("`a` sleeps on");
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .assert_not_called();
    assert_eq!(db.count("email_jobs").await, 1, "the row waits");
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notification_without_a_group_wakes_every_subscription_of_the_table() {
    let Some(db) = counting_database().await else {
        return;
    };
    let tb = TestApp::start_live_within(app(&db.pool), WOKEN)
        .await
        .expect("the app starts");
    asleep(&db.pool, 2).await;
    write(&db.pool, "a", 1).await;
    write(&db.pool, "b", 2).await;
    announce(&db.pool, "").await;
    live::called!(tb, SqlxBroker<Db>, "a", 1);
    live::called!(tb, SqlxBroker<Db>, "b", 1);
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("b")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

/// A publish through the harness, on a live and on an in-process connection, reaches a listener
/// of the test's own as a notification on the table's channel naming the group. The group is one
/// no subscription of the app reads, so the publish returns once its row and its notification are
/// written, whatever the subscriptions are doing.
async fn announces_its_publish(tb: TestApp<()>, pool: &PgPool) {
    let mut listener = PgListener::connect_with(pool)
        .await
        .expect("the test listens");
    listener
        .listen("email_jobs")
        .await
        .expect("the channel listens");
    tb.broker::<SqlxBroker<Db>>()
        .message(&Job { n: 1 })
        .to("c")
        .publish()
        .await
        .expect("the publish is written");
    let notification = tokio::time::timeout(ANNOUNCED, listener.recv())
        .await
        .expect("the publish announces its row")
        .expect("the notification reads");
    assert_eq!(
        (notification.channel(), notification.payload()),
        ("email_jobs", "c")
    );
    listener
        .unlisten_all()
        .await
        .expect("the test stops listening");
    tb.shutdown().await.expect("the app stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_announces_its_row_to_other_processes() {
    let Some(db) = counting_database().await else {
        return;
    };
    let tb = TestApp::start_live_within(app(&db.pool), WOKEN)
        .await
        .expect("the app starts");
    announces_its_publish(tb, &db.pool).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_in_process_publish_announces_its_row_too() {
    let Some(db) = counting_database().await else {
        return;
    };
    let tb = TestApp::start(app(&db.pool)).await.expect("the app starts");
    announces_its_publish(tb, &db.pool).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_listening_connection_listens_again_and_wakes_every_subscription() {
    let Some(db) = counting_database().await else {
        return;
    };
    let tb = TestApp::start_live_within(app(&db.pool), WOKEN)
        .await
        .expect("the app starts");
    asleep(&db.pool, 2).await;
    // Written before the connection is lost: only the wake-up after the reconnect reaches it, for
    // a notification sent while no session listened is gone.
    write(&db.pool, "b", 1).await;
    let listeners = listening(&db.pool).await;
    assert_eq!(listeners.len(), 1, "the broker listens on one session");
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(listeners[0])
        .fetch_one(&db.pool)
        .await
        .expect("the session terminates");
    assert!(terminated);
    live::called!(tb, SqlxBroker<Db>, "b", 1);
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("b")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    // The wake-up came after the channel was listened again, so a later notification reaches it.
    write(&db.pool, "a", 2).await;
    announce(&db.pool, "a").await;
    live::called!(tb, SqlxBroker<Db>, "a", 1);
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .assert_called_once()
        .with(&Job { n: 2 })
        .settled(HandlerOutcome::ack());
    assert_eq!(
        listening(&db.pool).await.len(),
        1,
        "one session listens again"
    );
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_leaves_no_session_listening() {
    let Some(db) = counting_database().await else {
        return;
    };
    let tb = TestApp::start_live_within(app(&db.pool), WOKEN)
        .await
        .expect("the app starts");
    assert_eq!(listening(&db.pool).await.len(), 1, "the broker listens");
    tb.shutdown().await.expect("the app stops");
    assert!(listening(&db.pool).await.is_empty(), "no session listens");
    // Every connection of the pool, the listener's own among them once it is back, listens on no
    // channel.
    let mut connections = Vec::new();
    for _ in 0..db.pool.options().get_max_connections() {
        let mut conn = db
            .pool
            .acquire()
            .await
            .expect("the pool lends a connection");
        let channels: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_listening_channels()")
            .fetch_one(&mut *conn)
            .await
            .expect("the channels read");
        assert_eq!(channels, 0, "a connection of the pool listens");
        connections.push(conn);
    }
    drop(connections);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_named_past_a_channel_stops_its_subscription_at_startup() {
    let Some(db) = database().await else { return };
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE SCHEMA notifications_of_a_long_schema; \
         CREATE TABLE {LONG} (id BIGSERIAL PRIMARY KEY, payload BYTEA NOT NULL)"
    )))
    .execute(&db.pool)
    .await
    .expect("the table creates");
    let app = RustStream::new(AppInfo::new("long", "0.0.0"))
        .with_broker(broker(&db.pool), |b| b.include(long));
    let Err(refused) = TestApp::start_live_within(app, WOKEN).await else {
        panic!("the subscription refuses to start");
    };
    let refused = refused.to_string();
    assert!(
        refused.contains(&format!(
            "subscription `long` on table `{LONG}` ({}): the table's qualified name is {} bytes, and \
             a Postgres notification channel holds at most 63",
            type_name::<Long>(),
            LONG.len()
        )),
        "{refused}"
    );
    db.finish().await;
}

/// A host whose clock is ahead of the database's.
struct Ahead;

/// How far behind the database [`Lagging`] reads: more than a claim of a busy machine takes, so
/// the claim of a wake reads its "now" before the time the wake owes.
const LEAD: Duration = Duration::from_secs(5);

/// A clock [`LEAD`] behind.
struct Lagging;

impl Clock for Lagging {
    fn now() -> SystemTime {
        SystemTime::now() - LEAD
    }
}

impl Clock for Ahead {
    fn now() -> SystemTime {
        SystemTime::now() + Duration::from_secs(5)
    }
}

/// How long a test lets a woken subscription claim as often as it will: the difference of the
/// clocks of [`Skewed`]'s host twice over.
const SETTLED: Duration = Duration::from_secs(2);

/// The interval of the subscription whose question about the clock is refused.
const REFUSED_INTERVAL: Duration = Duration::from_secs(8);

/// How long the pool is asked for a connection before the test takes it to have lent them all.
const LENT: Duration = Duration::from_secs(2);

counted!(Late, Lagging, "a", counted_late);
counted!(Early, Ahead, "a", counted_early);

/// The claims the counting rows ran.
async fn claims(pool: &PgPool) -> i64 {
    // Before its first `nextval` a sequence already reads the value that one will return.
    sqlx::query_scalar("SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM claims")
        .fetch_one(pool)
        .await
        .expect("the sequence reads")
}

/// Writes a job of the group `a` that no claim may take for an hour, and announces it.
async fn wake(pool: &PgPool) {
    sqlx::query(
        "INSERT INTO email_jobs (name, payload, retry_after) \
         VALUES ('a', '{\"n\":1}', now() + interval '1 hour')",
    )
    .execute(pool)
    .await
    .expect("the job is written");
    announce(pool, "a").await;
}

/// Starts `app`, wakes its subscription twice and returns the claims each wake brought, once it
/// brought the `expected` ones.
async fn claims_per_wake(db: &live::Database<Db>, app: RustStream, expected: i64) -> [i64; 2] {
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    asleep(&db.pool, 1).await;
    let mut brought = [0; 2];
    for claimed in &mut brought {
        let before = claims(&db.pool).await;
        wake(&db.pool).await;
        live::until("the claims of the wake", async || {
            claims(&db.pool).await - before >= expected
        })
        .await;
        // Then a window a further claim would fill.
        tb.advance(SETTLED).await.expect("no claim follows");
        *claimed = claims(&db.pool).await - before;
    }
    tb.shutdown().await.expect("the app stops");
    brought
}

/// A database with the sequence the rows of [`counted!`] claim through: without it each of their
/// claims fails.
async fn counting_database() -> Option<live::Database<Db>> {
    let db = database().await?;
    sqlx::query("CREATE SEQUENCE claims")
        .execute(&db.pool)
        .await
        .expect("the sequence is made");
    Some(db)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_woken_claim_behind_the_database_claims_once_more() {
    let Some(db) = counting_database().await else {
        return;
    };
    let broker = SqlxBroker::new(db.pool.clone())
        .poll_interval(INTERVAL)
        .listen_notify();
    let app = RustStream::new(AppInfo::new("counted", "0.0.0"))
        .with_broker(broker, |b| b.include(counted_late));
    assert_eq!(claims_per_wake(&db, app, 2).await, [2, 2]);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_woken_claim_ahead_of_the_database_is_the_only_one() {
    let Some(db) = counting_database().await else {
        return;
    };
    let broker = SqlxBroker::new(db.pool.clone())
        .poll_interval(INTERVAL)
        .listen_notify();
    let app = RustStream::new(AppInfo::new("counted", "0.0.0"))
        .with_broker(broker, |b| b.include(counted_early));
    assert_eq!(claims_per_wake(&db, app, 1).await, [1, 1]);
    db.finish().await;
}

#[subscriber(InboxQueue::<Skewed>::new("a"))]
async fn skewed(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[subscriber(InboxQueue::<Skewed>::new("a"))]
async fn skewed_batch(jobs: &[Job]) -> Vec<HandlerOutcome> {
    jobs.iter().map(|_| HandlerOutcome::ack()).collect()
}

fn notified(pool: &Pool<Db>) -> SqlxBroker<Db> {
    SqlxBroker::new(pool.clone())
        .poll_interval(INTERVAL)
        .listen_notify()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notified_row_stamped_ahead_of_the_host_does_not_wait_for_the_interval() {
    let Some(db) = database().await else { return };
    let app = RustStream::new(AppInfo::new("stamped", "0.0.0"))
        .with_broker(notified(&db.pool), |b| b.include(skewed));
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    tb.advance(IDLE)
        .await
        .expect("the subscription waits its interval");
    write(&db.pool, "a", 1).await;
    announce(&db.pool, "a").await;
    live::called!(tb, SqlxBroker<Db>, "a", 1);
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

/// Two rows, the second announced while the first is still not due: the wait counts from the last
/// wake, so the claim that takes the first does not leave the second to the interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_notified_while_another_is_waited_for_does_not_wait_for_the_interval() {
    let Some(db) = database().await else { return };
    let app = RustStream::new(AppInfo::new("stamped", "0.0.0"))
        .with_broker(notified(&db.pool), |b| b.include(skewed));
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    tb.advance(IDLE)
        .await
        .expect("the subscription waits its interval");
    write(&db.pool, "a", 1).await;
    announce(&db.pool, "a").await;
    // Less than the second the host is behind, so the first row is still not due.
    tokio::time::sleep(Duration::from_millis(400)).await;
    write(&db.pool, "a", 2).await;
    announce(&db.pool, "a").await;
    live::called!(tb, SqlxBroker<Db>, "a", 2);
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .assert_called(2);
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_that_took_a_due_row_comes_back_for_the_one_stamped_ahead() {
    let Some(db) = database().await else { return };
    let app = RustStream::new(AppInfo::new("stamped", "0.0.0"))
        .with_broker(notified(&db.pool), |b| {
            b.include(skewed_batch.batch(nonzero!(4)))
        });
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    tb.advance(IDLE)
        .await
        .expect("the subscription waits its interval");
    // One wake for two rows: one due by the host's clock, one stamped by the database.
    let mut tx = db.pool.begin().await.expect("a transaction opens");
    sqlx::query(
        "INSERT INTO email_jobs (name, payload, retry_after) \
         VALUES ('a', '{\"n\":1}', now() - interval '1 hour'), ('a', '{\"n\":2}', now())",
    )
    .execute(&mut *tx)
    .await
    .expect("the jobs are written");
    sqlx::query("SELECT pg_notify('email_jobs', 'a')")
        .execute(&mut *tx)
        .await
        .expect("the rows are announced");
    tx.commit().await.expect("the jobs are committed");
    live::settled_when(&tb, "both rows are taken", async || {
        db.count("email_jobs").await == 0
    })
    .await;
    let handled: usize = tb
        .broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .batches::<Job>()
        .iter()
        .map(Vec::len)
        .sum();
    assert_eq!(handled, 2);
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

/// A row the built-in claim reads on [`Lagging`], so a claim takes it only once the lead passed.
#[derive(Debug, Inbox, sqlx::FromRow)]
#[inbox(table = "email_jobs", clock = Lagging)]
struct LongStamped {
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

#[subscriber(InboxQueue::<LongStamped>::new("a"))]
async fn lagging(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_the_database_refuses_leaves_the_row_to_the_interval() {
    let Some(db) = database().await else {
        return;
    };
    // `clock_timestamp()` of the test's database refuses, so the question about its clock fails.
    for statement in [
        "CREATE FUNCTION public.clock_timestamp() RETURNS timestamptz LANGUAGE plpgsql \
         AS $$ BEGIN RAISE EXCEPTION 'no clock'; END $$",
        "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET search_path = public, pg_catalog', \
         current_database()); END $$",
    ] {
        sqlx::query(statement)
            .execute(&db.pool)
            .await
            .expect("the clock is taken away");
    }
    // Sessions opened from now on look in `public` first.
    let pool = PgPool::connect_with(db.options())
        .await
        .expect("the test database accepts connections");
    let broker = SqlxBroker::new(pool.clone())
        .poll_interval(REFUSED_INTERVAL)
        .listen_notify();
    let app = RustStream::new(AppInfo::new("stamped", "0.0.0"))
        .with_broker(broker, |b| b.include(lagging));
    let started = Instant::now();
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    tb.advance(IDLE)
        .await
        .expect("the subscription waits its interval");
    write(&db.pool, "a", 1).await;
    announce(&db.pool, "a").await;
    live::called!(tb, SqlxBroker<Db>, "a", 1);
    // The claim the subscription opened with started the interval: a wake the database answered
    // for would have brought the row back long before it ran out.
    assert!(
        started.elapsed() >= REFUSED_INTERVAL,
        "the row waits for the interval"
    );
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("the app stops");
    pool.close().await;
    db.finish().await;
}

/// The claims one wake may bring a subscription whose clock never reaches the time the wake owes:
/// each wait is twice the last, where a wait as long as the lead would claim some sixteen times.
const STUCK_CLAIMS: std::ops::RangeInclusive<i64> = 2..=9;

/// A clock that stands where it was first read.
struct Stuck;

impl Clock for Stuck {
    fn now() -> SystemTime {
        static FIRST: OnceLock<SystemTime> = OnceLock::new();
        *FIRST.get_or_init(SystemTime::now)
    }
}

/// A clock that reads whole seconds, rounded down.
struct WholeSeconds;

impl Clock for WholeSeconds {
    fn now() -> SystemTime {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        UNIX_EPOCH + Duration::from_secs(since.as_secs())
    }
}

counted!(Stopped, Stuck, "a", counted_stuck);

#[derive(Debug, Inbox, sqlx::FromRow)]
#[inbox(table = "email_jobs", clock = WholeSeconds)]
struct Rounded {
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

#[subscriber(InboxQueue::<Rounded>::new("a"))]
async fn rounded(_job: &Job) -> HandlerOutcome {
    HandlerOutcome::ack()
}

/// Returns just after a second turns, where a clock in whole seconds is furthest behind the time it
/// will read next.
async fn start_of_a_second() {
    let past = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_millis();
    tokio::time::sleep(Duration::from_millis(u64::from(1050 - past))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clock_in_whole_seconds_does_not_leave_a_woken_row_to_the_interval() {
    let Some(db) = database().await else { return };
    let app = RustStream::new(AppInfo::new("rounded", "0.0.0"))
        .with_broker(notified(&db.pool), |b| b.include(rounded));
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    tb.advance(IDLE)
        .await
        .expect("the subscription waits its interval");
    start_of_a_second().await;
    write(&db.pool, "a", 1).await;
    announce(&db.pool, "a").await;
    live::called!(tb, SqlxBroker<Db>, "a", 1);
    tb.broker::<SqlxBroker<Db>>()
        .subscriber("a")
        .assert_called_once();
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clock_that_stands_still_does_not_claim_in_a_loop() {
    let Some(db) = counting_database().await else {
        return;
    };
    let app = RustStream::new(AppInfo::new("counted", "0.0.0"))
        .with_broker(notified(&db.pool), |b| b.include(counted_stuck));
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    asleep(&db.pool, 1).await;
    let before = claims(&db.pool).await;
    wake(&db.pool).await;
    live::until("the wake is answered", async || {
        claims(&db.pool).await - before >= 2
    })
    .await;
    // Then a window a claim loop would fill: a slow database only brings fewer claims into it.
    tokio::time::sleep(SETTLED * 2).await;
    let brought = claims(&db.pool).await - before;
    assert!(STUCK_CLAIMS.contains(&brought), "{brought} claims");
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_woken_claim_that_read_its_time_past_the_lead_is_the_only_one() {
    let Some(db) = counting_database().await else {
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect_with(db.options())
        .await
        .expect("a pool of the test's own connects");
    let app = RustStream::new(AppInfo::new("counted", "0.0.0"))
        .with_broker(notified(&pool), |b| b.include(counted_late));
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    asleep(&db.pool, 1).await;
    // The first wake asks for the lead of the database, about `LEAD`.
    let before = claims(&db.pool).await;
    wake(&db.pool).await;
    live::until("the claims of the wake", async || {
        claims(&db.pool).await - before >= 2
    })
    .await;
    tb.advance(SETTLED).await.expect("no claim follows");
    assert_eq!(claims(&db.pool).await - before, 2);
    // Every connection is out, so the claim of the next wake reads its "now" after the lead.
    let mut held = Vec::new();
    while let Ok(Ok(conn)) = tokio::time::timeout(LENT, pool.acquire()).await {
        held.push(conn);
    }
    let before = claims(&db.pool).await;
    wake(&db.pool).await;
    tokio::time::sleep(LEAD + SETTLED).await;
    drop(held);
    live::until("the claim of the wake", async || {
        claims(&db.pool).await > before
    })
    .await;
    tb.advance(SETTLED).await.expect("no claim follows");
    assert_eq!(claims(&db.pool).await - before, 1);
    tb.shutdown().await.expect("the app stops");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_does_not_wait_for_the_question_about_the_clock() {
    let Some(db) = database().await else { return };
    // `clock_timestamp()` of the test's database takes a minute, so the question hangs.
    for statement in [
        "CREATE FUNCTION public.clock_timestamp() RETURNS timestamptz LANGUAGE plpgsql \
         AS $$ BEGIN PERFORM pg_sleep(60); RETURN now(); END $$",
        "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET search_path = public, pg_catalog', \
         current_database()); END $$",
    ] {
        sqlx::query(statement)
            .execute(&db.pool)
            .await
            .expect("the clock is slowed");
    }
    // Sessions opened from now on look in `public` first.
    let pool = PgPool::connect_with(db.options())
        .await
        .expect("a pool of the test's own connects");
    let app = RustStream::new(AppInfo::new("stamped", "0.0.0"))
        .with_broker(notified(&pool), |b| b.include(skewed));
    let tb = TestApp::start_live_within(app, WOKEN)
        .await
        .expect("the app starts");
    tb.advance(IDLE)
        .await
        .expect("the subscription waits its interval");
    write(&db.pool, "a", 1).await;
    announce(&db.pool, "a").await;
    live::until("the question about the clock waits", async || {
        let asking: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND wait_event = 'PgSleep'",
        )
        .fetch_one(&db.pool)
        .await
        .expect("the sessions read");
        asking == 1
    })
    .await;
    tokio::time::timeout(SETTLED * 2, tb.shutdown())
        .await
        .expect("the shutdown does not wait for the database's clock")
        .expect("the app stops");
    // The question still runs on the server; the database drops with it.
    db.finish().await;
}
