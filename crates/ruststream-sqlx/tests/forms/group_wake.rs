//! A FIFO group does not wait out the poll interval: a settlement of the subscription brings the
//! next row of the group. While a row of the group is in work, no other subscription takes a row
//! of it, and a delivery dropped unsettled gives the other subscription that row, never the one
//! behind it.

#![cfg(all(
    feature = "inbox",
    feature = "chrono",
    feature = "json",
    feature = "testing"
))]

use std::fmt::Debug;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use futures::StreamExt;
use ruststream::prelude::*;
use ruststream::testing::TestApp;
use ruststream::{
    BatchSlot, BatchStream, BatchSubscriber, Broker, ConnectedBroker, IncomingMessage, Settle,
    Subscriber, SubscriptionSource,
};
use ruststream_sqlx::{InboxQueue, InboxSettings, Insert, SqlxBroker};
use serde::Deserialize;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata};

use crate::live;
use crate::live::rows::PUBLISHED_PRIORITY;

/// The group the suite's rows belong to.
const ACCOUNT: &str = "acct-wake";

/// The longest a test waits for a row its broker should claim at once.
const CLAIMED: Duration = Duration::from_secs(5);

/// How long a test lets a claim come back empty and the subscription start to wait.
const MOMENT: Duration = Duration::from_millis(500);

/// The same where a test does it round after round.
const HELD: Duration = Duration::from_millis(100);

/// A poll interval no test waits out: only a wake brings the next row in time.
const AN_HOUR: Duration = Duration::from_secs(3600);

#[derive(Debug, Deserialize)]
struct Posting {
    #[allow(dead_code)]
    n: u32,
}

/// The payload of the `n`th posting.
fn posting(n: u32) -> Vec<u8> {
    format!("{{\"n\":{n}}}").into_bytes()
}

live::fifo_matrix! {
    /// Writes `count` rows of the group, in claim order, as a producer outside the service would.
    async fn rows(pool: &sqlx::Pool<Db>, count: u32) {
        let mut conn = pool.acquire().await.expect("a connection");
        let due = Utc::now();
        for n in 1..=count {
            Entry::new(ACCOUNT, PUBLISHED_PRIORITY, due, &posting(n))
                .insert(&mut *conn)
                .await
                .expect("the entry writes");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_settlement_brings_the_next_row_of_the_group() {
        let Some(db) = database().await else { return };
        rows(&db.pool, 2).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Entry>::new(ACCOUNT)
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
            assert_eq!(first.payload(), posting(1));
            let held = tokio::time::timeout(MOMENT, deliveries.next()).await;
            assert!(held.is_err(), "a row came while its group had one in work");
            first.ack().await.expect("the row settles");
            let second = tokio::time::timeout(CLAIMED, deliveries.next())
                .await
                .expect("the settlement brings the next row of the group")
                .expect("the stream goes on")
                .expect("the claim");
            assert_eq!(second.payload(), posting(2));
            second.ack().await.expect("the row settles");
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delivery_dropped_unsettled_brings_its_row_again() {
        let Some(db) = database().await else { return };
        rows(&db.pool, 2).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Entry>::new(ACCOUNT)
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
            assert!(held.is_err(), "a row came while its group had one in work");
            drop(first);
            let again = tokio::time::timeout(CLAIMED, deliveries.next())
                .await
                .expect("the dropped delivery's row comes again")
                .expect("the stream goes on")
                .expect("the claim");
            assert_eq!(again.payload(), posting(1));
            again.ack().await.expect("the row settles");
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }

    // In the row lock form the delivery's own transaction keeps the group until its connection
    // closed, so a wake before that end finds the group held. Each round drops one delivery.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transactional_delivery_dropped_unsettled_brings_its_row_again() {
        let Some(db) = database().await else { return };
        rows(&db.pool, 1).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut source = None;
        let _ = post::<()>.transactional().map_source(|queue| source.insert(queue).clone());
        let mut subscriber = source
            .expect("the mount has a source")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut deliveries = pin!(subscriber.stream());
            let mut held = tokio::time::timeout(CLAIMED, deliveries.next())
                .await
                .expect("the row is claimed")
                .expect("the stream goes on")
                .expect("the claim");
            for round in 1..=20 {
                let beside = tokio::time::timeout(HELD, deliveries.next()).await;
                assert!(beside.is_err(), "a row came while its group had one in work");
                drop(held);
                held = tokio::time::timeout(CLAIMED, deliveries.next())
                    .await
                    .unwrap_or_else(|_| panic!("drop {round}: the row comes again"))
                    .expect("the stream goes on")
                    .expect("the claim");
                assert_eq!(held.payload(), posting(1));
            }
            held.ack().await.expect("the row settles");
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_settlement_brings_the_next_row_of_the_group() {
        let Some(db) = database().await else { return };
        rows(&db.pool, 2).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(AN_HOUR)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<Entry>::new(ACCOUNT)
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut batches = pin!(subscriber.batches(nonzero!(4_usize)));
            let mut slot = <Vec<_> as BatchSlot>::with_capacity(nonzero!(4_usize));
            for n in 1..=2 {
                tokio::time::timeout(CLAIMED, poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot)))
                    .await
                    .expect("the settlement brings the next row of the group")
                    .expect("the stream goes on")
                    .expect("the claim");
                assert_eq!(slot.len(), 1);
                let delivery = slot.pop().expect("one delivery");
                assert_eq!(delivery.payload(), posting(n));
                if n == 1 {
                    let held = tokio::time::timeout(
                        MOMENT,
                        poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot)),
                    )
                    .await;
                    assert!(held.is_err(), "a row came while its group had one in work");
                }
                delivery.ack().await.expect("the row settles");
            }
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }

    #[subscriber(InboxQueue::<Entry>::new(ACCOUNT))]
    async fn post(_posting: &Posting) -> HandlerOutcome {
        // The handler's work, long enough for the other workers to claim meanwhile.
        tokio::time::sleep(Duration::from_millis(2)).await;
        HandlerOutcome::ack()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_group_goes_through_workers_without_waiting_for_the_poll() {
        let Some(db) = database().await else { return };
        rows(&db.pool, 8).await;
        let app = RustStream::new(AppInfo::new("ledger", "0.0.0"))
            .with_broker(SqlxBroker::new(db.pool.clone()).poll_interval(AN_HOUR), |b| {
                b.include(post.workers(nonzero!(4)))
            });
        let tb = TestApp::start_live(app).await.expect("the app starts");
        live::called!(tb, SqlxBroker<Db>, ACCOUNT, 8);
        tb.shutdown().await.expect("the app stops");
        db.finish().await;
    }
}

/// The statements logged while it is the thread's subscriber that name the ledger: a claim logs
/// its statements as they end.
#[derive(Clone, Default)]
struct LedgerStatements(Arc<AtomicUsize>);

struct Names<'a>(&'a mut bool);

impl Visit for Names<'_> {
    fn record_debug(&mut self, _: &Field, value: &dyn Debug) {
        *self.0 |= format!("{value:?}").contains("ledger");
    }
}

impl tracing::Subscriber for LedgerStatements {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query"
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut ledger = false;
        event.record(&mut Names(&mut ledger));
        self.0.fetch_add(usize::from(ledger), Ordering::Relaxed);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// What another subscription to the group gets while one holds its head, on the servers, where a
/// second connection claims beside the first.
mod second_reader {
    #[allow(unused_imports)]
    use super::*;

    /// A claim logs one statement where the group is refused and two where it is taken: four are
    /// two claims or more, the first of which ended before the next began.
    const TWO_CLAIMS: usize = 4;

    crate::live::server_matrix! {
        async fn write(pool: &sqlx::Pool<Db>) {
            let mut conn = pool.acquire().await.expect("a connection");
            let due = Utc::now();
            for n in 1..=2 {
                Entry::new(ACCOUNT, PUBLISHED_PRIORITY, due, &posting(n))
                    .insert(&mut *conn)
                    .await
                    .expect("the entry writes");
            }
        }

        async fn broker(pool: &sqlx::Pool<Db>) -> ruststream_sqlx::ConnectedSqlxBroker<Db> {
            SqlxBroker::new(pool.clone())
                .lease(Duration::from_secs(600))
                .poll_interval(Duration::from_millis(20))
                .connect()
                .await
                .expect("the broker connects")
        }

        macro_rules! subscription {
            ($connected:expr) => {
                InboxQueue::<Entry>::new(ACCOUNT)
                    .subscribe(&$connected)
                    .await
                    .expect("the subscription opens")
            };
        }

        /// The next delivery of `$deliveries`, which has the payload of the `$n`th posting, and
        /// is acknowledged.
        macro_rules! takes {
            ($deliveries:expr, $n:literal) => {{
                let delivery = tokio::time::timeout(CLAIMED, $deliveries.next())
                    .await
                    .expect("the row comes")
                    .expect("the stream goes on")
                    .expect("the claim");
                assert_eq!(delivery.payload(), posting($n));
                delivery.ack().await.expect("the row settles");
            }};
        }

        #[tokio::test]
        async fn another_subscription_takes_nothing_until_the_head_settles() {
            let Some(db) = database().await else { return };
            write(&db.pool).await;
            let (holder, other) = (broker(&db.pool).await, broker(&db.pool).await);
            let mut holding = subscription!(holder);
            let mut waiting = subscription!(other);
            {
                let head = pin!(holding.stream())
                    .next()
                    .await
                    .expect("the stream goes on")
                    .expect("the claim takes the head");
                assert_eq!(head.payload(), posting(1));
                let mut deliveries = pin!(waiting.stream());
                let statements = LedgerStatements::default();
                let _logged = tracing::subscriber::set_default(statements.clone());
                tokio::select! {
                    _ = deliveries.next() => {
                        panic!("a row of the group went into work beside its head")
                    }
                    () = live::until("claims that took nothing", async || {
                        statements.0.load(Ordering::Relaxed) >= TWO_CLAIMS
                    }) => {}
                }
                // The claim still in flight goes on beside the settlement: left unpolled, it would
                // keep what it locked, and the settlement would wait for it.
                let (settled, second) = tokio::join!(head.ack(), deliveries.next());
                settled.expect("the head settles");
                let second = second.expect("the stream goes on").expect("the claim");
                assert_eq!(second.payload(), posting(2));
                second.ack().await.expect("the row settles");
            }
            drop((holding, waiting));
            holder.shutdown().await.expect("the broker shuts down");
            other.shutdown().await.expect("the broker shuts down");
            db.finish().await;
        }

        #[tokio::test]
        async fn a_head_dropped_unsettled_is_what_another_subscription_takes() {
            let Some(db) = database().await else { return };
            write(&db.pool).await;
            let (holder, other) = (broker(&db.pool).await, broker(&db.pool).await);
            let mut holding = subscription!(holder);
            let mut waiting = subscription!(other);
            {
                let head = pin!(holding.stream())
                    .next()
                    .await
                    .expect("the stream goes on")
                    .expect("the claim takes the head");
                drop(head);
                let mut deliveries = pin!(waiting.stream());
                takes!(deliveries, 1);
                takes!(deliveries, 2);
            }
            drop((holding, waiting));
            holder.shutdown().await.expect("the broker shuts down");
            other.shutdown().await.expect("the broker shuts down");
            db.finish().await;
        }

        // The head's claim is cut short at several points of its way: before it took the group,
        // between its statements, and after it took the head.
        #[tokio::test]
        async fn a_head_whose_claim_is_cut_short_is_what_another_subscription_takes() {
            let Some(db) = database().await else { return };
            let (holder, other) = (broker(&db.pool).await, broker(&db.pool).await);
            for cut in [0, 1, 2, 4, 8, 16, 32, 64] {
                write(&db.pool).await;
                let mut holding = subscription!(holder);
                {
                    let mut deliveries = pin!(holding.stream());
                    // A delivery the claim made before the cut drops here, unsettled.
                    drop(tokio::time::timeout(Duration::from_millis(cut), deliveries.next()).await);
                }
                drop(holding);
                let mut waiting = subscription!(other);
                {
                    let mut deliveries = pin!(waiting.stream());
                    takes!(deliveries, 1);
                    takes!(deliveries, 2);
                }
            }
            holder.shutdown().await.expect("the broker shuts down");
            other.shutdown().await.expect("the broker shuts down");
            db.finish().await;
        }
    }
}
