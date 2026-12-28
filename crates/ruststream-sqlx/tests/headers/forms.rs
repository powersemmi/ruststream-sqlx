//! A message assembled from a headers struct holds its row in the headers struct's form, as a flat
//! table's delivery does: the lease form extends the lease of a long handler's row, and the
//! advisory lock form frees the key once the delivery settles.

use std::future::{Future, ready};
use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;
use ruststream::testing::TestApp;
use ruststream::{ConnectedBroker, Settle, Subscriber, SubscriptionSource};
use ruststream_sqlx::prelude::*;
use sqlx::{Database, Pool};

use super::POLL;
use crate::live;

/// A lease the handler outlasts, on the paused clock of the in-process mode.
const LONG_LEASE: Duration = Duration::from_secs(10);

/// A stand's database, and where it keeps the advisory locks the broker's sessions hold.
trait DatabaseLocks: Database {
    /// How many of the locks the broker takes on `keys` the database holds now; `None` where it
    /// keeps none, as SQLite does, whose keys in work live in the process.
    fn locks_held(pool: &Pool<Self>, keys: &[&str]) -> impl Future<Output = Option<i64>> + Send;
}

#[cfg(feature = "postgres")]
impl DatabaseLocks for sqlx::Postgres {
    async fn locks_held(pool: &Pool<Self>, _: &[&str]) -> Option<i64> {
        Some(live::postgres::advisory_locks(pool).await)
    }
}

#[cfg(feature = "mysql")]
impl DatabaseLocks for sqlx::MySql {
    async fn locks_held(pool: &Pool<Self>, keys: &[&str]) -> Option<i64> {
        let mut held = 0;
        for key in keys {
            let name = live::mysql::lock_name(pool, key).await;
            if live::mysql::lock_held(pool, &name).await {
                held += 1;
            }
        }
        Some(held)
    }
}

#[cfg(feature = "sqlite")]
impl DatabaseLocks for sqlx::Sqlite {
    fn locks_held(_: &Pool<Self>, _: &[&str]) -> impl Future<Output = Option<i64>> + Send {
        ready(None)
    }
}

live::lease_stands! {
    #[subscriber(InboxQueue::<OrderJob>::new("orders").lease(LONG_LEASE))]
    async fn longer_than_the_lease(_job: &OrderJob) -> HandlerOutcome {
        // The handler's own work outlasts two leases; the keeper extends the row meanwhile.
        tokio::time::sleep(LONG_LEASE * 5 / 2).await;
        HandlerOutcome::ack()
    }

    // The in-process mode keeps the paused clock still while the database answers, so a lease
    // lapses only where the keeper did not extend it, however slow the database is.
    #[tokio::test]
    async fn a_lease_extension_keeps_a_long_handlers_row() {
        let Some(db) = database().await else { return };
        db.mail(&[OrderJob::queued("orders", "acme", None, 7).headers]).await;
        let broker = SqlxBroker::new(db.pool.clone()).poll_interval(Duration::from_millis(500));
        let app = RustStream::new(AppInfo::new("shop", "0.0.0")).with_broker(broker, |b| {
            // A second worker claims whatever is claimable: it would take the row if the lease
            // lapsed.
            b.include(longer_than_the_lease.workers(nonzero!(2)))
        });
        tokio::time::pause();
        let tb = TestApp::start(app).await.expect("the app starts");
        // A row whose lease lapses is claimed again while its handler still works, without end.
        tokio::time::timeout(LONG_LEASE * 10, tb.settle())
            .await
            .expect("the deliveries never settled: the keeper let their leases lapse")
            .expect("the handler finishes");
        tb.broker::<SqlxBroker<Db>>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        assert_eq!(
            live::unpaused(db.count("headed_jobs")).await,
            0,
            "the long handler's acknowledgement took effect"
        );
        tokio::time::resume();
        tb.shutdown().await.expect("the app stops");
        db.finish().await;
    }
}

live::advisory_stands! {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delivery_acks_and_frees_its_key() {
        let Some(db) = database().await else { return };
        db.mail(&[OrderJob::queued("orders", "acme", None, 7).headers]).await;
        // The subject is the key a delivery holds, so the delivery is read off the subscription.
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(POLL)
            .connect()
            .await
            .expect("the broker connects");
        let mut subscriber = InboxQueue::<OrderJob>::new("orders")
            .subscribe(&connected)
            .await
            .expect("the subscription opens");
        {
            let mut deliveries = pin!(subscriber.stream());
            let delivery = deliveries.next().await.expect("a delivery").expect("the claim");
            delivery.ack().await.expect("the delivery acknowledges");
        }
        assert_eq!(db.count("headed_jobs").await, 0, "the job is done");
        // The key the headers struct's template names, over its `job_id`.
        if let Some(held) = <Db as DatabaseLocks>::locks_held(&db.pool, &["order-1"]).await {
            assert_eq!(held, 0, "the database holds advisory locks of the broker");
        }
        drop(subscriber);
        connected.shutdown().await.expect("the broker shuts down");
        db.finish().await;
    }
}
