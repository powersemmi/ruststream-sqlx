//! Two claimers on one table never take one row, in either form, on every stand.

#![cfg(all(
    feature = "inbox",
    feature = "chrono",
    feature = "json",
    feature = "testing"
))]

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::StreamExt;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, Settle, Subscriber, SubscriptionSource,
};
use ruststream_sqlx::{InboxQueue, SqlxBroker};

use crate::live;

const ROWS: usize = 200;

/// The id a delivery's payload names: each row of the suite carries its own id as text.
trait PayloadId {
    fn payload_id(&self) -> i64;
}

impl<Delivery: IncomingMessage> PayloadId for Delivery {
    fn payload_id(&self) -> i64 {
        str::from_utf8(self.payload())
            .expect("the payload is text")
            .parse()
            .expect("the payload is an id")
    }
}

/// How long a claimer waits for its next row before it looks whether any is left.
const LOOK: Duration = Duration::from_millis(100);

live::matrix! {
    // Real concurrency: two brokers, each with its own claim loop, on a multi-threaded runtime.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_claimers_never_share_a_row() {
        let Some(db) = database().await else { return };
        let ids: BTreeSet<i64> = db.plain_ids(ROWS).await;
        let acked = Arc::new(AtomicUsize::new(0));
        let claim = async move |pool: sqlx::Pool<Db>, acked: Arc<AtomicUsize>, total: usize| -> Vec<i64> {
            let connected = SqlxBroker::new(pool)
                .poll_interval(Duration::from_millis(10))
                .connect()
                .await
                .expect("connects");
            let mut subscriber = InboxQueue::<Plain>::new("plain")
                .subscribe(&connected)
                .await
                .expect("opens");
            let mut taken = Vec::new();
            {
                let mut deliveries = pin!(subscriber.stream());
                let mut progress = Instant::now();
                // Until the two claimers acknowledged every row between them: a claim that brings
                // nothing for a while is asked again, as the other one may have taken the last row.
                while acked.load(Ordering::Acquire) < total {
                    let next = tokio::time::timeout(LOOK, deliveries.next()).await;
                    let Ok(next) = next else {
                        assert!(progress.elapsed() < live::GUARD, "every row is claimed");
                        continue;
                    };
                    progress = Instant::now();
                    let delivery = next.expect("the stream goes on").expect("a claim");
                    taken.push(delivery.payload_id());
                    delivery.ack().await.expect("the ack");
                    acked.fetch_add(1, Ordering::AcqRel);
                }
            }
            drop(subscriber);
            connected.shutdown().await.expect("stops");
            taken
        };
        let (first, second) = tokio::join!(
            tokio::spawn(claim(db.pool.clone(), Arc::clone(&acked), ids.len())),
            tokio::spawn(claim(db.pool.clone(), Arc::clone(&acked), ids.len())),
        );
        let (first, second) = (first.expect("joins"), second.expect("joins"));
        let shared: Vec<_> = first.iter().filter(|id| second.contains(id)).collect();
        assert!(shared.is_empty(), "rows delivered twice: {shared:?}");
        let all: BTreeSet<i64> = first.into_iter().chain(second).collect();
        assert_eq!(all, ids, "every row was delivered once");
        db.finish().await;
    }

    // A consumer that drops a delivery is free at once, whenever its row comes back: it is one
    // worker still. A claim for a second one would stay in flight while the first works, with a
    // connection and maybe a row nobody handles.
    #[tokio::test]
    async fn a_dropped_delivery_does_not_count_as_another_worker() {
        let Some(db) = database().await else { return };
        db.plain_ids(4).await;
        let connected = SqlxBroker::new(db.pool.clone())
            .connect()
            .await
            .expect("connects");
        let mut subscriber = InboxQueue::<Plain>::new("plain")
            .subscribe(&connected)
            .await
            .expect("opens");
        let in_use = || usize::try_from(db.pool.size()).expect("fits") - db.pool.num_idle();
        {
            let mut deliveries = pin!(subscriber.stream());
            let first = deliveries.next().await.expect("goes on").expect("claims");
            // A lease claim's connection goes back to the pool in a task of its own.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let one_in_work = in_use();
            drop(first);
            let second = deliveries.next().await.expect("goes on").expect("claims");
            second.ack().await.expect("settles");
            // The first one's release ends too, so nothing is in work.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let third = deliveries.next().await.expect("goes on").expect("claims");
            live::until("one delivery in work and no claim beside it", async || {
                in_use() <= one_in_work
            })
            .await;
            third.ack().await.expect("settles");
        }
        drop(subscriber);
        connected.shutdown().await.expect("stops");
        db.finish().await;
    }
}

/// What only SQLite runs: a claim of the service's own reads before it writes, so its transaction
/// takes the write lock first.
#[cfg(feature = "sqlite")]
mod on_sqlite {
    use chrono::{DateTime, Utc};
    use ruststream_sqlx::{Claim, Fetch, Inbox};
    use sqlx::{FromRow, Sqlite, SqliteConnection};

    use super::*;
    use crate::live::sqlite::database;

    /// A lease job whose claim and fetch are the service's own; the crate stamps each row the
    /// claim picked inside the claim's transaction.
    #[derive(Debug, Inbox, FromRow)]
    #[inbox(table = "plain_jobs", custom(claim, fetch))]
    struct OwnClaim {
        #[field(id, generated)]
        id: i64,
        #[field(attempt, generated)]
        attempt: i16,
        #[field(locked_until)]
        locked_until: Option<DateTime<Utc>>,
        #[field(payload)]
        payload: Vec<u8>,
    }

    impl Claim<Sqlite> for OwnClaim {
        async fn claim(
            conn: &mut SqliteConnection,
            _queue: &str,
            limit: i64,
        ) -> Result<Vec<i64>, sqlx::Error> {
            sqlx::query_scalar(
                "SELECT id FROM plain_jobs WHERE locked_until IS NULL ORDER BY id LIMIT ?",
            )
            .bind(limit)
            .fetch_all(conn)
            .await
        }
    }

    impl Fetch<Sqlite> for OwnClaim {
        async fn fetch(conn: &mut SqliteConnection, ids: &[i64]) -> Result<Vec<Self>, sqlx::Error> {
            // SQLite binds no list as one parameter: a select per id.
            let mut rows = Vec::with_capacity(ids.len());
            for id in ids {
                let row = sqlx::query_as(
                    "SELECT id, attempt, locked_until, payload FROM plain_jobs WHERE id = ?",
                )
                .bind(id)
                .fetch_one(&mut *conn)
                .await?;
                rows.push(row);
            }
            Ok(rows)
        }
    }

    // Two claims that each read, then write, in transactions opened without the write lock wait
    // for each other's table locks, and SQLite fails one of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_claimers_of_the_services_own_never_share_a_row() {
        let Some(db) = database().await else { return };
        let ids: BTreeSet<i64> = db.plain_ids(ROWS).await;
        let acked = Arc::new(AtomicUsize::new(0));
        let claim = async move |pool: sqlx::Pool<Sqlite>,
                                acked: Arc<AtomicUsize>,
                                total: usize|
                    -> Vec<i64> {
            let connected = SqlxBroker::new(pool)
                .poll_interval(Duration::from_millis(10))
                .connect()
                .await
                .expect("connects");
            let mut subscriber = InboxQueue::<OwnClaim>::new("plain")
                .subscribe(&connected)
                .await
                .expect("opens");
            let mut taken = Vec::new();
            {
                let mut deliveries = pin!(subscriber.stream());
                let mut progress = Instant::now();
                // Until the two claimers acknowledged every row between them: a claim that brings
                // nothing for a while is asked again, as the other one may have taken the last row.
                while acked.load(Ordering::Acquire) < total {
                    let next = tokio::time::timeout(LOOK, deliveries.next()).await;
                    let Ok(next) = next else {
                        assert!(progress.elapsed() < live::GUARD, "every row is claimed");
                        continue;
                    };
                    progress = Instant::now();
                    let delivery = next.expect("the stream goes on").expect("a claim");
                    taken.push(delivery.payload_id());
                    delivery.ack().await.expect("the ack");
                    acked.fetch_add(1, Ordering::AcqRel);
                }
            }
            drop(subscriber);
            connected.shutdown().await.expect("stops");
            taken
        };
        let (first, second) = tokio::join!(
            tokio::spawn(claim(db.pool.clone(), Arc::clone(&acked), ids.len())),
            tokio::spawn(claim(db.pool.clone(), Arc::clone(&acked), ids.len())),
        );
        let (first, second) = (first.expect("joins"), second.expect("joins"));
        let shared: Vec<_> = first.iter().filter(|id| second.contains(id)).collect();
        assert!(shared.is_empty(), "rows delivered twice: {shared:?}");
        let all: BTreeSet<i64> = first.into_iter().chain(second).collect();
        assert_eq!(all, ids, "every row was delivered once");
        let _ = |row: OwnClaim| (row.id, row.attempt, row.locked_until, row.payload);
        db.finish().await;
    }
}
