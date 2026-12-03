//! Two groups of one table claimed side by side, in every form that locks or leases rows, on every
//! server: a claim of one group never hides a row of the other.

use std::pin::pin;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use ruststream::prelude::*;
use ruststream::{
    BatchSubscriber, Broker, ConnectedBroker, IncomingMessage, Settle, SubscriptionSource,
};
use ruststream_sqlx::{InboxQueue, Insert, SqlxBroker};
use sqlx::Pool;

use crate::live::{self, NextBatch, handed_over};

/// A poll far longer than the test: a claim that comes back empty waits it out and fails the test.
const POLL: Duration = Duration::from_secs(60);

/// How long a claim of a due row may take, far above what it needs.
const CLAIMED: Duration = Duration::from_secs(5);

live::server_matrix! {
    /// Writes `jobs` with the service's own SQL, as a producer would.
    async fn seed(pool: &Pool<Db>, jobs: Vec<SendEmail>) {
        let mut conn = pool.acquire().await.expect("the pool lends a connection");
        for job in jobs {
            job.insert(&mut *conn).await.expect("the job writes");
        }
    }

    // Group `a` holds fewer rows than its claim asks for, so the claim reads to the end of its
    // group in the claim order's index, where the head of group `b` comes next. The claim of `b`
    // runs while `a`'s batch is in work, and finds its head at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_claim_in_work_hides_no_row_of_the_next_group() {
        let Some(db) = database().await else { return };
        let due = Utc::now() - TimeDelta::seconds(1);
        seed(
            &db.pool,
            vec![
                SendEmail {
                    retry_after: due,
                    ..SendEmail::queued("a", b"first".to_vec())
                },
                SendEmail {
                    retry_after: due,
                    ..SendEmail::queued("b", b"second".to_vec())
                },
            ],
        )
        .await;
        let connected = SqlxBroker::new(db.pool.clone())
            .poll_interval(POLL)
            .connect()
            .await
            .expect("connects");
        let mut first = InboxQueue::<SendEmail>::new("a")
            .subscribe(&connected)
            .await
            .expect("opens");
        let mut second = InboxQueue::<SendEmail>::new("b")
            .subscribe(&connected)
            .await
            .expect("opens");
        {
            let mut held = pin!(first.batches(nonzero!(4_usize)));
            let batch = handed_over(&mut held.next().await.expect("a batch").expect("the claim"));
            assert_eq!(batch.len(), 1, "group a holds one row");
            let mut next = pin!(second.batches(nonzero!(4_usize)));
            let mut claimed = tokio::time::timeout(CLAIMED, next.next())
                .await
                .expect("the claim of group b finds its head while group a is in work")
                .expect("a batch")
                .expect("the claim");
            let claimed = handed_over(&mut claimed);
            let payloads: Vec<&[u8]> = claimed.iter().map(IncomingMessage::payload).collect();
            assert_eq!(payloads, [b"second".as_slice()]);
            for delivery in claimed {
                delivery.ack().await.expect("the ack");
            }
            for delivery in batch {
                delivery.ack().await.expect("the ack");
            }
        }
        drop((first, second));
        connected.shutdown().await.expect("stops");
        db.finish().await;
    }
}
