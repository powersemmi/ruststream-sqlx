//! The settlement of a lease delivery on a connection of its own, by the lease it holds, and the
//! release of a lease delivery dropped unsettled.

use std::fmt::Debug;
#[cfg(feature = "testing")]
use std::sync::Arc;

use ruststream::AckError;
use sqlx::Pool;
use tokio::runtime::Handle;
use tokio::time::timeout;

use super::{LeaseBook, Slot};
use crate::home;
#[cfg(feature = "testing")]
use crate::inbox::broker::Shared;
#[cfg(feature = "testing")]
use crate::inbox::claims::Releasing;
use crate::inbox::database::QueueDatabase;
use crate::inbox::delivery::settle::{Step, run_step};
use crate::inbox::engine::{self, Events, Now, Settled, Settling};
use crate::inbox::error::SqlxBrokerError;
use crate::inbox::form::advisory::session::CLOSE_TIMEOUT;
use crate::inbox::queue::Queue;
#[cfg(feature = "testing")]
use crate::inbox::testing::{QueueAt, off_clock};
use crate::inbox::tx::PoolTx;

/// Settles the delivery in `slot` of `book`'s subscription on a connection of its own, committed
/// at once, by the lease it holds once no extension of that lease is in flight.
///
/// A statement that fails leaves the row under its lease, which returns it once it runs out, as
/// after a crash.
pub(crate) async fn settle_leased<DB, Row>(
    book: &LeaseBook<DB, Row>,
    slot: Slot,
    cx: &Settling,
    id: &Row::Id,
    step: Step,
) -> Result<Settled, sqlx::Error>
where
    DB: QueueDatabase,
    Row: Events<DB>,
{
    // The delivery leaves the book before anything else, so a settlement dropped midway leaves
    // the keeper no lease to extend.
    let Ok(held) = book.settling(slot).await else {
        // The keeper found the row under another lease: nothing this settlement runs takes effect.
        return Ok(Settled::Lost);
    };
    run_leased::<DB, Row>(book.pool(), book.runtime(), cx, id, &held, step).await
}

/// Runs the statement of `step` for the row `id` on a connection of `pool`, committed at once,
/// by the lease `held` the delivery held when it left its book. The connection is taken as if on
/// `home`, the runtime the broker connected on, wherever the settlement runs.
pub(crate) async fn run_leased<DB, Row>(
    pool: &Pool<DB>,
    home: &Handle,
    cx: &Settling,
    id: &Row::Id,
    held: &Row::Token,
    step: Step,
) -> Result<Settled, sqlx::Error>
where
    DB: QueueDatabase,
    Row: Events<DB>,
{
    let overridden = step.overridden(Row::SHAPE);
    let split = matches!(step, Step::DeadLetter(_)) && cx.queue.prepared.dead_letter_then.is_some();
    if !overridden && !split {
        let mut conn = home::acquire(pool, home).await?;
        return run_step::<DB, Row>(&mut conn, cx, id, Some(held), step).await;
    }
    // The service's own SQL names no lease, so its transaction first confirms the delivery still
    // holds one: the lease written over itself. A move the dialect splits in two runs in one
    // transaction too, so a half-moved row never shows.
    let mut tx = PoolTx::open(home::acquire(pool, home).await?, None).await?;
    let settled = async {
        if overridden && Row::extend(&mut tx, cx, id, held, held).await? == Settled::Lost {
            return Ok(Settled::Lost);
        }
        run_step::<DB, Row>(&mut tx, cx, id, Some(held), step).await
    }
    .await;
    match settled {
        Ok(Settled::Written | Settled::Untouched) => tx.commit().await?,
        Ok(Settled::Lost) => tx.rollback().await?,
        Err(error) => {
            // A rollback that fails leaves the transaction to its drop, which closes the
            // connection.
            let _ = tx.rollback().await;
            return Err(error);
        }
    }
    settled
}

/// Why a lease delivery was dropped unsettled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unsettled {
    /// It was handed out of the stream, and its attempt stays spent.
    Received,
    /// It waited in the subscription, so no handler saw it: its attempt goes back.
    Unseen,
}

/// Releases the row of the lease delivery in `slot`, dropped unsettled, while it still holds the
/// delivery's lease, so the row returns to the queue at once. It gives up past the limit of a
/// close, so a database that does not answer holds no `shutdown`. `true` when the release took
/// effect.
pub(crate) async fn release<DB, Row>(
    book: &'static LeaseBook<DB, Row>,
    slot: Slot,
    queue: &'static Queue,
    id: Row::Id,
    now: Now,
    unsettled: Unsettled,
) -> bool
where
    DB: QueueDatabase,
    Row: Events<DB>,
{
    let cx = Settling { queue, now };
    let released = async {
        if unsettled == Unsettled::Received || queue.prepared.give_back.is_none() {
            return settle_leased::<DB, Row>(book, slot, &cx, &id, Step::Retry).await;
        }
        let Ok(held) = book.settling(slot).await else {
            return Ok(Settled::Lost);
        };
        let mut conn = home::acquire(book.pool(), book.runtime()).await?;
        engine::give_back::<DB, Row>(&mut conn, &cx, &id, &held).await
    };
    let released = timeout(CLOSE_TIMEOUT, released)
        .await
        .unwrap_or_else(|elapsed| Err(sqlx::Error::Io(elapsed.into())));
    match released {
        Ok(settled) => settled == Settled::Written,
        Err(error) => {
            tracing::warn!(
                target: "ruststream_sqlx",
                subscription = queue.name,
                table = queue.table,
                row = queue.row,
                ?id,
                %error,
                "a delivery dropped unsettled could not release its row; the row returns once its \
                 lease runs out",
            );
            false
        }
    }
}

/// The release of an in-process lease delivery dropped unsettled: off a paused clock, and in the
/// harness's books, where the row is counted again before it is back.
#[cfg(feature = "testing")]
pub(crate) fn release_in_process<DB, Row>(
    connection: Arc<Shared<DB>>,
    book: &'static LeaseBook<DB, Row>,
    slot: Slot,
    queue: &'static Queue,
    id: Row::Id,
    unsettled: Unsettled,
    releasing: Option<Releasing>,
) where
    DB: QueueDatabase,
    Row: Events<DB>,
{
    // The delivery leaves the books now, with its row counted again first: the release commits
    // before its task resumes, so a claim may take the row and its handler settle it in between,
    // and the books would count the dropped delivery after the redelivery is done.
    connection.harness.returned(QueueAt::read(queue));
    // `shutdown` waits for the release.
    let counted = book.closing().count();
    drop(book.runtime().spawn(async move {
        let _counted = counted;
        let _releasing = releasing;
        let now = connection.harness.now();
        let released = off_clock(release::<DB, Row>(book, slot, queue, id, now, unsettled))
            .await
            .unwrap_or(false);
        if !released {
            connection.harness.refused(QueueAt::read(queue));
        }
    }));
}

/// The error of a settlement that found its row under another lease.
pub(crate) fn lease_lost<Id: Debug>(queue: &Queue, id: &Id) -> AckError {
    AckError::Broker(Box::new(SqlxBrokerError::LeaseLost {
        subscription: queue.name.to_owned(),
        table: queue.table.to_owned(),
        row: queue.row,
        id: format!("{id:?}"),
    }))
}
