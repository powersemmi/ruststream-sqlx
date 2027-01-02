//! `InboxSubscriber`: the claim loop a subscription's stream runs.

use std::collections::VecDeque;
use std::fmt;
use std::future::{Future, poll_fn};
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::Stream;
use ruststream::{BatchStream, BatchSubscriber, Subscriber};
use ruststream_sqlx_dialect::Role;
use sqlx::Pool;
use sync_wrapper::SyncWrapper;
use tokio::sync::Notify;
use tokio_util::sync::DropGuard;

use super::batch::{self, BatchLane};
use super::broker::Shared;
use super::claims::{Abandon, Claims, Flow, InWork, Settled, Spread};
use super::database::QueueDatabase;
use super::delivery::InboxDelivery;
use super::engine::{self, Claimed, Claiming, Events, Leasing, Now};
use super::error::SqlxBrokerError;
use super::form::advisory::claim::{Advised, claim_advised};
use super::form::advisory::session::Closing;
use super::form::advisory::{LockBook, LockHold};
use super::form::lease::LeaseBook;
use super::form::lease::claim::{begin_work, claim_leased};
use super::form::row_lock::claim_locked;
use super::queue::{Queue, Registration};
#[cfg(feature = "testing")]
use super::testing::{QueueAt, cancelled, off_clock};
use super::transactional::{InboxMode, Plain, TxBook};
use super::tx::PoolTx;
use crate::inbox::pools::ServicePool;

mod skew;

pub(crate) use skew::Sight;
use skew::Skew;

/// How long a subscription waits after a claim failed, so a persistent failure cannot spin the
/// loop.
const CLAIM_RETRY: Duration = Duration::from_secs(1);

/// The subscriber an [`InboxQueue`](crate::InboxQueue) opens: a stream of deliveries claimed from
/// the table.
///
/// The stream claims when it is polled: up to the batch size for a batch handler, and one row for
/// a single-message handler, with a claim in flight for each free worker of a handler mounted with
/// `workers(n)`. The subscription holds at most the pool's size less one connection, and a claim
/// beside another one starts only while the pool has a connection to spare, so the pool keeps one
/// for the handlers. It keeps one claim in flight on SQLite, which takes one writer at a time, and
/// on a table whose groups keep their order or that has a `partition_key` column, whose order claims
/// that run at once could break, and where a lease claim stamps its rows in a transaction, as on
/// MySQL and MariaDB. On SQLite a lease claim takes a row for every worker the subscription has
/// seen, and the rows past the free workers wait in the subscription for the next free worker.
/// After a claim that filled its limit the next one runs at once; after one that found fewer rows
/// it waits the poll interval, or until a publisher of the same broker writes a row of its table
/// and group (a row the service writes through its own SQL or a handler's transaction waits for the
/// interval). A write that lands while the subscription claims ends its next wait at once. In the
/// advisory lock form a claim that took nothing and lost a row to another claim is followed by
/// another at once, up to eight in a row. Where a settlement may free a row (a table whose groups
/// keep their order, or an advisory key that leaves out the id), a settlement of a delivery of the
/// subscription ends the wait too; a settlement by another process is found at the poll interval. A
/// failed claim reaches the stream as an error item and the next claim waits one second. After
/// `shutdown` the stream ends.
///
/// In the row lock form a message in work holds one connection, and a batch one for all its
/// messages. A batch's settlements take effect together, when the last of its deliveries
/// finishes: a settlement whose statement fails rolls the whole batch back, and its rows return.
/// A batch that holds a row whose statement always fails therefore rolls back and returns all of
/// its rows on every attempt, until the service's SQL or schema is fixed.
///
/// In the lease form the claim commits at once and holds no connection: each delivery, in a batch
/// or alone, takes a connection only while it settles, and its settlement takes effect on its own;
/// in transactional mode a delivery holds its transaction's connection until it settles.
/// A task on the runtime the broker connected on extends the lease of every delivery in work each
/// half lease, on one connection, until the subscriber drops or the broker shuts down; a delivery
/// that waits in the subscription for a worker counts as in work there. A subscriber dropped with
/// deliveries waiting returns their rows at once.
///
/// In the advisory lock form each message in work holds a connection of its own, in a batch too,
/// and its session holds the lock on the row's key: outside transactional mode no transaction
/// stays open while the handler works. A claim selects candidates, locks each key on a session
/// and takes the row while it is still claimable; a batch takes idle connections first and opens
/// new ones while the pool has room, so a batch larger than the pool shrinks instead of waiting. A
/// settlement runs its statement on the session, then releases the lock and returns the connection
/// to the pool. A delivery dropped unsettled closes its connection on the runtime the broker
/// connected on, after releasing the lock, and its row returns at once. SQLite keeps no such
/// locks: the process keeps the keys in work instead, so one process serves a database file.
///
/// In transactional mode, a registration mounted with
/// [`transactional`](crate::InboxSettings::transactional), each delivery lends its handler the
/// transaction it settles in, opened at the table's isolation level or SQLite mode. In the row lock
/// form that is the claim's: the subscription sets a savepoint after each claim that took a row, so
/// a settlement other than acknowledgement can discard what the handler wrote. In the lease form
/// the subscription opens a transaction for each delivery once its claim committed; in the advisory
/// lock form, on the delivery's session once its row is taken. Transactional mode serves single
/// deliveries: the subscriber delivers no batches in it.
///
/// A table whose groups keep their order (`#[field(group, fifo = true)]`) has one row of a group
/// in work at a time. A claim takes the group's head, its first unfinished row in claim order, and
/// takes nothing while another row of the group is in work, a row that entered the group ahead of
/// it included. The claim first takes the group in its transaction with the guard its dialect
/// builds, so subscriptions to one group on separate brokers keep the order too. A batch of such a
/// table holds one row, and a handler mounted with `workers(n)` handles the group's rows one after
/// another, each claimed as the one before it settles.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "postgres")]
/// # mod demo {
/// use ruststream_sqlx::prelude::*;
/// use serde::Deserialize;
/// use sqlx::PgPool;
///
/// /// Changes to push to a CRM, one group per customer, each group in order.
/// #[derive(Inbox, sqlx::FromRow)]
/// #[inbox(table = "crm_jobs")]
/// pub struct SyncChange {
///     #[field(id, generated)]
///     id: i64,
///     #[field(group, fifo = true)]
///     customer: String,
///     #[field(payload)]
///     payload: Vec<u8>,
/// }
///
/// #[derive(Deserialize)]
/// struct Change {
///     field: String,
/// }
///
/// // The mount's subscription is an `InboxSubscriber<Postgres, SyncChange>` reading group `acme`.
/// #[subscriber(InboxQueue::<SyncChange>::new("acme"))]
/// async fn push(change: &Change) -> HandlerOutcome {
///     tracing::info!(field = %change.field, "pushing");
///     HandlerOutcome::ack()
/// }
///
/// pub fn app(pool: PgPool) -> RustStream {
///     RustStream::new(AppInfo::new("crm-sync", "0.1.0")).with_broker(SqlxBroker::new(pool), |b| {
///         // Four workers, and still one change of the group at a time, in order.
///         b.include(push.workers(nonzero!(4)))
///     })
/// }
/// # }
/// # fn main() {}
/// ```
///
/// A handler of a slice takes one claim of up to `batch(n)` rows, and each delivery settles its own
/// row:
///
/// ```no_run
/// # #[cfg(all(feature = "inbox", feature = "postgres"))]
/// # mod demo {
/// use ruststream_sqlx::prelude::*;
/// use serde::Deserialize;
/// use sqlx::PgPool;
///
/// #[derive(Inbox, sqlx::FromRow)]
/// #[inbox(table = "email_jobs")]
/// pub struct SendEmail {
///     #[field(id, generated)]
///     job_id: i64,
///     #[field(group)]
///     name: String,
///     #[field(payload)]
///     payload: Vec<u8>,
/// }
///
/// #[derive(Deserialize)]
/// pub struct Email {
///     to: String,
/// }
///
/// # async fn deliver(email: &Email) -> bool { !email.to.is_empty() }
/// // One claim is the batch, and each email settles its own row.
/// #[subscriber(InboxQueue::<SendEmail>::new("emails"))]
/// async fn send_all(emails: &[Email]) -> Vec<HandlerOutcome> {
///     let mut outcomes = Vec::with_capacity(emails.len());
///     for email in emails {
///         outcomes.push(if deliver(email).await {
///             HandlerOutcome::ack()
///         } else {
///             HandlerOutcome::retry()
///         });
///     }
///     outcomes
/// }
///
/// pub fn app(pool: PgPool) -> RustStream {
///     RustStream::new(AppInfo::new("mailer", "0.1.0")).with_broker(SqlxBroker::new(pool), |b| {
///         b.include(send_all.batch(nonzero!(50)))
///     })
/// }
/// # }
/// # fn main() {}
/// ```
pub struct InboxSubscriber<DB: QueueDatabase, Row: Events<DB>, Mode = Plain> {
    pub(super) shared: Arc<Shared<DB>>,
    queue: &'static Queue,
    holding: Holding<DB, Row>,
    /// The subscription's handle on the pool, which its deliveries lend their handlers.
    pool: &'static ServicePool<DB>,
    /// Where a transactional delivery's transaction waits while its handler does not hold it, in
    /// the row lock and lease forms; `None` in the plain mode, and in the advisory lock form, whose
    /// book keeps the session that holds the transaction.
    lending: Option<&'static TxBook<DB>>,
    /// What the last claim took, its storage reused from claim to claim.
    claimed: ClaimBuffers<DB, Row>,
    /// What the next claim waits for first.
    wait: Option<Wait>,
    /// How many claims of single deliveries the subscription keeps in flight.
    flow: Flow,
    /// The deliveries of single claims made so far; less those `settled` counts, the ones in work.
    made: usize,
    /// The deliveries of single claims settled or dropped so far.
    settled: &'static Settled,
    /// The deliveries a claim for every worker took past the first, oldest first, each holding its
    /// lease, waiting for the next free worker. Dropped, each returns its row at once.
    ahead: VecDeque<InboxDelivery<DB, Row, Mode>>,
    /// What the connection's publishers wake the subscription with after they write a row of its
    /// table and group.
    wake: &'static Notify,
    /// What a wake still owes the subscription where the database's clock is ahead.
    /// Boxed: cold state that would otherwise grow every future that holds the subscription.
    skew: Box<Skew>,
    _registration: Registration<DB>,
    /// Stops the lease keeper when the subscriber drops; `None` outside the lease form.
    _keeper: Option<DropGuard>,
    _mode: PhantomData<fn() -> Mode>,
}

/// What a claim loop waits for before its next claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    /// The poll interval, or a publish of the connection into the subscription's group, or less
    /// where a woken claim owes a look sooner. Where a settlement may free a row, also a
    /// settlement.
    Interval,
    /// A second after a failed claim, whatever is published meanwhile: a persistent failure
    /// cannot spin the loop at the rate of the publishes.
    Failed,
}

/// What opening a subscription made for its subscriber.
pub(crate) struct Opened<DB: QueueDatabase, Row: Events<DB>> {
    pub(crate) queue: &'static Queue,
    pub(crate) holding: Holding<DB, Row>,
    pub(crate) registration: Registration<DB>,
    pub(crate) keeper: Option<DropGuard>,
    pub(crate) pool: &'static ServicePool<DB>,
    pub(crate) lending: Option<&'static TxBook<DB>>,
    pub(crate) wake: &'static Notify,
}

/// How a subscription holds the rows it claimed until they settle.
pub(crate) enum Holding<DB: QueueDatabase, Row: Events<DB>> {
    /// In the claim's transaction: the row lock form. A claim cut short drains through the
    /// broker's closes.
    Transaction(&'static Closing),
    /// By the lease the claim wrote and committed, each delivery's kept in the subscription's
    /// book: the lease form.
    Leases(&'static LeaseBook<DB, Row>),
    /// By the lock on each row's key, held by the session of its delivery, which the
    /// subscription's book keeps: the advisory lock form.
    Advisory(&'static LockBook<DB>),
}

impl<DB: QueueDatabase, Row: Events<DB>> Clone for Holding<DB, Row> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<DB: QueueDatabase, Row: Events<DB>> Copy for Holding<DB, Row> {}

/// What a claim leaves the deliveries of its rows.
pub(crate) enum Taken<DB: QueueDatabase, Row: Events<DB>> {
    /// The claim's transaction, which holds the rows until they settle.
    Locked(PoolTx<DB>),
    /// The lease the claim wrote and committed, and the book its deliveries enter.
    Leased(&'static LeaseBook<DB, Row>, Row::Token),
    /// Each row's place in the book, whose session holds the row's lock, next to the row.
    Advised,
}

/// What a claim took, kept by the subscriber from claim to claim so their storage is reused.
pub(crate) struct ClaimBuffers<DB: QueueDatabase, Row: Events<DB>> {
    /// The claim's rows, oldest first.
    rows: Vec<Claimed<Row>>,
    /// The ids a claim of ids for a fetch of the service's own reads, before the fetch reads their
    /// rows; nothing for a table whose claim reads its rows whole.
    ids: Row::Ids,
    /// What only the advisory lock form keeps, made at its first claim: a subscription in another
    /// form carries the pointer alone.
    advised: Option<Box<Advised<DB, Row>>>,
    /// The settlements counted when the claim started, where a settlement may free a row.
    seen: usize,
    /// In the lease form's transactional mode, the transaction of each row's delivery, opened once
    /// the claim committed its leases; empty otherwise. Wrapped because a connection is not
    /// `Sync`, and only the subscriber's own `&mut` reaches it.
    transactions: SyncWrapper<Vec<PoolTx<DB>>>,
    /// The "now" the claim bound, read where a wake still owes a look.
    sight: Sight,
}

impl<DB: QueueDatabase, Row: Events<DB>> Default for ClaimBuffers<DB, Row> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            ids: Row::Ids::default(),
            advised: None,
            seen: 0,
            transactions: SyncWrapper::new(Vec::new()),
            sight: Sight::default(),
        }
    }
}

impl<DB: QueueDatabase, Row: Events<DB>> ClaimBuffers<DB, Row> {
    /// Empties them for the next claim. A hold left from a claim that failed midway drops here,
    /// which ends its session, and so does a transaction, which closes its connection.
    fn clear(&mut self) {
        self.rows.clear();
        self.transactions.get_mut().clear();
        if let Some(advised) = self.advised.as_deref_mut() {
            advised.holds.clear();
            advised.passed.clear();
            advised.lost = false;
        }
    }

    /// Whether the claim lost a candidate to another claim.
    fn lost(&self) -> bool {
        self.advised.as_deref().is_some_and(|advised| advised.lost)
    }
}

impl<DB: QueueDatabase, Row: Events<DB>, Mode> fmt::Debug for InboxSubscriber<DB, Row, Mode> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboxSubscriber")
            .field("subscription", &self.queue.name)
            .field("table", &self.queue.table)
            .field("row", &self.queue.row)
            .finish_non_exhaustive()
    }
}

/// A subscription that stops gives back the rows that waited for a worker.
impl<DB: QueueDatabase, Row: Events<DB>, Mode> Drop for InboxSubscriber<DB, Row, Mode> {
    fn drop(&mut self) {
        self.ahead.drain(..).for_each(InboxDelivery::unseen);
    }
}

impl<DB, Row, Mode> InboxSubscriber<DB, Row, Mode>
where
    DB: QueueDatabase,
    Row: Events<DB>,
    Mode: InboxMode,
{
    pub(crate) fn new(shared: Arc<Shared<DB>>, opened: Opened<DB, Row>) -> Self {
        Self {
            shared,
            queue: opened.queue,
            holding: opened.holding,
            pool: opened.pool,
            lending: opened.lending,
            claimed: ClaimBuffers::default(),
            wait: None,
            flow: Flow::new(
                opened.pool.options().get_max_connections(),
                !matches!(opened.holding, Holding::Leases(_))
                    || opened.queue.prepared.transactional,
                spread(opened.queue, matches!(opened.holding, Holding::Leases(_))),
            ),
            made: 0,
            // Once per subscription, as its queue and books are: deliveries outlive the borrow of
            // the subscriber.
            settled: Box::leak(Box::default()),
            ahead: VecDeque::new(),
            wake: opened.wake,
            skew: Box::default(),
            _registration: opened.registration,
            _keeper: opened.keeper,
            _mode: PhantomData,
        }
    }

    fn failed(&self, statement: &'static str, source: sqlx::Error) -> SqlxBrokerError {
        SqlxBrokerError::Sqlx {
            subscription: self.queue.name.to_owned(),
            table: self.queue.table.to_owned(),
            row: self.queue.row,
            statement,
            source: Box::new(source),
        }
    }

    /// Waits for what the last claim asked, then claims up to `limit` rows in a slot of
    /// `claims`, which keeps the claim should this future be dropped. `None` once the broker is
    /// shut down.
    pub(crate) async fn claim<Make, Fut>(
        &mut self,
        claims: &mut Claims<ClaimOne<DB, Row>, ClaimBuffers<DB, Row>, Make, Fut>,
        limit: usize,
    ) -> Option<Result<(Taken<DB, Row>, usize), SqlxBrokerError>>
    where
        Make: Fn(ClaimOne<DB, Row>, ClaimBuffers<DB, Row>) -> Fut,
        Fut: Future<Output = OneClaimed<DB, Row>>,
    {
        loop {
            match self.wait.take() {
                Some(Wait::Interval) => match self.idle().await? {
                    Ok(()) => {}
                    Err(error) => {
                        self.wait = Some(Wait::Interval);
                        return Some(Err(error));
                    }
                },
                Some(Wait::Failed) => tokio::select! {
                    () = tokio::time::sleep(CLAIM_RETRY) => {}
                    () = self.shared.stopping.cancelled() => return None,
                },
                None => {}
            }
            if self.shared.is_closed() {
                return None;
            }
            self.claimed.sight = self.skew.sight();
            let claimed = self.claim_once(claims, limit).await;
            if matches!(claimed, Ok((_, count)) if count < limit) {
                self.skew.saw(self.claimed.sight);
            }
            match claimed {
                Ok((taken, 0)) => {
                    self.end_empty(taken).await;
                    if !self.flow.claims_again(self.claimed.lost()) {
                        self.wait_for_the_interval(self.claimed.seen);
                    }
                }
                Ok((taken, count)) => {
                    self.flow.took();
                    if count < limit {
                        self.wait_for_the_interval(self.claimed.seen);
                    }
                    // A batch's deliveries count in work, so their settlements are counted.
                    if self.queue.settlement_frees_rows() {
                        self.made = self.made.wrapping_add(count);
                    }
                    return Some(Ok((taken, count)));
                }
                Err(error) => {
                    self.flow.claims_again(false);
                    self.wait = Some(Wait::Failed);
                    return Some(Err(error));
                }
            }
        }
    }

    /// Makes the next claim wait: for the interval or a publish, and, where a settlement may free
    /// a row, for a settlement past `seen`, the count when the last claim started.
    fn wait_for_the_interval(&mut self, seen: usize) {
        self.skew.settled_past = self.queue.settlement_frees_rows().then_some(seen);
        self.wait = Some(Wait::Interval);
    }

    /// The count a delivery of a batch settles in, where a settlement may free a row.
    pub(super) fn batch_work(&self) -> Option<&'static Settled> {
        self.queue.settlement_frees_rows().then_some(self.settled)
    }

    async fn claim_once<Make, Fut>(
        &mut self,
        claims: &mut Claims<ClaimOne<DB, Row>, ClaimBuffers<DB, Row>, Make, Fut>,
        limit: usize,
    ) -> Result<(Taken<DB, Row>, usize), SqlxBrokerError>
    where
        Make: Fn(ClaimOne<DB, Row>, ClaimBuffers<DB, Row>) -> Fut,
        Fut: Future<Output = OneClaimed<DB, Row>>,
    {
        let one = ClaimOne {
            limit,
            sight: self.claimed.sight,
            ..self.one(0)
        };
        claims.put_back(std::mem::take(&mut self.claimed));
        let (claimed, buffers) = claim_in_place(claims, one).await;
        self.claimed = buffers;
        let taken = claimed.map_err(|(statement, source)| self.failed(statement, source))?;
        Ok((taken, self.claimed.rows.len()))
    }

    /// The claims of a stream of this subscription. Dropped with one in flight, a claim of the
    /// lease form, which commits the leases it writes, goes on in a task `shutdown` waits for,
    /// and gives back the rows it took.
    pub(crate) fn claims<Make, Fut>(
        &self,
        make: Make,
    ) -> Claims<ClaimOne<DB, Row>, ClaimBuffers<DB, Row>, Make, Fut>
    where
        Fut: Future<Output = OneClaimed<DB, Row>> + Send + 'static,
    {
        let Holding::Leases(book) = self.holding else {
            return Claims::new(make, None);
        };
        let (queue, pool) = (self.queue, self.pool);
        #[cfg(feature = "testing")]
        let shared = Arc::clone(&self.shared);
        let abandon: Abandon<Fut> = Box::new(move |mut claim, limit| {
            #[cfg(feature = "testing")]
            let shared = Arc::clone(&shared);
            book.closing().finish(
                async move {
                    let Some(claim) = claim.as_mut().as_pin_mut() else {
                        return;
                    };
                    let (claimed, mut buffers) = claim.await;
                    match claimed {
                        Ok(Taken::Leased(book, lease)) => {
                            // The transactions of transactional mode end first: they hold nothing
                            // a handler wrote.
                            buffers.transactions.get_mut().clear();
                            for claimed in buffers.rows.drain(..) {
                                let delivery = InboxDelivery::<DB, Row, Mode>::leased(
                                    claimed, book, lease, None, queue, pool,
                                );
                                #[cfg(feature = "testing")]
                                let delivery = delivery.on(&shared);
                                delivery.unseen();
                            }
                        }
                        Ok(_) => {}
                        Err((statement, error)) => tracing::warn!(
                            target: "ruststream_sqlx",
                            subscription = queue.name,
                            table = queue.table,
                            row = queue.row,
                            statement,
                            %error,
                            "a claim cut short failed; rows it leased return once their leases \
                             run out",
                        ),
                    }
                },
                move || {
                    tracing::warn!(
                        target: "ruststream_sqlx",
                        subscription = queue.name,
                        table = queue.table,
                        row = queue.row,
                        rows = limit,
                        "a claim cut short did not end in time; up to that many rows stay leased \
                         until their leases run out",
                    );
                },
            );
        });
        Claims::new(make, Some(abandon))
    }

    /// The deliveries of the last claim, oldest first.
    pub(crate) fn take_rows(&mut self) -> impl Iterator<Item = Claimed<Row>> + '_ {
        self.claimed.rows.drain(..)
    }

    /// The deliveries of the last advisory claim, oldest first, each with its place in the book.
    pub(crate) fn take_advised(
        &mut self,
    ) -> impl Iterator<Item = (Claimed<Row>, LockHold<DB>)> + '_ {
        let ClaimBuffers { rows, advised, .. } = &mut self.claimed;
        let holds = advised
            .as_deref_mut()
            .map(|advised| advised.holds.drain(..));
        rows.drain(..).zip(holds.into_iter().flatten())
    }

    pub(crate) const fn queue(&self) -> &'static Queue {
        self.queue
    }

    /// The subscription's handle on the pool, which its deliveries lend their handlers.
    pub(crate) const fn pool(&self) -> &'static ServicePool<DB> {
        self.pool
    }

    /// The deliveries of single claims in work.
    fn in_work(&self) -> usize {
        self.made.wrapping_sub(self.settled.count())
    }

    /// What a single claim of the subscription runs with, beside `running` claims in flight.
    fn one(&self, running: usize) -> ClaimOne<DB, Row> {
        ClaimOne {
            pool: self.pool,
            queue: self.queue,
            holding: self.holding,
            beside: running,
            limit: self.flow.claim_limit(self.in_work()),
            sight: self.skew.sight(),
            seen: if self.queue.settlement_frees_rows() {
                self.settled.frees()
            } else {
                0
            },
            #[cfg(feature = "testing")]
            in_process: self
                .shared
                .harness
                .in_process()
                .then(|| Arc::clone(&self.shared)),
        }
    }

    /// The next single delivery: a claim in flight for each free worker, within the connections
    /// the subscription may hold, and the first one that took a row. `None` once the broker is
    /// shut down.
    async fn next_one<Make, Fut>(
        &mut self,
        claims: &mut Claims<ClaimOne<DB, Row>, ClaimBuffers<DB, Row>, Make, Fut>,
    ) -> Option<Result<InboxDelivery<DB, Row, Mode>, SqlxBrokerError>>
    where
        Make: Fn(ClaimOne<DB, Row>, ClaimBuffers<DB, Row>) -> Fut,
        Fut: Future<Output = OneClaimed<DB, Row>>,
    {
        self.flow.polled(self.in_work());
        if !self.ahead.is_empty() {
            if self.shared.is_closed() {
                return None;
            }
            return self
                .ahead
                .pop_front()
                .map(|delivery| Ok(self.hand_out(delivery)));
        }
        loop {
            if claims.running() == 0 {
                match self.wait.take() {
                    Some(Wait::Interval) => match self.idle().await? {
                        Ok(()) => {}
                        Err(error) => {
                            self.wait = Some(Wait::Interval);
                            return Some(Err(error));
                        }
                    },
                    Some(Wait::Failed) => tokio::select! {
                        () = tokio::time::sleep(CLAIM_RETRY) => {}
                        () = self.shared.stopping.cancelled() => return None,
                    },
                    None => {}
                }
                if self.shared.is_closed() {
                    return None;
                }
                // Read before the deliveries in work, so a settlement in between ends the wait.
                let seen = self.settled.frees();
                if self.flow.waits_for_a_settlement(0, self.in_work()) {
                    tokio::select! {
                        () = self.settled.change(seen) => {}
                        () = self.shared.stopping.cancelled() => return None,
                    }
                    continue;
                }
            }
            let in_work = self.in_work();
            let (claimed, mut buffers) = if claims.running() == 0 && self.flow.wanted(in_work) == 1
            {
                // One claim and nothing beside it, as a plain mount always claims. It runs in a
                // slot all the same, which keeps it should the stream drop.
                claim_in_place(claims, self.one(0)).await
            } else {
                let Some(done) = poll_fn(|cx| self.turn(claims, cx)).await else {
                    continue;
                };
                done
            };
            match claimed {
                Ok(taken) if buffers.rows.is_empty() => {
                    let (lost, seen) = (buffers.lost(), buffers.seen);
                    self.end_empty(taken).await;
                    self.skew.saw(buffers.sight);
                    claims.put_back(buffers);
                    self.flow.found_nothing();
                    if claims.running() > 0 {
                        self.flow.ended_beside(lost);
                    } else if !self.flow.claims_again(lost) {
                        self.wait_for_the_interval(seen);
                    }
                }
                Ok(taken) => {
                    self.flow.took();
                    let delivery = self.deliver(taken, &mut buffers);
                    claims.put_back(buffers);
                    return delivery.map(Ok);
                }
                Err((statement, source)) => {
                    claims.put_back(buffers);
                    self.flow.found_nothing();
                    self.flow.claims_again(false);
                    self.wait = Some(Wait::Failed);
                    return Some(Err(self.failed(statement, source)));
                }
            }
        }
    }

    /// Starts the claims the flow allows, then polls every claim in flight. `None` when none runs.
    fn turn<Make, Fut>(
        &self,
        claims: &mut Claims<ClaimOne<DB, Row>, ClaimBuffers<DB, Row>, Make, Fut>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<OneClaimed<DB, Row>>>
    where
        Make: Fn(ClaimOne<DB, Row>, ClaimBuffers<DB, Row>) -> Fut,
        Fut: Future<Output = OneClaimed<DB, Row>>,
    {
        if self.wait.is_none() && !self.shared.is_closed() {
            let in_work = self.in_work();
            while self
                .flow
                .may_start(claims.running(), in_work, || spare(self.pool))
            {
                // Each claim is polled once as it starts, so it takes its connection before the
                // pool is read for the next one.
                let one = self.one(claims.running());
                claims.limit = one.limit;
                let started = claims.start(one);
                if let Poll::Ready(done) = claims.poll_slot(started, cx) {
                    return Poll::Ready(Some(done));
                }
            }
        }
        claims.poll_any(cx)
    }

    /// The delivery of the first row a single claim took into `buffers`. The rows past it, which
    /// only a lease claim for every worker takes, wait ahead in the subscription as deliveries that
    /// hold their leases.
    fn deliver(
        &mut self,
        taken: Taken<DB, Row>,
        buffers: &mut ClaimBuffers<DB, Row>,
    ) -> Option<InboxDelivery<DB, Row, Mode>> {
        let (queue, pool) = (self.queue, self.pool);
        let delivery = match taken {
            Taken::Locked(tx) => {
                let claimed = buffers.rows.pop()?;
                match self.lending {
                    // The claim's transaction waits in the book for the handler to borrow it.
                    Some(book) => InboxDelivery::lent(claimed, book.enter(tx), queue, pool),
                    None => InboxDelivery::own(claimed, tx, queue, pool),
                }
            }
            Taken::Leased(book, lease) => {
                // Built newest first, each in front of the ones after it, so the deliveries wait
                // oldest first.
                while buffers.rows.len() > 1 {
                    let claimed = buffers.rows.pop()?;
                    let ahead = self.leased(claimed, book, lease, buffers);
                    self.ahead.push_front(ahead);
                }
                let claimed = buffers.rows.pop()?;
                let delivery = self.leased(claimed, book, lease, buffers);
                return Some(self.hand_out(delivery));
            }
            Taken::Advised => {
                let claimed = buffers.rows.pop()?;
                let hold = buffers.advised.as_deref_mut()?.holds.pop()?;
                InboxDelivery::advised(claimed, hold, queue, pool)
            }
        };
        #[cfg(feature = "testing")]
        let delivery = delivery.on(&self.shared);
        Some(self.hand_out(delivery))
    }

    /// The delivery of a row a lease claim took, entered in the lease book, which extends its
    /// lease from now on; in transactional mode with a transaction of the claim's.
    fn leased(
        &self,
        claimed: Claimed<Row>,
        book: &'static LeaseBook<DB, Row>,
        lease: Row::Token,
        buffers: &mut ClaimBuffers<DB, Row>,
    ) -> InboxDelivery<DB, Row, Mode> {
        // In transactional mode the delivery's own transaction waits in the book for the handler
        // to borrow it.
        let lent = self
            .lending
            .zip(buffers.transactions.get_mut().pop())
            .map(|(lending, tx)| lending.enter(tx));
        let delivery = InboxDelivery::leased(claimed, book, lease, lent, self.queue, self.pool);
        #[cfg(feature = "testing")]
        let delivery = delivery.on(&self.shared);
        delivery
    }

    /// `delivery`, handed to a worker: from now on it counts as in work.
    fn hand_out(&mut self, delivery: InboxDelivery<DB, Row, Mode>) -> InboxDelivery<DB, Row, Mode> {
        self.made = self.made.wrapping_add(1);
        delivery.counted(InWork::new(self.settled))
    }

    /// The subscription's deliveries, as a stream that owns it.
    pub(crate) fn into_stream(
        self,
    ) -> impl Stream<Item = Result<InboxDelivery<DB, Row, Mode>, SqlxBrokerError>> + Send + 'static
    {
        let claims = self.claims(claim_one::<DB, Row>);
        futures::stream::unfold((self, claims), |(mut subscriber, mut claims)| async move {
            let next = subscriber.next_one(&mut claims).await?;
            Some((next, (subscriber, claims)))
        })
    }
}

/// Runs one claim alone, in a slot of `claims`, which keeps it should this future be dropped.
async fn claim_in_place<DB, Row, Make, Fut>(
    claims: &mut Claims<ClaimOne<DB, Row>, ClaimBuffers<DB, Row>, Make, Fut>,
    one: ClaimOne<DB, Row>,
) -> OneClaimed<DB, Row>
where
    DB: QueueDatabase,
    Row: Events<DB>,
    Make: Fn(ClaimOne<DB, Row>, ClaimBuffers<DB, Row>) -> Fut,
    Fut: Future<Output = OneClaimed<DB, Row>>,
{
    claims.limit = one.limit;
    let slot = claims.start(one);
    poll_fn(|cx| claims.poll_slot(slot, cx)).await
}

/// What a single claim runs with.
pub(crate) struct ClaimOne<DB: QueueDatabase, Row: Events<DB>> {
    pool: &'static ServicePool<DB>,
    queue: &'static Queue,
    holding: Holding<DB, Row>,
    /// The other claims of the subscription in flight.
    beside: usize,
    /// The rows the claim takes.
    limit: usize,
    /// Whether the claim reads the "now" it binds.
    sight: Sight,
    /// The settlements counted as the claim starts, where a settlement may free a row.
    seen: usize,
    /// The connection, where it runs in process.
    #[cfg(feature = "testing")]
    in_process: Option<Arc<Shared<DB>>>,
}

/// What a single claim ends with: its outcome, and the buffers it hands back.
pub(crate) type OneClaimed<DB, Row> = (Result<Taken<DB, Row>, Failed>, ClaimBuffers<DB, Row>);

/// Claims the rows `one` asks for, into `buffers` it owns while it runs, so several run at once.
pub(crate) async fn claim_one<DB, Row>(
    one: ClaimOne<DB, Row>,
    mut buffers: ClaimBuffers<DB, Row>,
) -> OneClaimed<DB, Row>
where
    DB: QueueDatabase,
    Row: Events<DB>,
{
    let ClaimOne {
        pool,
        queue,
        holding,
        beside,
        limit,
        sight,
        seen,
        ..
    } = one;
    buffers.sight = sight;
    // In process the claim runs on the test's clock, off a paused one, and in the harness's books.
    #[cfg(feature = "testing")]
    if let Some(shared) = one.in_process {
        let now = shared.harness.now();
        let (claimed, mut buffers) = off_clock(async move {
            let claimed = claim_rows(pool, queue, holding, limit, beside, now, &mut buffers).await;
            (claimed, buffers)
        })
        .await
        .unwrap_or_else(|| (Err(("BEGIN", cancelled())), ClaimBuffers::default()));
        if claimed.is_ok() {
            shared
                .harness
                .claimed(QueueAt::read(queue), buffers.rows.len());
        }
        buffers.seen = seen;
        return (claimed, buffers);
    }
    let claimed = claim_rows(
        pool,
        queue,
        holding,
        limit,
        beside,
        Now::default(),
        &mut buffers,
    )
    .await;
    buffers.seen = seen;
    (claimed, buffers)
}

/// How a subscription to `queue`, in the lease form where `leased`, claims for its workers.
///
/// It keeps one claim in flight where claims that run at once may finish out of their claim order,
/// which a table whose groups keep their order and a keyed table read their order from; on a
/// database of one writer, where they only collide; and where a lease claim stamps its rows in a
/// transaction of several statements, which locks the rows it reads, leases in work included,
/// until it commits, so a claim nobody polls would hold up their settlements. On a database of one
/// writer a lease claim takes a row for every worker: it writes their leases in one statement.
fn spread(queue: &Queue, leased: bool) -> Spread {
    if queue.prepared.fifo_guard.is_some() || queue.spec.column(Role::PartitionKey).is_some() {
        Spread::One
    } else if queue.one_writer && leased {
        Spread::OneForAll
    } else if queue.one_writer || queue.prepared.stamps {
        Spread::One
    } else {
        Spread::PerWorker
    }
}

/// The connections `pool` can lend at once: its idle ones, and room for new ones.
fn spare<DB: sqlx::Database>(pool: &Pool<DB>) -> usize {
    let room = pool
        .options()
        .get_max_connections()
        .saturating_sub(pool.size());
    pool.num_idle()
        .saturating_add(usize::try_from(room).unwrap_or(usize::MAX))
}

/// A statement that failed, and why.
pub(crate) type Failed = (&'static str, sqlx::Error);

/// Claims up to `limit` rows of `queue` into `claimed`, holding them as `holding` says: in a
/// transaction of `pool` it returns open, by a lease it commits, or by the lock on each row's key,
/// held by a session of its own. An advisory claim reads a candidate more for each of `beside`
/// claims of the subscription in flight.
///
/// The claim of a table whose groups keep their order takes the group first, in the claim's
/// transaction, and takes nothing while another transaction holds it.
async fn claim_rows<DB, Row>(
    pool: &Pool<DB>,
    queue: &'static Queue,
    holding: Holding<DB, Row>,
    limit: usize,
    beside: usize,
    now: Now,
    claimed: &mut ClaimBuffers<DB, Row>,
) -> Result<Taken<DB, Row>, Failed>
where
    DB: QueueDatabase,
    Row: Events<DB>,
{
    let cx = Claiming {
        queue,
        limit: i64::try_from(limit).unwrap_or(i64::MAX),
        now,
    };
    claimed.clear();
    let ClaimBuffers {
        rows,
        ids,
        advised,
        transactions,
        sight,
        ..
    } = claimed;
    let book = match holding {
        Holding::Transaction(closing) => {
            return claim_locked::<DB, Row>(pool, closing, &cx, ids, rows, sight)
                .await
                .map(Taken::Locked);
        }
        Holding::Leases(book) => book,
        Holding::Advisory(book) => {
            let advised = advised.get_or_insert_with(Box::default);
            claim_advised::<DB, Row>(pool, book, &cx, limit, beside, rows, advised, sight).await?;
            return Ok(Taken::Advised);
        }
    };
    let lease = claim_leased::<DB, Row>(pool, book.closing(), &cx, now, ids, rows, sight).await?;
    // In transactional mode each row's delivery writes in a transaction of its own, opened once
    // the claim committed: the lease, not this transaction, keeps other claims off the row. A
    // transaction that fails to open fails the claim, and the rows it took return once their
    // leases run out, as after a crash.
    if queue.prepared.transactional {
        for _ in 0..rows.len() {
            transactions.get_mut().push(begin_work(pool, queue).await?);
        }
    }
    Ok(Taken::Leased(book, lease))
}

/// Takes the group of `cx` for the claim's transaction on `conn`, where its table keeps its groups
/// in order: `false` when another transaction holds the group. A queue without a guard takes no
/// group and claims at once.
pub(crate) async fn take_group<DB, Row>(
    conn: &mut DB::Connection,
    cx: &Claiming,
    lease: Option<&Leasing<Row::Token>>,
) -> Result<bool, Failed>
where
    DB: QueueDatabase,
    Row: Events<DB>,
{
    let Some(guard) = cx.queue.prepared.fifo_guard else {
        return Ok(true);
    };
    engine::take_group::<DB, Row>(conn, cx, guard, lease)
        .await
        .map_err(|source| (guard.sql, source))
}

/// Opens a claim's transaction on a connection of `pool`, with the statement `queue`'s dialect
/// opens it with, or `BEGIN`; cut short, it drains through `closing`.
pub(crate) async fn begin<DB: QueueDatabase>(
    pool: &Pool<DB>,
    queue: &Queue,
    closing: &'static Closing,
) -> Result<PoolTx<DB>, Failed> {
    PoolTx::begin_claim(pool, queue.begin_claim, closing)
        .await
        .map_err(|source| (queue.begin_claim.unwrap_or("BEGIN"), source))
}

impl<DB, Row, Mode> Subscriber for InboxSubscriber<DB, Row, Mode>
where
    DB: QueueDatabase,
    Row: Events<DB>,
    Mode: InboxMode,
{
    type Message = InboxDelivery<DB, Row, Mode>;
    type Error = SqlxBrokerError;

    // The batch impl below is for the plain mode alone.
    const DELIVERS_BATCHES: bool = !Mode::TRANSACTIONAL;

    fn stream(&mut self) -> impl Stream<Item = Result<Self::Message, Self::Error>> + Send + '_ {
        let claims = self.claims(claim_one::<DB, Row>);
        futures::stream::unfold((self, claims), |(subscriber, mut claims)| async move {
            let next = subscriber.next_one(&mut claims).await?;
            Some((next, (subscriber, claims)))
        })
    }
}

// Transactional mode serves single deliveries: a batch handler reads no delivery's context, so
// it could take no delivery's transaction. The table's mode picks the batch: a payload-mode
// table's is its deliveries, a row-mode table's lends its rows as one slice.
impl<DB, Row> BatchSubscriber for InboxSubscriber<DB, Row, Plain>
where
    DB: QueueDatabase,
    Row: Events<DB>,
    Row::Lane: BatchLane<DB, Row>,
{
    type Batch = <Row::Lane as BatchLane<DB, Row>>::Batch;

    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = Self::Error> + Send + '_ {
        batch::batches(self, size)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ruststream_sqlx_dialect::{Column, Form, TableSpec};

    use super::spread;
    use crate::inbox::claims::Spread;
    use crate::inbox::engine::{IdAt, Prepared};
    use crate::inbox::queue::Queue;

    fn queue(spec: &TableSpec<'static>, one_writer: bool) -> Queue {
        Queue {
            name: "jobs",
            table: "jobs",
            row: "app::Job",
            spec: *spec,
            id_at: IdAt::First,
            native_retry_after: false,
            kinds: None,
            prepared: Prepared::default(),
            begin_claim: None,
            counted_attempt: false,
            one_writer,
            poll_interval: Duration::from_secs(1),
            lease: None,
            cap: None,
        }
    }

    const PLAIN: TableSpec<'static> = TableSpec::new("jobs", Column::new("id"), Form::RowLock);

    #[test]
    fn a_plain_table_on_a_server_claims_for_every_free_worker() {
        assert_eq!(spread(&queue(&PLAIN, false), false), Spread::PerWorker);
        assert_eq!(spread(&queue(&PLAIN, false), true), Spread::PerWorker);
    }

    #[test]
    fn a_keyed_table_keeps_its_claim_order() {
        let keyed = PLAIN.partition_key(Column::new("customer"));
        assert_eq!(spread(&queue(&keyed, false), false), Spread::One);
        assert_eq!(spread(&queue(&keyed, true), true), Spread::One);
    }

    #[test]
    fn a_lease_claim_that_stamps_in_a_transaction_keeps_one_claim() {
        let mut stamping = queue(&PLAIN, false);
        stamping.prepared.stamps = true;
        assert_eq!(spread(&stamping, true), Spread::One);
    }

    #[test]
    fn a_database_of_one_writer_keeps_one_claim() {
        assert_eq!(spread(&queue(&PLAIN, true), false), Spread::One);
    }

    #[test]
    fn a_lease_claim_on_a_database_of_one_writer_takes_a_row_for_every_worker() {
        assert_eq!(spread(&queue(&PLAIN, true), true), Spread::OneForAll);
        let mut stamping = queue(&PLAIN, true);
        stamping.prepared.stamps = true;
        assert_eq!(spread(&stamping, true), Spread::OneForAll);
    }
}
