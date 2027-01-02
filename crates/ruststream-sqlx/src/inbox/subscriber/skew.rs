//! What a woken subscription does about a database whose clock is ahead of its own.
//!
//! A row is stamped by the database before the wake that announces it arrives. With `w` the time
//! the wake was received, by the clock the row's table reads, and `d` how far the database is
//! ahead of that clock, every row the wake announces is due for the subscription by `w + d`. So a
//! woken claim that left room claims once more at `w + d`, no later than the poll, unless the
//! "now" it bound was there already. A clock coarser than that wait (whole seconds) may still read
//! an earlier time, so the claim repeats, each wait twice the last, until one has read `w + d`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::Pool;
use tokio::time::Instant;

use super::{Failed, InboxSubscriber};
use crate::inbox::database::QueueDatabase;
use crate::inbox::engine::{Events, Now, Stmt};
use crate::inbox::error::SqlxBrokerError;
use crate::inbox::queue::Queue;
#[cfg(feature = "testing")]
use crate::inbox::testing::{cancelled, off_clock};
use crate::inbox::transactional::InboxMode;

/// How long the database's lead over the host's clock is remembered.
const REMEMBERED: Duration = Duration::from_secs(60);

/// The shortest wait for a time a wake owes.
const SHORTEST: Duration = Duration::from_millis(10);

/// Whether a claim reads the "now" it binds, and what it read.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) enum Sight {
    /// No wake is owed a look.
    #[default]
    Off,
    /// The claim is to read it.
    Wanted,
    /// Read right before the claim bound it, so never later than what the claim saw.
    At(SystemTime),
}

impl Sight {
    /// Reads "now" by the row's clock, where this claim is to.
    pub(crate) fn look<DB: QueueDatabase, Row: Events<DB>>(&mut self, queue: &Queue, now: Now) {
        if matches!(self, Self::Wanted)
            && let Some(at) = Row::instant(queue, now)
        {
            *self = Self::At(at);
        }
    }
}

/// What a wake still owes a subscription.
#[derive(Debug, Default)]
pub(super) struct Skew {
    /// When the last wake was received, by the row's clock, until a claim has bound `w + d` or
    /// later.
    woke: Option<SystemTime>,
    /// The latest "now" a claim that left room has bound since that wake.
    seen: Option<SystemTime>,
    /// The last wait for the time the wake owes; zero before the first.
    slept: Duration,
    /// `slept` before the wait in progress, restored where a settlement cuts that wait short. Kept
    /// here, off the subscription's futures.
    slept_before: Duration,
    /// The settlements counted when the claim being waited after started: one past it ends the
    /// wait. `None` where no rows share a lock key, and after a batch claim.
    pub(super) settled_past: Option<usize>,
    /// The database's lead as last asked, and when; `None` inside for a database that is not
    /// ahead, or a question that failed.
    asked: Option<(Instant, Option<Duration>)>,
    /// When the last wake was received, in real time, which a test's clock does not keep.
    #[cfg(feature = "testing")]
    heard: Option<std::time::Instant>,
}

impl Skew {
    /// What the next claim is to read.
    pub(super) const fn sight(&self) -> Sight {
        match self.woke {
            Some(_) => Sight::Wanted,
            None => Sight::Off,
        }
    }

    /// Notes a claim that left room.
    pub(super) fn saw(&mut self, sight: Sight) {
        if let Sight::At(at) = sight {
            self.seen = self.seen.max(Some(at));
        }
    }

    fn woken(&mut self, at: Option<SystemTime>) {
        #[cfg(feature = "testing")]
        {
            self.heard = Some(std::time::Instant::now());
        }
        self.woke = at;
        self.seen = None;
        self.slept = Duration::ZERO;
    }

    /// The last answer about the database's lead, while it is fresh.
    fn remembered(&self) -> Option<(Instant, Option<Duration>)> {
        self.asked.filter(|(at, _)| at.elapsed() < REMEMBERED)
    }
}

impl<DB, Row, Mode> InboxSubscriber<DB, Row, Mode>
where
    DB: QueueDatabase,
    Row: Events<DB>,
    Mode: InboxMode,
{
    /// Waits, after a claim that left room, for a wake, the poll, the time a woken claim owes, or,
    /// where rows share a lock key, a settlement.
    /// `None` once the broker is shut down.
    ///
    /// # Errors
    ///
    /// The question about the database's clock failed; nothing was waited.
    pub(super) async fn idle(&mut self) -> Option<Result<(), SqlxBrokerError>> {
        self.skew.slept_before = self.skew.slept;
        let sleep = match self.owed().await {
            Ok(None) => self.queue.poll_interval,
            Ok(Some(due)) => {
                let left = Row::instant(self.queue, self.host_now())
                    .and_then(|now| due.duration_since(now).ok());
                // A claim that came back short of `due` read a coarser clock than this wait was
                // counted in (whole seconds): each further wait is twice the last, so the looks
                // stay few until the clock moves.
                let sleep = left
                    .unwrap_or_default()
                    .max(self.skew.slept * 2)
                    .max(SHORTEST)
                    .min(self.queue.poll_interval);
                self.skew.slept = sleep;
                sleep
            }
            Err((statement, source)) => return Some(Err(self.failed(statement, source))),
        };
        tokio::select! {
            () = tokio::time::sleep(sleep) => {}
            // The settlement may have freed the key the next row waits for. The wait for a time a
            // wake owes was cut short, so the next one is not counted as twice it.
            () = self.settled.change(self.skew.settled_past.unwrap_or_default()),
                if self.skew.settled_past.is_some() => {
                self.skew.slept = self.skew.slept_before;
            }
            () = self.wake.notified() => {
                // Only a table that can ask has a use for the time of a wake.
                if self.queue.prepared.database_now.is_some() {
                    let at = Row::instant(self.queue, self.host_now());
                    self.skew.woken(at);
                }
            }
            () = self.shared.stopping.cancelled() => return None,
        }
        Some(Ok(()))
    }

    /// When the subscription owes a claim: the last wake plus the database's lead, unless a claim
    /// has bound that time already. The wake stays owed until one has, or until there is nothing to
    /// wait for.
    async fn owed(&mut self) -> Result<Option<SystemTime>, Failed> {
        let (Some(woke), Some(statement)) = (self.skew.woke, self.queue.prepared.database_now)
        else {
            return Ok(None);
        };
        #[cfg(feature = "testing")]
        if self.shared.harness.in_process() {
            return self.owed_in_process(statement).await;
        }
        let ahead = if let Some((_, ahead)) = self.skew.remembered() {
            ahead
        } else {
            let asked = clocks::<DB, Row>(
                self.shared.pool.clone(),
                self.queue,
                statement,
                self.host_now(),
            )
            .await
            .map(|clocks| clocks.and_then(Clocks::lead));
            // A failed question is not repeated at the rate of the wakes.
            let ahead = asked.as_ref().copied().unwrap_or_default();
            self.skew.asked = Some((Instant::now(), ahead));
            if asked.is_err() {
                self.skew.woke = None;
            }
            asked?
        };
        Ok(self.unseen(ahead.and_then(|ahead| woke.checked_add(ahead))))
    }

    /// `due`, unless a claim has bound that time already: then the wake is owed nothing more.
    fn unseen(&mut self, due: Option<SystemTime>) -> Option<SystemTime> {
        let due = due.filter(|&due| self.skew.seen.is_none_or(|seen| seen < due));
        if due.is_none() {
            self.skew.woke = None;
        }
        due
    }

    /// The same on the connection of a test. Its clock stands while the database's runs, and jumps
    /// where the test or the harness moves it, between the wake and the question too, so no lead
    /// holds from one to the other. The time owed is the database's own at the wake: what it reads
    /// now, less the real time since. Every wake asks.
    #[cfg(feature = "testing")]
    async fn owed_in_process(&mut self, statement: Stmt) -> Result<Option<SystemTime>, Failed> {
        // Read before the question, so the time owed is never earlier than the wake.
        let since = self.skew.heard.map(|heard| heard.elapsed());
        let asked = clocks::<DB, Row>(
            self.shared.pool.clone(),
            self.queue,
            statement,
            self.host_now(),
        );
        let asked = off_clock(asked)
            .await
            .unwrap_or_else(|| Err((statement.sql, cancelled())));
        if asked.is_err() {
            self.skew.woke = None;
        }
        let due = asked?
            .zip(since)
            .and_then(|(clocks, since)| clocks.database.checked_sub(since));
        Ok(self.unseen(due))
    }

    /// Where "now" comes from for the subscription's claims.
    // Without `testing` no clock of the harness reaches it, and the method keeps one signature for
    // both builds.
    #[cfg_attr(not(feature = "testing"), allow(clippy::unused_self))]
    fn host_now(&self) -> Now {
        #[cfg(feature = "testing")]
        if self.shared.harness.in_process() {
            return self.shared.harness.now();
        }
        Now::default()
    }
}

/// One reading of the row's clock and of the database's.
#[derive(Debug, Clone, Copy)]
struct Clocks {
    /// The row's clock on the host.
    host: SystemTime,
    /// The database's, read after it.
    database: SystemTime,
}

impl Clocks {
    /// How far the database's clock is ahead of the row's, `None` where it is not.
    fn lead(self) -> Option<Duration> {
        self.database
            .duration_since(self.host)
            .ok()
            .filter(|ahead| !ahead.is_zero())
    }
}

/// Reads both clocks, `None` where the row has none on the host.
async fn clocks<DB, Row>(
    pool: Pool<DB>,
    queue: &'static Queue,
    statement: Stmt,
    now: Now,
) -> Result<Option<Clocks>, Failed>
where
    DB: QueueDatabase,
    Row: Events<DB>,
{
    let mut conn = pool.acquire().await.map_err(|source| ("acquire", source))?;
    // Read before the request goes out, so the way to the database and back can only make the lead
    // longer: one too short would leave a row to the poll.
    let Some(host) = Row::instant(queue, now) else {
        return Ok(None);
    };
    let micros = DB::fetch_count(&mut conn, statement.sql, Default::default())
        .await
        .map_err(|source| (statement.sql, source))?;
    let database = UNIX_EPOCH + Duration::from_micros(u64::try_from(micros).unwrap_or_default());
    Ok(Some(Clocks { host, database }))
}
