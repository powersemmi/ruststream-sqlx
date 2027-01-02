use ruststream::{Buffered, nonzero};
use ruststream_sqlx::prelude::*;
use sqlx::PgPool;

#[derive(Inbox, sqlx::FromRow)]
#[inbox(table = "jobs")]
struct Job {
    #[field(id)]
    id: i64,
    #[field(payload)]
    payload: Vec<u8>,
}

#[derive(serde::Deserialize)]
struct Task {
    n: i64,
}

/// A batch handler.
#[subscriber(InboxQueue::<Job>::new("jobs"))]
async fn record(tasks: &[Task]) -> HandlerOutcome {
    let _ = tasks.iter().map(|task| task.n).sum::<i64>();
    HandlerOutcome::ack()
}

fn app(pool: PgPool) -> RustStream {
    RustStream::new(AppInfo::new("ui", "0.0.0")).with_broker(SqlxBroker::new(pool), |b| {
        // Nor does a batch the core gathers on the client.
        b.include(
            record
                .batch(nonzero!(8))
                .transactional()
                .map_source(Buffered::new),
        )
    })
}

fn main() {
    let _ = app;
}
