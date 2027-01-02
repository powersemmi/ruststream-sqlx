use std::future::{Future, ready};

use ruststream::{Buffered, nonzero};
use ruststream::schemars::JsonSchema;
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

#[derive(serde::Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Task {
    n: i64,
}

/// A batch handler of the manual path.
struct Record;

impl Handle<[Task]> for Record {
    fn handle(
        &self,
        tasks: &[Task],
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), Vec<HandlerOutcome>>> {
        let _ = tasks.iter().map(|task| task.n).sum::<i64>();
        ready(Ok(()))
    }
}

fn app(pool: PgPool) -> RustStream {
    RustStream::new(AppInfo::new("ui", "0.0.0")).with_broker(SqlxBroker::new(pool), |b| {
        // Nor does a batch the core gathers on the client.
        let record = subscriber("jobs", Record)
            .map_source(|_| InboxQueue::<Job>::new("jobs"))
            .batch(nonzero!(8))
            .transactional()
            .map_source(Buffered::new);
        b.include(record.build())
    })
}

fn main() {
    let _ = app;
}
