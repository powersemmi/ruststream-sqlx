//! Every handler form that takes one delivery at a time mounts in transactional mode, on the
//! macro path and on the manual one. The services are built and never started.

#![cfg(feature = "sqlite")]

use std::future::{Future, ready};

use chrono::{DateTime, Utc};
use ruststream::memory::{MemoryBroker, MemoryPublish};
use ruststream::schemars::JsonSchema;
use ruststream_sqlx::prelude::*;
use serde::{Deserialize, Serialize};
use sqlx::sqlite::SqlitePoolOptions;

#[derive(Inbox, sqlx::FromRow)]
#[inbox(table = "jobs")]
struct Row {
    #[field(id)]
    id: i64,
    #[field(locked_until)]
    locked_until: Option<DateTime<Utc>>,
    #[field(payload)]
    payload: Vec<u8>,
}

#[derive(Serialize, Deserialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Task {
    n: i64,
}

#[derive(Outgoing, Serialized)]
struct Blob(Vec<u8>);

#[derive(Deserialized)]
struct Frame<'a>(&'a [u8]);

#[subscriber(InboxQueue::<Row>::new("jobs"))]
async fn raw(frame: &Frame<'_>) -> HandlerOutcome {
    let _ = frame.0;
    HandlerOutcome::ack()
}

#[subscriber(InboxQueue::<Row>::new("jobs"), reply("done"))]
async fn raw_reply(task: &Task) -> Blob {
    Blob(task.n.to_le_bytes().to_vec())
}

#[subscriber(InboxQueue::<Row>::new("jobs"), reply("done"))]
async fn publishing(task: &Task) -> Task {
    Task { n: task.n }
}

#[subscriber(InboxQueue::<Row>::new("jobs"), reply("done"))]
async fn publishing_out(task: &Task, Out(out): Out<impl Publisher>) -> Task {
    let _ = out.message(task).to("copies").publish().await;
    Task { n: task.n }
}

#[subscriber(InboxQueue::<Row>::new("jobs"), reply("done"))]
async fn raw_reply_out(task: &Task, Out(out): Out<impl Publisher>) -> Blob {
    let _ = out.message(task).to("copies").publish().await;
    Blob(Vec::new())
}

/// A single-delivery handler of the manual path.
struct Record;

impl Handle<Task> for Record {
    fn handle(
        &self,
        _task: &Task,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        ready(Ok(()))
    }
}

/// A replying handler of the manual path.
struct Echo;

impl Handle<Task, Task> for Echo {
    fn handle(
        &self,
        task: &Task,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Task, HandlerOutcome>> {
        ready(Ok(Task { n: task.n }))
    }
}

/// The broker over a pool that connects when the service starts, which these never do.
fn broker() -> SqlxBroker<sqlx::Sqlite> {
    SqlxBroker::from_url("sqlite::memory:", SqlitePoolOptions::new())
}

#[test]
fn every_single_delivery_form_mounts_transactionally() {
    // The handlers' own publishes leave for another broker, here the in-memory one.
    let bus = MemoryBroker::new().bindable();
    let _macros = RustStream::new(AppInfo::new("forms", "0.0.0")).with_broker(broker(), |b| {
        b.include(raw.transactional())
            .include(raw_reply.transactional())
            .include(publishing.transactional())
            .include(publishing_out.transactional())
            .out(DefaultSlot, bus.bind(MemoryPublish))
            .build()
            .include(raw_reply_out.transactional())
            .out(DefaultSlot, bus.bind(MemoryPublish))
            .build()
    });
    let _manual = RustStream::new(AppInfo::new("forms", "0.0.0")).with_broker(broker(), |b| {
        let after_build = subscriber("jobs", Record)
            .map_source(|_| InboxQueue::<Row>::new("jobs"))
            .build()
            .transactional();
        let reply_before_build = subscriber("jobs", Echo)
            .map_source(|_| InboxQueue::<Row>::new("jobs"))
            .reply()
            .to("done")
            .transactional();
        let reply_after_build = subscriber("jobs", Echo)
            .map_source(|_| InboxQueue::<Row>::new("jobs"))
            .reply()
            .to("done")
            .build()
            .transactional();
        b.include(after_build)
            .include(reply_before_build.build())
            .include(reply_after_build)
    });
}
