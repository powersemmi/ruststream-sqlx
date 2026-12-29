//! A row-mode table is written through `Repository` over a `Publish` of the service's own, run as
//! an application through `TestApp::start_live` against each stand and form: a handler's reply
//! becomes a row, and so does each message a batch handler of rows publishes through an `Out`
//! slot; a `&Row` handler of their group receives them.

use ruststream::testing::TestApp;
use ruststream_sqlx::Repository;
use ruststream_sqlx::prelude::*;
use sqlx::Pool;

use super::POLL;
use crate::live;

/// A recipient on its way to the mail queue, as the bytes the table's `Publish` reads; no codec
/// runs on them.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "mail")]
struct Address(Vec<u8>);

/// Where a batch handler of requests sends the mail it writes.
#[derive(OutSlot)]
#[publishes(Address)]
struct Forwarded;

live::matrix! {
    fn broker(pool: &Pool<Db>) -> SqlxBroker<Db> {
        SqlxBroker::new(pool.clone()).poll_interval(POLL)
    }

    #[subscriber(InboxQueue::<Mail>::new("requests"), reply)]
    async fn forward(request: &Mail) -> Address {
        Address(request.recipient.clone().into_bytes())
    }

    #[subscriber(InboxQueue::<Mail>::new("requests"))]
    async fn forward_all(
        requests: &[Mail],
        Out(mail): Out<impl Publisher, Forwarded>,
    ) -> HandlerOutcome {
        for request in requests {
            let address = Address(request.recipient.clone().into_bytes());
            if mail.message(&address).publish().await.is_err() {
                return HandlerOutcome::retry();
            }
        }
        HandlerOutcome::ack()
    }

    #[subscriber(InboxQueue::<Mail>::new("mail"))]
    async fn send(_mail: &Mail) -> HandlerOutcome {
        HandlerOutcome::ack()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_repository_reply_becomes_a_row_a_row_handler_receives() {
        let Some(db) = database().await else { return };
        db.mail(&[Mail::queued("requests", "ops@example.com", None)]).await;
        let app = RustStream::new(AppInfo::new("mailer", "0.0.0"))
            .with_broker(broker(&db.pool), |b| {
                b.include(forward).out_reply(Repository::<Mail>::default())
                    .include(send)
            });
        let tb = TestApp::start_live(app).await.expect("the app starts");
        live::settled_when(&tb, "the mail queue drains", async || db.count("mail_jobs").await == 0).await;
        let sent = tb
            .broker::<SqlxBroker<Db>>()
            .subscriber("mail")
            .received_values::<Mail>();
        assert_eq!(
            sent.iter()
                .map(|mail| (mail.name.as_str(), mail.recipient.as_str(), mail.subject.as_deref()))
                .collect::<Vec<_>>(),
            [("mail", "ops@example.com", None)],
            "the reply became one mail of the group its type names"
        );
        tb.broker::<SqlxBroker<Db>>()
            .subscriber("mail")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        assert_eq!(db.count("mail_jobs").await, 0, "both rows were acknowledged");
        tb.shutdown().await.expect("the app stops");
        db.finish().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_of_rows_publishes_one_row_per_request_through_a_slot() {
        let Some(db) = database().await else { return };
        db.mail(&[
            Mail::queued("requests", "a@example.com", None),
            Mail::queued("requests", "b@example.com", None),
        ])
        .await;
        let app = RustStream::new(AppInfo::new("mailer", "0.0.0"))
            .with_broker(broker(&db.pool), |b| {
                b.include(forward_all.batch(nonzero!(4))).out(Forwarded, Repository::<Mail>::default())
                    .include(send)
            });
        let tb = TestApp::start_live(app).await.expect("the app starts");
        live::settled_when(&tb, "the mail queue drains", async || db.count("mail_jobs").await == 0).await;
        let mut sent: Vec<String> = tb
            .broker::<SqlxBroker<Db>>()
            .subscriber("mail")
            .received_values::<Mail>()
            .into_iter()
            .map(|mail| mail.recipient)
            .collect();
        sent.sort();
        assert_eq!(
            sent,
            ["a@example.com", "b@example.com"],
            "each message of the batch became one mail"
        );
        tb.broker::<SqlxBroker<Db>>()
            .subscriber("requests")
            .assert_batch_sizes(&[2])
            .settled(HandlerOutcome::ack());
        assert_eq!(db.count("mail_jobs").await, 0, "every row was acknowledged");
        tb.shutdown().await.expect("the app stops");
        db.finish().await;
    }
}
