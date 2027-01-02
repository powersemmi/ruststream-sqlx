
A handler that takes a batch has no transaction to write through, whether the subscription or
the core's `Buffered` gathers the batch:

```compile_fail,E0277
use ruststream::nonzero;
use ruststream_sqlx::prelude::*;
use sqlx::PgPool;

#[derive(Inbox, sqlx::FromRow)]
#[inbox(table = "stock_jobs")]
pub struct StockJob {
    #[field(id)]
    id: i64,
    #[field(payload)]
    payload: Vec<u8>,
}

#[derive(serde::Deserialize)]
struct Restock {
    count: i32,
}

#[subscriber(InboxQueue::<StockJob>::new("restocks"))]
async fn restock(orders: &[Restock]) -> HandlerOutcome {
    tracing::info!(total = orders.iter().map(|order| order.count).sum::<i32>(), "restocking");
    HandlerOutcome::ack()
}

pub fn app(pool: PgPool) -> RustStream {
    RustStream::new(AppInfo::new("stock", "0.1.0")).with_broker(SqlxBroker::new(pool), |b| {
        b.include(restock.batch(nonzero!(8)).transactional())
    })
}
# fn main() {}
```
