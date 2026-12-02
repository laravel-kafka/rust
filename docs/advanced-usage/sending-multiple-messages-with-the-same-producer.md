---
title: Sending multiple messages with the same producer
weight: 9
---

Every [connection](/advanced-usage/connections) has a single producer, created the first time you publish a message and shared by every message published through that connection afterwards. You don't need to do anything to reuse it:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn publish_orders(ids: &[u64]) -> laravel_kafka::Result<()> {
    for id in ids {
        kafka::publish("orders")
            .with_key(id.to_string())
            .with_body(json!({ "id": id }))
            .send()
            .await?;
    }

    Ok(())
}
```

`send` queues each message on the producer, and librdkafka delivers them in the background, batching them as it sees fit. The queued messages are flushed regularly, see [running consumers in production](/advanced-usage/running-consumers-in-production) for when. If you need to wait until all of them are delivered before moving on, call `kafka::flush()`, which flushes every connection and returns the first delivery failure:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn publish_orders(ids: &[u64]) -> laravel_kafka::Result<()> {
    for id in ids {
        kafka::publish("orders").with_body(json!({ "id": id })).send().await?;
    }

    // Wait for the delivery of every queued message.
    kafka::flush().await
}
```

To flush a single connection, call `flush` on it, such as `kafka::connection("analytics").flush().await`. To wait for the delivery of each message as it is sent, publish it with `kafka::publish_sync` instead, which is slower, since messages are no longer delivered in batches.

The producer of a connection is also available directly, with `Connection::producer()`. It is cheap to clone, and every clone uses the same librdkafka producer.
