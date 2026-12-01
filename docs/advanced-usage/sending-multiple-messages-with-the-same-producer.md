---
title: Sending multiple messages with the same producer
weight: 9
---

`send()` creates a producer, publishes one message and waits for its delivery. To send several messages over the same connection, build the producer once with `build()`, and publish each message with `produce`:

```rust no_run
use laravel_kafka::{self as kafka, Message};

async fn publish_orders() -> laravel_kafka::Result<()> {
    let producer = kafka::publish()
        .with_config_option("linger.ms", 5)
        .build()
        .await?;

    for id in 1..=10 {
        producer
            .produce(
                Message::create("orders")
                    .with_key(format!("order-{id}"))
                    .with_body_key("id", id),
            )
            .await?;
    }

    Ok(())
}
```

Each message needs its own topic, set with `Message::create` or `on_topic`, since `produce` does not use the topic of the builder. The producer is cheap to clone, and every clone uses the same connection, so you can share it between tasks.

`produce` waits for the delivery of each message. To let librdkafka batch messages instead, use the async producer, which is created once and reused by every `kafka::async_publish()` call. Sending does not wait for delivery, so flush before your program exits:

```rust no_run
use laravel_kafka as kafka;

async fn publish_orders() -> laravel_kafka::Result<()> {
    for id in 1..=10 {
        kafka::async_publish()
            .on_topic("orders")
            .with_body_key("id", id)
            .send()
            .await?;
    }

    // Wait for the delivery of every message sent with the async producer.
    kafka::flush().await
}
```

To reuse the same settings for many producers, write a function that returns a preconfigured builder, as shown in [setting global configurations](/advanced-usage/setting-global-configuration).
