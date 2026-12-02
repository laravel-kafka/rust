---
title: Before and after callbacks
weight: 8
---

The consumer fetches messages from Kafka in a loop, waiting up to the consumer timeout (the `consumer.timeout_ms` setting of the [connection](/advanced-usage/connections)) for a message on each iteration. The `before_consuming` and `after_consuming` callbacks run before and after each iteration, whether a message was received or not.

The callbacks run in the order they are defined, and they receive the `Consumer` as argument:

```rust no_run
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_orders(shutting_down: Arc<AtomicBool>) -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .before_consuming(move |consumer: &Consumer| {
            if shutting_down.load(Ordering::SeqCst) {
                consumer.stop_consuming();
            }
        })
        .after_consuming(|consumer: &Consumer| {
            tracing::debug!(consumed = consumer.consumed_messages_count(), "Consume iteration finished");
        })
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

They are synchronous closures that run on the consumer's task, so keep them short and never block in them. For a consumer declared with `#[consumer]`, register them in the `configure` function of a [consumer struct](/consuming-messages/class-structure), and to register them for every consumer, use [`configure_consumers_using`](/advanced-usage/setting-global-configuration).

These callbacks are not middlewares, so you can not interact with the consumed message. To run code for each message, use a [middleware](/advanced-usage/middlewares). You can add as many callbacks as you need, so you can divide different tasks into different callbacks.
