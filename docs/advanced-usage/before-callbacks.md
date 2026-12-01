---
title: Before and after callbacks
weight: 8
---

You can run callbacks **before** and **after** each consume attempt, with the `before_consuming` and `after_consuming` methods of a consumer you build in code with `kafka::consumer(..)`, for example in your own command. The callbacks run in the order they are defined, and receive the `Consumer` as argument:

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
            tracing::debug!(consumed = consumer.consumed_messages_count(), "Consume attempt finished");
        })
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

A consume attempt waits up to the consumer timeout for a message, and handles it when one arrives, so the callbacks also run when no message was received.

These callbacks are not middlewares, so you can not interact with the consumed message. They are synchronous closures that run on the consumer's task, so keep them short and never block in them. For async work around each message, use a [middleware](/advanced-usage/middlewares).

You can add as many callbacks as you need, so you can divide different tasks into different callbacks.
