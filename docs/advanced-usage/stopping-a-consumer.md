---
title: Stop consumer on demand
weight: 6
---

Sometimes, you may want to stop your consumer based on a given message or any other condition.

Take the `Consumer` as an argument of your handler, and call its `stop_consuming()` method:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group = "orders")]
pub async fn store_order(message: ConsumerMessage, consumer: Consumer) {
    if message.body()["last"] == true {
        consumer.stop_consuming();
    }
}

fn main() {}
```

The consumer finishes handling the current message before it stops, and `kafka:consume` exits. It stops with the `StopReason::Requested` reason, which the `ConsumerStopped` [event](/advanced-usage/events) carries.

A consumer you build in code stops the same way, and its `consume()` returns. Its `on_stop_consuming` callback runs once the consumer has stopped, before it closes, unless it stopped with an error. The `Consumer` is cheap to clone, and every clone controls the same consumer, so you can also stop it from elsewhere in your program, such as another task:

```rust no_run
use std::time::Duration;

use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_orders_for_a_minute() -> laravel_kafka::Result<()> {
    let consumer = kafka::consumer(["orders"])
        .with_handler(print_order)
        .on_stop_consuming(|| println!("Stopped consuming orders"))
        .build()?;

    let stopper = consumer.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(60)).await;
        stopper.stop_consuming();
    });

    consumer.consume().await
}
```

To stop after a given time, `stop_after_seconds(60)` does the same, with the `StopReason::TimeLimit` reason. A middleware can stop the consumer too, through `next.consumer()`, and so can the `before_consuming` and `after_consuming` [callbacks](/advanced-usage/before-callbacks). To stop on a future instead, see `consume_until` in [graceful shutdown](/advanced-usage/graceful-shutdown).
