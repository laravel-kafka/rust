---
title: Stop consumer on demand
weight: 6
---

Sometimes, you may want to stop your consumer based on a given message or any other condition.

Take the `Consumer` as an argument of your handler, and call its `stop_consuming()` method:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, Kafka};

async fn handle(message: ConsumerMessage, consumer: Consumer) {
    if message.body()["last"] == true {
        consumer.stop_consuming();
    }
}

async fn example() -> laravel_kafka::Result<()> {
    Kafka::consumer(["orders"])
        .with_consumer_group_id("orders")
        .with_handler(handle)
        .on_stop_consuming(|| println!("Stopped consuming orders"))
        .build()?
        .consume()
        .await
}
```

The consumer stops once the current message is handled, and `consume()` returns. The `on_stop_consuming` callback runs once the consumer has stopped, unless it stopped with an error.

The `Consumer` is cheap to clone, and every clone controls the same consumer, so you can also stop it from elsewhere in your program, such as another task:

```rust no_run
use std::time::Duration;

use laravel_kafka::{ConsumerMessage, Kafka};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn example() -> laravel_kafka::Result<()> {
    let consumer = Kafka::consumer(["orders"]).with_handler(print_order).build()?;

    let stopper = consumer.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(60)).await;
        stopper.stop_consuming();
    });

    consumer.consume().await
}
```

A middleware can stop the consumer too, through `next.consumer()`. To stop on a future instead, see `consume_until` in [graceful shutdown](/advanced-usage/graceful-shutdown).
