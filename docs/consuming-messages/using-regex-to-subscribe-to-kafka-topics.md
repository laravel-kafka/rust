---
title: Using regex to subscribe to kafka topics
weight: 2
---

Kafka allows you to subscribe to topics using regex, and regex pattern matching is automatically performed for topics prefixed with `^` (for example, `^myPfx[0-9]_.*`).

The consumer sees new topics on its next periodic metadata refresh, which is controlled by the `topic.metadata.refresh.interval.ms` option.

To subscribe to topics using regex, pass the pattern as a topic name:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn handle(message: ConsumerMessage) {
    println!("Received a message from {}", message.topic_name());
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::create_consumer()
        .subscribe(["^myPfx_.*"])
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

This pattern matches any topic that starts with `myPfx_`. Use `message.topic_name()` in your handler to know which topic a message came from. A consumer declared with `#[consumer]` takes the pattern in its `topics` option, as in `#[consumer(topics = ["^myPfx_.*"])]`.

Keep in mind that `with_dlq` and the `dlq` option name the dead letter queue after the first subscribed topic, which would be the pattern itself. Give the dead letter queue an explicit name instead, with `with_dlq_topic` or `dlq = "my-prefix-dlq"`.
