---
title: Using regex to subscribe to kafka topics
weight: 2
---

Kafka allows you to subscribe to topics using regex. librdkafka performs regex pattern matching for every topic name prefixed with `^` (for example, `^myPfx[0-9]_.*`).

The consumer sees new topics on its next periodic metadata refresh, which is controlled by the `topic.metadata.refresh.interval.ms` option.

To subscribe to topics using regex, pass the pattern as a topic name:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["^myPfx_.*"], dlq = "my-prefix-dlq")]
pub async fn handle_prefixed(message: ConsumerMessage) {
    println!("Received a message from {}", message.topic_name());
}

fn main() {}
```

A consumer built in code does the same with `subscribe`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn handle(message: ConsumerMessage) {
    println!("Received a message from {}", message.topic_name());
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::create_consumer()
        .subscribe(["^myPfx_.*"])
        .with_option("topic.metadata.refresh.interval.ms", 10_000)
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

This pattern matches any topic that starts with `myPfx_`. Use `message.topic_name()` in your handler to know which topic a message came from.

Keep in mind that the `dlq` option and `with_dlq` name the dead letter queue after the first subscribed topic, so with a pattern you should give the dead letter queue an explicit name, with `dlq = "topic"` or `with_dlq_topic`.
