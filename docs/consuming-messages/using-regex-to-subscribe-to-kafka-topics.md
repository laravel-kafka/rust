---
title: Using regex to subscribe to kafka topics
weight: 2
---

Kafka allows you to subscribe to topics using regex, and regex pattern matching is automatically performed for topics prefixed with `^` (e.g. `^myPfx[0-9]_.*`).

```+parse
<x-sponsors.request-sponsor/>
```

The consumer will see the new topics on its next periodic metadata refresh, which is controlled by the `topic.metadata.refresh.interval.ms` option.

To subscribe to topics using regex, you can simply pass the regex you want to use to the `subscribe` method:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::create_consumer()
    .subscribe(["^myPfx_.*"])
    .with_handler(|message: ConsumerMessage| async move {
        println!("Received a message from {}", message.topic_name());
    });
```

This pattern will match any topics that starts with `myPfx_`. A consumer declared with `#[consumer]` takes the pattern in its `topics` option, as in `#[consumer(topics = ["^myPfx_.*"])]`.

The `with_dlq` method and the `dlq` option name the dead letter queue after the first subscribed topic, which would be the pattern itself. Give the dead letter queue a name of your own instead, with `with_dlq_topic` or `dlq = "my-prefix-dlq"`.
