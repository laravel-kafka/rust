---
title: Assert published On
weight: 3
---

If you want to assert that a message was published in a specific Kafka topic, use the `assert_published_on` method:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

#[tokio::test]
async fn with_specific_topic() {
    let kafka = kafka::fake();

    kafka::publish("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "key": "value" }))
        .send()
        .await
        .unwrap();

    kafka.assert_published_on("some-kafka-topic");
}
```

To assert that a given message was published on the topic, use `assert_published_on_message`. Like `assert_published_message`, it compares the body, key and headers, without the message id:

```rust no_run
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

#[tokio::test]
async fn with_specific_message() {
    let kafka = kafka::fake();

    let message = Message::new()
        .with_header("key", "value")
        .with_body(json!({ "key": "value" }));

    kafka::publish("some-kafka-topic")
        .with_message(message.clone())
        .send()
        .await
        .unwrap();

    kafka.assert_published_on_message("some-kafka-topic", &message);
}
```

You can also pass a callback, with `assert_published_on_where`. The callback receives each message published on the topic, and returns whether it matches:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

#[tokio::test]
async fn with_a_callback() {
    let kafka = kafka::fake();

    kafka::publish("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "key": "value" }))
        .send()
        .await
        .unwrap();

    kafka.assert_published_on_where("some-kafka-topic", |message| {
        message.header("key") == Some("value")
    });
}
```

To assert that nothing was published on a topic, see [assert not published](/testing/assert-not-published).
