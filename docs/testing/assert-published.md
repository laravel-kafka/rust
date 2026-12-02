---
title: Assert Published
weight: 2
---

When you want to assert that a message was published into Kafka, use the `assert_published` method. It passes when at least one message was published:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

#[tokio::test]
async fn my_awesome_app() {
    let kafka = kafka::fake();

    kafka::publish("topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "foo": "bar" }))
        .send()
        .await
        .unwrap();

    kafka.assert_published();
}
```

The PHP method takes an optional message or callback. Rust has no optional arguments, so each variant has a method of its own. To assert that a given message was published, build the expected `Message` and use `assert_published_message`. Messages are compared by body, key and headers, like the PHP package does, so the topic and partition are not compared, and the [message id](/producing-messages/configuring-message-payload#message-ids) is ignored:

```rust no_run
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

#[tokio::test]
async fn my_awesome_app() {
    let kafka = kafka::fake();

    kafka::publish("topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "foo": "bar" }))
        .send()
        .await
        .unwrap();

    kafka.assert_published_message(
        &Message::new()
            .with_header("key", "value")
            .with_body(json!({ "foo": "bar" })),
    );
}
```

To check the published messages yourself, use `assert_published_where`, with a callback that receives each published message and returns whether it matches:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

#[tokio::test]
async fn my_awesome_app() {
    let kafka = kafka::fake();

    kafka::publish("topic")
        .with_key("order-1")
        .with_body(json!({ "foo": "bar" }))
        .send()
        .await
        .unwrap();

    kafka.assert_published_where(|message| {
        message.key_str() == Some("order-1") && message.body()["foo"] == "bar"
    });
}
```

There is no method taking both an expected message and a callback. To match both, compare the message in the callback.

If you need the messages themselves, `published_messages()` returns them in the order they were published.

These examples fake Kafka without an application, with `#[tokio::test]`. Inside a Laravel application, the same assertions work in a `#[laravel::test]` test, as described in [Kafka fake](/testing/fake).
