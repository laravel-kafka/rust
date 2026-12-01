---
title: Assert Published
weight: 2
---

When you want to assert that a message was published into Kafka, use the `assert_published` method. It passes when at least one message was published:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn my_awesome_app() {
    let kafka = kafka::fake();

    kafka::publish()
        .on_topic("topic")
        .with_headers([("key", "value")])
        .with_body_key("foo", "bar")
        .send()
        .await
        .unwrap();

    kafka.assert_published();
}
```

The PHP method takes an optional message or callback. Rust has no optional arguments, so each variant has a method of its own. To assert that a given message was published, build the expected `Message` and use `assert_published_message`. Messages are compared by body, key and headers, like the PHP package does, so the topic and partition are not compared:

```rust no_run
use laravel_kafka::{self as kafka, Message};

#[tokio::test]
async fn my_awesome_app() {
    let kafka = kafka::fake();

    let producer = kafka::publish()
        .on_topic("topic")
        .with_headers([("key", "value")])
        .with_body_key("foo", "bar");

    let message = producer.message().clone();

    producer.send().await.unwrap();

    kafka
        .assert_published_message(&message)
        .assert_published_message(
            &Message::new()
                .with_header("key", "value")
                .with_body_key("foo", "bar"),
        );
}
```

To perform your own checks on the published messages, use `assert_published_where`, with a callback that receives each published message and returns whether it is the one you expect:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn my_awesome_app() {
    let kafka = kafka::fake();

    kafka::publish()
        .on_topic("topic")
        .with_kafka_key("order-1")
        .with_body_key("foo", "bar")
        .send()
        .await
        .unwrap();

    kafka.assert_published_where(|message| {
        message.key_str() == Some("order-1") && message.body()["foo"] == "bar"
    });
}
```

If you need the messages themselves, `published_messages()` returns them in the order they were published.

These examples fake Kafka without an application, with `#[tokio::test]`. Inside a Laravel application, the same assertions work in a `#[laravel::test]` test, as described in [Kafka fake](/testing/fake).
