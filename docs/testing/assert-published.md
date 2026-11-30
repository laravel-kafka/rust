---
title: Assert Published
weight: 2
---

When you want to assert that a message was published into Kafka, use the `assert_published` method. It passes when at least one message was published:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn my_awesome_app() {
    let fake = Kafka::fake();

    Kafka::publish()
        .on_topic("topic")
        .with_headers([("key", "value")])
        .with_body_key("foo", "bar")
        .send()
        .await
        .unwrap();

    fake.assert_published();
}
```

The PHP method takes an optional message. Rust has no optional arguments, so each variant has a method of its own. To assert that a given message was published, build the expected `Message` and use `assert_published_message`. Messages are compared by body, key and headers, like the PHP package does, so the topic and partition are not compared:

```rust no_run
use laravel_kafka::{Kafka, Message};

#[tokio::test]
async fn my_awesome_app() {
    let fake = Kafka::fake();

    let producer = Kafka::publish()
        .on_topic("topic")
        .with_headers([("key", "value")])
        .with_body_key("foo", "bar");

    let message = producer.message().clone();

    producer.send().await.unwrap();

    fake.assert_published_message(&message);

    // Or, building the expected message yourself:
    fake.assert_published_message(
        &Message::new()
            .with_header("key", "value")
            .with_body_key("foo", "bar"),
    );
}
```

To perform your own assertions on the published message, use `assert_published_matching`, with a callback that receives each published message and returns whether it is the one you expect:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn my_awesome_app() {
    let fake = Kafka::fake();

    Kafka::publish()
        .on_topic("topic")
        .with_kafka_key("order-1")
        .with_body_key("foo", "bar")
        .send()
        .await
        .unwrap();

    fake.assert_published_matching(|message| {
        message.key_str() == Some("order-1") && message.body()["foo"] == "bar"
    });
}
```

Every assertion is also available on the `Kafka` facade, which uses the current fake: `Kafka::assert_published()`, `Kafka::assert_published_message(&message)` and `Kafka::assert_published_matching(callback)`. If you need the messages themselves, `fake.published_messages()` returns them in the order they were published.

These examples fake Kafka without an application. Inside a Laravel application, run them in a scope of the application, as described in [Kafka fake](/testing/fake).
