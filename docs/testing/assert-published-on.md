---
title: Assert published On
weight: 3
---

If you want to assert that a message was published in a specific Kafka topic, use the `assert_published_on` method:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn with_specific_topic() {
    let kafka = kafka::fake();

    kafka::publish()
        .on_topic("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body_key("key", "value")
        .send()
        .await
        .unwrap();

    kafka.assert_published_on("some-kafka-topic");
}
```

To assert that a given message was published on the topic, use `assert_published_on_message`. Like `assert_published_message`, it compares the body, key and headers:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn with_specific_message() {
    let kafka = kafka::fake();

    let producer = kafka::publish()
        .on_topic("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body_key("key", "value");

    let message = producer.message().clone();

    producer.send().await.unwrap();

    kafka.assert_published_on_message("some-kafka-topic", &message);
}
```

You can also use a callback to check the message, with `assert_published_on_where`. The callback receives each message published on the topic, and returns whether it is the one you expect:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn with_a_callback() {
    let kafka = kafka::fake();

    kafka::publish()
        .on_topic("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body_key("key", "value")
        .send()
        .await
        .unwrap();

    kafka.assert_published_on_where("some-kafka-topic", |message| {
        message.header("key") == Some("value")
    });
}
```

To assert the opposite, use `assert_not_published_on`. It passes when no message was published on the topic, even if other topics received messages:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn only_orders_are_published() {
    let kafka = kafka::fake();

    kafka::publish().on_topic("orders").send().await.unwrap();

    kafka
        .assert_published_on("orders")
        .assert_not_published_on("payments");
}
```
