---
title: Assert published On
weight: 3
---

If you want to assert that a message was published in a specific Kafka topic, use the `assert_published_on` method:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn with_specific_topic() {
    let fake = Kafka::fake();

    Kafka::publish()
        .on_topic("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body_key("key", "value")
        .send()
        .await
        .unwrap();

    fake.assert_published_on("some-kafka-topic");
}
```

To assert that a given message was published on the topic, use `assert_published_on_message`. Like `assert_published_message`, it compares the body, key and headers:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn with_specific_topic() {
    let fake = Kafka::fake();

    let producer = Kafka::publish()
        .on_topic("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body_key("key", "value");

    let message = producer.message().clone();

    producer.send().await.unwrap();

    fake.assert_published_on_message("some-kafka-topic", &message);
}
```

You can also use a callback to perform assertions on the message. The callback receives each message published on the topic, and returns whether it is the one you expect:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn with_specific_topic() {
    let fake = Kafka::fake();

    Kafka::publish()
        .on_topic("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body_key("key", "value")
        .send()
        .await
        .unwrap();

    fake.assert_published_on_matching("some-kafka-topic", |message| {
        message.header("key") == Some("value")
    });

    // Or, through the facade:
    Kafka::assert_published_on_matching("some-kafka-topic", |message| {
        message.header("key") == Some("value")
    });
}
```

The facade has `Kafka::assert_published_on` and `Kafka::assert_published_on_matching`. `assert_published_on_message` is only available on the `KafkaFake`.
