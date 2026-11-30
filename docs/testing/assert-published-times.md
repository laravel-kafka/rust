---
title: Assert published times
weight: 5
---

Sometimes, you need to assert that Kafka has published a given number of messages. For that, use the `assert_published_times` method:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn publishes_two_messages() {
    let fake = Kafka::fake();

    for _ in 0..2 {
        Kafka::publish()
            .on_topic("topic")
            .with_headers([("key", "value")])
            .with_body_key("key", "value")
            .send()
            .await
            .unwrap();
    }

    fake.assert_published_times(2);

    // Or, through the facade:
    Kafka::assert_published_times(2);
}
```

To count only some of the messages, the `KafkaFake` has two more variants. `assert_published_message_times` counts the messages equal to the given message (comparing the body, key and headers), and `assert_published_times_matching` counts the messages that pass a callback:

```rust no_run
use laravel_kafka::{Kafka, Message};

#[tokio::test]
async fn publishes_two_orders() {
    let fake = Kafka::fake();

    for id in [1, 1, 2] {
        Kafka::publish()
            .on_topic("orders")
            .with_body_key("id", id)
            .send()
            .await
            .unwrap();
    }

    fake.assert_published_message_times(2, &Message::new().with_body_key("id", 1));
    fake.assert_published_times_matching(1, |message| message.body()["id"] == 2);
}
```

When the count does not match, the assertion fails with the same message as the PHP package, such as `Kafka published 1 messages instead of 2.`
