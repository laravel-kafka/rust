---
title: Assert published times
weight: 5
---

Sometimes, you need to assert that Kafka has published a given number of messages. For that, use the `assert_published_times` method:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn publishes_two_messages() {
    let kafka = kafka::fake();

    for _ in 0..2 {
        kafka::publish()
            .on_topic("topic")
            .with_headers([("key", "value")])
            .with_body_key("key", "value")
            .send()
            .await
            .unwrap();
    }

    kafka.assert_published_times(2);
}
```

To count only some of the messages, there are two more variants. `assert_published_message_times` counts the messages equal to the given message (comparing the body, key and headers), and `assert_published_times_where` counts the messages that pass a callback:

```rust no_run
use laravel_kafka::{self as kafka, Message};

#[tokio::test]
async fn publishes_two_orders() {
    let kafka = kafka::fake();

    for id in [1, 1, 2] {
        kafka::publish()
            .on_topic("orders")
            .with_body_key("id", id)
            .send()
            .await
            .unwrap();
    }

    kafka
        .assert_published_message_times(2, &Message::new().with_body_key("id", 1))
        .assert_published_times_where(1, |message| message.body()["id"] == 2);
}
```

When the count does not match, the assertion fails with a message such as `Kafka published 1 matching messages instead of 2.`
