---
title: Assert published times
weight: 5
---

Sometimes, you need to assert that Kafka has published a given number of messages. For that, use the `assert_published_times` method:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

#[tokio::test]
async fn publishes_two_messages() {
    let kafka = kafka::fake();

    for _ in 0..2 {
        kafka::publish("topic")
            .with_headers([("key", "value")])
            .with_body(json!({ "key": "value" }))
            .send()
            .await
            .unwrap();
    }

    kafka.assert_published_times(2);
}
```

Like `assert_published`, it has variants that count only the matching messages. `assert_published_message_times` counts the messages equal to the given message (comparing the body, key and headers, without the message id), and `assert_published_times_where` counts the messages that pass a callback:

```rust no_run
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

#[tokio::test]
async fn publishes_two_orders() {
    let kafka = kafka::fake();

    for id in [1, 1, 2] {
        kafka::publish("orders")
            .with_body(json!({ "id": id }))
            .send()
            .await
            .unwrap();
    }

    kafka
        .assert_published_message_times(2, &Message::new().with_body(json!({ "id": 1 })))
        .assert_published_times_where(1, |message| message.body()["id"] == 2);
}
```

When the count does not match, the assertion fails with a message such as `Kafka published 1 messages instead of 2.`
