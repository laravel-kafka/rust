---
title: Assert published On
weight: 3
---

```+parse
<x-sponsors.request-sponsor/>
```

If you want to assert that a message was published in a specific kafka topic, you can use the `assert_published_on` method, or `assert_published_on_message` to also compare the message:

```rust
use laravel::testing::prelude::*;
use laravel_kafka::Message;

#[laravel::test]
async fn with_specific_topic() -> laravel::Result<()> {
    let kafka = kafka::fake();

    let message = Message::new()
        .with_header("key", "value")
        .with_body(json!({ "key": "value" }));

    kafka::publish("some-kafka-topic").with_message(message.clone()).send().await?;

    kafka.assert_published_on_message("some-kafka-topic", &message);

    // Or:
    kafka.assert_published_on("some-kafka-topic");

    Ok(())
}
```

You can also pass a callback to `assert_published_on_where`, which receives each message published on the topic and returns whether it matches:

```rust
use laravel::testing::prelude::*;

#[laravel::test]
async fn with_specific_topic() -> laravel::Result<()> {
    let kafka = kafka::fake();

    kafka::publish("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "key": "value" }))
        .send()
        .await?;

    kafka.assert_published_on_where("some-kafka-topic", |message| message.header("key") == Some("value"));

    Ok(())
}
```

There is no method taking both an expected message and a callback. To match both, compare the message in the callback.
