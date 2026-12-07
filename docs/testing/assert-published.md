---
title: Assert Published
weight: 2
---

When you want to assert that a message was published into kafka, you can make use of the `assert_published_message` method. It compares the body, key and headers of the messages, so the topic and the partition are not compared, and the [message id](../producing-messages/configuring-message-payload.md#message-ids) is ignored:

```rust
use laravel::testing::prelude::*;
use laravel_kafka::Message;

#[laravel::test]
async fn my_awesome_app() -> laravel::Result<()> {
    let kafka = kafka::fake();

    let message = Message::new()
        .with_header("key", "value")
        .with_body(json!({ "foo": "bar" }));

    kafka::publish("topic").with_message(message.clone()).send().await?;

    kafka.assert_published_message(&message);

    Ok(())
}
```

You can also use `assert_published`, without the message argument. It passes when at least one message was published:

```rust
use laravel::testing::prelude::*;

#[laravel::test]
async fn my_awesome_app() -> laravel::Result<()> {
    let kafka = kafka::fake();

    kafka::publish("topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "foo": "bar" }))
        .send()
        .await?;

    kafka.assert_published();

    Ok(())
}
```

To check the published message yourself, use `assert_published_where`, with a callback receiving each published message and returning whether it matches:

```rust
use laravel_kafka::Message;

let kafka = kafka::fake();

kafka.assert_published_where(|message: &Message| message.body()["foo"] == "bar");
```

There is no method taking both an expected message and a callback. To match both, compare the message in the callback. If you need the messages themselves, `published_messages()` returns them in the order they were published.

```+parse
<x-sponsors.request-sponsor/>
```
