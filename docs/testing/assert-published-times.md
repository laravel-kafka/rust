---
title: Assert published times
weight: 5
---

Sometimes, you need to assert that Kafka has published a given number of messages. For that, you can use the `assert_published_times` method:

```rust
use laravel::testing::prelude::*;

#[laravel::test]
async fn publishes_two_messages() -> laravel::Result<()> {
    let kafka = kafka::fake();

    kafka::publish("topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "key": "value" }))
        .send()
        .await?;

    kafka::publish("topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "key": "value" }))
        .send()
        .await?;

    kafka.assert_published_times(2);

    Ok(())
}
```

Like `assert_published`, it has variants that count only the matching messages: `assert_published_message_times` takes the expected message, and `assert_published_times_where` takes a callback. When the count does not match, the assertion fails with a message such as `Kafka published 1 messages instead of 2.`

```+parse
<x-sponsors.request-sponsor/>
```
