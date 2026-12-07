---
title: Assert published on times
weight: 6
---

To assert that messages were published on a given topic a given number of times, you can use the `assert_published_on_times` method:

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

    kafka::publish("some-kafka-topic")
        .with_headers([("key", "value")])
        .with_body(json!({ "key": "value" }))
        .send()
        .await?;

    kafka.assert_published_on_times("some-kafka-topic", 2);

    Ok(())
}
```

To count only the messages of the topic that match a callback, use `assert_published_on_times_where`, as in `assert_published_on_times_where("orders", 1, |message| message.body()["total"] == 500)`.

```+parse
<x-sponsors.request-sponsor/>
```
