---
title: Assert nothing published
weight: 4
---

You can assert that nothing was published at all, using `assert_nothing_published`:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn nothing_is_published() {
    let fake = Kafka::fake();

    let should_publish = false;

    if should_publish {
        Kafka::publish()
            .on_topic("some-kafka-topic")
            .with_headers([("key", "value")])
            .with_body_key("key", "value")
            .send()
            .await
            .unwrap();
    }

    fake.assert_nothing_published();

    // Or, through the facade:
    Kafka::assert_nothing_published();
}
```

Building a producer does not publish anything. Messages are recorded when they are sent.
