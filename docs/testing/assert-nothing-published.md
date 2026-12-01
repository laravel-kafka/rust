---
title: Assert nothing published
weight: 4
---

You can assert that nothing was published at all, using `assert_nothing_published`:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn nothing_is_published() {
    let kafka = kafka::fake();

    let should_publish = false;

    if should_publish {
        kafka::publish()
            .on_topic("some-kafka-topic")
            .with_headers([("key", "value")])
            .with_body_key("key", "value")
            .send()
            .await
            .unwrap();
    }

    kafka.assert_nothing_published();
}
```

Building a producer does not publish anything. Messages are recorded when they are sent. To assert that nothing was published on one topic only, use [`assert_not_published_on`](/testing/assert-published-on).
