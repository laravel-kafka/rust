---
title: Assert published on times
weight: 6
---

To assert that messages were published on a given topic a given number of times, use the `assert_published_on_times` method:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

#[tokio::test]
async fn publishes_twice_on_the_topic() {
    let kafka = kafka::fake();

    for _ in 0..2 {
        kafka::publish("some-kafka-topic")
            .with_headers([("key", "value")])
            .with_body(json!({ "key": "value" }))
            .send()
            .await
            .unwrap();
    }

    kafka.assert_published_on_times("some-kafka-topic", 2);
}
```

To count only the messages of the topic that pass a callback, use `assert_published_on_times_where`:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

#[tokio::test]
async fn publishes_one_large_order() {
    let kafka = kafka::fake();

    for total in [10, 500] {
        kafka::publish("orders")
            .with_body(json!({ "total": total }))
            .send()
            .await
            .unwrap();
    }

    kafka
        .assert_published_on_times("orders", 2)
        .assert_published_on_times_where("orders", 1, |message| message.body()["total"] == 500);
}
```

Asserting zero messages works too, and reads better as [`assert_nothing_published_on`](/testing/assert-not-published): it passes when nothing was published on the topic, even if other topics received messages.
