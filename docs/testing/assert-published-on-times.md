---
title: Assert published on times
weight: 6
---

To assert that messages were published on a given topic a given number of times, use the `assert_published_on_times` method:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn publishes_twice_on_the_topic() {
    let fake = Kafka::fake();

    for _ in 0..2 {
        Kafka::publish()
            .on_topic("some-kafka-topic")
            .with_headers([("key", "value")])
            .with_body_key("key", "value")
            .send()
            .await
            .unwrap();
    }

    fake.assert_published_on_times("some-kafka-topic", 2);

    // Or, through the facade:
    Kafka::assert_published_on_times("some-kafka-topic", 2);
}
```

To count only the messages of the topic that pass a callback, use `assert_published_on_times_matching`:

```rust no_run
use laravel_kafka::Kafka;

#[tokio::test]
async fn publishes_one_large_order() {
    let fake = Kafka::fake();

    for total in [10, 500] {
        Kafka::publish()
            .on_topic("orders")
            .with_body_key("total", total)
            .send()
            .await
            .unwrap();
    }

    fake.assert_published_on_times_matching("orders", 1, |message| message.body()["total"] == 500);
}
```

Asserting zero messages works too. `assert_published_on_times("payments", 0)` passes when nothing was published on the `payments` topic, even if other topics received messages.
