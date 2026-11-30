---
title: Creating a kafka consumer
weight: 1
---

If your application needs to read messages from a Kafka topic, you must create a consumer, subscribe it to the appropriate topics and start receiving messages.

To create a consumer, use the `consumer` method of the `Kafka` facade, passing the topics it should consume:

```rust no_run
use laravel_kafka::Kafka;

fn example() {
    let builder = Kafka::consumer(["topic-1", "topic-2"]);
}
```

The PHP package also accepts the group id and the brokers as arguments. Here, set them on the builder instead:

```rust no_run
use laravel_kafka::Kafka;

fn example() {
    let builder = Kafka::consumer(["topic-1", "topic-2"])
        .with_consumer_group_id("group-id")
        .with_brokers("kafka-1:9092,kafka-2:9092");
}
```

When you don't set them, the consumer uses the `brokers` and `consumer_group_id` of your `KafkaConfig`, read from the `KAFKA_BROKERS` and `KAFKA_CONSUMER_GROUP_ID` environment variables.

To start without topics, for instance to [assign partitions](/consuming-messages/assigning-partitions) instead of subscribing, use `create_consumer`:

```rust no_run
use laravel_kafka::Kafka;

fn example() {
    let builder = Kafka::create_consumer();
}
```

Both methods return a `ConsumerBuilder`, which you use to configure your consumer. Call `build` once it is configured, then [consume the messages](/consuming-messages/consuming-messages).

Inside a Laravel application that registers `KafkaServiceProvider`, the facade uses the application's configuration and services. Handlers and commands can also take the factory itself as `Inject<Factory>`, which has the same `consumer` and `create_consumer` methods:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::Factory;

async fn example(factory: Inject<Factory>) {
    let builder = factory.consumer(["orders"]);
}
```
