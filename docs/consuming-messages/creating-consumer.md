---
title: Creating a kafka consumer
weight: 1
---

If your application needs to read messages from a Kafka topic, you must create a consumer, subscribe it to the topics, and start receiving messages.

To create a consumer in code, call `kafka::consumer`, passing the topics it should consume:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["topic-1", "topic-2"]);
}
```

The PHP package also takes the consumer group as a second argument. Here, set it on the builder with `with_group_id`. When no group is given, the group of the connection is used (see [consumer groups](/consuming-messages/consumer-groups)):

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["topic-1", "topic-2"]).with_group_id("group-id");
}
```

The consumer uses the brokers, authentication and options of the default connection. To consume from another [connection](/advanced-usage/connections), call `consumer` on that connection:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::connection("analytics").consumer(["topic-1"]);
}
```

To start without topics, for instance to [assign partitions](/consuming-messages/assigning-partitions) instead of subscribing, use `kafka::create_consumer`:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::create_consumer();
}
```

These functions return a `ConsumerBuilder`, which you use to configure the consumer. Call `build` once it is configured, then [consume the messages](/consuming-messages/consuming-messages).

Inside a Laravel application that registers `KafkaServiceProvider`, they use the application's configuration and services. Handlers and commands can also take the factory itself as `Inject<Factory>`, which has the same `consumer`, `create_consumer` and `connection` methods:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::Factory;

async fn example(factory: Inject<Factory>) {
    let builder = factory.consumer(["orders"]);
}
```

Consumers can also be declared with the `#[consumer]` attribute, on a function or on a struct, and run with the `laravel kafka:consume` command. See [consumer functions and structs](/consuming-messages/class-structure) for details.
