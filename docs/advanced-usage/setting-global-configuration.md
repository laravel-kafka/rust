---
title: Setting global configurations
weight: 8
---

Configuration shared by every producer and consumer of a Kafka cluster belongs to its connection, in the `KafkaConfig` config section. See the [connections](connections.md) documentation for the available options.

## Configuring every consumer

To apply the same configuration to every consumer, register a callback with the `configure_consumers_using` method of the `KafkaServiceProvider`, in your `src/app.rs` file. It receives the builder of each consumer when it is created, including [consumers declared with `#[consumer]`](../consuming-messages/class-structure.md), on any connection, and returns it:

```rust
use laravel::Application;
use laravel_kafka::{Consumer, KafkaServiceProvider};

Application::configure()
    .with_providers(|providers| {
        providers.add(KafkaServiceProvider::new().configure_consumers_using(|builder| {
            builder
                .with_option("statistics.interval.ms", 10000)
                .before_consuming(|consumer: &Consumer| {
                    // Runs before each iteration of the consume loop, in every consumer
                })
        }));
    });
```

The callback runs before each consumer is configured, so the configuration of each consumer takes precedence. It is kept when using `kafka::fake()`. To add [middlewares](middlewares.md#global-middlewares) to every consumer, use the `consumer_middleware` method instead. Outside a Laravel application, build a `Factory` with `configure_consumers_using`, and give it to `kafka::swap`.

## Reusing message settings

If you publish the same kind of message in many places, write a function that returns a preconfigured `PendingMessage`, to define it once:

```rust
use laravel_kafka::{self as kafka, PendingMessage};

fn order_shipped(order_id: u64) -> PendingMessage {
    kafka::publish("orders")
        .with_key(order_id.to_string())
        .with_header("event", "order-shipped")
}
```

Now, you can call `order_shipped(order.id).with_body(json!(order)).send().await`.

```+parse
<x-sponsors.request-sponsor/>
```
