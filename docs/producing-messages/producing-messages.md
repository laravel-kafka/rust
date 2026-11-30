---
title: Producing messages
weight: 1
---

To publish your messages to Kafka, use the `publish` method of the `Kafka` facade:

```rust no_run
use laravel_kafka::Kafka;

async fn example() -> laravel_kafka::Result<()> {
    Kafka::publish()
        .on_topic("topic-name")
        .with_body_key("id", 1)
        .send()
        .await?;

    Ok(())
}
```

The `publish` method returns a `ProducerBuilder`, which has a few methods to configure your Kafka producer and the message it sends. The following pages describe these methods.

Inside a Laravel application that registers the `KafkaServiceProvider`, the facade uses the application's `Factory`, built from the application's configuration and services, so `publish` uses the brokers of the `KafkaConfig` section (`KAFKA_BROKERS`). Outside an application, it uses a global factory configured from the process environment. See [installation and setup](/installation-and-setup).

The PHP package takes the broker as an argument of `publish`. Here, `publish` always uses the configured brokers, and `publish_on` publishes to other brokers:

```rust no_run
use laravel_kafka::Kafka;

async fn example() -> laravel_kafka::Result<()> {
    Kafka::publish_on("kafka-2:9092")
        .on_topic("topic-name")
        .with_body_key("id", 1)
        .send()
        .await?;

    Ok(())
}
```

### Using the factory

Handlers, commands and routes can take the factory as `Inject<Factory>` instead of using the facade. Both use the same application factory, so pick the one you prefer:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::Factory;

async fn ship_order(factory: Inject<Factory>) -> laravel::Result<()> {
    factory
        .publish()
        .on_topic("orders-shipped")
        .with_body_key("id", 1)
        .send()
        .await?;

    Ok(())
}
```

### The async producer

If you are going to produce a lot of messages to different topics, use the `async_publish` method (or its alias, `publish_async`):

```rust no_run
use laravel_kafka::Kafka;

async fn example() -> laravel_kafka::Result<()> {
    for id in 1..=100 {
        Kafka::async_publish()
            .on_topic("orders")
            .with_body_key("id", id)
            .send()
            .await?;
    }

    Kafka::flush().await?;

    Ok(())
}
```

The async producer is created once per factory and reused, so librdkafka batches the messages, and `send` returns without waiting for the delivery of the message. This reduces the overhead when you send a lot of messages from your request handlers or commands. `Kafka::flush()` waits for the delivery of the messages sent so far, and returns an error if one of them could not be delivered. The producer also flushes when it is dropped, but call `flush` yourself when you need to know that the messages were delivered, for example at the end of a command.

Inside an application, the factory is a singleton of the application, so every request and command shares the same async producer. If you need a producer that is not shared, use the `fresh` method, which returns a new `Factory` with the same configuration and services, and an async producer of its own:

```rust no_run
use laravel_kafka::Kafka;

async fn example() -> laravel_kafka::Result<()> {
    let factory = Kafka::fresh();

    factory
        .async_publish()
        .on_topic("topic-name")
        .with_body_key("id", 1)
        .send()
        .await?;

    factory.flush().await?;

    Ok(())
}
```
