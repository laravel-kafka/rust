---
title: Changelog
weight: 5
---

All notable changes to Laravel Kafka for Rust are documented on this page.

## 0.1.0 (Unreleased)

The first release of the Rust port of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka). It covers the features of the PHP package v2.11, and integrates with [Laravel for Rust](https://crates.io/crates/laravel-rust) 0.1:

- `KafkaServiceProvider`, which reads the `KafkaConfig` section from the application environment (`.env` included), binds the serializer, deserializer, logger, restart signal store, queue adapter and `Factory` in the container, and registers the console commands.
- Producing messages with `Kafka::publish()`, `Kafka::publish_on()` and the shared async producer (`Kafka::async_publish()`), including transactions, flush callbacks and delivery reports.
- Consuming messages with handler functions, closures or `Handler` types, with services injected as `Inject<T>` and config sections as `Section<T>`, middlewares, dead letter queues, failed message retries, stopping on failure, manual and batch commits, partition assignment, rebalance strategies and partition discovery.
- The `kafka:consume` command, which runs the consumers registered by name on the provider, and `kafka:restart-consumers`, which stores the restart signal in the application cache.
- JSON and raw serializers, and Avro serializers with a Confluent compatible schema registry behind the `avro` feature.
- Events dispatched through the application's event dispatcher, custom loggers, custom committers, and queueable handlers handled as background tasks.
- Graceful shutdown on `SIGTERM`, `SIGINT` and `SIGQUIT`, and the consumer restart signal.
- `Kafka::fake()`, scoped to the application, with assertions over published messages and fake consumers.
