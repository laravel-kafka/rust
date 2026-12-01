---
title: Changelog
weight: 5
---

All notable changes to Laravel Kafka for Rust are documented on this page.

## 0.1.0 (Unreleased)

The first release of the Rust port of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka). It covers the features of the PHP package v2.11, and follows the conventions of [Laravel for Rust](https://crates.io/crates/laravel-rust) 0.1.2. It depends on `laravel-rust` with default features disabled, and requires Rust 1.99.

- `KafkaServiceProvider`, which reads the `KafkaConfig` section (a framework `Section`) from the application environment, binds the serializer, deserializer, logger, restart signal store, queue adapter and `Factory` in the container, discovers the consumers of the `app` crate, and registers the console commands. `KafkaConfig::from_process_env()` reads the same variables outside an application.
- The crate's functions, used as `use laravel_kafka as kafka;`: `kafka::publish()`, `kafka::publish_on()`, `kafka::async_publish()`, `kafka::flush()`, `kafka::consumer()`, `kafka::factory()`, `kafka::config()` and `kafka::fake()`, plus `kafka::configure()` and `kafka::swap()` outside an application.
- Producing messages, including the shared async producer, transactions, flush callbacks and delivery reports.
- Consumers declared with `#[consumer]` on a function or on the `impl` block of a struct with `handle`, `failed` and `dlq_key` hooks, with the `name`, `topics`, `group_id`, `dlq`, `commit`, `retries`, `backoff`, `stop_on_failure`, `manual_commit`, `queued`, `connection` and `queue` options. Handlers take services as `Inject<T>`, config sections as `Section<T>` and the `Consumer`.
- Consumers built in code with `kafka::consumer()`, with middlewares, dead letter queues, failed message retries, stopping on failure, manual and batch commits, partition assignment, rebalance strategies and partition discovery.
- The `kafka:consume` command, which runs a discovered consumer with `--consumer=<name>` (the topics are optional when the consumer declares them), `kafka:consumers`, which lists the consumers, and `kafka:restart-consumers`, which stores the restart signal in the application cache.
- Queued consumers, `#[consumer(queued)]`, which push a `laravel_kafka::queue::HandleMessage` job to the application's queue for each message.
- Failed messages reported through the application's error handler.
- JSON and raw serializers, and Avro serializers with a Confluent compatible schema registry behind the `avro` feature. The `ssl`, `ssl-vendored`, `gssapi`, `zstd`, `cmake-build` and `dynamic-linking` features are forwarded to rdkafka.
- Events dispatched through the application's event dispatcher, custom loggers and custom committers.
- Graceful shutdown on `SIGTERM`, `SIGINT` and `SIGQUIT`, and the consumer restart signal.
- `kafka::fake()`, a guard that fakes Kafka while its handle lives, scoped to the application (or to the thread outside an application), with nested fakes, chainable assertions (`assert_published`, `assert_published_where`, `assert_published_on`, `assert_published_on_where`, `assert_published_times`, `assert_published_times_where`, `assert_published_on_times`, `assert_published_on_times_where`, `assert_not_published_on`, `assert_nothing_published` and the `_message` variants), fake consumers fed with `should_receive_messages`, and the package's events dispatched while faked.
