---
title: Changelog
weight: 5
---

All notable changes to Laravel Kafka for Rust are documented on this page.

## 0.1.0 (Unreleased)

The first release of the Rust port of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka). It follows the API of the PHP package v3, and the conventions of [Laravel for Rust](https://crates.io/crates/laravel-rust) 0.1.2. It depends on `laravel-rust` with default features disabled, and requires Rust 1.99.

`KafkaServiceProvider` reads the `KafkaConfig` section from the application environment, binds the serializer, deserializer, logger, restart signal store and `Factory` in the container, discovers the consumers of the `app` crate, registers the console commands, and flushes the queued messages after each queued job, every second, and on shutdown. It also takes middlewares and configuration callbacks applied to every consumer, with `consumer_middleware` and `configure_consumers_using`.

`KafkaConfig` defines named connections, each one a `ConnectionConfig` with its brokers, security protocol, SASL credentials, librdkafka options, producer settings (flush timeout and retries, options, serializer) and consumer settings (group, auto commit, timeout, options, deserializer). The `default` connection reads the same `KAFKA_*` variables as the PHP package, its consumer group defaults to the slug of `APP_NAME`, and more connections are added with `add_connection`. `KafkaConfig::from_process_env()` reads the same variables outside an application.

The crate's functions are used as `use laravel_kafka as kafka;`: `kafka::publish(topic)`, `kafka::publish_sync(topic)`, `kafka::flush()`, `kafka::connection(name)`, `kafka::default_connection()`, `kafka::consumer(topics)`, `kafka::consumer_for(name)`, `kafka::create_consumer()`, `kafka::factory()`, `kafka::config()` and `kafka::fake()`, plus `kafka::configure()` and `kafka::swap()` outside an application.

Producing messages queues them on the single producer of each connection, flushed after queued jobs, every second, on shutdown, before a consumer stores an offset, and with `kafka::flush()`. `publish_sync` waits for the delivery of the message. Pending messages have `with_key`, `with_body`, `with_headers`, `with_header`, `with_message` and `using_serializer`, and every message gets its id when it is created. Connections also run transactions with retries (`transaction`), report the lag of a consumer group (`lag`), and take delivery report, error, log and statistics callbacks.

Consumers are declared with `#[consumer]` on a function, or on the `impl` block of a unit struct with `handle`, `failed` and `configure` hooks, with the `name`, `topics`, `connection`, `group`, `retries`, `backoff` (one duration or a list), `dlq`, `skip_failed_messages`, `queued`, `queue` and `queue_connection` options. Handlers take services as `Inject<T>`, config sections as `Section<T>` and the `Consumer`.

Consumers built in code with `kafka::consumer()` support names, middlewares, dead letter queues, failed message retries with a backoff list, skipping failed messages, the `on_message_failed` callback, manual commits, partition assignment, `on_partitions_assigned`, `on_partitions_revoked` and `resolve_offsets_using`, rebalance strategies, the `stop_after_messages`, `stop_after_seconds` and `stop_when_empty` limits, and pausing and resuming partitions. A failed message stops the consumer, unless it goes to a dead letter queue or failed messages are skipped. With auto commit, offsets are stored after each message, and librdkafka commits them in the background.

The `kafka:consume <consumer>` command runs a registered consumer, with `--max-messages`, `--max-time` and `--stop-when-empty`. `kafka:consumers` lists the consumers with their connection, group and topics, and `kafka:restart-consumers [consumers...]` stores the restart signal in the application cache, for every consumer or for the named ones.

Queued consumers, `#[consumer(queued)]`, push a `laravel_kafka::queue::HandleMessage` job to the application's queue for each message.

Failed messages are reported through the application's error handler. JSON and raw serializers are included, and Avro serializers with a Confluent compatible schema registry come with the `avro` feature. The `ssl`, `ssl-vendored`, `gssapi`, `zstd`, `cmake-build` and `dynamic-linking` features are forwarded to rdkafka.

The events of the PHP package are dispatched through the application's event dispatcher, among them `PublishingMessage`, `MessagePublished`, `MessageDelivered`, `MessageDeliveryFailed`, `ConsumerStarting`, `ConsumerStopped`, `RetryingMessage`, `MessageFailed`, `MessageSkipped`, `MessageSentToDlq`, `PartitionsAssigned`, `PartitionsRevoked`, `OffsetsCommitted`, `OffsetCommitFailed`, `StatisticsReported` and `KafkaErrorOccurred`. Custom loggers and custom committers are supported.

Consumers shut down gracefully on `SIGTERM`, `SIGINT` and `SIGQUIT`, and stop when they receive the restart signal.

`kafka::fake()` is a guard that fakes every connection while its handle lives, scoped to the application (or to the thread outside an application), with nested fakes. Its chainable assertions are `assert_published`, `assert_published_message`, `assert_published_where`, `assert_published_on`, `assert_published_on_message`, `assert_published_on_where`, `assert_published_times`, `assert_published_message_times`, `assert_published_times_where`, `assert_published_on_times`, `assert_published_on_times_where`, `assert_not_published_message`, `assert_not_published_where`, `assert_nothing_published_on` and `assert_nothing_published`, and they compare messages without their id. Fake consumers are fed with `should_receive_messages` and run the whole failure pipeline, and the package's events are dispatched while faked.
