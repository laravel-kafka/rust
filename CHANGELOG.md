# Changelog

All relevant changes to `laravel-kafka-rs` will be documented here.

## [2026-12-11 v0.2.0](https://github.com/laravel-kafka/rust/releases/tag/v0.2.0)
* Producers handle delivery reports as librdkafka reports them, instead of keeping every queued message in memory until the next flush, so their memory no longer grows with the number of messages published between flushes. Flushing calls `rd_kafka_flush`, which sends queued messages right away instead of waiting for `linger.ms`, so `publish_sync` returns as soon as Kafka acknowledges the message.
* A flush waits for the messages published before it starts, so messages published concurrently no longer keep it waiting. Messages purged by an aborted transaction no longer fail the next flush.
* `publish_sync` returns as soon as its own message is acknowledged, with the delivery failure of that message only. Failures of other queued messages are returned by the next flush.
* The `payload` of `MessageDeliveryFailed` holds the bytes sent to Kafka, as the serializer encoded them, instead of the JSON encoding of the message body. Delivery events are dispatched in the context each message was published in.
* `Producer::kafka_producer` returns a `ThreadedProducer`, and the delivery report callback runs on the polling thread of the producer when each delivery is reported.

## [2026-12-10 v0.1.0](https://github.com/laravel-kafka/rust/releases/tag/v0.1.0)
* The first release of the Rust port of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka), following the API of the PHP package v3 and the conventions of [Laravel for Rust](https://laravel.com/rust) 0.1.2. It requires Rust 1.99.
* `KafkaServiceProvider` reads the `KafkaConfig` section from the application environment, binds the serializer, deserializer, logger, restart signal store and `Factory` in the container, discovers the consumers of the `app` crate, registers the console commands, and flushes queued messages after each queued job, every second and on shutdown.
* Named connections, each with its brokers, security protocol, SASL credentials, librdkafka options, producer settings and consumer settings. The `default` connection reads the same `KAFKA_*` variables as the PHP package, and its consumer group defaults to the slug of `APP_NAME`.
* Publish messages with `kafka::publish(topic)`, which queues them on the producer of the connection, or with `kafka::publish_sync(topic)`, which waits for their delivery. Every message gets its id when it is created.
* Connection transactions with retries, consumer group lag, and delivery report, error, log and statistics callbacks.
* Consumers declared with `#[consumer]` on a function, or on the `impl` block of a unit struct with `handle`, `failed` and `configure` hooks. Handlers receive services as `Inject<T>`, config sections as `Section<T>` and the `Consumer`.
* Consumers built in code with `kafka::consumer()`, with names, middlewares, dead letter queues, failed message retries with a backoff list, skipping failed messages, manual commits, partition assignment and callbacks, rebalance strategies, stop limits, and pausing and resuming partitions.
* Failed messages stop the consumer unless they go to a dead letter queue or failed messages are skipped. With auto commit, offsets are stored after each message and committed in the background.
* The `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands. `kafka:restart-consumers` warns when the default cache store only reaches its own process, such as `memory`, and fails when it keeps nothing, such as `discard`, since running consumers would never receive the signal.
* Queued consumers, `#[consumer(queued)]`, which push a job to the application queue for each message.
* The events of the PHP package, dispatched through the application event dispatcher.
* JSON and raw serializers, and Avro serializers with a Confluent compatible schema registry behind the `avro` feature.
* `kafka::fake()`, a guard faking every connection while its handle lives, with chainable assertions and fake consumers that run the whole failure pipeline.
