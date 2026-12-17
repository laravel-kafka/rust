# Changelog

All relevant changes to `laravel-kafka-rs` will be documented here.

## [2026-12-17 v0.3.1](https://github.com/laravel-kafka/rust/compare/v0.3.0...v0.3.1)
* Skip waits for idle producers and reduce message copying in the consumer loop by [@mateusjunges](https://github.com/mateusjunges) in [#25](https://github.com/laravel-kafka/rust/pull/25)
* Keep consumers responsive to shutdown signals while processing a backlog by [@mateusjunges](https://github.com/mateusjunges) in [#25](https://github.com/laravel-kafka/rust/pull/25)

## [2026-12-11 v0.3.0](https://github.com/laravel-kafka/rust/compare/v0.2.0...v0.3.0)
* Replace the producer of a connection after a fatal transaction error, such as being fenced off by a newer producer with the same `transactional.id`, retry retriable errors beginning a transaction, and return `Error::InvalidArgument` for nested transactions by [@mateusjunges](https://github.com/mateusjunges) in [#4](https://github.com/laravel-kafka/rust/pull/4)
* Return `Error::TransactionRequired` when publishing on a transactional connection outside a transaction, and retry retriable errors aborting a transaction by [@mateusjunges](https://github.com/mateusjunges) in [#5](https://github.com/laravel-kafka/rust/pull/5)
* Make the transaction timeout configurable with `ConnectionConfig::with_transaction_timeout` and default it to 30 seconds. The transaction methods of `Producer` now take an `Option<Duration>` by [@mateusjunges](https://github.com/mateusjunges) in [#6](https://github.com/laravel-kafka/rust/pull/6)
* Fail consumed messages whose handlers publish messages Kafka does not deliver, instead of committing them by [@mateusjunges](https://github.com/mateusjunges) in [#7](https://github.com/laravel-kafka/rust/pull/7)
* Report every queued message Kafka does not deliver to the error handler as `MessageNotDelivered`, and return `Error::MessageNotDelivered` from `publish_sync` and consumers by [@mateusjunges](https://github.com/mateusjunges) in [#8](https://github.com/laravel-kafka/rust/pull/8)
* Report consumer errors through the Laravel error handler only, without the payload or key of the message. The `logger` module, `Factory::with_logger` and `Factory::with_shared_logger` are removed by [@mateusjunges](https://github.com/mateusjunges) in [#9](https://github.com/laravel-kafka/rust/pull/9)
* Write a line for each message in `kafka:consume` and stop reporting the failure that stops a consumer twice by [@mateusjunges](https://github.com/mateusjunges) in [#10](https://github.com/laravel-kafka/rust/pull/10)
* Give consumed messages an id in faked consumers like real consumers do by [@mateusjunges](https://github.com/mateusjunges) in [#11](https://github.com/laravel-kafka/rust/pull/11)
* Fix the consumer message and time limits on repeated `consume()` calls, and reject a limit of 0 by [@mateusjunges](https://github.com/mateusjunges) in [#12](https://github.com/laravel-kafka/rust/pull/12)
* Follow the tries, skipping and dead letter queue conventions of v3 consumer classes: `retries` becomes `tries`, consumer structs skip failed messages with `should_skip_failed_message`, and the bare `dlq` option is removed by [@mateusjunges](https://github.com/mateusjunges) in [#13](https://github.com/laravel-kafka/rust/pull/13)
* Add `kafka::transaction`, `kafka::lag`, `Factory::transaction` and `Factory::lag`, which run on the default connection by [@mateusjunges](https://github.com/mateusjunges) in [#14](https://github.com/laravel-kafka/rust/pull/14)
* Make the builder method names consistent: `using_*` methods become `with_*`, and `with_manual_commit` is removed in favor of `with_auto_commit(false)` by [@mateusjunges](https://github.com/mateusjunges) in [#15](https://github.com/laravel-kafka/rust/pull/15)
* Rename the `CouldNotPublishMessage` event to `PublishingFailed` and `StartedConsumingMessage` to `ConsumingMessage`, and name the error field of every event `error` by [@mateusjunges](https://github.com/mateusjunges) in [#16](https://github.com/laravel-kafka/rust/pull/16)
* Read `KAFKA_MESSAGE_ID_KEY` and `KAFKA_MECHANISM` instead of `MESSAGE_ID_KEY` and `KAFKA_MECHANISMS`, and add a `cache_store` option read from `KAFKA_CACHE_STORE` by [@mateusjunges](https://github.com/mateusjunges) in [#18](https://github.com/laravel-kafka/rust/pull/18)
* Rename the `kafka:restart-consumers` command to `kafka:restart` by [@mateusjunges](https://github.com/mateusjunges) in [#19](https://github.com/laravel-kafka/rust/pull/19)
* Add the original message and failure context to dead letter queue headers, using the `laravel-kafka::` header names of the PHP package by [@mateusjunges](https://github.com/mateusjunges) in [#20](https://github.com/laravel-kafka/rust/pull/20)
* Record the messages faked consumers send to the dead letter queue as published by [@mateusjunges](https://github.com/mateusjunges) in [#22](https://github.com/laravel-kafka/rust/pull/22)
* Fix outdated and broken examples in the docs by [@mateusjunges](https://github.com/mateusjunges) in [#23](https://github.com/laravel-kafka/rust/pull/23)

## [2026-12-11 v0.2.0](https://github.com/laravel-kafka/rust/compare/v0.1.0...v0.2.0)
* Handle producer delivery reports as librdkafka reports them, instead of keeping every queued message in memory until the next flush, so the memory of the producer no longer grows with the number of messages published between flushes by [@mateusjunges](https://github.com/mateusjunges) in [#3](https://github.com/laravel-kafka/rust/pull/3)
* Return from `publish_sync` as soon as Kafka acknowledges the message, with the delivery failure of that message only, instead of waiting for `linger.ms` and for every other queued message by [@mateusjunges](https://github.com/mateusjunges) in [#3](https://github.com/laravel-kafka/rust/pull/3)
* Wait only for the messages published before a flush starts, so messages published concurrently no longer make it time out, and stop failing the next flush with the messages purged by an aborted transaction by [@mateusjunges](https://github.com/mateusjunges) in [#3](https://github.com/laravel-kafka/rust/pull/3)
* Return a `ThreadedProducer` from `Producer::kafka_producer`, run the delivery report callback on the polling thread of the producer, and set the `payload` of `MessageDeliveryFailed` to the bytes sent to Kafka instead of the JSON encoding of the message body by [@mateusjunges](https://github.com/mateusjunges) in [#3](https://github.com/laravel-kafka/rust/pull/3)

## [2026-12-10 v0.1.0](https://github.com/laravel-kafka/rust/releases/tag/v0.1.0)
* Initial release, a Rust port of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) following the API of the PHP package v3 and the conventions of [Laravel for Rust](https://laravel.com/rust) 0.1.2. It requires Rust 1.99.
