# Changelog

All relevant changes to `laravel-kafka-rs` will be documented here.

## [2026-12-11 v0.2.0](https://github.com/laravel-kafka/rust/compare/v0.1.0...v0.2.0)
* Handle producer delivery reports as librdkafka reports them, instead of keeping every queued message in memory until the next flush, so the memory of the producer no longer grows with the number of messages published between flushes by [@mateusjunges](https://github.com/mateusjunges) in [#3](https://github.com/laravel-kafka/rust/pull/3)
* Return from `publish_sync` as soon as Kafka acknowledges the message, with the delivery failure of that message only, instead of waiting for `linger.ms` and for every other queued message by [@mateusjunges](https://github.com/mateusjunges) in [#3](https://github.com/laravel-kafka/rust/pull/3)
* Wait only for the messages published before a flush starts, so messages published concurrently no longer make it time out, and stop failing the next flush with the messages purged by an aborted transaction by [@mateusjunges](https://github.com/mateusjunges) in [#3](https://github.com/laravel-kafka/rust/pull/3)
* Return a `ThreadedProducer` from `Producer::kafka_producer`, run the delivery report callback on the polling thread of the producer, and set the `payload` of `MessageDeliveryFailed` to the bytes sent to Kafka instead of the JSON encoding of the message body by [@mateusjunges](https://github.com/mateusjunges) in [#3](https://github.com/laravel-kafka/rust/pull/3)

## [2026-12-10 v0.1.0](https://github.com/laravel-kafka/rust/releases/tag/v0.1.0)
* Initial release, a Rust port of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) following the API of the PHP package v3 and the conventions of [Laravel for Rust](https://laravel.com/rust) 0.1.2. It requires Rust 1.99.
