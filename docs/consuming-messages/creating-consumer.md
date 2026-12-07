---
title: Creating a kafka consumer
weight: 1
---

If your application needs to read messages from a Kafka topic, you must create a consumer object, subscribe to the appropriate topic and start receiving messages.

To create a consumer using this package you can use the `create_consumer` function:

```rust
use laravel_kafka as kafka;

let consumer = kafka::create_consumer();
```

The `consumer` function also allows you to specify the `topics` it should consume, and the `with_group_id` method sets the consumer `group id`. When no group id is given, the one defined in the connection configuration is used:

```rust
use laravel_kafka as kafka;

let consumer = kafka::consumer(["topic-1", "topic-2"]).with_group_id("group-id");
```

The consumer uses the brokers, authentication and options of the default connection. To consume from another connection, use the `connection` function:

```rust
use laravel_kafka as kafka;

let consumer = kafka::connection("analytics").consumer(["topic-1"]);
```

These functions return a `laravel_kafka::ConsumerBuilder` instance, and you can use it to configure your consumer. Inside a Laravel application, handlers and commands can also take the factory as `Inject<laravel_kafka::Factory>`, which has the same `consumer`, `create_consumer` and `connection` methods.

Consumers can also be declared with the `#[consumer]` attribute and run with the `kafka:consume` command. See [consumer functions and structs](class-structure.md) for details.

```+parse
<x-sponsors.request-sponsor/>
```
