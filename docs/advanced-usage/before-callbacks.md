---
title: Before and after callbacks
weight: 8
---

The consumer fetches messages from Kafka in a loop, waiting up to the consumer timeout (the `consumer.timeout_ms` setting of the [connection](connections.md)) for a message on each iteration. The `before_consuming` and `after_consuming` callbacks run before and after each iteration, whether a message was received or not. A [faked consumer](../testing/mocking-your-kafka-consumer.md) runs one iteration for each message given to the fake. The `after_consuming` callbacks don't run when the iteration stops the consumer with an error, such as a [failed message](../consuming-messages/handling-failed-messages.md) without a dead letter queue. As an example, you can use them to collect metrics about each iteration.

The callbacks get executed in the order they are defined, and they receive the `laravel_kafka::Consumer` as argument:

```rust
use laravel_kafka::{self as kafka, Consumer};

let consumer = kafka::consumer(["topic"])
    .before_consuming(|consumer: &Consumer| {
        // Runs before each iteration, whether a message is consumed or not
    })
    .after_consuming(|consumer: &Consumer| {
        // Runs after each iteration, whether a message was consumed or not
    });
```

The callbacks are synchronous closures that run on the task of the consumer, so keep them short and never block in them. For a consumer declared with `#[consumer]`, register them in the `configure` function of a [consumer struct](../consuming-messages/class-structure.md).

These callbacks are not middlewares, so you can not interact with the consumed message. To run code for each message, use a [middleware](middlewares.md). You can add as many callbacks as you need, so you can divide different tasks into different callbacks.

```+parse
<x-sponsors.request-sponsor/>
```
