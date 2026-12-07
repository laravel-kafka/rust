---
title: Consuming messages
weight: 8
---

After configuring the consumer, call the `build` method to create it, and then the `consume` method to start consuming messages:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["topic"])
    .with_handler(|message: ConsumerMessage| async move {
        // Handle the message...
    })
    .build()?;

consumer.consume().await?;
```

The `build` method returns an error when the configuration is invalid, for instance an empty topic name, a dead letter queue without any topic to name it after, or a rebalance callback combined with the partition callbacks it replaces.

The consumer handles one message at a time. The `consume` method runs until the consumer is stopped, either by a [signal](../advanced-usage/graceful-shutdown.md), by the [handler](../advanced-usage/stopping-a-consumer.md), by one of the limits set with `stop_after_messages`, `stop_after_seconds` or `stop_when_empty`, by a [restart signal](../advanced-usage/running-consumers-in-production.md), or when a message [fails](handling-failed-messages.md) and there is no dead letter queue. It always finishes the message it is handling first. To stop the consumer when a future of your own completes, use `consume_until` instead, see [graceful shutdown](../advanced-usage/graceful-shutdown.md).

`consume` returns `Ok(())` when the consumer stopped normally, and an error when a message failed, or when Kafka returned an error the consumer can't recover from. Either way, the consumer is closed when it returns, which commits the stored offsets in auto commit mode and leaves the consumer group right away.

Inside a Laravel application, a `ConsumerStarting` [event](../advanced-usage/events.md) is dispatched when the consumer starts, and a `ConsumerStopped` event when it stops. Its `reason` field tells why the consumer stopped, as a `StopReason`: `Requested`, `Signal`, `Restart`, `Empty`, `MessageLimit`, `TimeLimit` or `Failed`.

Consumers declared with `#[consumer]` are run with the `kafka:consume` command instead, see [consumer functions and structs](class-structure.md).

```+parse
<x-sponsors.request-sponsor/>
```
