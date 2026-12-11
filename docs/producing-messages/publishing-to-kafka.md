---
title: Publishing to kafka
weight: 5
---

After configuring all your message options, use the `send` method to send the message to Kafka.

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::publish("topic")
    .with_key("kafka-key")
    .with_headers([("header-key", "header-value")])
    .with_body(json!({ "key": "value" }))
    .send()
    .await?;
```

The `publish` function queues the message, and it is delivered in the background. If you need to wait until the message is delivered, use `publish_sync` instead. It returns an `Error::MessageNotDelivered` error, with the librdkafka error code of the delivery, if Kafka did not deliver the message, and an `Error::CouldNotPublishMessage` error if it was not acknowledged before the flush timeout:

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::publish_sync("topic")
    .with_key("kafka-key")
    .with_body(json!({ "key": "value" }))
    .send()
    .await?;
```

You can also wait for every queued message to be delivered at any moment by calling `kafka::flush()`. Queued messages Kafka did not deliver are reported to your exception handler, see [asynchronous publishing](producing-messages.md#asynchronous-publishing). Inside a Laravel handler, command or route, `?` converts the errors of the package into a `laravel::Error`.

To publish many messages through a producer you hold, see [sending multiple messages with the same producer](../advanced-usage/sending-multiple-messages-with-the-same-producer.md). Producers dispatch the `PublishingMessage` and `MessagePublished` [events](../advanced-usage/events.md) when a message is queued, and `MessageDelivered` or `MessageDeliveryFailed` once Kafka reports its delivery. Events are not dispatched outside a Laravel application.

```+parse
<x-sponsors.request-sponsor/>
```
