---
title: Configuring message payload
weight: 3
---

A Kafka message has a body, headers and a key. All of them can be configured on the pending message returned by the `publish` function, and sent with the `send` method.

```+parse
<x-sponsors.request-sponsor/>
```

### Configuring the message body
Use the `with_body` method to set the body of the message. Message bodies are [serde_json](https://crates.io/crates/serde_json) values, and with the default JSON serializer, they are encoded as JSON:

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::publish("orders")
    .with_body(json!({ "id": 1, "status": "paid", "tags": ["new", "priority"] }))
    .send()
    .await?;
```

`with_body` accepts anything that implements `serde::Serialize`, so you can publish your own types:

```rust
use laravel_kafka as kafka;
use serde::Serialize;

#[derive(Serialize)]
struct OrderPlaced {
    id: u64,
    total: f64,
}

kafka::publish("orders")
    .with_body(OrderPlaced { id: 1, total: 99.9 })
    .send()
    .await?;
```

### Configuring message headers
Use the `with_headers` method to set all the headers, from any iterator of key and value pairs, and the `with_header` method to set a single one. Header values are stored as strings, so anything that implements `ToString` works:

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::publish("orders")
    .with_headers([("source", "checkout")])
    .with_header("tenant", "acme")
    .with_body(json!({ "id": 1 }))
    .send()
    .await?;
```

`with_headers` also accepts the `Headers` map built by the `headers!` macro, as in `with_headers(headers! { "x-trace-id" => "abc", "attempt" => 1 })`. It replaces the headers, but keeps the [message id](#message-ids), unless the given headers contain one.

### Using Kafka keys
In Kafka, keys determine the partition a message is appended to. Messages with the same key are appended to the same partition, so they are consumed in the order they were published. Use the `with_key` method to set the key of your message:

```rust
use laravel_kafka as kafka;
use serde_json::json;

let order_id = 1;

kafka::publish("orders")
    .with_key(order_id.to_string())
    .with_body(json!({ "id": order_id }))
    .send()
    .await?;
```

String keys are sent as they are. Other JSON values, such as numbers, are encoded as JSON by the default serializer.

### Using message objects
The `with_message` method sets the entire message, and it accepts a `laravel_kafka::Message` as argument. The key, headers, body and topic set with the other methods are applied on top of it, whether they are called before or after `with_message`:

```rust
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

let message = Message::new()
    .with_headers([("header-key", "header-value")])
    .with_body(json!({ "key": "value" }))
    .with_key("kafka key here");

kafka::publish("topic").with_message(message).send().await?;
```

A `Message` can also choose its topic and partition with `on_topic` and `on_partition`. Without a partition, the librdkafka partitioner chooses one. A topic set on the message, or with the `on_topic` method of the pending message, takes precedence over the topic given to `publish`.

The `when` and `unless` methods of the `laravel_kafka::Conditionable` trait apply a change only when a condition holds, as in `.when(priority, |pending| pending.with_header("priority", "high"))`. The `message` method returns the message the pending message is going to send. It consumes the pending message, so it can't be sent afterwards.

### Message ids
Every message gets a unique id when it is created, stored in the `laravel-kafka::message-id` header. The id stays the same for the whole life of the message: it is sent to Kafka, and it is available in the [events](../advanced-usage/events.md) dispatched while the message is published and consumed. To know the id before publishing, create the `Message` yourself, read its id with the `message_id` method, and publish it with `with_message`:

```rust
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

let message = Message::new().with_body(json!({ "id": 1 }));

let id = message.message_id().unwrap_or_default().to_owned();

kafka::publish("orders").with_message(message).send().await?;
```

To use your own id, for instance one that already identifies the operation in your application, set the header yourself:

```rust
use laravel_kafka as kafka;
use serde_json::json;

let operation_id = "checkout-42";

kafka::publish("orders")
    .with_header("laravel-kafka::message-id", operation_id)
    .with_body(json!({ "id": 1 }))
    .send()
    .await?;
```

Consumed messages keep the id they were published with. When a consumed message has no id, for instance because it was published by another application, the consumer gives it a new one. The name of the header can be changed with the `message_id_key` field of `KafkaConfig`, or the `KAFKA_MESSAGE_ID_KEY` environment variable.
