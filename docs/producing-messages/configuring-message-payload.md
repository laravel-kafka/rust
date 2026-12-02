---
title: Configuring message payload
weight: 3
---

A Kafka message has a body, headers and a key. All of them can be configured on the `PendingMessage` returned by the `publish` function, and sent with the `send` method.

### Configuring the message body

Use the `with_body` method to set the body of the message. Message bodies are [serde_json](https://crates.io/crates/serde_json) values, and with the default JSON serializer, they are encoded as JSON:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish("orders")
        .with_body(json!({ "id": 1, "status": "paid", "tags": ["new", "priority"] }))
        .send()
        .await?;

    Ok(())
}
```

`with_body` takes anything that implements `serde::Serialize`, so you can publish your own types:

```rust no_run
use laravel_kafka as kafka;
use serde::Serialize;

#[derive(Serialize)]
struct OrderPlaced {
    id: u64,
    total: f64,
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish("orders")
        .with_body(OrderPlaced { id: 1, total: 99.9 })
        .send()
        .await?;

    Ok(())
}
```

### Configuring message headers

Use the `with_headers` method to set all the headers, from any iterator of key and value pairs, and the `with_header` method to set a single one. Header values are stored as strings, so anything that implements `ToString` works:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish("orders")
        .with_headers([("source", "checkout")])
        .with_header("tenant", "acme")
        .with_header("attempt", 1)
        .with_body(json!({ "id": 1 }))
        .send()
        .await?;

    Ok(())
}
```

The `headers!` macro builds a `Headers` map, which `with_headers` accepts too:

```rust no_run
use laravel_kafka::{self as kafka, headers};

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish("orders")
        .with_headers(headers! { "x-trace-id" => "abc", "attempt" => 1 })
        .send()
        .await?;

    Ok(())
}
```

`with_headers` replaces the headers, but keeps the [message id](#message-ids), unless the given headers contain one.

### Using Kafka keys

In Kafka, keys determine the partition a message is appended to. Messages with the same key are appended to the same partition, so they are consumed in the order they were published. Use the `with_key` method to set the key of your message:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example(order_id: u64) -> laravel_kafka::Result<()> {
    kafka::publish("orders")
        .with_key(order_id.to_string())
        .with_body(json!({ "id": order_id }))
        .send()
        .await?;

    Ok(())
}
```

String keys are sent as they are, like in the PHP package. Other JSON values, such as numbers, are encoded as JSON by the default serializer.

### Using message objects

The `with_message` method sets the entire message, and it takes a `Message`. The key, headers, body and topic set with the other methods are applied on top of it, whether they are called before or after `with_message`:

```rust no_run
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    let message = Message::new()
        .with_headers([("header-key", "header-value")])
        .with_body(json!({ "key": "value" }))
        .with_key("kafka key here");

    kafka::publish("topic").with_message(message).send().await?;

    Ok(())
}
```

A `Message` can also choose its topic and partition with `on_topic` and `on_partition`. Without a partition, the librdkafka partitioner chooses one. A topic set on the message, or with the `on_topic` method of the pending message, takes precedence over the topic given to `publish`.

The `when` and `unless` methods, from the `Conditionable` trait, apply a change only when a condition holds:

```rust no_run
use laravel_kafka::{self as kafka, Conditionable};
use serde_json::json;

async fn example(priority: bool) -> laravel_kafka::Result<()> {
    kafka::publish("orders")
        .with_body(json!({ "id": 1 }))
        .when(priority, |pending| pending.with_header("priority", "high"))
        .send()
        .await?;

    Ok(())
}
```

You can read the message the pending message is going to send with the `message` method. It consumes the pending message, so it can't be sent afterwards:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let message = kafka::publish("orders").with_key("order-1").message();

    assert_eq!(message.key_str(), Some("order-1"));
    assert_eq!(message.topic_name(), Some("orders"));
}
```

### Message ids

Every message gets a unique id when it is created, stored in the `laravel-kafka::message-id` header. The id stays the same for the whole life of the message: it is sent to Kafka, and it is available in the [events](/advanced-usage/events) dispatched while the message is published and consumed. To know the id before publishing, create the `Message` yourself, read its id with the `message_id` method, and publish it with `with_message`:

```rust no_run
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

async fn example() -> laravel_kafka::Result<String> {
    let message = Message::new().with_body(json!({ "id": 1 }));
    let id = message.message_id().unwrap_or_default().to_owned();

    kafka::publish("orders").with_message(message).send().await?;

    Ok(id)
}
```

To use your own id, for instance one that already identifies the operation in your application, set the header yourself:

```rust no_run
use laravel_kafka as kafka;
use serde_json::json;

async fn example(operation_id: &str) -> laravel_kafka::Result<()> {
    kafka::publish("orders")
        .with_header("laravel-kafka::message-id", operation_id)
        .with_body(json!({ "id": 1 }))
        .send()
        .await?;

    Ok(())
}
```

Consumed messages keep the id they were published with. When a consumed message has no id, for instance because it was published by another application, the consumer gives it a new one. The name of the header can be changed with the `message_id_key` field of `KafkaConfig`, or the `MESSAGE_ID_KEY` environment variable.
