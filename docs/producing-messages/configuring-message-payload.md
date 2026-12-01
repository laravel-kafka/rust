---
title: Configuring message payload
weight: 3
---

In Kafka, you can configure your payload with a message body, message headers and a message key. All these configurations are available on the `ProducerBuilder`.

### Configuring message headers

To configure the message headers, use the `with_headers` method, which replaces the headers with any iterator of key and value pairs. To add a single header, use `with_header`. Header values are stored as strings, so anything that implements `ToString` works:

```rust no_run
use laravel_kafka as kafka;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("topic")
        .with_headers([("header-key", "header-value")])
        .with_header("attempt", 1)
        .send()
        .await?;

    Ok(())
}
```

The `headers!` macro builds a `Headers` map, which `with_headers` accepts too:

```rust no_run
use laravel_kafka::{self as kafka, headers};

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("topic")
        .with_headers(headers! { "x-trace-id" => "abc", "attempt" => 1 })
        .send()
        .await?;

    Ok(())
}
```

Every published message also gets a `laravel-kafka::message-id` header with a new UUID, like in the PHP package. The header name comes from the `message_id_key` field of `KafkaConfig` (`MESSAGE_ID_KEY`).

### Configure the message body

Message bodies are [serde_json](https://crates.io/crates/serde_json) values. You can configure the body with the `with_body_key`, `with_body` or `with_message` methods.

The `with_body_key` method sets one key of the body, which is a JSON object. The value can be anything that implements `serde::Serialize`:

```rust no_run
use laravel_kafka as kafka;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("topic")
        .with_body_key("id", 1)
        .with_body_key("tags", ["new", "priority"])
        .send()
        .await?;

    Ok(())
}
```

The `with_body` method replaces the whole body. It also takes anything serializable, so you can publish your own types:

```rust no_run
use laravel_kafka as kafka;
use serde::Serialize;

#[derive(Serialize)]
struct OrderPlaced {
    id: u64,
    total: f64,
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("orders")
        .with_body(OrderPlaced { id: 1, total: 99.9 })
        .send()
        .await?;

    Ok(())
}
```

The `with_message` method sets the entire message, and it takes a `Message`. This is how you should use it:

```rust no_run
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    let message = Message::new()
        .with_headers([("header-key", "header-value")])
        .with_body(json!({ "key": "value" }))
        .with_key("kafka key here");

    kafka::publish().on_topic("topic").with_message(message).send().await?;

    Ok(())
}
```

A `Message` can also choose its topic and partition with `on_topic` and `on_partition`. Without a partition, the librdkafka partitioner chooses one. When a message has no topic, the topic of the builder is used.

### Using Kafka keys

In Kafka, keys are used to determine the partition within a log to which a message gets appended to. If you want to use a key in your message, use the `with_kafka_key` method:

```rust no_run
use laravel_kafka as kafka;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("topic")
        .with_kafka_key("your-kafka-key")
        .with_body_key("id", 1)
        .send()
        .await?;

    Ok(())
}
```

String keys are sent as they are, like in the PHP package. Other JSON values, such as numbers, are encoded as JSON by the default serializer.

You can read the message the builder is going to send with the `message` method, which is useful in tests:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::publish().on_topic("topic").with_kafka_key("key");

    assert_eq!(builder.message().key_str(), Some("key"));
}
```
