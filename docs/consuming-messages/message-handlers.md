---
title: Message handlers
weight: 5
---

Now that you have created your kafka consumer, you must create a handler for the messages it receives. A handler receives the consumed message and, optionally, the consumer, and it can be an async function, a closure, or a type implementing the `laravel_kafka::Handler` trait. Use the `with_handler` method to specify your handler:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

let consumer = kafka::consumer(["orders"])
    .with_handler(|message: ConsumerMessage, consumer: Consumer| async move {
        // Handle your message here
    });
```

Handlers return either `()` or `laravel::Result<()>`. Annotate the types of the closure arguments, so the compiler knows which handler it is.

To keep a consumer and its configuration in a single place, see [consumer functions and structs](class-structure.md).

```+parse
<x-sponsors.request-sponsor/>
```

## Handler arguments

After the message, a handler can take up to twelve more arguments, in any order, resolved for every message: the `Consumer` handling the message, services from the application container as `laravel::container::Inject<T>`, and configuration sections as `laravel::config::Section<T>`:

```rust
use laravel::config::Section;
use laravel::container::Inject;
use laravel_kafka::{Consumer, ConsumerMessage, KafkaConfig};

pub struct Orders;

async fn store_order(
    message: ConsumerMessage,
    orders: Inject<Orders>,
    config: Section<KafkaConfig>,
    consumer: Consumer,
) -> laravel::Result<()> {
    // Store the order...

    Ok(())
}
```

Services and configuration sections come from the current Laravel application, so a handler that takes them must run inside one: in a console command (`kafka:consume` included), in a queue worker, in a request, or inside `Application::scope`. Elsewhere, the message fails with an error saying so. Handlers that only take the message and the `Consumer` run anywhere.

## The consumed message

The `ConsumerMessage` gives you some handy methods to get the message properties:

- `body()`: the body of the message, as a `serde_json::Value`. With the default JSON deserializer, it is already decoded.
- `body_as::<T>()`: the body, deserialized into your own type.
- `key()`: the key of the message, as an `Option<&serde_json::Value>`, and `key_str()` when it is a string.
- `headers()`: the headers of the message, and `header(name)` for a single header.
- `topic_name()`: the topic the message was consumed from.
- `partition()`: the partition the message was consumed from.
- `offset()`: the offset of the message in its partition.
- `timestamp()`: the timestamp of the message, in milliseconds.
- `message_identifier(key)`: the id of the message, read from the given header. The header is `laravel-kafka::message-id` by default, and can be changed with the `KAFKA_MESSAGE_ID_KEY` environment variable, so pass `&kafka::config().message_id_key`. See [message ids](../producing-messages/configuring-message-payload.md#message-ids).
- `attempts()`: how many times the handler was called with this message, including the current call, when failed messages are [retried](handling-failed-messages.md#retrying-failed-messages).
- `payload()` and `raw_key()`: the raw bytes received from Kafka.

With `body_as`, you can read the body into a struct deriving `serde::Deserialize`:

```rust
use laravel_kafka::ConsumerMessage;
use serde::Deserialize;

#[derive(Deserialize)]
struct Order {
    id: u64,
    customer: String,
}

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    let order: Order = message.body_as()?;

    // Process the order

    Ok(())
}
```

## Handler types

Handler types implement the `Handler` trait, with the `async_trait` attribute re-exported by the package. Its `handle` method receives the message and the consumer, and returns a `HandlerResult`. Give the handler to the `with_handler` method, like a handler function:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, Handler, HandlerResult};

struct ProcessOrderHandler;

#[laravel_kafka::async_trait]
impl Handler for ProcessOrderHandler {
    async fn handle(&self, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
        let order = message.body();

        // Process the order

        Ok(())
    }
}

let consumer = kafka::consumer(["orders"])
    .with_handler(ProcessOrderHandler)
    .build()?;

consumer.consume().await?;
```

The error type of a `HandlerResult` is `HandlerError`, which any `std::error::Error` converts into with `?`. The optional `failed` method of the trait is called when a message is [handled as failed](handling-failed-messages.md#being-notified-of-failed-messages). A handler type can't take services as arguments, but it can resolve them with `laravel::resolve` while it runs inside an application. To run it with the `kafka:consume` command, register it with the `handler` method of the provider, see [registering consumers manually](class-structure.md#registering-consumers-manually).

## Failures

When the handler returns an error, the message is handled as failed: it is retried if the consumer [retries failed messages](handling-failed-messages.md#retrying-failed-messages), and then sent to the dead letter queue, skipped, or stops the consumer, depending on the configuration. Let errors propagate from your handler, since handling them without returning them makes the consumer move on as if the message was processed.

Any error converts into `laravel::Error` with `?`. To control the headers of the [dead letter queue](configuring-consumer-options.md#configuring-a-dead-letter-queue) message, return a `HandlerError` with a code and context entries:

```rust
use laravel_kafka::{ConsumerMessage, HandlerError};

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    if message.body()["id"].is_null() {
        return Err(HandlerError::msg("The order has no id")
            .with_code(422)
            .with_context("x-reason", "missing-id")
            .into());
    }

    Ok(())
}
```

## Committing from handlers

The consumer passed to handlers can commit offsets itself, which is useful in [manual commit](../advanced-usage/manual-commit.md) mode:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Process the order...

    consumer.commit(&message).await?;

    Ok(())
}

let consumer = kafka::consumer(["orders"])
    .with_auto_commit(false)
    .with_handler(handle);
```

The `commit` method waits for Kafka to acknowledge the commit, while `commit_async` hands it to librdkafka and returns right away. Both accept a message, `CommitOffsets::Current` for the offsets of the current assignment, or a list of `TopicPartition`, and both flush the messages published while handling the message before committing. A consumer struct enables manual commits in its [`configure` function](class-structure.md#configuring-the-consumer-builder).

It can also stop the consumer, see [stopping a consumer on demand](../advanced-usage/stopping-a-consumer.md), and [pause partitions](pausing-partitions.md).
