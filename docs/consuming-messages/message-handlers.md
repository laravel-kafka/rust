---
title: Message handlers
weight: 5
---

Now that you have created your kafka consumer, you must create a handler for the messages it receives. A handler is an async function or closure that takes the `ConsumerMessage`, and returns either `()` or `laravel::Result<()>`, or a type implementing the `Handler` trait. Use the `with_handler` method to specify your handler:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Handle your message here.
    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"]).with_handler(handle);
}
```

Closures work too. Annotate the type of the message argument, so the compiler knows which handler it is:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

fn example() {
    let builder = kafka::consumer(["orders"]).with_handler(|message: ConsumerMessage| async move {
        println!("Received {}", message.body());
    });
}
```

To keep a consumer and its configuration in a single place, see [consumer functions and structs](/consuming-messages/class-structure). A `#[consumer]` function is a handler too.

## Handler arguments

After the message, a handler can take up to twelve more arguments, in any order, resolved for every message. They can be the `Consumer` handling the message (to commit offsets, pause partitions or stop consuming), services from the application container as `laravel::container::Inject<T>`, and configuration sections as `laravel::config::Section<T>`:

```rust no_run
use laravel::config::Section;
use laravel::container::Inject;
use laravel_kafka::{Consumer, ConsumerMessage, KafkaConfig};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        Ok(())
    }
}

async fn store_order(
    message: ConsumerMessage,
    orders: Inject<Orders>,
    config: Section<KafkaConfig>,
    consumer: Consumer,
) -> laravel::Result<()> {
    orders.store(message.body()).await?;

    if message.header("last-order") == Some("true") {
        consumer.stop_consuming();
    }

    Ok(())
}
```

Services and configuration sections come from the current Laravel application, so a handler that takes them must run inside one: in a console command (the `kafka:consume` command included), in a queue worker, in a request, or inside `Application::scope`. Elsewhere, the message fails with an error saying so. Handlers that only take the message and the `Consumer` run anywhere.

## The consumed message

The `ConsumerMessage` gives you some handy methods to get the message properties. They are the snake case versions of the PHP getters:

| Method | Returns |
|---|---|
| `body()` | The body of the message, decoded by the deserializer, as a `serde_json::Value`. With the default JSON deserializer, it is already decoded. |
| `body_as::<T>()` | The body, deserialized into your own type. |
| `key()` | The message key, decoded by the deserializer, as an `Option<&serde_json::Value>`. |
| `key_str()` | The key, when it is a string. |
| `headers()` and `header(name)` | The message headers, a map of strings, or a single header. |
| `topic_name()` | The topic the message was consumed from. |
| `partition()` | The partition the message was consumed from. |
| `offset()` | The offset of the message in its partition. |
| `timestamp()` | The timestamp of the message, in milliseconds since the epoch. |
| `message_identifier(key)` | The id of the message, stored in the given header. See [message ids](/producing-messages/configuring-message-payload). |
| `attempts()` | How many times the handler was called with this message, including the current call, when failed messages are [retried](/consuming-messages/handling-failed-messages#retrying-failed-messages). |
| `payload()` and `raw_key()` | The raw bytes received from Kafka. |

The message id header is `laravel-kafka::message-id` by default, and can be changed with the `MESSAGE_ID_KEY` environment variable, so read it from the configuration:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    let id = message.message_identifier(&kafka::config().message_id_key)?;

    tracing::info!(id, "Handling the message");

    Ok(())
}
```

With `body_as`, you can read the body into a struct that derives `serde::Deserialize`:

```rust no_run
use laravel_kafka::ConsumerMessage;
use serde::Deserialize;

#[derive(Deserialize)]
struct Order {
    id: u64,
    customer: String,
}

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    let order: Order = message.body_as()?;

    println!("Order {} for {}", order.id, order.customer);

    Ok(())
}
```

## Handler types

Handler types implement the `Handler` trait, the equivalent of the `Handler` interface of the PHP package. Its `handle` method receives the message and the consumer, and its optional `failed` method is notified when a message is [handled as failed](/consuming-messages/handling-failed-messages#being-notified-of-failed-messages). Use the `async_trait` attribute re-exported by the package, and give the handler to `using_handler`:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage, Handler, HandlerError, HandlerResult};

struct ProcessOrder;

#[laravel_kafka::async_trait]
impl Handler for ProcessOrder {
    async fn handle(&self, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
        let order = message.body();

        if order["id"].is_null() {
            return Err(HandlerError::msg("Invalid order data").with_code(422));
        }

        // Process the order.

        Ok(())
    }

    async fn failed(&self, message: &ConsumerMessage, error: &HandlerError) -> HandlerResult {
        tracing::error!(offset = message.offset(), %error, "Order processing failed");

        Ok(())
    }
}

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .using_handler(ProcessOrder)
        .build()?
        .consume()
        .await
}
```

`Handler` methods return a `HandlerResult`, whose error type is `HandlerError`. Any `std::error::Error` converts into it with `?`. A handler type can't take services as arguments, but it can resolve them from the container while it runs inside an application:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, Handler, HandlerError, HandlerResult};

pub struct Orders;

struct StoreOrder;

#[laravel_kafka::async_trait]
impl Handler for StoreOrder {
    async fn handle(&self, message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        let orders = laravel::resolve::<Orders>().await.map_err(HandlerError::from_laravel)?;

        Ok(())
    }
}
```

To run a handler type with the `kafka:consume` command, register it by name with the `handler` method of the provider, as shown in [registering consumers manually](/consuming-messages/class-structure#registering-consumers-manually).

## Failures

When the handler returns an error, the message is handled as failed: it is retried if the consumer [retries failed messages](/consuming-messages/handling-failed-messages#retrying-failed-messages), and then sent to the dead letter queue, skipped, or stops the consumer, depending on the configuration. Let errors propagate from your handler, since handling them without returning them makes the consumer move on as if the message was processed.

Any error converts into `laravel::Error` with `?`, as `body_as` shows above. To control what the [dead letter queue](/consuming-messages/configuring-consumer-options#configuring-a-dead-letter-queue) headers contain, return a `HandlerError` with a code and context entries:

```rust no_run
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

The consumer passed to handlers can commit offsets itself, which is useful in [manual commit](/advanced-usage/manual-commit) mode:

```rust no_run
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Process the order, then commit its offset.
    consumer.commit(&message).await?;

    Ok(())
}

fn example() {
    let builder = kafka::consumer(["orders"]).with_manual_commit().with_handler(handle);
}
```

A consumer declared with `#[consumer]` enables manual commits from the `configure` function of a [consumer struct](/consuming-messages/class-structure#configuring-the-consumer-builder), with `builder.with_manual_commit()`.

The `Consumer` has two commit methods, `commit` and `commit_async`. Both are `async`. `commit` waits for Kafka to acknowledge the commit, while `commit_async` hands the commit to librdkafka and returns right away. Messages published while handling the message are flushed before committing. Each one accepts a `CommitOffsets` value, or anything that converts into one:

| Argument | Commits |
|---|---|
| `&message` | The offset of a single message. |
| `CommitOffsets::Current` | The offsets of the current assignment. |
| A `Vec<TopicPartition>` or `&[TopicPartition]` | The given partition offsets. |

```rust no_run
use laravel_kafka::{CommitOffsets, Consumer, ConsumerMessage};

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    consumer.commit_async(CommitOffsets::Current).await?;

    Ok(())
}
```

The consumer can also stop consuming, see [stopping a consumer on demand](/advanced-usage/stopping-a-consumer), and [pause partitions](/consuming-messages/pausing-partitions).
