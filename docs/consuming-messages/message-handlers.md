---
title: Message handlers
weight: 5
---

Now that you have created your kafka consumer, you must create a handler for the messages it receives. A handler is an async function or closure, given to the `with_handler` method. It takes the `ConsumerMessage`, and returns either `()` or `laravel::Result<()>`:

```rust no_run
use laravel_kafka::{ConsumerMessage, Kafka};

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    println!("Received {}", message.body());

    Ok(())
}

fn example() {
    let builder = Kafka::consumer(["orders"]).with_handler(handle);
}
```

Closures work too. Annotate the type of the message argument, so the compiler knows which handler it is:

```rust no_run
use laravel_kafka::{ConsumerMessage, Kafka};

fn example() {
    let builder = Kafka::consumer(["orders"]).with_handler(|message: ConsumerMessage| async move {
        println!("Received {}", message.body());
    });
}
```

## Handler arguments

After the message, a handler can take up to twelve more arguments, in any order, resolved for every message. They can be the `Consumer` handling the message (to commit offsets or to stop consuming), services from the application container as `laravel::container::Inject<T>`, and configuration sections as `laravel::config::Section<T>`:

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

Services and configuration sections come from the current Laravel application, so a handler that takes them must run inside one: in a console command (the `kafka:consume` command included), in a request, or inside `Application::scope`. Elsewhere, the message fails with an error saying so. Handlers that only take the message and the `Consumer` run anywhere.

## The consumer message

The `ConsumerMessage` gives you some handy methods to get the message properties. They are the snake case versions of the PHP getters:

| Method | Returns |
|---|---|
| `key()` | The message key, decoded by the deserializer, as an `Option<&serde_json::Value>`. |
| `key_str()` | The key, when it is a string. |
| `topic_name()` | The topic where the message was published. |
| `partition()` | The partition where the message was published. |
| `headers()` | The message headers, a map of strings. |
| `header(name)` | A single header. |
| `body()` | The body of the message, decoded by the deserializer, as a `serde_json::Value`. |
| `body_as::<T>()` | The body, deserialized into your own type. |
| `offset()` | The offset of the message in its partition. |
| `timestamp()` | The message timestamp, in milliseconds since the epoch. |
| `payload()` and `raw_key()` | The raw bytes received from Kafka. |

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

## Failing a message

Return an error to fail the message. Any error converts into `laravel::Error` with `?`, as `body_as` shows above. To control what the [dead letter queue](/consuming-messages/configuring-consumer-options) headers contain, return a `HandlerError` with a code and context entries:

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

What happens to a failed message is described in [handling failed messages](/consuming-messages/handling-failed-messages).

## Manual commit in handlers

When you use manual commit mode (`with_manual_commit`, or `with_auto_commit(false)`), take the `Consumer` as an argument and commit the offsets yourself. This lets you control exactly when message offsets are committed:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, Kafka};

async fn handle(message: ConsumerMessage, consumer: Consumer) -> laravel::Result<()> {
    // Process the message first.
    let order = message.body();

    // Then commit its offset.
    consumer.commit(&message).await?;

    Ok(())
}

async fn example() -> laravel_kafka::Result<()> {
    Kafka::consumer(["orders"])
        .with_manual_commit()
        .with_handler(handle)
        .build()?
        .consume()
        .await
}
```

### Available commit methods

The `Consumer` has two commit methods, `commit` and `commit_async`. Both are `async`. `commit` waits for Kafka to acknowledge the commit, while `commit_async` hands the commit to librdkafka and returns right away, which performs better. Each one accepts a `CommitOffsets` value, or anything that converts into one:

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

## Handler types

You can also create a dedicated handler type by implementing the `Handler` trait, the equivalent of the consumer classes of the PHP package. Besides `handle`, the trait has optional methods to customize what happens when a message fails (`failed`), the key used when the message is sent to the dead letter queue (`producer_key`), and whether the handler [runs on a queue](/consuming-messages/queueable-handlers) (`should_queue`). Use the `async_trait` attribute re-exported by the package:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, Handler, HandlerError, HandlerResult, Kafka};

struct ProcessOrder;

impl ProcessOrder {
    async fn process(&self, order: &serde_json::Value) -> HandlerResult {
        Ok(())
    }
}

#[laravel_kafka::async_trait]
impl Handler for ProcessOrder {
    async fn handle(&self, message: ConsumerMessage, consumer: Consumer) -> HandlerResult {
        let order = message.body();

        if order["id"].is_null() {
            return Err(HandlerError::msg("Invalid order data").with_code(422));
        }

        self.process(order).await?;

        // Manual commit after successful processing.
        consumer.commit(&message).await?;

        Ok(())
    }

    async fn failed(&self, message: &ConsumerMessage, error: &HandlerError) -> HandlerResult {
        tracing::error!(offset = message.offset(), %error, "Order processing failed");

        // Return the error to send the message to the dead letter queue, if one is configured.
        Err(error.clone())
    }
}

async fn example() -> laravel_kafka::Result<()> {
    Kafka::consumer(["orders"])
        .with_manual_commit()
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

## Handlers for the kafka:consume command

To run a handler with the `kafka:consume` command, register it by name on the service provider. Use `consumer` for handler functions and `handler` for `Handler` types:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel_kafka::{Consumer, ConsumerMessage, Handler, HandlerResult, KafkaServiceProvider};

struct ProcessPayment;

#[laravel_kafka::async_trait]
impl Handler for ProcessPayment {
    async fn handle(&self, message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        Ok(())
    }
}

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(
                KafkaServiceProvider::new()
                    .consumer("orders", store_order)
                    .handler("payments", ProcessPayment),
            );
        })
        .run()
}
```

Then pass the name with `--consumer`, as in `kafka:consume --topics=orders --consumer=orders`. See [consumer commands](/consuming-messages/class-structure).
