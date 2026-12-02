---
title: Middlewares
weight: 5
---

Middlewares provide a convenient way to inspect, filter or transform your Kafka messages before they reach the handler. A middleware receives the message and the rest of the pipeline, `Next`, and whatever it passes to `next.run(message)` is what the next middleware, or the handler, receives. Returning without calling `next` skips the handler for that message, which is then considered handled.

### Writing middlewares

A middleware can be an async closure taking the message and `Next`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerBuilder, ConsumerMessage, Next};

fn orders_consumer() -> ConsumerBuilder {
    kafka::consumer(["orders"]).with_middleware(|message: ConsumerMessage, next: Next| async move {
        // Perform some work here...
        next.run(message).await
    })
}
```

The value returned by `next.run` is the result of the handler, so a middleware can change the message before passing it on, run code after the handler, and see its errors:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerBuilder, ConsumerMessage, Next};

fn orders_consumer() -> ConsumerBuilder {
    kafka::consumer(["orders"])
        .with_middleware(|message: ConsumerMessage, next: Next| async move {
            // Skip test orders. The message counts as handled.
            if message.header("x-test").is_some() {
                return Ok(());
            }

            next.run(message.with_header("x-received-by", "orders-service")).await
        })
        .with_middleware(|message: ConsumerMessage, next: Next| async move {
            let offset = message.offset();
            let result = next.run(message).await;

            if let Err(error) = &result {
                println!("Offset {offset} failed: {error}");
            }

            result
        })
}
```

`next.consumer()` returns the consumer handling the message, for example to stop it.

For a middleware you reuse in several consumers, or one that holds dependencies, implement the `Middleware` trait. The same value handles every message, so don't keep state about a single message in its fields:

```rust no_run
use laravel_kafka::{ConsumerMessage, HandlerResult, Middleware, Next, async_trait};

pub struct LogMessages {
    pub service: String,
}

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        let topic = message.topic_name().to_owned();
        let offset = message.offset();
        let result = next.run(message).await;

        tracing::info!(service = self.service.as_str(), topic = topic.as_str(), offset, "Kafka message handled");

        result
    }
}
```

### Registering middlewares

When building a consumer yourself, add closures with `with_middleware`, and `Middleware` types with `using_middleware`, once for each middleware:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerBuilder, ConsumerMessage, HandlerResult, Middleware, Next, async_trait};

pub struct LogMessages;

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        tracing::info!(offset = message.offset(), "Handling a Kafka message");
        next.run(message).await
    }
}

fn orders_consumer() -> ConsumerBuilder {
    kafka::consumer(["orders"])
        .using_middleware(LogMessages)
        .with_middleware(|message: ConsumerMessage, next: Next| async move {
            if message.header("tenant").is_none() {
                return Ok(());
            }

            next.run(message).await
        })
}
```

In a [consumer struct](/consuming-messages/class-structure), register them in its `configure` function:

```rust no_run
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, HandlerResult, Middleware, Next, async_trait, consumer};

pub struct LogMessages;

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        tracing::info!(offset = message.offset(), "Handling a Kafka message");
        next.run(message).await
    }
}

pub struct StoreOrder;

#[consumer(topics = ["orders"])]
impl StoreOrder {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        println!("{}", message.body());

        Ok(())
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.using_middleware(LogMessages)
    }
}

fn main() {}
```

Middlewares run in the order they are registered, so the first one wraps all the others. They run after the message is deserialized. When failed messages are [retried](/consuming-messages/handling-failed-messages), the middlewares run again on every attempt, and an error returned by a middleware makes the message fail like one returned by the handler.

A consumer that handles its messages on the queue, with the `queued` option of `#[consumer]`, runs its middlewares in the consumer, before the message is pushed to the queue. The queued job only runs the handler.

### Global middlewares

To run middlewares for every consumer, register them with the `consumer_middleware` method of `KafkaServiceProvider`, in `src/app.rs`:

```rust no_run
// src/app.rs
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::{ConsumerMessage, HandlerResult, KafkaServiceProvider, Middleware, Next, async_trait};

pub struct LogMessages;

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        tracing::info!(offset = message.offset(), "Handling a Kafka message");
        next.run(message).await
    }
}

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(KafkaServiceProvider::new().consumer_middleware(LogMessages));
    })
}
```

Global middlewares apply to every consumer of the application, on any connection: the ones run by `kafka:consume`, the ones built with `kafka::consumer_for`, and the ones built with `kafka::consumer` or `Connection::consumer`. They run before the middlewares of each consumer. They are kept while Kafka is [faked](/testing/fake), so your tests go through them as well.

Outside a Laravel application, give them to the global factory with `Factory::with_consumer_middleware`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Factory, HandlerResult, Middleware, Next, async_trait};

struct LogMessages;

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        println!("Handling offset {}", message.offset());
        next.run(message).await
    }
}

fn main() {
    kafka::swap(Factory::from_process_env().with_consumer_middleware(LogMessages));
}
```
