---
title: Middlewares
weight: 5
---

Middlewares provide a convenient way to inspect, filter or transform your Kafka messages before they reach the handler. A middleware receives the message and the next step of the pipeline, `Next`, and whatever it passes to `next.run(message)` is what the handler receives. Not calling `next` skips the handler for that message, which is then considered handled.

```+parse
<x-sponsors.request-sponsor/>
```

### Writing middlewares

A middleware can be an async closure:

```rust
use laravel_kafka::{ConsumerMessage, Next};

|message: ConsumerMessage, next: Next| async move {
    // Perform some work here
    next.run(message).await
}
```

Or a type implementing the `laravel_kafka::Middleware` trait. Its fields can hold any dependency it needs. The same value handles every message, so don't keep state about a single message in its fields:

```rust
use laravel_kafka::{ConsumerMessage, HandlerResult, Middleware, Next, async_trait};

struct LogMessages {
    service: String,
}

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        let (topic, offset) = (message.topic_name().to_owned(), message.offset());
        let result = next.run(message).await;

        tracing::info!(service = self.service, topic, offset, "Kafka message handled");

        result
    }
}
```

`next.run` returns the result of the handler, so a middleware can run code after the handler and see its errors. `next.consumer()` returns the consumer handling the message, for example to stop it.

### Registering middlewares

In a [consumer struct](../consuming-messages/class-structure.md), register the middlewares in the `configure` function:

```rust
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, Next, consumer};

pub struct StoreOrder;

#[consumer(topics = ["orders"])]
impl StoreOrder {
    async fn handle(message: ConsumerMessage) {
        // Store the order...
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.with_middleware(|message: ConsumerMessage, next: Next| async move {
            if message.header("tenant").is_none() {
                return Ok(());
            }

            next.run(message).await
        })
    }
}
```

When building a consumer yourself, use the `with_middleware` method, which takes a closure or a `Middleware` type, once for each middleware:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage, HandlerResult, Middleware, Next, async_trait};

struct LogMessages;

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        tracing::info!(offset = message.offset(), "Handling a Kafka message");

        next.run(message).await
    }
}

let consumer = kafka::consumer(["orders"])
    .with_middleware(LogMessages)
    .with_middleware(|message: ConsumerMessage, next: Next| async move {
        next.run(message.with_header("x-received-by", "orders-service")).await
    });
```

Middlewares run in the order they are registered, so the first one wraps all the others. They run after the message is deserialized. When failed messages are [retried](../consuming-messages/handling-failed-messages.md), the middlewares run again on every attempt, and an error returned by a middleware makes the message fail like one returned by the handler. A [queued consumer](../consuming-messages/queueable-handlers.md) runs its middlewares before the message is pushed to the queue.

### Global middlewares

To run middlewares for every consumer, register them with the `consumer_middleware` method of the `KafkaServiceProvider`, in your `src/app.rs` file. Like `with_middleware`, it takes a closure or a `Middleware` type:

```rust
use laravel::Application;
use laravel_kafka::{ConsumerMessage, HandlerResult, KafkaServiceProvider, Middleware, Next, async_trait};

struct LogMessages;

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        tracing::info!(offset = message.offset(), "Handling a Kafka message");

        next.run(message).await
    }
}

Application::configure()
    .with_providers(|providers| {
        providers.add(KafkaServiceProvider::new().consumer_middleware(LogMessages));
    });
```

Global middlewares apply to every consumer of the application, including [consumers declared with `#[consumer]`](../consuming-messages/class-structure.md), on any connection. They run before the middlewares of each consumer. They are kept when using `kafka::fake()`, so your tests go through them as well. Outside a Laravel application, give them to the global factory with `Factory::with_consumer_middleware`.
