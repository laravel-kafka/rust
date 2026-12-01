---
title: Middlewares
weight: 5
---

Middlewares provide a convenient way to filter and inspect your Kafka messages. Add them to a consumer you build in code with `kafka::consumer(..)`, for example in your own command, with the `with_middleware` method. The middleware is an async closure taking the message and the rest of the pipeline, `Next`. Call `next.run(message)` to pass the message to the next middleware, or to the handler. The middlewares run in the order they are added:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage, Next};

async fn consume_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_middleware(|message: ConsumerMessage, next: Next| async move {
            println!("Handling offset {}", message.offset());
            next.run(message).await
        })
        .with_handler(async |message: ConsumerMessage| {
            println!("{}", message.body());
        })
        .build()?
        .consume()
        .await
}
```

A middleware may return without calling `next` to skip a message, change the message before passing it on, or run code after the handler. The value returned by `next.run` is the result of the handler, so a middleware sees its errors too:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerBuilder, ConsumerMessage, Next};

fn consumer() -> ConsumerBuilder {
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

### Middleware types

For a middleware you reuse in several consumers, or one that holds state, implement the `Middleware` trait and add it with `using_middleware`:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerBuilder, ConsumerMessage, HandlerResult, Middleware, Next, async_trait};

struct LogMessages {
    prefix: String,
}

#[async_trait]
impl Middleware for LogMessages {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> HandlerResult {
        println!("[{}] Consuming offset {}", self.prefix, message.offset());
        next.run(message).await
    }
}

fn consumer() -> ConsumerBuilder {
    kafka::consumer(["orders"]).using_middleware(LogMessages {
        prefix: "orders".into(),
    })
}
```

You can add as many middlewares as you need, so you can divide different tasks into different middlewares.

Middlewares run after the message is deserialized. When a handler type is [queued](/consuming-messages/queueable-handlers) with `should_queue`, they run later together with the handler, not in the consumer.
