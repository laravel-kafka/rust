---
title: Writing custom loggers
weight: 7
---

Consumers log their errors through a `Logger`. The default one, `TracingLogger`, writes them with the [tracing](https://crates.io/crates/tracing) crate under the `laravel_kafka` target, with the topic, partition, offset, key and payload of the message as fields. Inside a Laravel application, these events end up in the application's log channels like any other log.

Sometimes you need more control over your logging. Logged errors may contain the payload of the message, and so personally identifiable information. With a custom logger, you can redact that information before it is written, or send the errors to another service.

A logger is any type that implements the `laravel_kafka::logger::Logger` trait, which has a single `error` method:

```rust no_run
use std::fmt::Display;

use laravel_kafka::ConsumerMessage;
use laravel_kafka::logger::Logger;

struct RedactingLogger;

impl Logger for RedactingLogger {
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        let error = error.map(ToString::to_string).unwrap_or_default();

        match message {
            Some(message) => tracing::error!(
                topic = message.topic_name(),
                partition = message.partition(),
                offset = message.offset(),
                "[{prefix}] Error to consume message: {error}"
            ),
            None => tracing::error!("[{prefix}] Error to consume message: {error}"),
        }
    }
}
```

The message is `None` when the error happened before a message was received. The prefix tells where the error happened: `ERROR` when a handler fails, `RETRY` before a failed message is retried, `HANDLER_EXCEPTION` when the `failed` method of a handler fails with another error, `AUTO_COMMIT` and `COMMIT_ERROR` when a commit fails, and `CONSUMER` for errors received from Kafka. The method is synchronous and runs on the consumer's task, so it should not block.

After creating your logger, bind it in the container as `Arc<dyn Logger>`:

```rust no_run
use std::fmt::Display;
use std::process::ExitCode;
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::logger::Logger;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};

struct RedactingLogger;

impl Logger for RedactingLogger {
    fn error(&self, _message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        tracing::error!(error = error.map(ToString::to_string), "[{prefix}] Error to consume message");
    }
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(RedactingLogger) as Arc<dyn Logger>);
        })
        .run()
}
```

Outside a Laravel application, give the logger to the global factory instead:

```rust no_run
use std::fmt::Display;

use laravel_kafka::logger::Logger;
use laravel_kafka::{ConsumerMessage, Factory, Kafka};

struct RedactingLogger;

impl Logger for RedactingLogger {
    fn error(&self, _message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        eprintln!("[{prefix}] {}", error.map(ToString::to_string).unwrap_or_default());
    }
}

fn main() {
    Kafka::swap(Factory::from_env().with_logger(RedactingLogger));
}
```

The logger only receives the errors of consumers. librdkafka's own logs are written with `tracing` under the `librdkafka` target, and you can replace them per producer or consumer with `with_log_cb`.
