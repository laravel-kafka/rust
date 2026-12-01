---
title: Writing custom loggers
weight: 7
---

Consumers log their errors through a `Logger`. Inside a Laravel application, the default one is `ReportingLogger`. It reports each failed message through the application's error handler with `laravel::report`, the way failed jobs are reported, so the failure is logged with the current context and reaches the reporters you registered in `with_errors`. Retries of a failed message are logged as warnings instead of being reported. The report names the topic, partition and offset of the message, never its key or payload.

Outside an application, the default logger is `TracingLogger`, which writes the errors with the [tracing](https://crates.io/crates/tracing) crate under the `laravel_kafka` target, with the topic, partition, offset, key and payload of the message as fields. `ReportingLogger` falls back to it when it runs outside an application too.

Since failures go through the error handler, you often don't need a logger of your own. To send every failure to an error tracker, register a reporter:

```rust no_run
// src/app.rs
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_errors(|errors, _config| {
            errors.report_all(|error| {
                // Send every failure, Kafka messages included, to your error tracker...
            });
        })
}
```

### Writing a logger

Write a logger when you need more control, for example to keep consumer errors out of your reporters, to change their level, or to log fields of the message. A logger is any type that implements the `laravel_kafka::logger::Logger` trait, which has a single `error` method:

```rust no_run
use std::fmt::Display;

use laravel_kafka::ConsumerMessage;
use laravel_kafka::logger::Logger;

pub struct WarningLogger;

impl Logger for WarningLogger {
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        let error = error.map(ToString::to_string).unwrap_or_default();

        match message {
            Some(message) => tracing::warn!(
                topic = message.topic_name(),
                partition = message.partition(),
                offset = message.offset(),
                "[{prefix}] Error to consume message: {error}"
            ),
            None => tracing::warn!("[{prefix}] Error to consume message: {error}"),
        }
    }
}
```

The message is `None` when the error happened before a message was received. The prefix tells where the error happened: `ERROR` when a handler fails, `RETRY` before a failed message is retried, `HANDLER_EXCEPTION` when the `failed` hook of a consumer fails with another error, `AUTO_COMMIT` and `COMMIT_ERROR` when a commit fails, and `CONSUMER` for errors received from Kafka. The method is synchronous and runs on the consumer's task, so it should not block.

Then bind it in `with_services` as `Arc<dyn Logger>`. The callback runs after the providers register their services, so your binding replaces `ReportingLogger`:

```rust no_run
// src/app.rs
use std::fmt::Display;
use std::sync::Arc;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::logger::Logger;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};

pub struct WarningLogger;

impl Logger for WarningLogger {
    fn error(&self, _message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        tracing::warn!(error = error.map(ToString::to_string), "[{prefix}] Error to consume message");
    }
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(WarningLogger) as Arc<dyn Logger>);
        })
}
```

Outside a Laravel application, give the logger to the global factory instead:

```rust no_run
use std::fmt::Display;

use laravel_kafka::logger::Logger;
use laravel_kafka::{self as kafka, ConsumerMessage, Factory};

struct StderrLogger;

impl Logger for StderrLogger {
    fn error(&self, _message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        eprintln!("[{prefix}] {}", error.map(ToString::to_string).unwrap_or_default());
    }
}

fn main() {
    kafka::swap(Factory::from_process_env().with_logger(StderrLogger));
}
```

The logger only receives the errors of consumers. librdkafka's own logs are written with `tracing` under the `librdkafka` target, and you can replace them per producer or consumer with `with_log_cb`.
