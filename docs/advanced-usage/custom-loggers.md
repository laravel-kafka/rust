---
title: Writing custom loggers
weight: 7
---

Consumers log the errors that happen while consuming messages, such as failed messages and errors received from Kafka, through a `Logger`. The default one writes them with the [tracing](https://crates.io/crates/tracing) crate, under the `laravel_kafka` target. Inside a Laravel application, it is `ReportingLogger`, which also logs the retries of a failed message as warnings. Outside an application, it is `TracingLogger`.

Failed messages are also reported through the application's error handler with `laravel::report`, the way failed jobs are reported, so they reach the reporters you registered in `with_errors`. The consumer reports them itself, whatever the logger is:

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

You can replace the logger with your own implementation, to log to a different storage, or to redact information from the logs. This can be useful for organizations that need to comply with data privacy regulations, such as the General Data Protection Regulation (GDPR). `TracingLogger` writes the key and the payload of the failed message, which might contain personally identifiable information. A custom logger can leave them out.

### Writing a logger

A logger is any type that implements the `laravel_kafka::logger::Logger` trait, which has a single `error` method receiving the Kafka message, the error, and a prefix describing where the error happened:

```rust no_run
use std::fmt::Display;

use laravel_kafka::ConsumerMessage;
use laravel_kafka::logger::Logger;

pub struct RedactingLogger;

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

The message is `None` when the error happened before a message was received. The prefix tells where the error happened: `ERROR` when a message is handled as failed, `RETRY` before a failed message is retried, and `CONSUMER` for errors received from Kafka. The method is synchronous and runs on the consumer's task, so it should not block.

Then bind it in `with_services` as `Arc<dyn Logger>`. The callback runs after the providers register their services, so your binding replaces `ReportingLogger`:

```rust no_run
// src/app.rs
use std::fmt::Display;
use std::sync::Arc;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::logger::Logger;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};

pub struct RedactingLogger;

impl Logger for RedactingLogger {
    fn error(&self, _message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        tracing::error!(error = error.map(ToString::to_string), "[{prefix}] Error to consume message");
    }
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(RedactingLogger) as Arc<dyn Logger>);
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

The logger only receives the errors of consumers. librdkafka's own logs are written with `tracing` under the `librdkafka` target, and you can replace them with the `on_log` callback of a consumer builder or a [connection](/advanced-usage/connections).
