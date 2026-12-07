---
title: Writing custom loggers
weight: 7
---

Consumers log the errors that happen while consuming messages, such as failed messages and errors received from Kafka. By default, they are written with the [tracing](https://crates.io/crates/tracing) crate, under the `laravel_kafka` target, along with the key and the payload of the failed message. Failed messages are also reported through the error handler of your application, the way failed jobs are. You can replace the logger with your own implementation, to log to a different storage, or to redact information from the logs.

```+parse
<x-sponsors.request-sponsor/>
```

This can be useful for organizations that need to comply with data privacy regulations, such as the General Data Protection Regulation (GDPR). For example, if an error occurs and gets logged, the message might contain personally identifiable information (PII). A custom logger can redact this information before it gets written to the log.

A logger is any type that implements the `laravel_kafka::logger::Logger` trait, which requires an `error` method receiving the Kafka message, the error, and a prefix describing where the error happened. The message is `None` when the error happened before a message was received, and the prefix is `ERROR` when a message is handled as failed, `RETRY` before a failed message is retried, and `CONSUMER` for errors received from Kafka.

After creating your logger, bind it in the container as `Arc<dyn Logger>`, in the `with_services` callback of your `src/app.rs` file:

```rust
use std::fmt::Display;
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::ConsumerMessage;
use laravel_kafka::logger::Logger;

struct MyCustomLogger;

impl Logger for MyCustomLogger {
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        let error = error.map(ToString::to_string).unwrap_or_default();

        tracing::error!(topic = message.map(|message| message.topic_name()), "[{prefix}] Error to consume message: {error}");
    }
}

Application::configure()
    .with_services(|services| {
        services.instance_as(Arc::new(MyCustomLogger) as Arc<dyn Logger>);
    });
```

The method is synchronous and runs on the task of the consumer, so it should not block. Outside a Laravel application, give the logger to the global factory with `kafka::swap(Factory::from_process_env().with_logger(MyCustomLogger))`.
