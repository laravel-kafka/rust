//! Logging of consumer errors.

use std::fmt::Display;

use crate::message::ConsumerMessage;

/// Logs consumer errors. Inside a Laravel application, the default is [`ReportingLogger`]; outside
/// one, it is [`TracingLogger`].
pub trait Logger: Send + Sync + 'static {
    /// Log an error. The message is missing when the error happened before a message was received.
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str);
}

/// Logs errors with the [`tracing`] crate, under the `laravel_kafka` target.
#[derive(Clone, Copy, Debug, Default)]
pub struct TracingLogger;

impl Logger for TracingLogger {
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        let error = error.map(ToString::to_string);

        match message {
            Some(message) => tracing::error!(
                target: "laravel_kafka",
                topic = message.topic_name(),
                partition = message.partition(),
                offset = message.offset(),
                key = message.raw_key().map(|key| String::from_utf8_lossy(key).into_owned()),
                payload = message.payload().map(|payload| String::from_utf8_lossy(payload).into_owned()),
                error,
                "[{prefix}] Error to consume message"
            ),
            None => tracing::error!(target: "laravel_kafka", error, "[{prefix}] Error to consume message"),
        }
    }
}

/// Reports consumer errors through the application's error handler, the way failed jobs are
/// reported, and logs retries as warnings. Outside a Laravel application, it logs like
/// [`TracingLogger`]. This is the default logger of
/// [`KafkaServiceProvider`](crate::KafkaServiceProvider).
#[derive(Clone, Copy, Debug, Default)]
pub struct ReportingLogger;

impl Logger for ReportingLogger {
    fn error(&self, message: Option<&ConsumerMessage>, error: Option<&dyn Display>, prefix: &str) {
        if laravel::context::Context::current().is_none() {
            return TracingLogger.error(message, error, prefix);
        }

        let error = error
            .map(ToString::to_string)
            .unwrap_or_else(|| "unknown error".to_owned());
        let location = message
            .map(|message| {
                format!(
                    " (topic {}, partition {}, offset {})",
                    message.topic_name(),
                    message.partition(),
                    message.offset()
                )
            })
            .unwrap_or_default();

        if prefix == "RETRY" {
            tracing::warn!(target: "laravel_kafka", "Retrying a failed Kafka message{location}: {error}");
            return;
        }

        laravel::report(laravel::Error::msg(format!(
            "[{prefix}] Kafka message failed{location}: {error}"
        )));
    }
}
