//! Logging of consumer errors.

use std::fmt::Display;

use crate::message::ConsumerMessage;

/// Logs consumer errors. The default logger writes to [`tracing`].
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
