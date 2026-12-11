//! Queued consumers: messages handled by the application's queue workers.
//!
//! A consumer declared with `#[consumer(queued)]` pushes a [`HandleMessage`] job for each
//! message, instead of handling it, and commits the message once the job is on the queue. A
//! queue worker then runs the consumer's handler, so slow work doesn't hold the partition:
//!
//! ```no_run
//! use laravel_kafka::{ConsumerMessage, consumer};
//!
//! #[consumer(topics = ["orders"], queued, queue = "kafka", tries = 3)]
//! pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
//!     // Email the receipt...
//!     Ok(())
//! }
//! # fn main() {}
//! ```
//!
//! The job tries each message as many times as the consumer's `tries`, the first attempt
//! included, waiting its `backoff` between attempts. Once the tries run out, it runs the
//! consumer's `failed` hook, and fails for good. Queued messages never reach the dead letter queue: failed jobs are
//! stored with the queue's failed jobs instead.

use std::sync::Arc;

use async_trait::async_trait;
use laravel::container::Inject;
use laravel::queue::{Attempt, Queueable, job};

use crate::consumer::{Consumer, ConsumerRegistry, Handler, QueueOptions};
use crate::error::{HandlerError, HandlerResult};
use crate::message::ConsumerMessage;
use crate::producer::{HandlingAttempt, Undelivered};

/// The job that runs a queued consumer's handler for one message.
#[derive(Queueable)]
pub struct HandleMessage {
    /// The name of the consumer, as `kafka:consume <name>` takes it.
    pub consumer: String,
    /// The message to handle.
    pub message: ConsumerMessage,
}

// The job controls its own retries from the consumer's tries, so it allows more tries than any
// consumer is expected to declare. Its attempt number counts from 1, like the consumer's tries.
#[job(name = "laravel_kafka::handle_message", tries = 10000)]
impl HandleMessage {
    async fn handle(self, attempt: &Attempt, consumers: Inject<ConsumerRegistry>) -> laravel::Result<()> {
        let Some(consumer) = consumers.get(&self.consumer) else {
            return Err(laravel::Error::msg(format!(
                "The Kafka consumer [{}] is not registered.",
                self.consumer
            )));
        };

        let handler = consumer.handler();

        let Err(error) = handle(handler.as_ref(), self.message.clone()).await else {
            return Ok(());
        };

        let options = consumer.options();

        if attempt.number() < options.tries {
            tracing::warn!(target: "laravel_kafka", consumer = self.consumer, %error, "Retrying a queued Kafka message");
            attempt.release(options.backoff.before_retry(attempt.number()));
            return Ok(());
        }

        // The failed hook is notified, and can't change what happens to the message.
        if let Err(failure) = handler.failed(&self.message, &error).await {
            let context = crate::support::FailureContext {
                consumer: &self.consumer,
                connection: options.connection_name(),
                group: options.consumer_group(),
                message: &self.message,
            };

            let _ = crate::support::report_failure(failure, &context);
        }

        attempt.fail(error);

        Ok(())
    }
}

/// Run the handler, delivering the messages it publishes, like a consumer does: when Kafka does
/// not deliver one of them, or they are still queued after the flush timeout of their connection,
/// the attempt fails, and is retried or fails the job.
async fn handle(handler: &dyn Handler, message: ConsumerMessage) -> HandlerResult {
    let attempt = Arc::new(HandlingAttempt::default());

    attempt.run(handler.handle(message, Consumer::detached())).await?;

    match attempt.deliver().await {
        Ok(()) => Ok(()),
        Err(Undelivered::Failed(error) | Undelivered::NotFlushed(error)) => Err(HandlerError::new(error)),
    }
}

/// The handler of a queued consumer, which pushes each message to the queue.
pub(crate) struct PushToQueue {
    pub(crate) consumer: String,
    pub(crate) queue: QueueOptions,
}

#[async_trait]
impl Handler for PushToQueue {
    async fn handle(&self, message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        let mut pending = laravel::queue::dispatch(HandleMessage {
            consumer: self.consumer.clone(),
            message,
        });

        if let Some(connection) = &self.queue.connection {
            pending = pending.on_connection(connection.clone());
        }

        if let Some(queue) = &self.queue.queue {
            pending = pending.on_queue(queue.clone());
        }

        pending.await.map(|_| ()).map_err(HandlerError::from_laravel)
    }
}
