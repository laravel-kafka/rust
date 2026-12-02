//! Queued consumers: messages handled by the application's queue workers.
//!
//! A consumer declared with `#[consumer(queued)]` pushes a [`HandleMessage`] job for each
//! message, instead of handling it, and commits the message once the job is on the queue. A
//! queue worker then runs the consumer's handler, so slow work doesn't hold the partition:
//!
//! ```no_run
//! use laravel_kafka::{ConsumerMessage, consumer};
//!
//! #[consumer(topics = ["orders"], queued, queue = "kafka", retries = 3)]
//! pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
//!     // Email the receipt...
//!     Ok(())
//! }
//! # fn main() {}
//! ```
//!
//! The job retries a failed message as many times as the consumer's `retries`, waiting its
//! `backoff` between attempts. Once the retries run out, it runs the consumer's `failed` hook,
//! and fails for good unless the hook handled the message. Queued messages never reach the dead
//! letter queue: failed jobs are stored with the queue's failed jobs instead.

use async_trait::async_trait;
use laravel::container::Inject;
use laravel::queue::{Attempt, Queueable, job};

use crate::consumer::{Consumer, ConsumerRegistry, Handler, QueueOptions};
use crate::error::{HandlerError, HandlerResult};
use crate::message::ConsumerMessage;

/// The job that runs a queued consumer's handler for one message.
#[derive(Queueable)]
pub struct HandleMessage {
    /// The name of the consumer, as `kafka:consume --consumer` takes it.
    pub consumer: String,
    /// The message to handle.
    pub message: ConsumerMessage,
}

// The job controls its own retries from the consumer's options, so it allows more tries than
// any consumer retries.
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

        let Err(error) = handler.handle(self.message.clone(), Consumer::detached()).await else {
            return Ok(());
        };

        let options = consumer.options();

        if attempt.number() <= options.retries {
            tracing::warn!(target: "laravel_kafka", consumer = self.consumer, %error, "Retrying a queued Kafka message");
            attempt.release(options.backoff.before_retry(attempt.number()));
            return Ok(());
        }

        // The failed hook is notified, and can't change what happens to the message.
        if let Err(failure) = handler.failed(&self.message, &error).await {
            crate::support::report_failure(failure);
        }

        attempt.fail(error);

        Ok(())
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
