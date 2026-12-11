//! The delivery reports of the messages a producer publishes.
//!
//! librdkafka reports each delivery on the polling thread of the producer, which runs the
//! delivery report callback of the connection right away, records the first failure for the
//! next flush, and queues the delivery events for a single task dispatching them in order. No
//! state is kept per message once it is delivered.

use std::sync::{Mutex, PoisonError};

use rdkafka::message::{Headers as _, Message as _};
use rdkafka::producer::DeliveryResult;
use tokio::sync::{mpsc, oneshot};

use crate::context::{DeliveryReport, DeliveryReportCallback};
use crate::error::{Error, Result};
use crate::events::{MessageDelivered, MessageDeliveryFailed};
use crate::message::Headers;

/// What the producer attaches to each message, given back with its delivery report.
pub struct DeliveryOpaque {
    pub(crate) message_id: Option<String>,
    pub(crate) waiter: Option<oneshot::Sender<Result<()>>>,
}

enum Item {
    Delivered(MessageDelivered),
    Failed(MessageDeliveryFailed),
    Barrier(oneshot::Sender<()>),
}

tokio::task_local! {
    /// Set on the task dispatching the delivery events, so a listener flushing the producer
    /// does not wait for itself.
    static DISPATCHING: ();
}

pub(crate) struct Deliveries {
    connection: String,
    report: Option<DeliveryReportCallback>,
    failure: Mutex<Option<Error>>,
    events: Option<mpsc::UnboundedSender<Item>>,
}

impl Deliveries {
    /// Delivery events are dispatched when the producer is created inside a Laravel
    /// application, on a tokio runtime, in the context it was created in.
    pub(crate) fn new(connection: &str, report: Option<DeliveryReportCallback>) -> Self {
        let events = tokio::runtime::Handle::try_current()
            .ok()
            .zip(laravel::context::Context::current())
            .map(|(runtime, context)| {
                let (sender, receiver) = mpsc::unbounded_channel();
                runtime.spawn(context.scope(DISPATCHING.scope((), dispatch_events(receiver))));
                sender
            });

        Self {
            connection: connection.to_owned(),
            report,
            failure: Mutex::new(None),
            events,
        }
    }

    /// Whether delivery events are dispatched, so the message id is worth keeping.
    pub(crate) fn dispatches_events(&self) -> bool {
        self.events.is_some()
    }

    /// Handle the delivery report of a message, on the polling thread of the producer.
    pub(crate) fn delivered(&self, result: &DeliveryResult<'_>, opaque: DeliveryOpaque) {
        let DeliveryOpaque { message_id, waiter } = opaque;

        match result {
            Ok(message) => {
                self.report(DeliveryReport {
                    topic: message.topic().to_owned(),
                    partition: message.partition(),
                    offset: message.offset(),
                    error: None,
                });

                self.send(|connection| {
                    Item::Delivered(MessageDelivered {
                        topic: message.topic().to_owned(),
                        partition: message.partition(),
                        offset: message.offset(),
                        key: message.key().map(<[u8]>::to_vec),
                        message_identifier: message_id,
                        connection,
                    })
                });

                if let Some(waiter) = waiter {
                    let _ = waiter.send(Ok(()));
                }
            }
            Err((error, message)) => {
                let error = super::could_not_publish(error);

                self.report(DeliveryReport {
                    topic: message.topic().to_owned(),
                    partition: message.partition(),
                    offset: -1,
                    error: Some(error.to_string()),
                });

                self.send(|connection| {
                    Item::Failed(MessageDeliveryFailed {
                        topic: message.topic().to_owned(),
                        partition: (message.partition() >= 0).then_some(message.partition()),
                        key: message.key().map(<[u8]>::to_vec),
                        payload: message.payload().map(<[u8]>::to_vec),
                        headers: headers(message),
                        error_code: error.kafka_error_code().map(|code| code as i32),
                        error: error.to_string(),
                        message_identifier: message_id,
                        connection,
                    })
                });

                // A message sent synchronously reports its failure to its sender, unless the
                // sender stopped waiting, and every other failure is returned by the next flush.
                let unclaimed = match waiter {
                    Some(waiter) => waiter.send(Err(error)).err().and_then(Result::err),
                    None => Some(error),
                };

                if let Some(error) = unclaimed {
                    self.failure
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get_or_insert(error);
                }
            }
        }
    }

    /// The first delivery failure since the last call.
    pub(crate) fn take_failure(&self) -> Option<Error> {
        self.failure.lock().unwrap_or_else(PoisonError::into_inner).take()
    }

    /// Wait until the events of every delivery reported so far are dispatched.
    pub(crate) async fn settle(&self) {
        let Some(events) = &self.events else {
            return;
        };

        if DISPATCHING.try_with(|_| ()).is_ok() {
            return;
        }

        let (sender, receiver) = oneshot::channel();

        if events.send(Item::Barrier(sender)).is_ok() {
            let _ = receiver.await;
        }
    }

    fn report(&self, report: DeliveryReport) {
        if let Some(callback) = &self.report {
            callback(&report);
        }
    }

    fn send(&self, item: impl FnOnce(String) -> Item) {
        if let Some(events) = &self.events {
            let _ = events.send(item(self.connection.clone()));
        }
    }
}

async fn dispatch_events(mut receiver: mpsc::UnboundedReceiver<Item>) {
    while let Some(item) = receiver.recv().await {
        match item {
            Item::Delivered(event) => crate::events::dispatch(event).await,
            Item::Failed(event) => crate::events::dispatch(event).await,
            Item::Barrier(waiter) => {
                let _ = waiter.send(());
            }
        }
    }
}

fn headers(message: &impl rdkafka::message::Message) -> Headers {
    let mut headers = Headers::new();

    if let Some(kafka_headers) = message.headers() {
        for header in kafka_headers.iter() {
            if let Some(value) = header.value {
                headers.insert(header.key.to_owned(), String::from_utf8_lossy(value).into_owned());
            }
        }
    }

    headers
}
