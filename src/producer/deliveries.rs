//! The delivery reports of the messages a producer publishes.
//!
//! librdkafka reports deliveries on the polling thread of the producer, which can't wait for
//! event listeners, so the events go to a single task that dispatches them in order. Nothing is
//! kept per message once its delivery is handled.

use std::collections::BTreeMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures::FutureExt as _;
use laravel::context::Context;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::{Headers as _, Message as _};
use rdkafka::producer::DeliveryResult;
use tokio::sync::{mpsc, oneshot};

use crate::context::{DeliveryReport, DeliveryReportCallback};
use crate::error::{Error, Result};
use crate::events::{MessageDelivered, MessageDeliveryFailed};
use crate::message::{Headers, Message};
use crate::producer::Producer;

/// What the producer attaches to each message it sends, given back with its delivery report.
///
/// Messages sent directly through [`Producer::kafka_producer`](crate::Producer::kafka_producer)
/// use [`DeliveryOpaque::default`]: their delivery is reported to the delivery report callback
/// of the connection, without dispatching delivery events, and flushes do not wait for them.
#[derive(Default)]
pub struct DeliveryOpaque {
    message_id: Option<String>,
    context: Option<Context>,
    waiter: Option<oneshot::Sender<Result<()>>>,
    generation: Option<u64>,
    attempt: Option<Weak<HandlingAttemptFailure>>,
}

impl DeliveryOpaque {
    pub(crate) fn generation(&self) -> Option<u64> {
        self.generation
    }
}

enum Item {
    Delivered(MessageDelivered, Context),
    Failed(Box<(MessageDeliveryFailed, Context, Unrecorded)>),
    /// A context to drop on the dispatching task rather than on the polling thread, since it may
    /// hold the last reference to the application owning the producer.
    Release(Context),
    /// Answered once every item queued before it is handled, with the first failure when asked.
    Barrier(oneshot::Sender<TakenFailure>, bool),
}

tokio::task_local! {
    /// Set on the tasks dispatching delivery events, so a listener flushing a producer does not
    /// wait for events queued behind its own.
    static DISPATCHING: ();

    /// Set while a consumer handles a message, so the messages its handler publishes are tracked.
    static ATTEMPT: Arc<HandlingAttempt>;
}

/// The messages published while a consumer handles a message, whose delivery is part of
/// handling it.
///
/// Messages are attributed to the attempt by the task publishing them: the attempt is set for
/// the task running the handler, and each message queued from that task, on any connection,
/// carries a weak reference to its failure, given back with its delivery report. Messages
/// published by other tasks, including the tasks the handler spawns, are not tracked, even on
/// the same connection, and neither are the messages published inside a transaction, as
/// committing the transaction fails when one of them is not delivered.
#[derive(Default)]
pub(crate) struct HandlingAttempt {
    /// The producers the tracked messages were queued on, to flush once the handler returns.
    producers: Mutex<Vec<Producer>>,
    failure: Arc<HandlingAttemptFailure>,
}

/// Why the messages tracked by an attempt were not delivered.
pub(crate) enum Undelivered {
    /// The flush failed, usually because the messages were still queued after the flush timeout
    /// of their connection, so they may still be delivered.
    NotFlushed(Error),
    /// Kafka did not deliver one of the messages.
    Failed(Error),
}

/// The first delivery failure of a message tracked by an attempt, as the message and code of an
/// [`Error::CouldNotPublishMessage`]. Delivery reports only hold a weak reference to it, so the
/// attempt, and the producers it holds, are never dropped on the polling thread of a producer.
#[derive(Default)]
pub(crate) struct HandlingAttemptFailure(Mutex<Option<(String, Option<RDKafkaErrorCode>)>>);

impl HandlingAttemptFailure {
    fn record(&self, error: &Error) {
        if let Error::CouldNotPublishMessage { message, code } = error {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert_with(|| (message.clone(), *code));
        }
    }
}

impl HandlingAttempt {
    /// Run the future with this attempt tracking the messages it publishes.
    pub(crate) async fn run<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        ATTEMPT.scope(self.clone(), future).await
    }

    /// The attempt of the current task, if a consumer is handling a message in it.
    pub(crate) fn current() -> Option<Arc<Self>> {
        ATTEMPT.try_with(Arc::clone).ok()
    }

    /// Track a message queued on the given producer, returning what its opaque refers to.
    pub(crate) fn track(&self, producer: &Producer) -> Weak<HandlingAttemptFailure> {
        let mut producers = self.producers.lock().unwrap_or_else(PoisonError::into_inner);

        if !producers.iter().any(|tracked| tracked.same_as(producer)) {
            producers.push(producer.clone());
        }

        Arc::downgrade(&self.failure)
    }

    /// The producers the tracked messages were queued on.
    fn producers(&self) -> Vec<Producer> {
        self.producers.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Wait until the tracked messages are delivered, flushing the producers they were queued
    /// on, and return the first of them Kafka did not deliver.
    pub(crate) async fn deliver(&self) -> std::result::Result<(), Undelivered> {
        for producer in self.producers() {
            producer.flush_tracked().await.map_err(Undelivered::NotFlushed)?;
        }

        self.failure().map_or(Ok(()), |error| Err(Undelivered::Failed(error)))
    }

    /// The first delivery failure of a tracked message reported so far, if any.
    fn failure(&self) -> Option<Error> {
        self.failure
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .map(|(message, code)| Error::CouldNotPublishMessage { message, code })
    }
}

type FailureSlot = Arc<Mutex<Option<Error>>>;

/// A failure to return from the next flush, recorded when dropped: once its event is dispatched,
/// or when the dispatching task stops before.
struct Unrecorded {
    error: Option<Error>,
    failure: FailureSlot,
}

impl Drop for Unrecorded {
    fn drop(&mut self) {
        if let Some(error) = self.error.take() {
            record(&self.failure, error);
        }
    }
}

/// A failure taken by a flush. It is given back, ahead of any later failure, unless the flush
/// returns it, so a cancelled flush does not lose it.
pub(crate) struct TakenFailure {
    error: Option<Error>,
    failure: FailureSlot,
}

impl TakenFailure {
    fn take(failure: &FailureSlot, take: bool) -> Self {
        Self {
            error: if take {
                failure.lock().unwrap_or_else(PoisonError::into_inner).take()
            } else {
                None
            },
            failure: failure.clone(),
        }
    }

    pub(crate) fn error(&self) -> Option<&Error> {
        self.error.as_ref()
    }

    pub(crate) fn into_error(mut self) -> Option<Error> {
        self.error.take()
    }
}

impl Drop for TakenFailure {
    fn drop(&mut self) {
        if let Some(error) = self.error.take() {
            *self.failure.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
        }
    }
}

/// The messages each flush waits for. Every message belongs to the generation current when it
/// is sent, and a flush waits for the messages of the generations before the one it starts, so
/// messages sent while it waits do not keep it waiting.
#[derive(Default)]
struct Generations {
    current: u64,
    pending: BTreeMap<u64, usize>,
}

pub(crate) struct Deliveries {
    connection: String,
    report: Option<DeliveryReportCallback>,
    report_only_errors: bool,
    /// Whether the producer has a `transactional.id`, so it only publishes inside transactions.
    transactional: bool,
    failure: FailureSlot,
    events: Mutex<Option<mpsc::UnboundedSender<Item>>>,
    generations: Mutex<Generations>,
}

impl Deliveries {
    /// With `report_only_errors`, like the `delivery.report.only.error` option of librdkafka,
    /// successful deliveries are neither reported nor dispatched. librdkafka must still report
    /// them, so the producer can release what it attached to each message.
    ///
    /// The delivery failures of a `transactional` producer are not returned by a flush, as
    /// committing the transaction fails when one of its messages is not delivered.
    pub(crate) fn new(
        connection: &str,
        report: Option<DeliveryReportCallback>,
        report_only_errors: bool,
        transactional: bool,
    ) -> Self {
        Self {
            connection: connection.to_owned(),
            report,
            report_only_errors,
            transactional,
            failure: Arc::default(),
            events: Mutex::new(None),
            generations: Mutex::default(),
        }
    }

    /// Delivery events are only dispatched for messages published inside a Laravel application.
    ///
    /// The message is tracked by the given attempt, if any.
    pub(crate) fn opaque(
        &self,
        message: &Message,
        waiter: Option<oneshot::Sender<Result<()>>>,
        attempt: Option<Weak<HandlingAttemptFailure>>,
    ) -> Box<DeliveryOpaque> {
        let context = Context::current().filter(|_| self.start_dispatching());

        let generation = {
            let mut generations = self.generations.lock().unwrap_or_else(PoisonError::into_inner);
            let current = generations.current;
            *generations.pending.entry(current).or_default() += 1;
            current
        };

        Box::new(DeliveryOpaque {
            message_id: context.as_ref().and_then(|_| message.message_id().map(str::to_owned)),
            context,
            waiter,
            generation: Some(generation),
            attempt,
        })
    }

    pub(crate) fn not_sent(&self, generation: Option<u64>) {
        let Some(generation) = generation else {
            return;
        };

        let mut generations = self.generations.lock().unwrap_or_else(PoisonError::into_inner);

        if let Some(pending) = generations.pending.get_mut(&generation) {
            *pending -= 1;

            if *pending == 0 {
                generations.pending.remove(&generation);
            }
        }
    }

    /// Start a flush, returning the generation whose messages it waits for.
    pub(crate) fn begin_flush(&self) -> u64 {
        let mut generations = self.generations.lock().unwrap_or_else(PoisonError::into_inner);
        generations.current += 1;
        generations.current - 1
    }

    pub(crate) fn flushed(&self, generation: u64) -> bool {
        let generations = self.generations.lock().unwrap_or_else(PoisonError::into_inner);
        generations.pending.range(..=generation).next().is_none()
    }

    /// The task is started again when the runtime it ran on shut down.
    fn start_dispatching(&self) -> bool {
        let mut events = self.events.lock().unwrap_or_else(PoisonError::into_inner);

        if events.as_ref().is_some_and(|events| !events.is_closed()) {
            return true;
        }

        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return false;
        };

        let (sender, receiver) = mpsc::unbounded_channel();
        runtime.spawn(DISPATCHING.scope((), dispatch_events(receiver, self.failure.clone())));
        *events = Some(sender);

        true
    }

    /// The message stops being pending only once its events are queued and its sender is told,
    /// so a flush returning implies both.
    pub(crate) fn delivered(&self, result: &DeliveryResult<'_>, opaque: DeliveryOpaque) {
        let generation = opaque.generation;

        self.handle(result, opaque);
        self.not_sent(generation);
    }

    fn handle(&self, result: &DeliveryResult<'_>, opaque: DeliveryOpaque) {
        let DeliveryOpaque {
            message_id,
            context,
            waiter,
            generation,
            attempt,
        } = opaque;

        match result {
            Ok(message) => {
                match context {
                    Some(context) if !self.report_only_errors => {
                        let event = MessageDelivered {
                            topic: message.topic().to_owned(),
                            partition: message.partition(),
                            offset: message.offset(),
                            key: message.key().map(<[u8]>::to_vec),
                            message_identifier: message_id,
                            connection: self.connection.clone(),
                        };

                        self.queue(Item::Delivered(event, context));
                    }
                    Some(context) => {
                        self.queue(Item::Release(context));
                    }
                    None => {}
                }

                if !self.report_only_errors {
                    self.report(DeliveryReport {
                        topic: message.topic().to_owned(),
                        partition: message.partition(),
                        offset: message.offset(),
                        error: None,
                    });
                }

                if let Some(waiter) = waiter {
                    let _ = waiter.send(Ok(()));
                }
            }
            Err((error, message)) => {
                let error = Error::CouldNotPublishMessage {
                    message: format!("Delivery to [{}] failed: {error}", message.topic()),
                    code: error.rdkafka_error_code(),
                };
                let error_code = error.kafka_error_code().map(|code| code as i32);
                let error_text = error.to_string();

                self.report(DeliveryReport {
                    topic: message.topic().to_owned(),
                    partition: message.partition(),
                    offset: -1,
                    error: Some(error_text.clone()),
                });

                // A message sent synchronously reports its failure to its sender, once its event
                // is queued. Every other failure is returned by the next flush, except for the
                // messages published in a transaction, whose commit fails instead, including the
                // messages a transaction abort purged, and for messages sent directly through
                // the rdkafka producer, which only the delivery report callback receives.
                let purged = matches!(
                    error.kafka_error_code(),
                    Some(RDKafkaErrorCode::PurgeQueue | RDKafkaErrorCode::PurgeInflight)
                );

                // The failure of a message published while a consumer handles a message fails
                // that attempt instead, so it is not returned by a flush, which may run in
                // another task. When the attempt already ended, it is handled like any other.
                let attempt = attempt.and_then(|attempt| attempt.upgrade()).filter(|_| !purged);

                if let Some(attempt) = &attempt {
                    attempt.record(&error);
                }

                let recorded = generation.is_some() && !purged && !self.transactional && attempt.is_none();

                let (unrecorded, waiter) = match waiter {
                    Some(waiter) => (None, Some((waiter, error))),
                    None => (recorded.then_some(error), None),
                };

                let unrecorded = Unrecorded {
                    error: unrecorded,
                    failure: self.failure.clone(),
                };

                match context {
                    Some(context) => {
                        let event = MessageDeliveryFailed {
                            topic: message.topic().to_owned(),
                            partition: (message.partition() >= 0).then_some(message.partition()),
                            key: message.key().map(<[u8]>::to_vec),
                            payload: message.payload().map(<[u8]>::to_vec),
                            headers: headers(message),
                            error_code,
                            error: error_text,
                            message_identifier: message_id,
                            connection: self.connection.clone(),
                        };

                        self.queue(Item::Failed(Box::new((event, context, unrecorded))));
                    }
                    None => drop(unrecorded),
                }

                if let Some((waiter, error)) = waiter
                    && let Err(Err(error)) = waiter.send(Err(error))
                    && recorded
                {
                    self.record_failure(error);
                }
            }
        }
    }

    pub(crate) fn record_failure(&self, error: Error) {
        record(&self.failure, error);
    }

    /// Wait until the events of every delivery handled so far are dispatched. With `take`, the
    /// first failure recorded by then is returned, and later failures are left for the next call.
    ///
    /// A listener of delivery events does not wait, since events may be queued behind its own,
    /// so a listener flushing a producer gets no guarantee about the dispatch of its events.
    pub(crate) async fn settle(&self, take: bool) -> TakenFailure {
        if DISPATCHING.try_with(|()| ()).is_ok() {
            return TakenFailure::take(&self.failure, take);
        }

        let (sender, receiver) = oneshot::channel();

        if self.send(Item::Barrier(sender, take)).is_ok()
            && let Ok(taken) = receiver.await
        {
            return taken;
        }

        // The dispatching task stopped, recording the failures it held.
        TakenFailure::take(&self.failure, take)
    }

    fn report(&self, report: DeliveryReport) {
        if let Some(callback) = &self.report
            && std::panic::catch_unwind(AssertUnwindSafe(|| callback(&report))).is_err()
        {
            tracing::error!(target: "laravel_kafka", connection = self.connection, "The delivery report callback panicked");
        }
    }

    /// Queue an item for the dispatching task. When the task stopped, the item is dropped on
    /// another thread, since its context may hold the last reference to the application owning
    /// the producer, which must not be dropped on the polling thread. Dropping a failure records it.
    fn queue(&self, item: Item) {
        if let Err(item) = self.send(item) {
            std::thread::spawn(move || drop(item));
        }
    }

    /// Boxing the item would allocate for every delivery, to save a copy when the task stopped.
    #[allow(clippy::result_large_err)]
    fn send(&self, item: Item) -> std::result::Result<(), Item> {
        let events = self.events.lock().unwrap_or_else(PoisonError::into_inner);

        match events.as_ref() {
            Some(events) => events.send(item).map_err(|error| error.0),
            None => Err(item),
        }
    }
}

async fn dispatch_events(mut receiver: mpsc::UnboundedReceiver<Item>, failure: FailureSlot) {
    while let Some(item) = receiver.recv().await {
        match item {
            Item::Delivered(event, context) => dispatch(context, event).await,
            Item::Failed(failed) => {
                let (event, context, unrecorded) = *failed;
                dispatch(context, event).await;
                drop(unrecorded);
            }
            Item::Release(context) => drop(context),
            Item::Barrier(waiter, take) => {
                // A failure the flush does not receive is given back when dropped.
                let _ = waiter.send(TakenFailure::take(&failure, take));
            }
        }
    }
}

async fn dispatch<E: crate::events::Event + Clone>(context: Context, event: E) {
    let name = event.name();

    if AssertUnwindSafe(context.scope(crate::events::dispatch(event)))
        .catch_unwind()
        .await
        .is_err()
    {
        tracing::error!(target: "laravel_kafka", event = name, "A Kafka event listener panicked");
    }
}

fn record(failure: &FailureSlot, error: Error) {
    failure
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert(error);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_attempt_tracks_the_task_running_the_handler_only() {
        assert!(HandlingAttempt::current().is_none());

        let attempt = Arc::new(HandlingAttempt::default());

        attempt
            .run(async {
                assert!(HandlingAttempt::current().is_some());

                // Tasks the handler spawns are not part of the attempt.
                let spawned = tokio::spawn(async { HandlingAttempt::current().is_some() });
                assert!(!spawned.await.unwrap());
            })
            .await;

        assert!(HandlingAttempt::current().is_none());
    }

    #[test]
    fn the_attempt_keeps_the_first_delivery_failure() {
        let attempt = HandlingAttempt::default();
        assert!(attempt.failure().is_none());

        let failure = |message: &str| Error::CouldNotPublishMessage {
            message: message.into(),
            code: Some(RDKafkaErrorCode::TopicAuthorizationFailed),
        };

        attempt.failure.record(&failure("first"));
        attempt.failure.record(&failure("second"));

        match attempt.failure() {
            Some(Error::CouldNotPublishMessage { message, code }) => {
                assert_eq!(message, "first");
                assert_eq!(code, Some(RDKafkaErrorCode::TopicAuthorizationFailed));
            }
            failure => panic!("Unexpected failure: {failure:?}"),
        }
    }
}
