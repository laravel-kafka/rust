use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use crate::connection::Connection;
use crate::error::Result;
use crate::message::Message;
use crate::serializers::MessageSerializer;
use crate::support::Conditionable;

type Change = Box<dyn FnOnce(Message) -> Message + Send>;

/// A message to publish. Create one with [`crate::publish()`] or
/// [`Connection::publish`](crate::Connection::publish).
///
/// Changes are recorded and applied, in order, to the message when it is sent, so they are kept
/// when the message is replaced with [`PendingMessage::with_message`], whether they were made
/// before or after.
///
/// ```no_run
/// use laravel_kafka as kafka;
/// use serde_json::json;
///
/// # async fn run() -> laravel_kafka::Result<()> {
/// kafka::publish("orders")
///     .with_key("order-1")
///     .with_headers([("x-source", "checkout")])
///     .with_body(json!({"id": 1, "total": 99.9}))
///     .send()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct PendingMessage {
    connection: Connection,
    topic: Option<String>,
    sync: bool,
    message: Option<Message>,
    changes: Vec<Change>,
    serializer: Option<Arc<dyn MessageSerializer>>,
}

impl Conditionable for PendingMessage {}

impl PendingMessage {
    pub(crate) fn new(connection: Connection, topic: Option<String>, sync: bool) -> Self {
        Self {
            connection,
            topic,
            sync,
            message: None,
            changes: Vec::new(),
            serializer: None,
        }
    }

    fn change(mut self, change: impl FnOnce(Message) -> Message + Send + 'static) -> Self {
        self.changes.push(Box::new(change));
        self
    }

    /// Set the topic the message is published to.
    pub fn on_topic(self, topic: impl Into<String>) -> Self {
        let topic = topic.into();
        self.change(move |message| message.on_topic(topic))
    }

    /// Set the message key.
    pub fn with_key(self, key: impl Into<Value>) -> Self {
        let key = key.into();
        self.change(move |message| message.with_key(key))
    }

    /// Set the message body. Anything serializable can be used as the body.
    pub fn with_body(self, body: impl Serialize) -> Self {
        let body = serde_json::to_value(body).unwrap_or(Value::Null);
        self.change(move |message| message.with_body(body))
    }

    /// Replace the message headers. The message id is kept, unless the headers contain one.
    pub fn with_headers<I, K, V>(self, headers: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: ToString,
    {
        let headers: Vec<(String, String)> = headers
            .into_iter()
            .map(|(key, value)| (key.into(), value.to_string()))
            .collect();
        self.change(move |message| message.with_headers(headers))
    }

    /// Set a single message header.
    pub fn with_header(self, key: impl Into<String>, value: impl ToString) -> Self {
        let (key, value) = (key.into(), value.to_string());
        self.change(move |message| message.with_header(key, value))
    }

    /// Use the given message, applying the changes made through this pending message to it.
    pub fn with_message(mut self, message: Message) -> Self {
        self.message = Some(message);
        self
    }

    /// Serialize this message with the given serializer instead of the serializer of the connection.
    pub fn using_serializer(mut self, serializer: impl MessageSerializer) -> Self {
        self.serializer = Some(Arc::new(serializer));
        self
    }

    /// The message that is published, with every change applied.
    pub fn message(self) -> Message {
        self.into_parts().1
    }

    fn into_parts(self) -> (Self, Message) {
        let mut pending = self;
        let mut message = pending.message.take().unwrap_or_default();

        for change in std::mem::take(&mut pending.changes) {
            message = change(message);
        }

        // The topic given to `publish` is used when the message has no topic of its own.
        if let Some(topic) = &pending.topic {
            message.set_topic_if_missing(topic);
        }

        (pending, message)
    }

    /// Send the message. A message started with [`crate::publish()`] is queued on the producer
    /// of the connection and delivered in the background. One started with
    /// [`crate::publish_sync()`] is flushed right away, so this waits for its delivery.
    pub async fn send(self) -> Result<()> {
        let (pending, message) = self.into_parts();
        let producer = pending.connection.producer()?;

        if pending.sync {
            producer.produce_sync(message, pending.serializer).await
        } else {
            producer.produce(message, pending.serializer).await
        }
    }
}
