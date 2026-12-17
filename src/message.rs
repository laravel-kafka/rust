//! Messages produced to and consumed from Kafka.

use indexmap::IndexMap;
use rdkafka::Message as _;
use rdkafka::message::{BorrowedMessage, Headers as _, OwnedHeaders};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::error::{Error, Result};

/// Message headers. Header values are stored as strings.
pub type Headers = IndexMap<String, String>;

/// Build [`Headers`] from key and value pairs.
///
/// ```
/// let headers = laravel_kafka::headers! { "x-trace-id" => "abc", "attempt" => 1 };
///
/// assert_eq!(headers["attempt"], "1");
/// ```
#[macro_export]
macro_rules! headers {
    () => { $crate::Headers::new() };
    ($($key:expr => $value:expr),+ $(,)?) => {{
        let mut headers = $crate::Headers::new();
        $(headers.insert(::std::string::ToString::to_string(&$key), ::std::string::ToString::to_string(&$value));)+
        headers
    }};
}

/// A message to be published to Kafka.
///
/// Every message gets an id when it is created, stored in the header named by
/// [`KafkaConfig::message_id_key`](crate::KafkaConfig::message_id_key). The id stays the same
/// for the whole life of the message, and it is the one sent to Kafka.
///
/// ```
/// use laravel_kafka::Message;
/// use serde_json::json;
///
/// let message = Message::new()
///     .on_topic("orders")
///     .with_key("order-1")
///     .with_header("x-source", "checkout")
///     .with_body(json!({"id": 1, "total": 99.9}));
///
/// assert_eq!(message.body(), &json!({"id": 1, "total": 99.9}));
/// assert!(message.message_id().is_some());
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct Message {
    topic_name: Option<String>,
    partition: Option<i32>,
    headers: Headers,
    body: Value,
    key: Option<Value>,
    id_key: String,
}

impl Default for Message {
    fn default() -> Self {
        Self::new()
    }
}

impl Message {
    /// Create a new message, published to an unassigned partition.
    pub fn new() -> Self {
        let id_key = crate::facade::message_id_key();
        let mut headers = Headers::new();
        headers.insert(id_key.clone(), uuid::Uuid::new_v4().to_string());

        Self {
            topic_name: None,
            partition: None,
            headers,
            body: Value::Object(Map::new()),
            key: None,
            id_key,
        }
    }

    /// Create a new message for the given topic.
    pub fn create(topic_name: impl Into<String>) -> Self {
        Self::new().on_topic(topic_name)
    }

    /// Set the topic.
    pub fn on_topic(mut self, topic: impl Into<String>) -> Self {
        self.topic_name = Some(topic.into());
        self
    }

    /// Set the partition. Without one, the partitioner chooses it.
    pub fn on_partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Set the message body. Anything serializable can be used as the body.
    pub fn with_body(mut self, body: impl Serialize) -> Self {
        self.body = serde_json::to_value(body).unwrap_or(Value::Null);
        self
    }

    /// Replace the message headers. The message id is kept, unless the headers contain one.
    pub fn with_headers<K, V>(mut self, headers: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: ToString,
    {
        let id = self.headers.shift_remove(&self.id_key);

        self.headers = headers
            .into_iter()
            .map(|(key, value)| (key.into(), value.to_string()))
            .collect();

        if let Some(id) = id {
            self.headers.entry(self.id_key.clone()).or_insert(id);
        }

        self
    }

    /// Set a header.
    pub fn with_header(mut self, key: impl Into<String>, value: impl ToString) -> Self {
        self.headers.insert(key.into(), value.to_string());
        self
    }

    /// Set the Kafka message key.
    pub fn with_key(mut self, key: impl Into<Value>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn topic_name(&self) -> Option<&str> {
        self.topic_name.as_deref()
    }

    pub fn partition(&self) -> Option<i32> {
        self.partition
    }

    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    pub fn header(&self, key: &str) -> Option<&str> {
        self.headers.get(key).map(String::as_str)
    }

    pub fn body(&self) -> &Value {
        &self.body
    }

    /// Deserialize the message body into the given type.
    pub fn body_as<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_value(self.body.clone()).map_err(|error| Error::Deserialization(error.to_string()))
    }

    pub fn key(&self) -> Option<&Value> {
        self.key.as_ref()
    }

    /// The message key, when it is a string.
    pub fn key_str(&self) -> Option<&str> {
        self.key.as_ref().and_then(Value::as_str)
    }

    /// The id of the message, generated when it was created.
    pub fn message_id(&self) -> Option<&str> {
        self.header(&self.id_key)
    }

    /// The name of the header holding the message id.
    pub fn message_id_key(&self) -> &str {
        &self.id_key
    }

    pub(crate) fn set_topic_if_missing(&mut self, topic: &str) {
        if self.topic_name.is_none() && !topic.is_empty() {
            self.topic_name = Some(topic.to_owned());
        }
    }

    /// The array representation of the message used by the PHP package: payload, key and headers.
    pub fn to_array(&self) -> Value {
        serde_json::json!({
            "payload": self.body,
            "key": self.key,
            "headers": self.headers,
        })
    }
}

/// A message consumed from Kafka.
#[derive(Clone, Debug, PartialEq, Serialize, serde::Deserialize)]
pub struct ConsumerMessage {
    topic_name: String,
    partition: i32,
    headers: Headers,
    body: Value,
    key: Option<Value>,
    offset: i64,
    timestamp: Option<i64>,
    payload: Option<Vec<u8>>,
    raw_key: Option<Vec<u8>>,
    #[serde(default = "first_attempt")]
    attempts: u32,
}

fn first_attempt() -> u32 {
    1
}

impl ConsumerMessage {
    /// Create a message, useful to fake consumed messages in tests.
    ///
    /// ```
    /// use laravel_kafka::ConsumerMessage;
    /// use serde_json::json;
    ///
    /// let message = ConsumerMessage::new("orders")
    ///     .with_body(json!({"id": 1}))
    ///     .with_key("order-1")
    ///     .with_offset(10);
    /// ```
    pub fn new(topic_name: impl Into<String>) -> Self {
        Self {
            topic_name: topic_name.into(),
            partition: 0,
            headers: Headers::new(),
            body: Value::Null,
            key: None,
            offset: 0,
            timestamp: None,
            payload: None,
            raw_key: None,
            attempts: 1,
        }
    }

    pub fn with_partition(mut self, partition: i32) -> Self {
        self.partition = partition;
        self
    }

    pub fn with_headers<K, V>(mut self, headers: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: ToString,
    {
        self.headers = headers
            .into_iter()
            .map(|(key, value)| (key.into(), value.to_string()))
            .collect();
        self
    }

    pub fn with_header(mut self, key: impl Into<String>, value: impl ToString) -> Self {
        self.headers.insert(key.into(), value.to_string());
        self
    }

    /// Set the decoded body.
    pub fn with_body(mut self, body: impl Serialize) -> Self {
        self.body = serde_json::to_value(body).unwrap_or(Value::Null);
        self
    }

    /// Set the decoded key.
    pub fn with_key(mut self, key: impl Into<Value>) -> Self {
        let key = key.into();
        self.raw_key = key.as_str().map(|key| key.as_bytes().to_vec());
        self.key = Some(key);
        self
    }

    pub fn with_offset(mut self, offset: i64) -> Self {
        self.offset = offset;
        self
    }

    pub fn with_timestamp(mut self, timestamp: i64) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// Set the raw payload, as received from Kafka.
    pub fn with_payload(mut self, payload: impl Into<Vec<u8>>) -> Self {
        self.payload = Some(payload.into());
        self
    }

    /// Set the number of the attempt handling the message.
    pub fn with_attempts(mut self, attempts: u32) -> Self {
        self.attempts = attempts.max(1);
        self
    }

    /// How many times the handler was called with this message, counting this call. It is 1
    /// unless failed messages are retried, see
    /// [`ConsumerBuilder::retry_failed_messages`](crate::ConsumerBuilder::retry_failed_messages).
    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Set the raw key, as received from Kafka.
    pub fn with_raw_key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.raw_key = Some(key.into());
        self
    }

    pub fn topic_name(&self) -> &str {
        &self.topic_name
    }

    pub fn partition(&self) -> i32 {
        self.partition
    }

    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    pub fn header(&self, key: &str) -> Option<&str> {
        self.headers.get(key).map(String::as_str)
    }

    /// The body, decoded by the deserializer.
    pub fn body(&self) -> &Value {
        &self.body
    }

    /// Deserialize the body into the given type.
    ///
    /// ```
    /// use laravel_kafka::ConsumerMessage;
    /// use serde::Deserialize;
    /// use serde_json::json;
    ///
    /// #[derive(Deserialize)]
    /// struct Order { id: u64 }
    ///
    /// let message = ConsumerMessage::new("orders").with_body(json!({"id": 1}));
    /// let order: Order = message.body_as().unwrap();
    ///
    /// assert_eq!(order.id, 1);
    /// ```
    pub fn body_as<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_value(self.body.clone()).map_err(|error| Error::Deserialization(error.to_string()))
    }

    /// The key, decoded by the deserializer.
    pub fn key(&self) -> Option<&Value> {
        self.key.as_ref()
    }

    /// The key, when it is a string.
    pub fn key_str(&self) -> Option<&str> {
        self.key.as_ref().and_then(Value::as_str)
    }

    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// The message timestamp, in milliseconds since the epoch.
    pub fn timestamp(&self) -> Option<i64> {
        self.timestamp
    }

    /// The raw payload, as received from Kafka.
    pub fn payload(&self) -> Option<&[u8]> {
        self.payload.as_deref()
    }

    /// The raw key, as received from Kafka.
    pub fn raw_key(&self) -> Option<&[u8]> {
        self.raw_key.as_deref()
    }

    /// The message identifier. Messages without one get a new identifier when consumed, by a
    /// real consumer or a faked one.
    pub fn message_identifier(&self, message_id_key: &str) -> Result<&str> {
        self.header(message_id_key).ok_or(Error::MessageIdNotSet)
    }

    /// Replace the decoded body and key. Used by deserializers.
    pub fn decoded(mut self, body: Value, key: Option<Value>) -> Self {
        self.body = body;
        self.key = key;
        self
    }

    pub(crate) fn from_kafka(message: &BorrowedMessage<'_>, message_id_key: &str) -> Self {
        let mut headers = Headers::new();

        if let Some(kafka_headers) = message.headers() {
            for header in kafka_headers.iter() {
                if let Some(value) = header.value {
                    headers.insert(header.key.to_owned(), String::from_utf8_lossy(value).into_owned());
                }
            }
        }

        if !headers.contains_key(message_id_key) {
            headers.insert(message_id_key.to_owned(), uuid::Uuid::new_v4().to_string());
        }

        let raw_key = message.key().map(<[u8]>::to_vec);

        Self {
            topic_name: message.topic().to_owned(),
            partition: message.partition(),
            headers,
            body: Value::Null,
            key: raw_key
                .as_ref()
                .map(|key| Value::String(String::from_utf8_lossy(key).into_owned())),
            offset: message.offset(),
            timestamp: message.timestamp().to_millis(),
            payload: message.payload().map(<[u8]>::to_vec),
            raw_key,
            attempts: 1,
        }
    }
}

pub(crate) fn owned_headers(headers: &Headers) -> OwnedHeaders {
    headers.iter().fold(
        OwnedHeaders::new_with_capacity(headers.len()),
        |kafka_headers, (key, value)| {
            kafka_headers.insert(rdkafka::message::Header {
                key,
                value: Some(value.as_bytes()),
            })
        },
    )
}

/// The offset of a topic partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Offset {
    /// Start consuming from the beginning of the partition.
    Beginning,
    /// Start consuming from the end of the partition.
    End,
    /// Start consuming from the stored offset.
    Stored,
    /// No offset.
    Invalid,
    /// A specific offset.
    Offset(i64),
    /// A position relative to the end of the partition.
    OffsetTail(i64),
}

impl From<Offset> for rdkafka::Offset {
    fn from(offset: Offset) -> Self {
        match offset {
            Offset::Beginning => rdkafka::Offset::Beginning,
            Offset::End => rdkafka::Offset::End,
            Offset::Stored => rdkafka::Offset::Stored,
            Offset::Invalid => rdkafka::Offset::Invalid,
            Offset::Offset(offset) => rdkafka::Offset::Offset(offset),
            Offset::OffsetTail(offset) => rdkafka::Offset::OffsetTail(offset),
        }
    }
}

impl From<rdkafka::Offset> for Offset {
    fn from(offset: rdkafka::Offset) -> Self {
        match offset {
            rdkafka::Offset::Beginning => Offset::Beginning,
            rdkafka::Offset::End => Offset::End,
            rdkafka::Offset::Stored => Offset::Stored,
            rdkafka::Offset::Invalid => Offset::Invalid,
            rdkafka::Offset::Offset(offset) => Offset::Offset(offset),
            rdkafka::Offset::OffsetTail(offset) => Offset::OffsetTail(offset),
        }
    }
}

/// A topic partition, optionally with an offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicPartition {
    topic: String,
    partition: i32,
    offset: Offset,
}

impl TopicPartition {
    pub fn new(topic: impl Into<String>, partition: i32) -> Self {
        Self {
            topic: topic.into(),
            partition,
            offset: Offset::Invalid,
        }
    }

    pub fn with_offset(mut self, offset: Offset) -> Self {
        self.offset = offset;
        self
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn partition(&self) -> i32 {
        self.partition
    }

    pub fn offset(&self) -> Offset {
        self.offset
    }

    pub(crate) fn list_from(tpl: &rdkafka::TopicPartitionList) -> Vec<TopicPartition> {
        tpl.elements()
            .iter()
            .map(|element| {
                TopicPartition::new(element.topic(), element.partition()).with_offset(element.offset().into())
            })
            .collect()
    }

    pub(crate) fn to_list(partitions: &[TopicPartition]) -> Result<rdkafka::TopicPartitionList> {
        let mut tpl = rdkafka::TopicPartitionList::with_capacity(partitions.len());

        for partition in partitions {
            tpl.add_partition_offset(&partition.topic, partition.partition, partition.offset.into())?;
        }

        Ok(tpl)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn messages_get_an_id_when_they_are_created() {
        let message = Message::new();
        let id = message.message_id().unwrap().to_owned();

        assert_eq!(message.header(crate::config::DEFAULT_MESSAGE_ID_KEY), Some(id.as_str()));
        assert_ne!(Message::new().message_id(), Some(id.as_str()));

        let message = message.with_headers([("x-source", "checkout")]);
        assert_eq!(message.message_id(), Some(id.as_str()));
        assert_eq!(message.header("x-source"), Some("checkout"));

        let message = message.with_headers([(crate::config::DEFAULT_MESSAGE_ID_KEY, "given")]);
        assert_eq!(message.message_id(), Some("given"));
    }

    #[test]
    fn the_headers_macro_builds_string_headers() {
        let headers = headers! { "a" => "b", "attempt" => 2 };

        assert_eq!(headers.get("attempt").unwrap(), "2");
        assert_eq!(headers.len(), 2);
    }

    #[test]
    fn consumer_messages_deserialize_bodies() {
        #[derive(serde::Deserialize)]
        struct Order {
            id: u64,
        }

        let message = ConsumerMessage::new("orders").with_body(json!({"id": 10}));

        assert_eq!(message.body_as::<Order>().unwrap().id, 10);
    }
}
