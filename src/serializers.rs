//! Message serializers and deserializers.

use async_trait::async_trait;
use serde_json::Value;

use crate::error::{Error, Result};
use crate::message::{ConsumerMessage, Message};

#[cfg(feature = "avro")]
pub mod avro;

/// A message encoded for Kafka.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Serialized {
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
}

/// Encodes the body and key of produced messages.
#[async_trait]
pub trait MessageSerializer: Send + Sync + 'static {
    async fn serialize(&self, message: &Message) -> Result<Serialized>;
}

/// Decodes the body and key of consumed messages.
///
/// The message given to the deserializer has its raw payload and key available through
/// [`ConsumerMessage::payload`] and [`ConsumerMessage::raw_key`]. Use
/// [`ConsumerMessage::decoded`] to return the message with the decoded body and key.
#[async_trait]
pub trait MessageDeserializer: Send + Sync + 'static {
    async fn deserialize(&self, message: ConsumerMessage) -> Result<ConsumerMessage>;
}

/// Encodes message bodies as JSON. This is the default serializer.
#[derive(Clone, Copy, Debug, Default)]
pub struct JsonSerializer;

#[async_trait]
impl MessageSerializer for JsonSerializer {
    async fn serialize(&self, message: &Message) -> Result<Serialized> {
        Ok(Serialized {
            key: message.key().map(encode_key),
            payload: Some(serde_json::to_vec(message.body())?),
        })
    }
}

/// Decodes message bodies from JSON. This is the default deserializer.
#[derive(Clone, Copy, Debug, Default)]
pub struct JsonDeserializer;

#[async_trait]
impl MessageDeserializer for JsonDeserializer {
    async fn deserialize(&self, message: ConsumerMessage) -> Result<ConsumerMessage> {
        let body = match message.payload() {
            Some(payload) => {
                serde_json::from_slice(payload).map_err(|error| Error::Deserialization(error.to_string()))?
            }
            None => Value::Null,
        };

        let key = message.key().cloned();

        Ok(message.decoded(body, key))
    }
}

/// Sends the body as is. String bodies are sent as their bytes, and other bodies as JSON.
#[derive(Clone, Copy, Debug, Default)]
pub struct RawSerializer;

#[async_trait]
impl MessageSerializer for RawSerializer {
    async fn serialize(&self, message: &Message) -> Result<Serialized> {
        let payload = match message.body() {
            Value::Null => None,
            Value::String(body) => Some(body.as_bytes().to_vec()),
            body => Some(serde_json::to_vec(body)?),
        };

        Ok(Serialized {
            key: message.key().map(encode_key),
            payload,
        })
    }
}

/// Exposes the payload as a string body, without decoding it.
#[derive(Clone, Copy, Debug, Default)]
pub struct RawDeserializer;

#[async_trait]
impl MessageDeserializer for RawDeserializer {
    async fn deserialize(&self, message: ConsumerMessage) -> Result<ConsumerMessage> {
        let body = message
            .payload()
            .map(|payload| Value::String(String::from_utf8_lossy(payload).into_owned()))
            .unwrap_or(Value::Null);
        let key = message.key().cloned();

        Ok(message.decoded(body, key))
    }
}

/// String keys are sent as is, like the PHP package does. Other keys are encoded as JSON.
pub(crate) fn encode_key(key: &Value) -> Vec<u8> {
    match key {
        Value::String(key) => key.as_bytes().to_vec(),
        key => key.to_string().into_bytes(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn the_json_serializer_encodes_the_body() {
        let message = Message::create("topic")
            .with_key("key")
            .with_body(serde_json::json!({"id": 1}));
        let serialized = JsonSerializer.serialize(&message).await.unwrap();

        assert_eq!(serialized.payload.unwrap(), br#"{"id":1}"#);
        assert_eq!(serialized.key.unwrap(), b"key");
    }

    #[tokio::test]
    async fn the_json_deserializer_decodes_the_body() {
        let message = ConsumerMessage::new("topic").with_payload(br#"{"id":1}"#.to_vec());
        let message = JsonDeserializer.deserialize(message).await.unwrap();

        assert_eq!(message.body(), &json!({"id": 1}));
    }

    #[tokio::test]
    async fn the_json_deserializer_fails_on_invalid_json() {
        let message = ConsumerMessage::new("topic").with_payload(b"not json".to_vec());

        assert!(matches!(
            JsonDeserializer.deserialize(message).await,
            Err(Error::Deserialization(_))
        ));
    }
}
