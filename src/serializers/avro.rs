//! Avro serialization with a Confluent compatible schema registry.
//!
//! Messages are encoded with the Confluent wire format: a zero magic byte, the schema id as a
//! big endian 32 bit integer, and the Avro encoded datum.
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use laravel_kafka as kafka;
//! use laravel_kafka::serializers::avro::{AvroDeserializer, AvroSchemaRegistry, AvroSerializer, CachedSchemaRegistry, KafkaAvroSchema};
//!
//! # async fn run() -> laravel_kafka::Result<()> {
//! let mut registry = AvroSchemaRegistry::new(CachedSchemaRegistry::new("http://localhost:8081"));
//! registry.add_body_schema_mapping_for_topic("orders", KafkaAvroSchema::new("orders-value"));
//! registry.add_key_schema_mapping_for_topic("orders", KafkaAvroSchema::new("orders-key").with_version(1));
//! let registry = Arc::new(registry);
//!
//! kafka::publish()
//!     .on_topic("orders")
//!     .using_serializer(AvroSerializer::new(registry.clone()))
//!     .with_kafka_key("order-1")
//!     .with_body_key("id", 1)
//!     .send()
//!     .await?;
//!
//! let consumer = kafka::consumer(["orders"])
//!     .using_deserializer(AvroDeserializer::new(registry))
//!     .build()?;
//! # Ok(())
//! # }
//! ```

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// The `apache-avro` crate, re-exported to build schemas without depending on it directly.
pub use apache_avro;
use apache_avro::Schema;
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::types::Value as AvroValue;
use apache_avro::writer::datum::GenericDatumWriter;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;

use crate::error::{Error, Result};
use crate::message::{ConsumerMessage, Message};
use crate::serializers::{MessageDeserializer, MessageSerializer, Serialized, encode_key};

const MAGIC_BYTE: u8 = 0;

/// A schema registered in the schema registry.
#[derive(Clone, Debug)]
pub struct RegisteredSchema {
    pub id: u32,
    pub version: Option<i32>,
    pub schema: Arc<Schema>,
}

/// A schema registry client.
#[async_trait]
pub trait SchemaRegistry: Send + Sync + 'static {
    /// The latest version of the subject.
    async fn latest_version(&self, subject: &str) -> Result<RegisteredSchema>;

    /// The given version of the subject.
    async fn schema_for_subject_and_version(&self, subject: &str, version: i32) -> Result<RegisteredSchema>;

    /// The schema with the given id.
    async fn schema_for_id(&self, id: u32) -> Result<Arc<Schema>>;
}

#[derive(Deserialize)]
struct SubjectVersionResponse {
    id: u32,
    version: Option<i32>,
    schema: String,
}

#[derive(Deserialize)]
struct SchemaResponse {
    schema: String,
}

/// A client for the Confluent schema registry REST API, caching schemas by id and version.
pub struct CachedSchemaRegistry {
    base_url: String,
    client: reqwest::Client,
    basic_auth: Option<(String, String)>,
    by_id: RwLock<HashMap<u32, Arc<Schema>>>,
    by_version: RwLock<HashMap<(String, i32), RegisteredSchema>>,
}

impl CachedSchemaRegistry {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            client: reqwest::Client::new(),
            basic_auth: None,
            by_id: RwLock::new(HashMap::new()),
            by_version: RwLock::new(HashMap::new()),
        }
    }

    /// Authenticate with HTTP basic authentication.
    pub fn with_basic_auth(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.basic_auth = Some((username.into(), password.into()));
        self
    }

    /// Use the given HTTP client.
    pub fn with_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let mut request = self
            .client
            .get(format!("{}{path}", self.base_url))
            .header("Accept", "application/vnd.schemaregistry.v1+json");

        if let Some((username, password)) = &self.basic_auth {
            request = request.basic_auth(username, Some(password));
        }

        let response = request.send().await.map_err(registry_error)?;
        let status = response.status();

        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(Error::SchemaRegistry(format!(
                "The schema registry returned [{status}] for [{path}]: {body}"
            )));
        }

        response.json().await.map_err(registry_error)
    }

    async fn subject_version(&self, subject: &str, version: &str) -> Result<RegisteredSchema> {
        let response: SubjectVersionResponse = self
            .get(&format!("/subjects/{}/versions/{version}", encode_path(subject)))
            .await?;
        let schema = Arc::new(parse_schema(&response.schema)?);

        self.by_id
            .write()
            .expect("the schema cache lock is poisoned")
            .insert(response.id, schema.clone());

        Ok(RegisteredSchema {
            id: response.id,
            version: response.version,
            schema,
        })
    }
}

#[async_trait]
impl SchemaRegistry for CachedSchemaRegistry {
    async fn latest_version(&self, subject: &str) -> Result<RegisteredSchema> {
        self.subject_version(subject, "latest").await
    }

    async fn schema_for_subject_and_version(&self, subject: &str, version: i32) -> Result<RegisteredSchema> {
        let key = (subject.to_owned(), version);

        if let Some(schema) = self
            .by_version
            .read()
            .expect("the schema cache lock is poisoned")
            .get(&key)
        {
            return Ok(schema.clone());
        }

        let schema = self.subject_version(subject, &version.to_string()).await?;
        self.by_version
            .write()
            .expect("the schema cache lock is poisoned")
            .insert(key, schema.clone());

        Ok(schema)
    }

    async fn schema_for_id(&self, id: u32) -> Result<Arc<Schema>> {
        if let Some(schema) = self.by_id.read().expect("the schema cache lock is poisoned").get(&id) {
            return Ok(schema.clone());
        }

        let response: SchemaResponse = self.get(&format!("/schemas/ids/{id}")).await?;
        let schema = Arc::new(parse_schema(&response.schema)?);
        self.by_id
            .write()
            .expect("the schema cache lock is poisoned")
            .insert(id, schema.clone());

        Ok(schema)
    }
}

fn registry_error(error: reqwest::Error) -> Error {
    Error::SchemaRegistry(error.to_string())
}

fn encode_path(segment: &str) -> String {
    segment
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (byte as char).to_string(),
            byte => format!("%{byte:02X}"),
        })
        .collect()
}

fn parse_schema(definition: &str) -> Result<Schema> {
    Schema::parse_str(definition).map_err(|error| Error::SchemaRegistry(format!("Invalid Avro schema: {error}")))
}

/// The version of a schema subject.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SchemaVersion {
    #[default]
    Latest,
    Version(i32),
}

/// A schema subject used to encode the body or the key of the messages of a topic.
#[derive(Clone, Debug)]
pub struct KafkaAvroSchema {
    name: String,
    version: SchemaVersion,
    definition: Option<RegisteredSchema>,
}

impl KafkaAvroSchema {
    /// The latest version of the given subject.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            version: SchemaVersion::Latest,
            definition: None,
        }
    }

    pub fn with_version(mut self, version: i32) -> Self {
        self.version = SchemaVersion::Version(version);
        self
    }

    /// Use the given schema definition instead of loading it from the registry.
    pub fn with_definition(mut self, id: u32, schema: Schema) -> Self {
        self.definition = Some(RegisteredSchema {
            id,
            version: None,
            schema: Arc::new(schema),
        });
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn version(&self) -> SchemaVersion {
        self.version
    }

    pub fn definition(&self) -> Option<&RegisteredSchema> {
        self.definition.as_ref()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Part {
    Body,
    Key,
}

impl Part {
    fn as_str(&self) -> &'static str {
        match self {
            Part::Body => "body",
            Part::Key => "key",
        }
    }
}

/// Maps topics to the schemas of their message bodies and keys.
pub struct AvroSchemaRegistry {
    registry: Arc<dyn SchemaRegistry>,
    mapping: RwLock<HashMap<(Part, String), KafkaAvroSchema>>,
}

impl AvroSchemaRegistry {
    pub fn new(registry: impl SchemaRegistry) -> Self {
        Self::shared(Arc::new(registry))
    }

    pub fn shared(registry: Arc<dyn SchemaRegistry>) -> Self {
        Self {
            registry,
            mapping: RwLock::new(HashMap::new()),
        }
    }

    pub fn add_body_schema_mapping_for_topic(&mut self, topic: impl Into<String>, schema: KafkaAvroSchema) {
        self.mapping
            .get_mut()
            .expect("the schema mapping lock is poisoned")
            .insert((Part::Body, topic.into()), schema);
    }

    pub fn add_key_schema_mapping_for_topic(&mut self, topic: impl Into<String>, schema: KafkaAvroSchema) {
        self.mapping
            .get_mut()
            .expect("the schema mapping lock is poisoned")
            .insert((Part::Key, topic.into()), schema);
    }

    pub fn has_body_schema_for_topic(&self, topic: &str) -> bool {
        self.has_schema(Part::Body, topic)
    }

    pub fn has_key_schema_for_topic(&self, topic: &str) -> bool {
        self.has_schema(Part::Key, topic)
    }

    /// The body schema of the topic, loaded from the registry the first time it is used.
    pub async fn get_body_schema_for_topic(&self, topic: &str) -> Result<RegisteredSchema> {
        self.schema(Part::Body, topic).await
    }

    /// The key schema of the topic, loaded from the registry the first time it is used.
    pub async fn get_key_schema_for_topic(&self, topic: &str) -> Result<RegisteredSchema> {
        self.schema(Part::Key, topic).await
    }

    /// The schema with the given id, used to decode messages.
    pub async fn schema_for_id(&self, id: u32) -> Result<Arc<Schema>> {
        self.registry.schema_for_id(id).await
    }

    fn has_schema(&self, part: Part, topic: &str) -> bool {
        self.mapping
            .read()
            .expect("the schema mapping lock is poisoned")
            .contains_key(&(part, topic.to_owned()))
    }

    async fn schema(&self, part: Part, topic: &str) -> Result<RegisteredSchema> {
        let key = (part, topic.to_owned());

        let schema = self
            .mapping
            .read()
            .expect("the schema mapping lock is poisoned")
            .get(&key)
            .cloned()
            .ok_or_else(|| {
                Error::SchemaRegistry(format!(
                    "There is no {} avro schema defined for the topic {topic}",
                    part.as_str()
                ))
            })?;

        if let Some(definition) = schema.definition {
            return Ok(definition);
        }

        let definition = match schema.version {
            SchemaVersion::Latest => self.registry.latest_version(&schema.name).await?,
            SchemaVersion::Version(version) => {
                self.registry
                    .schema_for_subject_and_version(&schema.name, version)
                    .await?
            }
        };

        if let Some(mapped) = self
            .mapping
            .write()
            .expect("the schema mapping lock is poisoned")
            .get_mut(&key)
        {
            mapped.definition = Some(definition.clone());
        }

        Ok(definition)
    }
}

/// Encodes a JSON value with the given schema, in the Confluent wire format.
pub fn encode(value: &Value, schema: &RegisteredSchema) -> Result<Vec<u8>> {
    let avro = AvroValue::try_from(value.clone())
        .and_then(|avro| avro.resolve(&schema.schema))
        .map_err(|error| Error::Serialization(format!("The value does not match the Avro schema: {error}")))?;

    let datum = GenericDatumWriter::builder(&schema.schema)
        .build()
        .and_then(|writer| writer.write_value_to_vec(avro))
        .map_err(|error| Error::Serialization(error.to_string()))?;

    let mut encoded = Vec::with_capacity(datum.len() + 5);
    encoded.push(MAGIC_BYTE);
    encoded.extend_from_slice(&schema.id.to_be_bytes());
    encoded.extend_from_slice(&datum);

    Ok(encoded)
}

/// Decodes a value encoded in the Confluent wire format.
pub async fn decode(bytes: &[u8], registry: &AvroSchemaRegistry, reader_schema: Option<&Schema>) -> Result<Value> {
    if bytes.len() < 5 || bytes[0] != MAGIC_BYTE {
        return Err(Error::Deserialization(
            "The message is not encoded with the Confluent wire format.".into(),
        ));
    }

    let id = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
    let writer_schema = registry.schema_for_id(id).await?;

    let reader = GenericDatumReader::builder(&writer_schema)
        .maybe_reader_schema(reader_schema)
        .build()
        .map_err(|error| Error::Deserialization(error.to_string()))?;

    let value = reader
        .read_value(&mut &bytes[5..])
        .map_err(|error| Error::Deserialization(error.to_string()))?;

    Value::try_from(value).map_err(|error| Error::Deserialization(error.to_string()))
}

/// Encodes message bodies and keys with the Avro schemas mapped to their topic. Bodies of
/// topics without a schema are encoded as JSON, and keys without a schema are sent as is.
pub struct AvroSerializer {
    registry: Arc<AvroSchemaRegistry>,
}

impl AvroSerializer {
    pub fn new(registry: Arc<AvroSchemaRegistry>) -> Self {
        Self { registry }
    }

    pub fn registry(&self) -> &Arc<AvroSchemaRegistry> {
        &self.registry
    }
}

#[async_trait]
impl MessageSerializer for AvroSerializer {
    async fn serialize(&self, message: &Message) -> Result<Serialized> {
        let topic = message.topic_name().unwrap_or_default();

        let payload = match message.body() {
            Value::Null => None,
            body if self.registry.has_body_schema_for_topic(topic) => {
                Some(encode(body, &self.registry.get_body_schema_for_topic(topic).await?)?)
            }
            body => Some(serde_json::to_vec(body)?),
        };

        let key = match message.key() {
            None => None,
            Some(key) if self.registry.has_key_schema_for_topic(topic) => {
                Some(encode(key, &self.registry.get_key_schema_for_topic(topic).await?)?)
            }
            Some(key) => Some(encode_key(key)),
        };

        Ok(Serialized { key, payload })
    }
}

/// Decodes message bodies and keys with the Avro schemas mapped to their topic. Messages of
/// topics without a schema keep their raw payload as a string body.
pub struct AvroDeserializer {
    registry: Arc<AvroSchemaRegistry>,
}

impl AvroDeserializer {
    pub fn new(registry: Arc<AvroSchemaRegistry>) -> Self {
        Self { registry }
    }

    pub fn registry(&self) -> &Arc<AvroSchemaRegistry> {
        &self.registry
    }
}

#[async_trait]
impl MessageDeserializer for AvroDeserializer {
    async fn deserialize(&self, message: ConsumerMessage) -> Result<ConsumerMessage> {
        let topic = message.topic_name().to_owned();

        let body = match message.payload() {
            None => Value::Null,
            Some(payload) if self.registry.has_body_schema_for_topic(&topic) => {
                let schema = self.registry.get_body_schema_for_topic(&topic).await?;
                decode(payload, &self.registry, Some(&schema.schema)).await?
            }
            Some(payload) => Value::String(String::from_utf8_lossy(payload).into_owned()),
        };

        let key = match message.raw_key() {
            None => None,
            Some(key) if self.registry.has_key_schema_for_topic(&topic) => {
                let schema = self.registry.get_key_schema_for_topic(&topic).await?;
                Some(decode(key, &self.registry, Some(&schema.schema)).await?)
            }
            Some(_) => message.key().cloned(),
        };

        Ok(message.decoded(body, key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ORDER_SCHEMA: &str = r#"{
        "type": "record",
        "name": "Order",
        "fields": [
            {"name": "id", "type": "int"},
            {"name": "customer", "type": "string"},
            {"name": "notes", "type": ["null", "string"], "default": null}
        ]
    }"#;

    struct StaticRegistry;

    #[async_trait]
    impl SchemaRegistry for StaticRegistry {
        async fn latest_version(&self, _subject: &str) -> Result<RegisteredSchema> {
            Ok(RegisteredSchema {
                id: 7,
                version: Some(1),
                schema: Arc::new(parse_schema(ORDER_SCHEMA)?),
            })
        }

        async fn schema_for_subject_and_version(&self, subject: &str, _version: i32) -> Result<RegisteredSchema> {
            self.latest_version(subject).await
        }

        async fn schema_for_id(&self, id: u32) -> Result<Arc<Schema>> {
            assert_eq!(id, 7);
            Ok(Arc::new(parse_schema(ORDER_SCHEMA)?))
        }
    }

    fn registry() -> Arc<AvroSchemaRegistry> {
        let mut registry = AvroSchemaRegistry::new(StaticRegistry);
        registry.add_body_schema_mapping_for_topic("orders", KafkaAvroSchema::new("orders-value"));
        Arc::new(registry)
    }

    #[tokio::test]
    async fn bodies_are_encoded_and_decoded_with_the_confluent_wire_format() {
        let registry = registry();
        let message = Message::create("orders")
            .with_key("order-1")
            .with_body(json!({"id": 1, "customer": "Mateus"}));

        let serialized = AvroSerializer::new(registry.clone()).serialize(&message).await.unwrap();
        let payload = serialized.payload.unwrap();

        assert_eq!(&payload[..5], &[0, 0, 0, 0, 7]);
        assert_eq!(serialized.key.unwrap(), b"order-1");

        let consumed = ConsumerMessage::new("orders").with_payload(payload).with_key("order-1");
        let decoded = AvroDeserializer::new(registry).deserialize(consumed).await.unwrap();

        assert_eq!(decoded.body(), &json!({"id": 1, "customer": "Mateus", "notes": null}));
        assert_eq!(decoded.key_str(), Some("order-1"));
    }

    #[tokio::test]
    async fn bodies_not_matching_the_schema_fail_to_serialize() {
        let message = Message::create("orders").with_body(json!({"id": "not a number"}));

        let error = AvroSerializer::new(registry()).serialize(&message).await.unwrap_err();

        assert!(matches!(error, Error::Serialization(_)));
    }

    #[tokio::test]
    async fn topics_without_schemas_fall_back_to_json() {
        let message = Message::create("payments").with_body(json!({"id": 1}));

        let serialized = AvroSerializer::new(registry()).serialize(&message).await.unwrap();

        assert_eq!(serialized.payload.unwrap(), br#"{"id":1}"#);
    }

    #[tokio::test]
    async fn missing_mappings_are_reported() {
        let error = registry().get_key_schema_for_topic("orders").await.unwrap_err();

        assert_eq!(
            error.to_string(),
            "There is no key avro schema defined for the topic orders"
        );
    }

    #[test]
    fn subjects_are_encoded_in_urls() {
        assert_eq!(encode_path("orders-value"), "orders-value");
        assert_eq!(encode_path("a/b c"), "a%2Fb%20c");
    }
}
