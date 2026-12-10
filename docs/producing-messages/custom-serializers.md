---
title: Custom serializers
weight: 4
---

Serialization is the process of converting messages to bytes, and deserialization is the inverse process, converting bytes back into data your application can use. Producers use serializers to prepare messages for transmission, and consumers use deserializers to read them.

```+parse
<x-sponsors.request-sponsor/>
```

This package provides three serializers and deserializers out of the box, in the `laravel_kafka::serializers` module:

- `JsonSerializer` and `JsonDeserializer`, used by default.
- `RawSerializer` and `RawDeserializer`, which send string bodies as their bytes, and expose payloads as string bodies.
- `AvroSerializer` and `AvroDeserializer`, which use a schema registry, and require the `avro` feature.

To create a custom serializer, create a type that implements the `laravel_kafka::serializers::MessageSerializer` trait, which requires an async `serialize` method. It receives the `Message` and returns its encoded key and payload:

```rust
use laravel_kafka::serializers::{MessageSerializer, Serialized};
use laravel_kafka::{Message, async_trait};
use serde_json::json;

struct EnvelopeSerializer;

#[async_trait]
impl MessageSerializer for EnvelopeSerializer {
    async fn serialize(&self, message: &Message) -> laravel_kafka::Result<Serialized> {
        let envelope = json!({ "version": 1, "data": message.body() });

        Ok(Serialized {
            key: message.key_str().map(|key| key.as_bytes().to_vec()),
            payload: Some(serde_json::to_vec(&envelope)?),
        })
    }
}
```

A `payload` of `None` publishes a message without a payload (a tombstone), and a `key` of `None` publishes it without a key. Then tell the producer to use it with the `using_serializer` method:

```rust
use laravel_kafka as kafka;
use laravel_kafka::serializers::RawSerializer;

kafka::publish("topic")
    .using_serializer(RawSerializer)
    .with_body("a plain text payload")
    .send()
    .await?;
```

To change the serializer used by default, for every connection or for a single one with the `with_serializer` method of `ConnectionConfig`, see [replacing the default serializer](../advanced-usage/replacing-default-serializer.md).

### Using the AVRO serializer
The AVRO serializer needs the `avro` feature:

```bash
cargo add laravel-kafka-rs --features avro
```

It encodes messages with the Confluent wire format (a zero magic byte, the schema id, and the Avro datum), using the schemas of a Confluent compatible schema registry. `CachedSchemaRegistry` is a client for the registry REST API that caches the schemas it loads. Map the schemas of each topic on an `AvroSchemaRegistry`, then give it to the serializer:

```rust
use std::sync::Arc;

use laravel_kafka as kafka;
use laravel_kafka::serializers::avro::{AvroSchemaRegistry, AvroSerializer, CachedSchemaRegistry, KafkaAvroSchema};

let cached_registry = CachedSchemaRegistry::new("http://kafka-schema-registry:8081");

let mut registry = AvroSchemaRegistry::new(cached_registry);

// If no version is defined, the latest version is used.
registry.add_body_schema_mapping_for_topic("test-topic", KafkaAvroSchema::new("bodySchemaName"));
registry.add_key_schema_mapping_for_topic("test-topic", KafkaAvroSchema::new("keySchemaName").with_version(1));

let serializer = AvroSerializer::new(Arc::new(registry));

kafka::publish("test-topic").using_serializer(serializer);
```

Bodies of topics without a body schema are encoded as JSON, and keys of topics without a key schema are sent as they are. If the registry needs credentials, use `CachedSchemaRegistry::new(url).with_basic_auth(username, password)`.

When you already have the schema definition, `KafkaAvroSchema::with_definition` takes its registry id and an `apache_avro::Schema`, so the serializer does not load it from the registry. This needs the [apache-avro](https://crates.io/crates/apache-avro) crate as a dependency of your application, in the same version this package uses:

```rust
use laravel_kafka::serializers::avro::KafkaAvroSchema;

let schema = apache_avro::Schema::parse_str(
    r#"{"type": "record", "name": "Order", "fields": [{"name": "id", "type": "long"}]}"#,
)?;

let schema = KafkaAvroSchema::new("orders-value").with_definition(1, schema);
```
