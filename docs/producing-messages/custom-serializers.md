---
title: Custom serializers
weight: 4
---

Serialization is the process of converting messages to bytes. Deserialization is the inverse process, converting a stream of bytes into a message. In a nutshell, it transforms the content into readable and interpretable information.

To prepare a message for transmission, the producer uses a serializer. This package ships three pairs of serializers out of the box:

| Serializer | Deserializer | Description |
|---|---|---|
| `JsonSerializer` | `JsonDeserializer` | Encodes the body as JSON. This is the default. |
| `RawSerializer` | `RawDeserializer` | Sends string bodies as their bytes, and exposes payloads as string bodies. The closest thing to the `NullSerializer` of the PHP package. |
| `AvroSerializer` | `AvroDeserializer` | Encodes bodies and keys with Avro schemas from a schema registry. Requires the `avro` feature. |

They all live in the `laravel_kafka::serializers` module. Consumers use deserializers, which are described in [custom deserializers](/consuming-messages/custom-deserializers).

### Writing a serializer

If the default `JsonSerializer` does not fulfill your needs, you can write your own. A serializer implements the `MessageSerializer` trait, which has a single async method, `serialize`. It receives the `Message` and returns its encoded key and payload:

```rust no_run
use laravel_kafka::serializers::{MessageSerializer, Serialized};
use laravel_kafka::{Message, async_trait};
use serde_json::json;

/// Wraps every body in a versioned envelope.
struct EnvelopeSerializer;

#[async_trait]
impl MessageSerializer for EnvelopeSerializer {
    async fn serialize(&self, message: &Message) -> laravel_kafka::Result<Serialized> {
        let envelope = json!({
            "version": 1,
            "data": message.body(),
        });

        Ok(Serialized {
            key: message.key_str().map(|key| key.as_bytes().to_vec()),
            payload: Some(serde_json::to_vec(&envelope)?),
        })
    }
}
```

A `payload` of `None` publishes a message without a payload (a tombstone), and a `key` of `None` publishes it without a key.

### Using a serializer for one message

Tell the pending message which serializer it should use with the `using_serializer` method:

```rust no_run
use laravel_kafka as kafka;
use laravel_kafka::serializers::RawSerializer;

async fn example() -> laravel_kafka::Result<()> {
    kafka::publish("topic")
        .using_serializer(RawSerializer)
        .with_body("a plain text payload")
        .send()
        .await?;

    Ok(())
}
```

### Using a serializer for one connection

To serialize every message published through a connection with the same serializer, set it on the connection with `with_serializer`. It takes precedence over the serializer bound in the container:

```rust no_run
use laravel_kafka::serializers::RawSerializer;
use laravel_kafka::{ConnectionConfig, KafkaConfig};

fn add_logs_connection(kafka: &mut KafkaConfig) {
    kafka.add_connection("logs", ConnectionConfig::new("logs-kafka:9092").with_serializer(RawSerializer));
}
```

### Replacing the default serializer

Inside a Laravel application, the serializer is a container service bound as `Arc<dyn MessageSerializer>`. Bind your own in `with_services`, and every connection without a serializer of its own uses it:

```rust no_run
use std::process::ExitCode;
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::serializers::{MessageSerializer, RawSerializer};

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(RawSerializer) as Arc<dyn MessageSerializer>);
        })
        .run()
}
```

See [replacing the default serializer](/advanced-usage/replacing-default-serializer) for the deserializer and for applications that don't use the framework.

### Using the Avro serializer

The Avro serializer needs the `avro` feature:

```bash
cargo add laravel-kafka --features avro
```

It encodes messages with the Confluent wire format (a zero magic byte, the schema id, and the Avro datum), using the schemas of a Confluent compatible schema registry. `CachedSchemaRegistry` is a client for the registry REST API that caches the schemas it loads. Map the schemas of each topic on an `AvroSchemaRegistry`, then give it to the serializer:

```rust no_run
use std::sync::Arc;

use laravel_kafka as kafka;
use laravel_kafka::serializers::avro::{AvroSchemaRegistry, AvroSerializer, CachedSchemaRegistry, KafkaAvroSchema};
use serde_json::json;

async fn example() -> laravel_kafka::Result<()> {
    let cached_registry = CachedSchemaRegistry::new("http://kafka-schema-registry:8081");
    let mut registry = AvroSchemaRegistry::new(cached_registry);

    // If no version is defined, the latest version is used.
    registry.add_body_schema_mapping_for_topic("test-topic", KafkaAvroSchema::new("bodySchemaName"));
    registry.add_key_schema_mapping_for_topic("test-topic", KafkaAvroSchema::new("keySchemaName").with_version(1));

    let serializer = AvroSerializer::new(Arc::new(registry));

    kafka::publish("test-topic")
        .using_serializer(serializer)
        .with_key("order-1")
        .with_body(json!({ "id": 1 }))
        .send()
        .await?;

    Ok(())
}
```

Bodies of topics without a body schema are encoded as JSON, and keys of topics without a key schema are sent as they are. If the registry needs credentials, use `CachedSchemaRegistry::new(url).with_basic_auth(username, password)`.

When you already have the schema definition, `KafkaAvroSchema::with_definition` takes its registry id and an `apache_avro::Schema`, so the serializer does not load it from the registry. This needs the [apache-avro](https://crates.io/crates/apache-avro) crate as a dependency of your application, in the same version this package uses:

```rust no_run
use laravel_kafka::serializers::avro::KafkaAvroSchema;

fn example() -> Result<KafkaAvroSchema, apache_avro::Error> {
    let schema = apache_avro::Schema::parse_str(
        r#"{"type": "record", "name": "Order", "fields": [{"name": "id", "type": "long"}]}"#,
    )?;

    Ok(KafkaAvroSchema::new("orders-value").with_definition(1, schema))
}
```

To use the Avro serializer for every message of an application, bind it as the application serializer, as shown above, or set it on a connection with `with_serializer`.
