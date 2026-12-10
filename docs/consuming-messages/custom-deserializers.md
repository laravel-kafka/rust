---
title: Custom deserializers
weight: 7
---

To create a custom deserializer, you need to create a type that implements the `laravel_kafka::serializers::MessageDeserializer` trait.
This trait requires an async `deserialize` method, which receives the consumed message, with its raw payload and key available through the `payload` and `raw_key` methods, and returns it with the deserialized body and key, set with the `decoded` method:

```rust
use laravel_kafka::ConsumerMessage;
use laravel_kafka::error::{Error, Result};
use laravel_kafka::serializers::MessageDeserializer;
use serde_json::Value;

/// Decodes messages wrapped in an envelope, such as `{"version": 2, "data": {...}}`.
struct EnvelopeDeserializer;

#[laravel_kafka::async_trait]
impl MessageDeserializer for EnvelopeDeserializer {
    async fn deserialize(&self, message: ConsumerMessage) -> Result<ConsumerMessage> {
        let body = match message.payload() {
            Some(payload) => {
                let mut envelope: Value = serde_json::from_slice(payload)
                    .map_err(|error| Error::Deserialization(error.to_string()))?;

                envelope["data"].take()
            }
            None => Value::Null,
        };

        let key = message.key().cloned();

        Ok(message.decoded(body, key))
    }
}
```

```+parse
<x-sponsors.request-sponsor/>
```

The default deserializer, `JsonDeserializer`, decodes the payload as JSON. The package also ships the `RawDeserializer`, which exposes the payload as a string body without decoding it. An error returned by the deserializer fails the message without calling the handler, and the message is not retried (see [handling failed messages](handling-failed-messages.md)).

To set the deserializer you want to use, use the `using_deserializer` method:

```rust
use laravel_kafka as kafka;
use laravel_kafka::serializers::RawDeserializer;

let consumer = kafka::consumer(["orders"]).using_deserializer(RawDeserializer);
```

A consumer struct sets it in its [`configure` function](class-structure.md#configuring-the-consumer-builder) instead. To use a deserializer for every consumer of a [connection](../advanced-usage/connections.md), set it with the `with_deserializer` method of the `ConnectionConfig`, and to replace the default deserializer of the application, see [replacing the default serializer](../advanced-usage/replacing-default-serializer.md).

```+parse
<x-docs.tip title="Hot tip!">
    The deserializer must use the same algorithm as the serializer used to produce this message.
</x-docs.tip>
```


### Using AVRO deserializer
To use the AVRO deserializer on your consumer, enable the `avro` feature of the package:

```bash
cargo add laravel-kafka-rs --features avro
```

Then add the Avro deserializer, which decodes messages encoded in the Confluent wire format, using a Confluent compatible schema registry:

```rust
use std::sync::Arc;

use laravel_kafka as kafka;
use laravel_kafka::serializers::avro::{AvroDeserializer, AvroSchemaRegistry, CachedSchemaRegistry, KafkaAvroSchema};

let mut registry = AvroSchemaRegistry::new(CachedSchemaRegistry::new("http://kafka-schema-registry:9081"));

// If no version is defined, the latest version is used.
// If no schema definition is defined, the appropriate version is fetched from the registry.
registry.add_body_schema_mapping_for_topic("test-topic", KafkaAvroSchema::new("bodySchema").with_version(9));
registry.add_key_schema_mapping_for_topic("test-topic", KafkaAvroSchema::new("keySchema").with_version(9));

let deserializer = AvroDeserializer::new(Arc::new(registry));

let consumer = kafka::consumer(["test-topic"]).using_deserializer(deserializer);
```

`CachedSchemaRegistry` caches the schemas it loads, and accepts HTTP basic authentication with the `with_basic_auth` method. To give a schema definition yourself, use `KafkaAvroSchema::with_definition`, which takes the schema id and an `apache_avro::Schema`.

The deserializer decodes the body and the key of the topics that have a schema mapped. Bodies of other topics are exposed as a string, as the `RawDeserializer` does, and their keys are left as they are. To decode only the body or only the key of a topic, map only that schema.
