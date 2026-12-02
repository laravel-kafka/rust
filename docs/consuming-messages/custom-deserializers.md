---
title: Custom deserializers
weight: 7
---

Consumers decode messages with a `MessageDeserializer`. The default one, `JsonDeserializer`, decodes the payload as JSON. The package also ships `RawDeserializer`, which exposes the payload as a string body without decoding it.

To create a custom deserializer, implement the `MessageDeserializer` trait, which has a single async `deserialize` method. It receives the message with its raw payload and key, available through `payload` and `raw_key`, and returns it with the decoded body and key, set with `decoded`. Use the `async_trait` attribute re-exported by the package:

```rust no_run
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

An error returned by the deserializer fails the message without calling the handler, and the message is not retried (see [handling failed messages](/consuming-messages/handling-failed-messages)).

To set the deserializer you want to use, use the `using_deserializer` method:

```rust no_run
use laravel_kafka as kafka;
use laravel_kafka::serializers::RawDeserializer;

fn example() {
    let builder = kafka::consumer(["orders"]).using_deserializer(RawDeserializer);
}
```

A consumer struct sets it from its [`configure` function](/consuming-messages/class-structure#configuring-the-consumer-builder) instead.

The deserializer must use the same algorithm as the serializer used to produce the messages. See [custom serializers](/producing-messages/custom-serializers).

### Choosing the deserializer of a connection or an application

The deserializer of a [connection](/advanced-usage/connections) applies to every consumer of that connection. Set it with `with_deserializer` on the `ConnectionConfig`:

```rust no_run
use laravel::Application;
use laravel_kafka::serializers::RawDeserializer;
use laravel_kafka::{ConnectionConfig, KafkaConfig, KafkaServiceProvider};

fn configure() {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_config(|config, _env| {
            config
                .section_mut::<KafkaConfig>()
                .add_connection("logs", ConnectionConfig::new("logs-kafka:9092").with_deserializer(RawDeserializer));
        });
}
```

Connections without a deserializer of their own use the one `KafkaServiceProvider` binds in the container, as an `Arc<dyn MessageDeserializer>`. To replace it for every consumer of the application, bind your own with `with_services`:

```rust no_run
use std::process::ExitCode;
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::serializers::{MessageDeserializer, RawDeserializer};

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(RawDeserializer) as Arc<dyn MessageDeserializer>);
        })
        .run()
}
```

See [replacing the default serializer](/advanced-usage/replacing-default-serializer) for the other services you can replace, and for doing it outside an application.

### Using the Avro deserializer

The Avro deserializer lives behind the `avro` feature:

```bash
cargo add laravel-kafka --features avro
```

It decodes messages encoded in the Confluent wire format, using a Confluent compatible schema registry. Map the subjects of the body and key schemas to each topic. If no version is given, the latest version is used, and if no schema definition is given, the schema is fetched from the registry the first time it is needed:

```rust no_run
use std::sync::Arc;

use laravel_kafka as kafka;
use laravel_kafka::serializers::avro::{AvroDeserializer, AvroSchemaRegistry, CachedSchemaRegistry, KafkaAvroSchema};

fn example() -> laravel_kafka::Result<()> {
    let mut registry = AvroSchemaRegistry::new(CachedSchemaRegistry::new("http://kafka-schema-registry:9081"));

    registry.add_body_schema_mapping_for_topic("test-topic", KafkaAvroSchema::new("bodySchema").with_version(9));
    registry.add_key_schema_mapping_for_topic("test-topic", KafkaAvroSchema::new("keySchema").with_version(9));

    let deserializer = AvroDeserializer::new(Arc::new(registry));

    let consumer = kafka::consumer(["test-topic"])
        .using_deserializer(deserializer)
        .build()?;

    Ok(())
}
```

`CachedSchemaRegistry` caches the schemas it loads, and accepts HTTP basic authentication with `with_basic_auth`. To give a schema definition yourself instead of loading it, use `KafkaAvroSchema::with_definition`, which takes the schema id and an `apache_avro::Schema`.

The deserializer decodes the body and the key of the topics that have a schema mapped. Bodies of other topics are exposed as a string, as `RawDeserializer` does, and their keys are left as they are. Unlike the PHP package, there is no decode mode argument: map only the body schema to decode only bodies, or only the key schema to decode only keys.
