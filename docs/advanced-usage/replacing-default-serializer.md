---
title: Replacing the default serializer/deserializer
weight: 1
---

The default serializer and deserializer are resolved from the container, as `Arc<dyn MessageSerializer>` and `Arc<dyn MessageDeserializer>`. Out of the box, the JSON serializer and deserializer are used. The package also ships `RawSerializer` and `RawDeserializer`, which send and receive the payload as is, and Avro implementations behind the `avro` feature.

```+parse
<x-sponsors.request-sponsor/>
```

To replace them, bind the `MessageSerializer` and `MessageDeserializer` traits to your own implementations, in the `with_services` callback of your `src/app.rs` file:

```rust
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::serializers::{MessageDeserializer, MessageSerializer, RawDeserializer, RawSerializer};

Application::configure()
    .with_services(|services| {
        services.instance_as(Arc::new(RawSerializer) as Arc<dyn MessageSerializer>);
        services.instance_as(Arc::new(RawDeserializer) as Arc<dyn MessageDeserializer>);
    });
```

The callback runs after the providers register their services, so your bindings replace the defaults. When your serializer needs other services to be built, register it with `singleton_as`, which receives the container. Outside a Laravel application, give them to the global factory with `kafka::swap(Factory::from_process_env().with_serializer(RawSerializer).with_deserializer(RawDeserializer))`.

To use a different serializer or deserializer for a single [connection](connections.md), for instance a cluster where messages are encoded with Avro, set the `producer.serializer` and `consumer.deserializer` fields of the connection instead, with `with_serializer` and `with_deserializer`:

```rust
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::serializers::avro::{AvroDeserializer, AvroSchemaRegistry, AvroSerializer, CachedSchemaRegistry};
use laravel_kafka::{ConnectionConfig, KafkaConfig};

Application::configure()
    .with_config(|config, env| {
        let registry = Arc::new(AvroSchemaRegistry::new(CachedSchemaRegistry::new("http://schema-registry:8081")));

        config.section_mut::<KafkaConfig>().add_connection(
            "analytics",
            ConnectionConfig::new("analytics-kafka:9092")
                .with_serializer(AvroSerializer::new(registry.clone()))
                .with_deserializer(AvroDeserializer::new(registry)),
        );
    });
```

The other connections keep the serializer and deserializer bound in the container. See [custom serializers](../producing-messages/custom-serializers.md) for mapping the schemas of each topic. A single message can also use another serializer with `using_serializer`, and a single consumer another deserializer with `using_deserializer`, see [custom deserializers](../consuming-messages/custom-deserializers.md).
