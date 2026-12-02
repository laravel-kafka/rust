---
title: Replacing the default serializer/deserializer
weight: 1
---

Producers encode messages with a `MessageSerializer`, and consumers decode them with a `MessageDeserializer`. Out of the box, both are the JSON implementations, `JsonSerializer` and `JsonDeserializer`. The package also ships `RawSerializer` and `RawDeserializer`, which send and receive the payload as is, and Avro implementations behind the `avro` feature.

### For the whole application

`KafkaServiceProvider` binds both services in the container as trait objects, `Arc<dyn MessageSerializer>` and `Arc<dyn MessageDeserializer>`. To replace the defaults for the whole application, bind your own implementations in `with_services`. The callback runs after the providers register their services, so your bindings win:

```rust no_run
// src/app.rs
use std::sync::Arc;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::serializers::{MessageDeserializer, MessageSerializer, RawDeserializer, RawSerializer};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(RawSerializer) as Arc<dyn MessageSerializer>);
            services.instance_as(Arc::new(RawDeserializer) as Arc<dyn MessageDeserializer>);
        })
}
```

When your serializer needs other services or configuration to be built, register it with `singleton_as`, which receives the container:

```rust no_run
// src/app.rs
use std::sync::Arc;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::serializers::{MessageSerializer, RawSerializer};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.singleton_as(|_app| async { Ok(Arc::new(RawSerializer) as Arc<dyn MessageSerializer>) });
        })
}
```

Every producer and consumer of the application uses these services, unless its connection sets its own.

### For a single connection

To use a different serializer or deserializer for a single [connection](/advanced-usage/connections), for instance a cluster where messages are encoded with Avro, set them on the connection with `with_serializer` and `with_deserializer`. They fill its `producer.serializer` and `consumer.deserializer` fields:

```rust no_run
// src/app.rs
use std::sync::Arc;

use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::serializers::avro::{AvroDeserializer, AvroSchemaRegistry, AvroSerializer, CachedSchemaRegistry};
use laravel_kafka::{ConnectionConfig, KafkaConfig, KafkaServiceProvider};

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_config(|config, _env| {
            let registry = Arc::new(AvroSchemaRegistry::new(CachedSchemaRegistry::new("http://schema-registry:8081")));

            config.section_mut::<KafkaConfig>().add_connection(
                "analytics",
                ConnectionConfig::new("analytics-kafka:9092")
                    .with_serializer(AvroSerializer::new(registry.clone()))
                    .with_deserializer(AvroDeserializer::new(registry)),
            );
        })
}
```

Messages published through `kafka::connection("analytics")`, and consumers of that connection, then use the Avro implementations, while the other connections keep the ones bound in the container. See [custom serializers](/producing-messages/custom-serializers) for mapping the schemas of each topic.

### Outside a Laravel application

Without an application, the functions of the crate use a global factory. Replace it with one that uses your serializers:

```rust no_run
use laravel_kafka::serializers::{RawDeserializer, RawSerializer};
use laravel_kafka::{self as kafka, Factory};

fn main() {
    kafka::swap(
        Factory::from_process_env()
            .with_serializer(RawSerializer)
            .with_deserializer(RawDeserializer),
    );
}
```

### For a single message or consumer

You can also change the serializer of one message, or the deserializer of one consumer built in code, without touching the defaults:

```rust no_run
use laravel_kafka::serializers::{RawDeserializer, RawSerializer};
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn forward_logs() -> laravel_kafka::Result<()> {
    kafka::publish("logs")
        .using_serializer(RawSerializer)
        .with_body("a plain text line")
        .send()
        .await?;

    kafka::consumer(["logs"])
        .using_deserializer(RawDeserializer)
        .with_handler(async |message: ConsumerMessage| {
            println!("{}", message.body());
        })
        .build()?
        .consume()
        .await
}
```

For a consumer declared with `#[consumer]`, call `using_deserializer` in the `configure` function of a [consumer struct](/consuming-messages/class-structure). To write your own implementation, see [custom serializers](/producing-messages/custom-serializers) and [custom deserializers](/consuming-messages/custom-deserializers).
