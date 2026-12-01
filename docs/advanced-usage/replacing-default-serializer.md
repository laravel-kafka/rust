---
title: Replacing the default serializer/deserializer
weight: 1
---

Producers encode messages with a `MessageSerializer`, and consumers decode them with a `MessageDeserializer`. Out of the box, both are the JSON implementations, `JsonSerializer` and `JsonDeserializer`. The package also ships `RawSerializer` and `RawDeserializer`, which send and receive the payload as is, and Avro implementations behind the `avro` feature.

### Inside a Laravel application

`KafkaServiceProvider` binds both services in the container as trait objects, `Arc<dyn MessageSerializer>` and `Arc<dyn MessageDeserializer>`. To replace the defaults for the whole application, bind your own implementation in `with_services`. The callback runs after the providers register their services, so your binding wins:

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

Every producer and consumer of the application uses these services: the ones built with `kafka::publish()` and `kafka::consumer(..)`, the ones built from an injected `Factory`, and the `#[consumer]` functions run by `kafka:consume`.

To decode the messages of only some consumers differently, register a named deserializer on the provider, and pick it on the command line:

```rust no_run
// src/app.rs
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::serializers::RawDeserializer;

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(KafkaServiceProvider::new().deserializer("raw", RawDeserializer));
    })
}
```

```bash
cargo run -- kafka:consume --consumer=store_log --deserializer=raw
```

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

### For a single producer or consumer

You can also change the serializer of one producer, or the deserializer of one consumer built in code, without touching the defaults:

```rust no_run
use laravel_kafka::serializers::{RawDeserializer, RawSerializer};
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn forward_logs() -> laravel_kafka::Result<()> {
    kafka::publish()
        .on_topic("logs")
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

To write your own implementation, see [custom serializers](/producing-messages/custom-serializers) and [custom deserializers](/consuming-messages/custom-deserializers).
