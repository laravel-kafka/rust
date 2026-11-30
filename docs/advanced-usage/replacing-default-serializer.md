---
title: Replacing the default serializer/deserializer
weight: 1
---

Producers encode messages with a `MessageSerializer`, and consumers decode them with a `MessageDeserializer`. Out of the box, both are the JSON implementations, `JsonSerializer` and `JsonDeserializer`. The package also ships `RawSerializer` and `RawDeserializer`, which send and receive the payload as is, and Avro implementations behind the `avro` feature.

### Inside a Laravel application

`KafkaServiceProvider` binds both services in the container as trait objects, `Arc<dyn MessageSerializer>` and `Arc<dyn MessageDeserializer>`. To replace the defaults for the whole application, bind your own implementation with `with_services`. The callback runs after the providers register their services, so your binding wins:

```rust no_run
use std::process::ExitCode;
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::serializers::{MessageDeserializer, MessageSerializer, RawDeserializer, RawSerializer};

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(RawSerializer) as Arc<dyn MessageSerializer>);
            services.instance_as(Arc::new(RawDeserializer) as Arc<dyn MessageDeserializer>);
        })
        .run()
}
```

When your serializer needs other services or configuration to be built, register it with `singleton_as`, which receives the container:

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
            services.singleton_as(|_app| async { Ok(Arc::new(RawSerializer) as Arc<dyn MessageSerializer>) });
        })
        .run()
}
```

Every producer and consumer created through `Kafka` or an injected `Factory` uses these services. The `kafka:consume` command uses the bound deserializer too, unless you pass a deserializer registered on the provider with `--deserializer=<name>`.

### Outside a Laravel application

Without an application, the `Kafka` facade uses a global factory. Replace it with one that uses your serializers:

```rust no_run
use laravel_kafka::serializers::{RawDeserializer, RawSerializer};
use laravel_kafka::{Factory, Kafka};

fn main() {
    Kafka::swap(
        Factory::from_env()
            .with_serializer(RawSerializer)
            .with_deserializer(RawDeserializer),
    );
}
```

### For a single producer or consumer

You can also change the serializer of one producer, or the deserializer of one consumer, without touching the defaults:

```rust no_run
use laravel_kafka::serializers::{RawDeserializer, RawSerializer};
use laravel_kafka::{ConsumerMessage, Kafka};

async fn example() -> laravel_kafka::Result<()> {
    Kafka::publish()
        .on_topic("logs")
        .using_serializer(RawSerializer)
        .with_body("a plain text line")
        .send()
        .await?;

    Kafka::consumer(["logs"])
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
