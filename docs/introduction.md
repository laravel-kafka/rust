---
title: Introduction
weight: 1
---

Do you use Kafka in your Rust projects? Most Kafka clients give you a lot of power, but very little help: you end up writing the same producer setup, consumer loop, retry logic and dead letter queue handling over and over again, and testing all of that is painful.

Laravel Kafka for Rust is a port of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package. It brings the same fluent API for producing and consuming Kafka messages to async Rust, built on top of [rdkafka](https://crates.io/crates/rdkafka) and [tokio](https://tokio.rs), and it integrates with [Laravel for Rust](https://crates.io/crates/laravel-rust): a service provider reads the configuration from your application environment, message handlers receive services from the container, and the `kafka:consume` and `kafka:restart-consumers` commands run from your application binary.

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, Kafka, KafkaServiceProvider};

pub struct Orders;

impl Orders {
    fn store(&self, id: u64) {
        println!("Stored order {id}");
    }
}

async fn place_order() -> laravel::Result<&'static str> {
    Kafka::publish()
        .on_topic("orders")
        .with_kafka_key("order-1")
        .with_body_key("id", 1)
        .send()
        .await?;

    Ok("placed")
}

async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()["id"].as_u64().unwrap_or_default());

    Ok(())
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().consumer("orders", store_order));
        })
        .with_services(|services| {
            services.instance(Orders);
        })
        .with_routing(|routing, _| {
            routing.api(|routes| {
                routes.post("/orders", place_order);
            });
        })
        .run()
}
```

The route publishes a message on the `orders` topic, and the `store_order` handler consumes it:

```bash
cargo run -- kafka:consume --topics=orders --consumer=orders
```

The package also works without the framework. Outside a Laravel application, the `Kafka` facade reads its configuration from the process environment, and handlers receive the message and, optionally, the consumer.

If you already know the PHP package, most of what you know applies here. Method names are the same, written in snake case (`withBodyKey` becomes `with_body_key`), and the configuration reads the same environment variables. The [migrating from the PHP package](/migrating-from-the-php-package) page lists the differences.

## We have badges!

<section class="article_badges">
    <a href="https://crates.io/crates/laravel-kafka"><img src="https://img.shields.io/crates/v/laravel-kafka.svg" alt="Latest version on crates.io"></a>
    <a href="https://docs.rs/laravel-kafka"><img src="https://img.shields.io/docsrs/laravel-kafka" alt="Documentation on docs.rs"></a>
    <a href="https://github.com/mateusjunges/laravel-kafka-rs/blob/master/LICENSE"><img src="https://img.shields.io/badge/license-MIT-brightgreen.svg?style=flat" alt="License"></a>
</section>
