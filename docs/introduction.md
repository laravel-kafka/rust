---
title: Introduction
weight: 1
---

Do you use Kafka in your Rust projects? Most Kafka clients give you a lot of power, but very little help: you end up writing the same producer setup, consumer loop, retry logic and dead letter queue handling over and over again, and testing all of that is painful.

Laravel Kafka for Rust is a port of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) PHP package, and follows its v3 API. It brings the same fluent API for producing and consuming Kafka messages to async Rust, built on top of [rdkafka](https://crates.io/crates/rdkafka) and [tokio](https://tokio.rs), and it follows the conventions of [Laravel for Rust](https://crates.io/crates/laravel-rust). A service provider reads the named connections from your application environment, consumers are functions marked with `#[consumer]` that Laravel discovers like listeners and jobs, their handlers receive services from the container, and the `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands run from your application binary.

Publish a message from a request handler, a command or a job, and declare the consumer that handles it:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{self as kafka, ConsumerMessage, consumer};
use serde_json::json;

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        println!("Stored order {}", order["id"]);

        Ok(())
    }
}

pub async fn place_order() -> laravel::Result<&'static str> {
    kafka::publish("orders")
        .with_key("order-1")
        .with_body(json!({ "id": 1 }))
        .send()
        .await?;

    Ok("placed")
}

#[consumer(topics = ["orders"], group = "orders", dlq)]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() {}
```

`send` queues the message on the producer of the default connection, which delivers it in the background, and the package flushes the queued messages for you at the right moments (see [producing messages](/producing-messages/producing-messages)).

Register the `KafkaServiceProvider` in `src/app.rs`, and it finds the consumer on its own:

```rust no_run
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(KafkaServiceProvider::new());
    })
}
```

Then run the consumer by its name:

```bash
laravel kafka:consume store_order
```

The package also works without the framework. Outside a Laravel application, the crate's functions read their configuration from the process environment, and handlers receive the message and, optionally, the consumer.

If you already know the PHP package, most of what you know applies here. Method names are the same, written in snake case (`withKey` becomes `with_key`), and the `default` connection reads the same environment variables. The [migrating from the PHP package](/migrating-from-the-php-package) page lists the differences.

## We have badges!

<section class="article_badges">
    <a href="https://crates.io/crates/laravel-kafka"><img src="https://img.shields.io/crates/v/laravel-kafka.svg" alt="Latest version on crates.io"></a>
    <a href="https://docs.rs/laravel-kafka"><img src="https://img.shields.io/docsrs/laravel-kafka" alt="Documentation on docs.rs"></a>
    <a href="https://github.com/mateusjunges/laravel-kafka-rs/blob/master/LICENSE"><img src="https://img.shields.io/badge/license-MIT-brightgreen.svg?style=flat" alt="License"></a>
</section>
