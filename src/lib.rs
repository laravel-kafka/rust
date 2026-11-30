//! # Laravel Kafka
//!
//! Produce and consume Kafka messages in [Laravel for Rust](https://laravel.com/rust)
//! applications, with the API of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka)
//! PHP package.
//!
//! Add the [`KafkaServiceProvider`] to the application. It reads the [`KafkaConfig`] section
//! from the environment, binds the services producers and consumers use, and registers the
//! `kafka:consume` and `kafka:restart-consumers` commands:
//!
//! ```no_run
//! use std::process::ExitCode;
//!
//! use laravel::Application;
//! use laravel::container::Inject;
//! use laravel_kafka::{ConsumerMessage, Kafka, KafkaServiceProvider};
//!
//! pub struct Orders;
//!
//! impl Orders {
//!     async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
//!         Ok(())
//!     }
//! }
//!
//! /// Handle the messages of the orders topic, with services from the container.
//! async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
//!     orders.store(message.body()).await
//! }
//!
//! /// Publish an order, from a request handler, a command or a job.
//! async fn publish_order(id: u64) -> laravel_kafka::Result<()> {
//!     Kafka::publish()
//!         .on_topic("orders")
//!         .with_kafka_key(id.to_string())
//!         .with_body_key("id", id)
//!         .send()
//!         .await
//! }
//!
//! fn main() -> ExitCode {
//!     // cargo run -- kafka:consume --topics=orders --consumer=orders
//!     Application::configure()
//!         .with_providers(|providers| {
//!             providers.add(KafkaServiceProvider::new().consumer("orders", store_order));
//!         })
//!         .with_services(|services| {
//!             services.instance(Orders);
//!         })
//!         .run()
//! }
//! ```
//!
//! Consumers can also be built and run from your own code, such as a console command:
//!
//! ```no_run
//! use laravel::console::{Console, command};
//! use laravel_kafka::{ConsumerMessage, Kafka};
//!
//! async fn print_order(message: ConsumerMessage) {
//!     println!("Received order {}", message.body()["id"]);
//! }
//!
//! /// Print the orders until stopped.
//! #[command("orders:watch", long_running)]
//! async fn watch_orders(console: &mut Console) -> laravel::Result<()> {
//!     let shutdown = console.trap_shutdown()?;
//!
//!     Kafka::consumer(["orders"])
//!         .with_consumer_group_id("orders-watcher")
//!         .with_handler(print_order)
//!         .without_signal_handling()
//!         .build()?
//!         .consume_until(async move { shutdown.wait().await })
//!         .await?;
//!
//!     Ok(())
//! }
//! # fn main() {}
//! ```
//!
//! Outside an application, the [`Kafka`] facade uses a global [`Factory`] configured from the
//! process environment, and handlers can't inject services.

pub mod config;
pub mod console;
pub mod consumer;
mod context;
pub mod error;
pub mod events;
mod facade;
mod factory;
pub mod logger;
pub mod message;
pub mod producer;
mod provider;
pub mod restart;
pub mod serializers;
pub mod support;
pub mod testing;

pub use async_trait::async_trait;
pub use rdkafka;

pub use config::{KafkaConfig, RebalanceStrategy, Sasl};
pub use consumer::{
    CommitOffsets, Committer, CommitterFactory, Consumer, ConsumerBuilder, ConsumerConfig, Handler, HandlerArgument,
    HandlerFn, HandlerOutput, Middleware, Next, QueueAdapter, QueueOptions,
};
pub use context::{DeliveryReport, KafkaContext, RebalanceEvent};
pub use error::{BoxError, Error, HandlerError, HandlerResult, Result};
pub use facade::Kafka;
pub use factory::Factory;
pub use message::{ConsumerMessage, Headers, Message, Offset, TopicPartition};
pub use producer::{Producer, ProducerBuilder};
pub use provider::{CacheRestartSignalStore, KafkaServiceProvider};
pub use support::Conditionable;
pub use testing::KafkaFake;

/// The types needed to produce and consume messages.
pub mod prelude {
    pub use crate::headers;
    pub use crate::{
        CommitOffsets, Conditionable, Consumer, ConsumerMessage, Handler, HandlerError, HandlerResult, Kafka,
        KafkaConfig, KafkaServiceProvider, Message, Middleware, Next, Offset, QueueOptions, Sasl, TopicPartition,
        async_trait,
    };
}

/// The code blocks of the documentation and the README, compiled as doctests.
#[cfg(doctest)]
mod docs {
    include!(concat!(env!("OUT_DIR"), "/docs.rs"));
}
