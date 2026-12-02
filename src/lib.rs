//! # Laravel Kafka
//!
//! Produce and consume Kafka messages in [Laravel for Rust](https://laravel.com/rust)
//! applications, with the API of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka)
//! PHP package.
//!
//! Register the [`KafkaServiceProvider`] in `src/app.rs`. It reads the [`KafkaConfig`] section
//! from the environment, binds the services producers and consumers use, discovers the
//! [`#[consumer]`](macro@consumer) functions of your `app` crate, and registers the
//! `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands:
//!
//! ```
//! use laravel::Application;
//! use laravel_kafka::KafkaServiceProvider;
//!
//! Application::configure()
//!     .with_providers(|providers| {
//!         providers.add(KafkaServiceProvider::new());
//!     });
//! ```
//!
//! Publish messages from a request handler, a command or a job:
//!
//! ```no_run
//! use laravel_kafka as kafka;
//!
//! pub async fn publish_order(id: u64) -> laravel_kafka::Result<()> {
//!     kafka::publish("orders")
//!         .with_key(id.to_string())
//!         .with_body(serde_json::json!({ "id": id }))
//!         .send()
//!         .await
//! }
//! ```
//!
//! Declare consumers with `#[consumer]`. They take the message, then services, config sections
//! or the [`Consumer`], like listeners and jobs do:
//!
//! ```no_run
//! use laravel::container::Inject;
//! use laravel_kafka::{ConsumerMessage, consumer};
//!
//! pub struct Orders;
//!
//! impl Orders {
//!     async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
//!         Ok(())
//!     }
//! }
//!
//! #[consumer(topics = ["orders"], group_id = "orders", dlq)]
//! pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
//!     orders.store(message.body()).await
//! }
//! # fn main() {}
//! ```
//!
//! Then run them with `cargo run -- kafka:consume --consumer=store_order`. Consumers can also
//! be built and run from your own code, with [`consumer()`].
//!
//! Outside an application, the functions of this crate use a global [`Factory`] configured
//! from the process environment, and handlers can't inject services.

extern crate self as laravel_kafka;

pub mod config;
mod connection;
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
pub mod queue;
pub mod restart;
pub mod serializers;
pub mod support;
pub mod testing;

pub use async_trait::async_trait;
pub use rdkafka;

pub use config::{
    ConnectionConfig, ConsumerSettings, KafkaConfig, ProducerSettings, RebalanceStrategy, Sasl, SaslMechanism,
    SecurityProtocol,
};
pub use connection::{Connection, PartitionLag};
pub use consumer::{
    CommitOffsets, Committer, CommitterFactory, Consumer, ConsumerBuilder, ConsumerConfig, ConsumerOptions,
    ConsumerRegistry, Handler, HandlerArgument, HandlerFn, HandlerOutput, Middleware, Next, QueueAdapter, QueueOptions,
    RegisteredConsumer,
};
pub use context::{DeliveryReport, KafkaContext, RebalanceEvent};
pub use error::{BoxError, Error, HandlerError, HandlerResult, Result};
pub use facade::{
    config, configure, connection, consumer, create_consumer, default_connection, factory, flush, publish,
    publish_sync, swap,
};
pub use factory::Factory;
pub use message::{ConsumerMessage, Headers, Message, Offset, TopicPartition};
pub use producer::{PendingMessage, Producer};
pub use provider::{CacheRestartSignalStore, KafkaServiceProvider};
pub use support::Conditionable;
pub use testing::{KafkaFake, fake};

/// Declares a named consumer that [`KafkaServiceProvider`] discovers, and the `kafka:consume`
/// command runs.
///
/// Put it on an async function that takes the [`ConsumerMessage`], followed by the
/// [`Consumer`], services as `Inject<T>` and config sections as `Section<T>`, in any order,
/// and returns `()` or `laravel::Result<()>`:
///
/// ```no_run
/// use laravel::container::Inject;
/// use laravel::time::ToSpan;
/// use laravel_kafka::{ConsumerMessage, consumer};
///
/// pub struct Orders;
///
/// impl Orders {
///     async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
///         Ok(())
///     }
/// }
///
/// #[consumer(topics = ["orders"], group_id = "orders", dlq, retries = 3, backoff = 1.seconds())]
/// pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
///     orders.store(message.body()).await
/// }
/// # fn main() {}
/// ```
///
/// `kafka:consume --consumer=store_order` then runs it. The options, which the command line
/// of `kafka:consume` can replace, are:
///
/// | Option | Means |
/// | --- | --- |
/// | `name = "orders"` | The name `--consumer` takes. Defaults to the function's name |
/// | `topics = ["orders"]` | The topics to subscribe to |
/// | `group_id = "orders"` | The consumer group id. Defaults to `KAFKA_CONSUMER_GROUP_ID` |
/// | `dlq`, `dlq = "orders-dlq"` | Send failed messages to the dead letter queue |
/// | `commit = 10` | Commit offsets every ten messages |
/// | `retries = 3` | Retry a failed message three times |
/// | `backoff = 1.seconds()` | Wait between retries |
/// | `stop_on_failure` | Stop consuming when a message fails |
/// | `manual_commit` | Commit offsets from the handler, which takes the `Consumer` |
///
/// For hooks besides `handle`, put it on the `impl` block of a unit struct. The functions take
/// no `self`: `handle` takes the same arguments as a consumer function, `failed` runs when the
/// message fails, before the dead letter queue, and returns a `laravel::Result<()>` (`Ok` marks
/// the message as handled, an error sends it on to the dead letter queue),
/// and `dlq_key` returns the key of the message sent to the dead letter queue:
///
/// ```no_run
/// use laravel_kafka::{ConsumerMessage, HandlerError, consumer};
///
/// pub struct StoreOrder;
///
/// #[consumer(topics = ["orders"], dlq)]
/// impl StoreOrder {
///     async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
///         Ok(())
///     }
///
///     async fn failed(message: &ConsumerMessage, error: &HandlerError) -> laravel::Result<()> {
///         tracing::warn!(offset = message.offset(), %error, "Couldn't store the order");
///         Err(error.clone().into())
///     }
///
///     fn dlq_key(message: &ConsumerMessage) -> Option<Vec<u8>> {
///         message.raw_key().map(<[u8]>::to_vec)
///     }
/// }
/// # fn main() {}
/// ```
pub use laravel_kafka_macros::consumer;

#[doc(hidden)]
pub mod __private {
    pub use crate::consumer::registry::__ConsumerRegistration;
    pub use inventory;

    /// The result of a consumer struct's `failed` hook. Requiring a `laravel::Result<()>` keeps
    /// a hook that returns `()` from marking every failed message as handled.
    pub fn failed(result: laravel::Result<()>) -> crate::HandlerResult {
        result.map_err(crate::HandlerError::from_laravel)
    }
}

/// The types needed to produce and consume messages.
pub mod prelude {
    pub use crate::headers;
    pub use crate::{
        CommitOffsets, Conditionable, Consumer, ConsumerMessage, ConsumerOptions, Handler, HandlerError, HandlerResult,
        KafkaConfig, KafkaServiceProvider, Message, Middleware, Next, Offset, QueueOptions, Sasl, TopicPartition,
        async_trait, consumer,
    };
}

/// The code blocks of the documentation and the README, compiled as doctests.
#[cfg(doctest)]
mod docs {
    include!(concat!(env!("OUT_DIR"), "/docs.rs"));
}
