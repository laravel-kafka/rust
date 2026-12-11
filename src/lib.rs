//! # Laravel Kafka
//!
//! Produce and consume Kafka messages in [Laravel for Rust](https://laravel.com/rust)
//! applications, with the API of the [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka)
//! PHP package.
//!
//! Register the [`KafkaServiceProvider`] in `src/app.rs`. It reads the [`KafkaConfig`] section
//! from the environment, binds the services producers and consumers use, discovers the
//! [`#[consumer]`](macro@consumer) functions of your `app` crate, and registers the
//! `kafka:consume`, `kafka:consumers` and `kafka:restart` commands:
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
//! #[consumer(topics = ["orders"], group = "orders", dlq = "orders-dlq")]
//! pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
//!     orders.store(message.body()).await
//! }
//! # fn main() {}
//! ```
//!
//! Then run them with `laravel kafka:consume store_order`, or build one in your own code with
//! [`consumer_for()`]. Consumers can also be built from scratch, with [`consumer()`].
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
    Backoff, CommitOffsets, Committer, CommitterFactory, Consumer, ConsumerBuilder, ConsumerConfig, ConsumerOptions,
    ConsumerRegistry, DeadLetterHeaders, Handler, HandlerArgument, HandlerFn, HandlerOutput, Middleware, Next,
    QueueOptions, RegisteredConsumer, StopReason,
};
pub use context::{DeliveryReport, KafkaContext, RebalanceEvent};
pub use error::{BoxError, Error, HandlerError, HandlerResult, Result};
pub use facade::{
    config, configure, connection, consumer, consumer_for, create_consumer, default_connection, factory, flush, lag,
    publish, publish_sync, swap, transaction,
};
pub use factory::Factory;
pub use message::{ConsumerMessage, Headers, Message, Offset, TopicPartition};
pub use producer::{PendingMessage, Producer};
pub use provider::{CacheRestartSignalStore, KafkaServiceProvider};
pub use support::Conditionable;
pub use testing::{KafkaFake, fake};

/// Declares a named consumer, the equivalent of the consumer classes of the PHP package, which
/// [`KafkaServiceProvider`] discovers and `kafka:consume <name>` runs.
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
/// #[consumer(topics = ["orders"], group = "orders", dlq = "orders-dlq", tries = 4, backoff = [1.seconds(), 5.seconds()])]
/// pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
///     orders.store(message.body()).await
/// }
/// # fn main() {}
/// ```
///
/// `kafka:consume store_order` then runs it, and [`consumer_for("store_order")`](consumer_for())
/// builds it. The options are:
///
/// | Option | Means |
/// | --- | --- |
/// | `name = "orders"` | The name of the consumer. Defaults to the function's name |
/// | `topics = ["orders"]` | The topics to subscribe to |
/// | `connection = "analytics"` | The connection to consume from. Defaults to the default connection |
/// | `group = "orders"` | The consumer group. Defaults to the group of the connection |
/// | `tries = 4` | Handle a failing message up to four times, the first attempt included, before it fails. Defaults to 1 and must be at least 1 |
/// | `backoff = 1.seconds()`, `backoff = [1.seconds(), 5.seconds()]` | Wait before each retry, the last duration repeating |
/// | `dlq = "orders-dlq"` | Send failed messages to the given dead letter queue topic |
/// | `skip_failed_messages` | Skip failed messages without a dead letter queue, instead of stopping. Consumer functions only |
/// | `queued`, `queue = "kafka"`, `queue_connection = "redis"` | Handle each message on the application's queue |
///
/// For more than that, put it on the `impl` block of a unit struct. The functions take no
/// `self`: `handle` takes the same arguments as a consumer function, `failed` is notified when a
/// message is handled as failed, once its tries are used, before it is sent to the dead letter
/// queue, skipped, or stops the consumer, `should_skip_failed_message` decides whether a failed
/// message is skipped when there is no dead letter queue, and `configure` receives the consumer
/// builder for everything the options don't cover, such as middlewares, manual commits or
/// callbacks, or a dead letter queue named after the first topic with `with_dlq()`. `failed`
/// can't change what happens to the message, and an error it returns is reported.
///
/// ```no_run
/// use laravel_kafka::{ConsumerBuilder, ConsumerMessage, HandlerError, consumer};
///
/// pub struct StoreOrder;
///
/// #[consumer(topics = ["orders"], tries = 3)]
/// impl StoreOrder {
///     async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
///         Ok(())
///     }
///
///     async fn failed(message: &ConsumerMessage, error: &HandlerError) {
///         tracing::warn!(offset = message.offset(), %error, "Couldn't store the order");
///     }
///
///     fn should_skip_failed_message(error: &HandlerError) -> bool {
///         error.code() == 422
///     }
///
///     fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
///         builder.with_auto_commit(false).with_option("fetch.min.bytes", 1024)
///     }
/// }
/// # fn main() {}
/// ```
pub use laravel_kafka_macros::consumer;

/// The options `#[consumer]` rejects, checked by compiling them.
///
/// ```compile_fail
/// use laravel_kafka::{ConsumerMessage, consumer};
///
/// #[consumer(topics = ["orders"], tries = 0)]
/// pub async fn store_order(message: ConsumerMessage) {}
/// # fn main() {}
/// ```
///
/// ```compile_fail
/// use laravel_kafka::{ConsumerMessage, consumer};
///
/// #[consumer(topics = ["orders"], retries = 3)]
/// pub async fn store_order(message: ConsumerMessage) {}
/// # fn main() {}
/// ```
///
/// ```compile_fail
/// use laravel_kafka::{ConsumerMessage, consumer};
///
/// #[consumer(topics = ["orders"], dlq)]
/// pub async fn store_order(message: ConsumerMessage) {}
/// # fn main() {}
/// ```
///
/// ```compile_fail
/// use laravel_kafka::{ConsumerMessage, consumer};
///
/// pub struct StoreOrder;
///
/// #[consumer(topics = ["orders"], skip_failed_messages)]
/// impl StoreOrder {
///     async fn handle(message: ConsumerMessage) {}
/// }
/// # fn main() {}
/// ```
///
/// ```compile_fail
/// use laravel_kafka::{ConsumerMessage, HandlerError, consumer};
///
/// pub struct StoreOrder;
///
/// #[consumer(topics = ["orders"])]
/// impl StoreOrder {
///     async fn handle(message: ConsumerMessage) {}
///
///     fn should_skip_failed_message(error: HandlerError) -> bool {
///         true
///     }
/// }
/// # fn main() {}
/// ```
#[cfg(doctest)]
pub struct ConsumerCompileErrors;

#[doc(hidden)]
pub mod __private {
    pub use crate::consumer::registry::__ConsumerRegistration;
    pub use inventory;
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
