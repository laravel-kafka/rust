//! The `kafka:consume` and `kafka:restart-consumers` commands.
//!
//! [`KafkaServiceProvider`](crate::KafkaServiceProvider) registers both commands. The PHP
//! package resolves the `--consumer` and `--deserializer` classes from the container. Rust has
//! no runtime class lookup, so handlers and deserializers are registered by name on the
//! provider instead:
//!
//! ```no_run
//! use std::process::ExitCode;
//!
//! use laravel::Application;
//! use laravel::container::Inject;
//! use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};
//!
//! pub struct Orders;
//!
//! async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
//!     println!("Storing order {}", message.body()["id"]);
//!     Ok(())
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

use std::marker::PhantomData;
use std::sync::Arc;

use indexmap::IndexMap;
use laravel::Application;
use laravel::console::{Console, clap};
use laravel::container::Inject;

use crate::config::Sasl;
use crate::consumer::{FnHandler, Handler, HandlerFn};
use crate::factory::Factory;
use crate::serializers::MessageDeserializer;
use crate::support::current_time;

/// The handlers and deserializers available to the `kafka:consume` command.
///
/// Register them with [`KafkaServiceProvider`](crate::KafkaServiceProvider), which binds the
/// registry in the container.
#[derive(Clone, Default)]
pub struct ConsumerRegistry {
    handlers: IndexMap<String, Arc<dyn Handler>>,
    deserializers: IndexMap<String, Arc<dyn MessageDeserializer>>,
}

impl ConsumerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a [`Handler`], used with `--consumer=<name>`.
    pub fn handler(mut self, name: impl Into<String>, handler: impl Handler) -> Self {
        self.handlers.insert(name.into(), Arc::new(handler));
        self
    }

    /// Register a handler function, used with `--consumer=<name>`. See [`HandlerFn`].
    pub fn handler_fn<Args: 'static>(self, name: impl Into<String>, handler: impl HandlerFn<Args>) -> Self {
        self.handler(name, FnHandler(handler, PhantomData))
    }

    /// Register a deserializer, used with `--deserializer=<name>`.
    pub fn deserializer(mut self, name: impl Into<String>, deserializer: impl MessageDeserializer) -> Self {
        self.deserializers.insert(name.into(), Arc::new(deserializer));
        self
    }

    /// The handler registered as `name`.
    pub fn get_handler(&self, name: &str) -> Option<Arc<dyn Handler>> {
        self.handlers.get(name).cloned()
    }

    /// The deserializer registered as `name`.
    pub fn get_deserializer(&self, name: &str) -> Option<Arc<dyn MessageDeserializer>> {
        self.deserializers.get(name).cloned()
    }

    /// The names of the registered handlers.
    pub fn handler_names(&self) -> impl Iterator<Item = &str> {
        self.handlers.keys().map(String::as_str)
    }
}

fn optional(value: Option<String>) -> Option<String> {
    value.filter(|value| value != "?" && !value.is_empty())
}

/// A Kafka Consumer for Laravel.
///
/// The options keep the names of the PHP command, such as `--groupId`, and accept their
/// kebab case spelling too, such as `--group-id`. Like a queue worker, the command runs the
/// application's ticks while it consumes, and handles each message in a fresh application
/// context.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:consume")]
pub struct ConsumeCommand {
    /// The topics to listen for messages (topic1,topic2,...,topicN)
    #[arg(long)]
    pub topics: Option<String>,

    /// The consumer which will consume messages in the specified topic
    #[arg(long)]
    pub consumer: Option<String>,

    /// The deserializer to use when consuming messages
    #[arg(long)]
    pub deserializer: Option<String>,

    /// The consumer group id
    #[arg(long = "groupId", alias = "group-id", default_value = "anonymous")]
    pub group_id: String,

    /// The commit batch size
    #[arg(long, default_value_t = 1)]
    pub commit: usize,

    /// The Dead Letter Queue
    #[arg(long)]
    pub dlq: Option<String>,

    /// The max number of messages that should be handled
    #[arg(long = "maxMessage", alias = "max-message")]
    pub max_message: Option<i64>,

    /// The max number of seconds that a consumer should run
    #[arg(long = "maxTime", alias = "max-time", default_value_t = 0)]
    pub max_time: u64,

    /// The security protocol
    #[arg(long = "securityProtocol", alias = "security-protocol")]
    pub security_protocol: Option<String>,
}

#[laravel::console::command(with_ticks)]
impl ConsumeCommand {
    async fn handle(
        self,
        console: &mut Console,
        app: &Application,
        factory: Inject<Factory>,
        registry: Inject<ConsumerRegistry>,
    ) -> laravel::Result<u8> {
        let Some(consumer_name) = optional(self.consumer.clone()) else {
            console.error("The [--consumer] option is required.");
            return Ok(1);
        };

        let topics: Vec<String> = optional(self.topics.clone())
            .map(|topics| {
                topics
                    .split(',')
                    .map(str::trim)
                    .filter(|topic| !topic.is_empty())
                    .map(String::from)
                    .collect()
            })
            .unwrap_or_default();

        if topics.is_empty() {
            console.error("The [--topics] option is required.");
            return Ok(1);
        }

        let Some(handler) = registry.get_handler(&consumer_name) else {
            console.error(format!("The consumer [{consumer_name}] is not registered."));
            return Ok(1);
        };

        let config = factory.config();

        let group_id = if self.group_id.chars().count() > 1 {
            self.group_id.clone()
        } else {
            config.consumer_group_id.clone()
        };

        let security_protocol = optional(self.security_protocol.clone())
            .filter(|protocol| protocol.chars().count() > 1)
            .unwrap_or_else(|| config.security_protocol.clone());

        let mut builder = factory
            .consumer(topics)
            .with_brokers(config.brokers.clone())
            .with_consumer_group_id(group_id)
            .with_commit_batch_size(self.commit)
            .with_auto_commit(true)
            .with_security_protocol(security_protocol.clone())
            .with_max_messages(self.max_message.filter(|max| *max >= 1).unwrap_or(-1))
            .with_max_time(self.max_time)
            .with_application(app)
            .without_signal_handling()
            .using_shared_handler(handler);

        if let (Some(username), Some(password)) = (config.sasl.username.clone(), config.sasl.password.clone()) {
            builder = builder.with_sasl(
                Sasl::new(username, password, config.sasl.mechanisms.clone()).with_security_protocol(security_protocol),
            );
        }

        if let Some(dlq) = optional(self.dlq.clone()).filter(|dlq| dlq.chars().count() > 1) {
            builder = builder.with_dlq_topic(dlq);
        }

        if let Some(name) = optional(self.deserializer.clone()) {
            let Some(deserializer) = registry.get_deserializer(&name) else {
                console.error(format!("The deserializer [{name}] is not registered."));
                return Ok(1);
            };

            builder = builder.using_shared_deserializer(deserializer);
        }

        let shutdown = console.trap_shutdown()?;

        builder
            .build()?
            .consume_until(async move { shutdown.wait().await })
            .await?;

        Ok(0)
    }
}

/// Restart all Kafka consumers.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:restart-consumers")]
pub struct RestartConsumersCommand {}

#[laravel::console::command]
impl RestartConsumersCommand {
    async fn handle(self, console: &mut Console, factory: Inject<Factory>) -> laravel::Result<()> {
        factory.restart_signal_store().signal_restart(current_time()).await?;

        console.success("Kafka consumers restart signal sent.");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn it_parses_the_php_option_names() {
        let command = ConsumeCommand::try_parse_from([
            "kafka:consume",
            "--topics=orders,payments",
            "--consumer=App\\Kafka\\Handler",
            "--groupId=group",
            "--maxMessage=10",
            "--maxTime=30",
            "--dlq=?",
        ])
        .unwrap();

        assert_eq!(command.topics.as_deref(), Some("orders,payments"));
        assert_eq!(command.group_id, "group");
        assert_eq!(command.max_message, Some(10));
        assert_eq!(command.max_time, 30);
        assert_eq!(optional(command.dlq), None);
    }

    #[test]
    fn it_parses_the_kebab_case_option_names() {
        let command =
            ConsumeCommand::try_parse_from(["kafka:consume", "--group-id=group", "--max-message=5", "--max-time=1"])
                .unwrap();

        assert_eq!(command.group_id, "group");
        assert_eq!(command.max_message, Some(5));
        assert_eq!(command.max_time, 1);
    }
}
