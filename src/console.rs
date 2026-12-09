//! The `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands.
//!
//! [`KafkaServiceProvider`](crate::KafkaServiceProvider) registers the commands, and discovers
//! the [`#[consumer]`](macro@crate::consumer) functions of the application, which
//! `kafka:consume <name>` runs:
//!
//! ```shell
//! laravel kafka:consume store_order
//! ```

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::container::Inject;

use crate::consumer::ConsumerRegistry;
use crate::factory::Factory;
use crate::support::{Conditionable, current_time};

/// Consume Kafka messages using a registered consumer.
///
/// Like a queue worker, the command runs the application's ticks while it consumes, handles
/// each message in a fresh application context, and stops cleanly on Ctrl+C and `SIGTERM`.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:consume")]
pub struct Consume {
    /// The name of the consumer, such as the name of its `#[consumer]` function
    pub consumer: String,

    /// Stop after handling the given number of messages
    #[arg(long)]
    pub max_messages: Option<u64>,

    /// Stop after the given number of seconds
    #[arg(long)]
    pub max_time: Option<u64>,

    /// Stop once there are no messages left in the assigned partitions
    #[arg(long)]
    pub stop_when_empty: bool,
}

#[laravel::console::command(with_ticks)]
impl Consume {
    async fn handle(self, console: &mut Console, app: &Application, factory: Inject<Factory>) -> laravel::Result<u8> {
        let Some(consumer) = factory.consumers().get(&self.consumer) else {
            console.error(format!("The consumer [{}] is not registered.", self.consumer));
            return Ok(1);
        };

        if consumer.options().subscribed_topics().is_empty() && !consumer.options().is_configured() {
            console.error(format!("The consumer [{}] has no topics.", self.consumer));
            return Ok(1);
        }

        let builder = consumer
            .to_builder(&factory)
            .when(self.max_messages.is_some_and(|max| max > 0), |builder| {
                builder.stop_after_messages(self.max_messages.unwrap_or_default())
            })
            .when(self.max_time.is_some_and(|max| max > 0), |builder| {
                builder.stop_after_seconds(self.max_time.unwrap_or_default())
            })
            .when(self.stop_when_empty, |builder| builder.stop_when_empty())
            .with_application(app)
            .without_signal_handling();

        let shutdown = console.trap_shutdown()?;

        builder
            .build()?
            .consume_until(async move { shutdown.wait().await })
            .await?;

        Ok(0)
    }
}

/// List the registered Kafka consumers.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:consumers")]
pub struct Consumers {}

#[laravel::console::command]
impl Consumers {
    async fn handle(self, console: &mut Console, registry: Inject<ConsumerRegistry>, factory: Inject<Factory>) {
        let mut consumers = registry.consumers().peekable();

        if consumers.peek().is_none() {
            console.info("No Kafka consumers are registered.");
            return;
        }

        for consumer in consumers {
            let options = consumer.options();
            let topics = match options.subscribed_topics().join(",") {
                topics if topics.is_empty() => "no topics".to_owned(),
                topics => topics,
            };
            let connection = options
                .connection_name()
                .unwrap_or_else(|| factory.default_connection_name());
            let group = options.consumer_group().map_or_else(
                || {
                    factory
                        .config()
                        .connection(connection)
                        .map_or_else(String::new, |config| config.consumer.group_id.clone())
                },
                str::to_owned,
            );

            console.line(format!(
                "{}  {}  (connection: {connection}, group: {group}, topics: {topics})",
                consumer.name(),
                consumer.path()
            ));
        }
    }
}

/// Restart Kafka consumers, every one of them or the named ones.
///
/// Consumers stop once they finish the message they are handling, so a process manager can
/// start them again with the new code.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:restart-consumers")]
pub struct RestartConsumers {
    /// The names of the consumers to restart. Every consumer is restarted when none is given
    pub consumers: Vec<String>,
}

#[laravel::console::command]
impl RestartConsumers {
    async fn handle(self, console: &mut Console, factory: Inject<Factory>) -> laravel::Result<()> {
        let store = factory.restart_signal_store();

        if let Some(warning) = store.reaches_other_processes()? {
            console.warn(warning);
        }

        if self.consumers.is_empty() {
            store.signal_restart(None, current_time()).await?;
            console.success("Kafka consumers restart signal sent.");
            return Ok(());
        }

        for consumer in &self.consumers {
            store.signal_restart(Some(consumer), current_time()).await?;
        }

        console.success(format!(
            "Kafka consumers restart signal sent to: {}.",
            self.consumers.join(", ")
        ));

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn it_parses_the_consumer_and_its_limits() {
        let command = Consume::try_parse_from([
            "kafka:consume",
            "store_order",
            "--max-messages=10",
            "--max-time=30",
            "--stop-when-empty",
        ])
        .unwrap();

        assert_eq!(command.consumer, "store_order");
        assert_eq!(command.max_messages, Some(10));
        assert_eq!(command.max_time, Some(30));
        assert!(command.stop_when_empty);
    }

    #[test]
    fn the_consumer_is_required() {
        assert!(Consume::try_parse_from(["kafka:consume"]).is_err());
    }

    #[test]
    fn consumers_to_restart_are_optional() {
        assert!(
            RestartConsumers::try_parse_from(["kafka:restart-consumers"])
                .unwrap()
                .consumers
                .is_empty()
        );
        assert_eq!(
            RestartConsumers::try_parse_from(["kafka:restart-consumers", "orders", "payments"])
                .unwrap()
                .consumers,
            ["orders", "payments"]
        );
    }
}
