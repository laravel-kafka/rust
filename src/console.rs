//! The `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands.
//!
//! [`KafkaServiceProvider`](crate::KafkaServiceProvider) registers the commands, and discovers
//! the [`#[consumer]`](macro@crate::consumer) functions of the application, which
//! `kafka:consume --consumer=<name>` runs:
//!
//! ```shell
//! cargo run -- kafka:consume --consumer=store_order
//! ```

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::container::Inject;

use crate::config::Sasl;
use crate::consumer::ConsumerRegistry;
use crate::factory::Factory;
use crate::support::current_time;

fn optional(value: Option<String>) -> Option<String> {
    value.filter(|value| value != "?" && !value.is_empty())
}

/// Consume messages with a registered Kafka consumer.
///
/// The options keep the names of the PHP command, such as `--groupId`, and accept their
/// kebab case spelling too, such as `--group-id`. Each option replaces the setting the
/// consumer declares. Like a queue worker, the command runs the application's ticks while it
/// consumes, and handles each message in a fresh application context.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:consume")]
pub struct Consume {
    /// The consumer which will consume messages in the specified topic
    #[arg(long)]
    pub consumer: Option<String>,

    /// The topics to listen for messages (topic1,topic2,...,topicN)
    #[arg(long)]
    pub topics: Option<String>,

    /// The deserializer to use when consuming messages
    #[arg(long)]
    pub deserializer: Option<String>,

    /// The consumer group id
    #[arg(long = "groupId", alias = "group-id")]
    pub group_id: Option<String>,

    /// The commit batch size
    #[arg(long)]
    pub commit: Option<usize>,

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
impl Consume {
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

        let Some(consumer) = registry.get(&consumer_name) else {
            console.error(format!("The consumer [{consumer_name}] is not registered."));
            return Ok(1);
        };

        let options = consumer.options();

        let topics: Vec<String> = match optional(self.topics.clone()) {
            Some(topics) => topics
                .split(',')
                .map(str::trim)
                .filter(|topic| !topic.is_empty())
                .map(String::from)
                .collect(),
            None => options.subscribed_topics().to_vec(),
        };

        if topics.is_empty() {
            console.error("The [--topics] option is required.");
            return Ok(1);
        }

        let config = factory.config();

        let security_protocol = optional(self.security_protocol.clone())
            .filter(|protocol| protocol.chars().count() > 1)
            .unwrap_or_else(|| config.security_protocol.clone());

        let mut builder = options
            .apply(
                factory
                    .consumer(topics)
                    .with_brokers(config.brokers.clone())
                    .with_consumer_group_id(config.consumer_group_id.clone())
                    .with_auto_commit(config.auto_commit),
            )
            .with_security_protocol(security_protocol.clone())
            .with_max_messages(self.max_message.filter(|max| *max >= 1).unwrap_or(-1))
            .with_max_time(self.max_time)
            .with_application(app)
            .without_signal_handling()
            .using_shared_handler(consumer.runner());

        if let Some(group_id) = optional(self.group_id.clone()) {
            builder = builder.with_consumer_group_id(group_id);
        }

        if let Some(size) = self.commit {
            builder = builder.with_commit_batch_size(size);
        }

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

/// List the registered Kafka consumers.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:consumers")]
pub struct Consumers {}

#[laravel::console::command]
impl Consumers {
    async fn handle(self, console: &mut Console, registry: Inject<ConsumerRegistry>) {
        let mut consumers = registry.consumers().peekable();

        if consumers.peek().is_none() {
            console.info("No Kafka consumers are registered.");
            return;
        }

        for consumer in consumers {
            let topics = consumer.options().subscribed_topics().join(",");
            let topics = if topics.is_empty() {
                "no topics".to_owned()
            } else {
                topics
            };

            console.line(format!("{}  {}  ({topics})", consumer.name(), consumer.path()));
        }
    }
}

/// Restart all Kafka consumers.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:restart-consumers")]
pub struct RestartConsumers {}

#[laravel::console::command]
impl RestartConsumers {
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
        let command = Consume::try_parse_from([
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
        assert_eq!(command.group_id.as_deref(), Some("group"));
        assert_eq!(command.max_message, Some(10));
        assert_eq!(command.max_time, 30);
        assert_eq!(optional(command.dlq), None);
    }

    #[test]
    fn it_parses_the_kebab_case_option_names() {
        let command =
            Consume::try_parse_from(["kafka:consume", "--group-id=group", "--max-message=5", "--max-time=1"]).unwrap();

        assert_eq!(command.group_id.as_deref(), Some("group"));
        assert_eq!(command.max_message, Some(5));
        assert_eq!(command.max_time, 1);
    }
}
