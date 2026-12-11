//! The `kafka:consume`, `kafka:consumers` and `kafka:restart-consumers` commands.
//!
//! [`KafkaServiceProvider`](crate::KafkaServiceProvider) registers the commands, and discovers
//! the [`#[consumer]`](macro@crate::consumer) functions of the application, which
//! `kafka:consume <name>` runs:
//!
//! ```shell
//! laravel kafka:consume store_order
//! ```

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::container::Inject;
use laravel::event::{Dispatcher, Event};
use tokio::sync::mpsc;

use crate::consumer::{Consumer, ConsumerRegistry, StopReason};
use crate::error::Error;
use crate::events::{
    ConsumerStopped, MessageConsumed, MessageSentToDlq, MessageSkipped, RetryingMessage, StartedConsumingMessage,
};
use crate::factory::Factory;
use crate::message::ConsumerMessage;
use crate::provider::Runtime;
use crate::support::{Conditionable, current_time};

/// Consume Kafka messages using a registered consumer.
///
/// Like a queue worker, the command runs the application's ticks while it consumes, handles
/// each message in a fresh application context, and stops cleanly on Ctrl+C and `SIGTERM`. It
/// writes a line for each message, with its topic, partition, offset, run time and outcome, and
/// why the consumer stopped. When consuming fails, it writes the error and exits with status `1`.
#[derive(Clone, Debug, clap::Parser)]
#[command(name = "kafka:consume")]
pub struct Consume {
    /// The name of the consumer, such as the name of its `#[consumer]` function
    pub consumer: String,

    /// Stop after handling the given number of messages
    #[arg(long, value_parser = at_least_one, allow_hyphen_values = true)]
    pub max_messages: Option<u64>,

    /// Stop after the given number of seconds
    #[arg(long, value_parser = at_least_one, allow_hyphen_values = true)]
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

        let consumer = consumer
            .to_builder(&factory)
            .when(self.max_messages.is_some(), |builder| {
                builder.stop_after_messages(self.max_messages.unwrap_or_default())
            })
            .when(self.max_time.is_some(), |builder| {
                builder.stop_after_seconds(self.max_time.unwrap_or_default())
            })
            .when(self.stop_when_empty, |builder| builder.stop_when_empty())
            .with_application(app)
            .without_signal_handling()
            .build()?;

        let shutdown = console.trap_shutdown()?;

        // The lines are written as the events of this consumer arrive. Nothing is written with
        // `--quiet`, so the events are not listened for then.
        let mut lines = (!console.is_quiet()).then(|| ConsumeOutput::listen(&consumer));

        if lines.is_some() {
            console.info(announcement(&consumer));
        }

        let consuming = consumer.consume_until(async move { shutdown.wait().await });
        tokio::pin!(consuming);

        let mut writer = LineWriter::default();

        let result = loop {
            tokio::select! {
                biased;
                Some(line) = next_line(&mut lines) => writer.write(console, line),
                result = &mut consuming => break result,
            }
        };

        if let Some(lines) = &mut lines {
            while let Ok(line) = lines.receiver.try_recv() {
                writer.write(console, line);
            }
        }

        match result {
            Ok(()) => Ok(0),
            // The consumer reported the failure that stopped it, so the error is only written.
            Err(error @ Error::StoppedOnFailure { reported: true, .. }) => {
                console.error(error_lines(&error, console.is_verbose()));
                Ok(1)
            }
            // Any other error was not reported, such as an error received from Kafka, or the stop
            // when the reporting rules of the application skipped the failure of the message. It
            // is returned, so the console writes it with its causes and reports it.
            Err(error) => Err(error.into()),
        }
    }
}

/// Parse a message or time limit, which must be a whole number of at least 1. Negative numbers
/// reach it too, as the options allow values starting with a hyphen, so they are rejected with
/// the same error instead of being taken for another option.
fn at_least_one(value: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .ok()
        .filter(|limit| *limit >= 1)
        .ok_or_else(|| "must be a whole number of at least 1".to_owned())
}

/// Say what the command consumes, like `queue:work` says which queues it works.
fn announcement(consumer: &Consumer) -> String {
    let topics = match consumer.topics() {
        [] => "the assigned partitions".to_owned(),
        topics => topics
            .iter()
            .map(|topic| format!("`{topic}`"))
            .collect::<Vec<_>>()
            .join(", "),
    };
    let group = consumer
        .group_id()
        .map(|group| format!(" as the `{group}` group"))
        .unwrap_or_default();

    format!(
        "Consuming {topics} on the `{}` connection{group}. Press Ctrl+C to stop.",
        consumer.connection_name()
    )
}

/// The error, and the error that caused it. In verbose mode, every error of the chain.
fn error_lines(error: &(dyn std::error::Error + 'static), verbose: bool) -> String {
    let causes = std::iter::successors(error.source(), |cause| cause.source());
    let causes: Vec<_> = if verbose {
        causes.collect()
    } else {
        causes.take(1).collect()
    };

    std::iter::once(error.to_string())
        .chain(causes.into_iter().map(|cause| format!("Caused by: {cause}")))
        .collect::<Vec<_>>()
        .join("\n")
}

async fn next_line(lines: &mut Option<ConsumeOutput>) -> Option<Line> {
    match lines {
        Some(lines) => lines.receiver.recv().await,
        None => std::future::pending().await,
    }
}

/// What happened to the consumer a `kafka:consume` command runs, sent by the listeners of the
/// package events, and written by the command.
#[derive(Debug)]
pub(crate) enum Line {
    Started {
        message: String,
        at: Instant,
    },
    Finished {
        message: String,
        outcome: Outcome,
        at: Instant,
    },
    Stopped {
        reason: StopReason,
    },
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Outcome {
    Done,
    Retry,
    Dlq,
    Skipped,
    Fail,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Outcome::Done => "DONE",
            Outcome::Retry => "RETRY",
            Outcome::Dlq => "DLQ",
            Outcome::Skipped => "SKIPPED",
            Outcome::Fail => "FAIL",
        }
    }
}

/// The `kafka:consume` commands running in an application, each with the consumer it runs. The
/// listeners are registered once, by the service provider, and send the events of a consumer to
/// the command running it, so running the command several times in one process does not add
/// listeners, and the events of other consumers, such as one a handler runs, are left out.
#[derive(Default)]
pub(crate) struct ConsumeCommands(Mutex<Vec<(Consumer, mpsc::UnboundedSender<Line>)>>);

impl ConsumeCommands {
    fn send(&self, consumer: &Consumer, line: impl FnOnce() -> Line) {
        let commands = self.0.lock().unwrap_or_else(PoisonError::into_inner);

        if let Some((_, sender)) = commands.iter().find(|(running, _)| running.same_as(consumer)) {
            let _ = sender.send(line());
        }
    }
}

/// The lines of the consumer a command runs, until it is dropped.
struct ConsumeOutput {
    commands: Option<Arc<ConsumeCommands>>,
    consumer: Consumer,
    receiver: mpsc::UnboundedReceiver<Line>,
}

impl ConsumeOutput {
    fn listen(consumer: &Consumer) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        let commands = Runtime::with_current(|runtime, _| runtime.consume_commands());

        if let Some(commands) = &commands {
            commands
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((consumer.clone(), sender));
        }

        Self {
            commands,
            consumer: consumer.clone(),
            receiver,
        }
    }
}

impl Drop for ConsumeOutput {
    fn drop(&mut self) {
        if let Some(commands) = &self.commands {
            commands
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|(consumer, _)| !consumer.same_as(&self.consumer));
        }
    }
}

/// Register the listeners writing the lines of `kafka:consume`.
pub(crate) fn listen(events: &mut Dispatcher) {
    events
        .listen(started_consuming)
        .listen(consumed)
        .listen(retrying)
        .listen(sent_to_dlq)
        .listen(skipped)
        .listen(stopped);
}

fn send(consumer: &Consumer, line: impl FnOnce() -> Line) {
    Runtime::with_current(|runtime, _| runtime.consume_commands().send(consumer, line));
}

fn finished(consumer: &Consumer, message: &ConsumerMessage, outcome: Outcome) {
    send(consumer, || Line::Finished {
        message: name(message),
        outcome,
        at: Instant::now(),
    });
}

async fn started_consuming(event: Event<StartedConsumingMessage>) {
    send(&event.consumer, || Line::Started {
        message: name(&event.message),
        at: Instant::now(),
    });
}

async fn consumed(event: Event<MessageConsumed>) {
    finished(&event.consumer, &event.message, Outcome::Done);
}

async fn retrying(event: Event<RetryingMessage>) {
    finished(&event.consumer, &event.message, Outcome::Retry);
}

async fn sent_to_dlq(event: Event<MessageSentToDlq>) {
    finished(&event.consumer, &event.message, Outcome::Dlq);
}

async fn skipped(event: Event<MessageSkipped>) {
    finished(&event.consumer, &event.message, Outcome::Skipped);
}

async fn stopped(event: Event<ConsumerStopped>) {
    send(&event.consumer, || Line::Stopped { reason: event.reason });
}

/// The message as `topic-partition@offset`.
fn name(message: &ConsumerMessage) -> String {
    format!("{}-{}@{}", message.topic_name(), message.partition(), message.offset())
}

/// Writes the lines of a command, like `queue:work` writes its jobs: the message, its outcome
/// and how long it ran since it was received.
#[derive(Default)]
struct LineWriter {
    /// The message being handled, and when it was received.
    current: Option<(String, Instant)>,
}

impl LineWriter {
    fn write(&mut self, console: &mut Console, line: Line) {
        match line {
            Line::Started { message, at } => self.current = Some((message, at)),
            Line::Finished { message, outcome, at } => {
                let started = self.current.as_ref().map_or(at, |(_, started)| *started);
                write_outcome(console, &message, outcome, at.saturating_duration_since(started));

                if !matches!(outcome, Outcome::Retry) {
                    self.current = None;
                }
            }
            Line::Stopped { reason } => {
                // A message that was received but did not finish stopped the consumer.
                if let Some((message, started)) = self.current.take() {
                    write_outcome(console, &message, Outcome::Fail, started.elapsed());
                }

                console.info(format!("Consumer stopped. {}.", reason.description()));
            }
        }
    }
}

fn write_outcome(console: &mut Console, message: &str, outcome: Outcome, duration: Duration) {
    let line = format!("{message} {}  {}", outcome.as_str(), elapsed(duration));

    match outcome {
        Outcome::Done => console.success(line),
        Outcome::Retry | Outcome::Dlq | Outcome::Skipped => console.warn(line),
        Outcome::Fail => console.error(line),
    }
}

/// How long something took, as `12.3ms` or `1.25s`, and from a minute up as its two largest
/// whole units, as `1m 5s` or `2h 15m`, the way Laravel for Rust writes the run time of a job.
fn elapsed(duration: Duration) -> String {
    if duration < Duration::from_secs(1) {
        return format!("{:.1}ms", duration.as_secs_f64() * 1000.0);
    }

    if duration < Duration::from_secs(60) {
        return format!("{:.2}s", duration.as_secs_f64());
    }

    let seconds = duration.as_secs();
    let units = [
        (seconds / 86_400, "d"),
        (seconds / 3_600 % 24, "h"),
        (seconds / 60 % 60, "m"),
        (seconds % 60, "s"),
    ];
    let largest = units.iter().position(|(count, _)| *count > 0).unwrap_or(3);
    let (count, unit) = units[largest];

    match units.get(largest + 1) {
        Some((next, next_unit)) if *next > 0 => format!("{count}{unit} {next}{next_unit}"),
        _ => format!("{count}{unit}"),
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
    fn run_times_are_written_like_the_jobs_of_queue_work() {
        assert_eq!(elapsed(Duration::from_micros(1_250)), "1.2ms");
        assert_eq!(elapsed(Duration::from_millis(1_250)), "1.25s");
        assert_eq!(elapsed(Duration::from_secs(65)), "1m 5s");
        assert_eq!(elapsed(Duration::from_secs(180)), "3m");
        assert_eq!(elapsed(Duration::from_secs(8_100)), "2h 15m");
    }

    #[test]
    fn errors_are_written_with_their_cause_or_their_whole_chain() {
        #[derive(Debug)]
        struct Chained(&'static str, Option<Box<Chained>>);

        impl std::fmt::Display for Chained {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.0)
            }
        }

        impl std::error::Error for Chained {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                self.1.as_deref().map(|cause| cause as _)
            }
        }

        let error = Chained(
            "Stopped",
            Some(Box::new(Chained(
                "The order is invalid",
                Some(Box::new(Chained("Timed out", None))),
            ))),
        );

        assert_eq!(error_lines(&error, false), "Stopped\nCaused by: The order is invalid");
        assert_eq!(
            error_lines(&error, true),
            "Stopped\nCaused by: The order is invalid\nCaused by: Timed out"
        );
        assert_eq!(error_lines(&Chained("Stopped", None), true), "Stopped");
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
