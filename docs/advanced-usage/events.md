---
title: Events
weight: 10
---

The package dispatches events while it publishes and consumes messages, which you can listen to for logging, monitoring or metrics. They derive the framework's `laravel::event::Event` and go through the application's event dispatcher, so you listen for them like any other event of your application. They all live in the `laravel_kafka::events` module.

A listener is an async function marked with `#[listener]`, whose first argument is `Event<T>`, which dereferences to the event. Laravel discovers the listeners of your `app` crate when the application boots, so there is nothing to register:

```rust no_run
use laravel::event::{Event, listener};
use laravel_kafka::events::MessageFailed;

#[listener]
pub async fn log_failed_message(event: Event<MessageFailed>) {
    tracing::warn!(
        consumer = event.consumer.name(),
        topic = event.message.topic_name(),
        offset = event.message.offset(),
        error = %event.error,
        "Kafka message failed"
    );
}

fn main() {}
```

Like other listeners, they may take `Inject<T>` services and `Section<T>` config sections after the event. To register a listener without `#[listener]`, such as one defined in another crate, call `events.listen` in `with_events`:

```rust no_run
// src/app.rs
use laravel::Application;
use laravel::event::Event;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::MessageConsumed;

async fn count_consumed(event: Event<MessageConsumed>) {
    tracing::debug!(offset = event.message.offset(), "Consumed a Kafka message");
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _config| {
            events.listen(count_consumed);
        })
}
```

Events are only dispatched inside a Laravel application, such as in a console command, a request, a queued job or a test. Producers and consumers used outside an application work the same, without dispatching events.

Listeners run before the producer or consumer continues, so a slow listener slows down your producers and consumers. A failing listener is logged under the `laravel_kafka` target, and does not fail the message being published or consumed. Like with any event, the listeners registered after the failing one are skipped.

To follow a message across events and applications, use its [message id](/producing-messages/configuring-message-payload), stored in the `laravel-kafka::message-id` header by default. Published messages return it from `message_id()`, the delivery events have a `message_identifier` field, and `MessageSentToDlq` has a `message_identifier()` method. For consumed messages, read the header with `message.header("laravel-kafka::message-id")`.

### Producer events

| Event | Dispatched when | Fields |
| --- | --- | --- |
| `PublishingMessage` | A message is about to be queued on the producer. | `message`, the `Message` being published, and `connection`. |
| `MessagePublished` | A message was queued on the producer. It is delivered in the background, so this does not mean Kafka received it. | `message`, the published `Message`, and `connection`. |
| `MessageDelivered` | Kafka acknowledged a queued message. | `topic`, `partition`, `offset`, `key` (as bytes), `message_identifier` and `connection`. |
| `MessageDeliveryFailed` | A queued message could not be delivered, for instance because its topic does not exist or it was not acknowledged in time. | `topic`, `partition`, `key`, `payload` (the body encoded as JSON), `headers`, `error_code`, `error`, `message_identifier` and `connection`. |
| `CouldNotPublishMessage` | Flushing the producer failed, because a queued message could not be delivered. The error is also returned by the flush, or reported when the flush happens in the background. | `error_code`, `message` (the error message) and `connection`. |

The `connection` of the producer events is the name of the connection the message was published on, so listeners can tell the clusters of an application apart, or publish a message again on the same one.

The producer waits for the delivery of the queued messages when it flushes them, so `MessageDelivered` and `MessageDeliveryFailed` are dispatched when the messages are flushed. See [sending multiple messages](/advanced-usage/sending-multiple-messages-with-the-same-producer) for when that happens.

### Consumer events

Every consumer event has a `consumer` field, the `Consumer` that dispatched it. Its `name()`, `connection_name()`, `group_id()` and `topics()` methods tell which consumer it is.

| Event | Dispatched when | Other fields |
| --- | --- | --- |
| `ConsumerStarting` | The consumer starts consuming, before it connects to Kafka. | |
| `PartitionsAssigned` | Partitions were assigned to the consumer, on a consumer group rebalance. | `partitions`, a `Vec<TopicPartition>`. |
| `PartitionsRevoked` | Partitions were revoked from the consumer, on a consumer group rebalance. | `partitions`, a `Vec<TopicPartition>`. |
| `StartedConsumingMessage` | A message was received, before it is deserialized and handled. | `message`, the received `ConsumerMessage`, with its raw payload. |
| `MessageConsumed` | The handler processed a message. | `message`, the `ConsumerMessage` the handler received, with its attempt number. |
| `RetryingMessage` | The handler failed and the message will be [retried](/consuming-messages/handling-failed-messages), after the backoff. | `message`, with the number of the attempt that failed, and `error`, a `HandlerError`. |
| `MessageFailed` | A message is handled as failed, once its retries are used, before it is sent to the dead letter queue, skipped, or stops the consumer. | `message`, the `ConsumerMessage` the handler last received, and `error`. A message that can't be deserialized fails right away, with its raw payload. |
| `MessageSentToDlq` | A failed message was sent to the dead letter queue. | `message`, the consumed `ConsumerMessage`, `error`, `topic` (the dead letter queue), and `payload`, `key` and `headers`, as published to the dead letter queue. |
| `MessageSkipped` | A failed message was skipped, because the consumer [skips failed messages](/consuming-messages/handling-failed-messages) and has no dead letter queue. | `message`, the `ConsumerMessage` the handler last received, and `error`. |
| `OffsetsCommitted` | Offsets were committed, either in the background with auto commit, or through `commit` and `commit_async`. | `partitions`, holding the committed offsets. |
| `OffsetCommitFailed` | Offsets could not be committed. | `partitions`, `error_code` and `error`. |
| `ConsumerStopped` | The consumer stopped consuming and left its consumer group. | `reason`, a `StopReason`, and `error`, the message of the error that stopped the consumer, if any. |

`ConsumerStopped` is dispatched whether the consumer stopped normally or because of an error, which `consume()` returns right after the event. Its `reason` tells why the consumer stopped:

| Reason | The consumer stopped because |
| --- | --- |
| `StopReason::Requested` | It was asked to stop with [`stop_consuming()`](/advanced-usage/stopping-a-consumer). |
| `StopReason::Signal` | The process received a `SIGTERM`, `SIGINT` or `SIGQUIT` signal, or the future given to `consume_until` completed. See [graceful shutdown](/advanced-usage/graceful-shutdown). |
| `StopReason::Restart` | Consumers were asked to restart with the [`kafka:restart-consumers`](/advanced-usage/running-consumers-in-production) command. |
| `StopReason::Empty` | There were no messages left in its partitions, with [`stop_when_empty()`](/advanced-usage/stop-consumer-after-last-message). |
| `StopReason::MessageLimit` | It handled the number of messages given to `stop_after_messages()`. |
| `StopReason::TimeLimit` | It ran for the number of seconds given to `stop_after_seconds()`. |
| `StopReason::Failed` | An error was returned while consuming, for instance by a failed message. |

`StopReason` implements `Display`, which writes the same names as the PHP package, such as `message-limit`.

This listener logs why each consumer stopped:

```rust no_run
use laravel::event::{Event, listener};
use laravel_kafka::StopReason;
use laravel_kafka::events::ConsumerStopped;

#[listener]
pub async fn log_stopped_consumer(event: Event<ConsumerStopped>) {
    match event.reason {
        StopReason::Failed => tracing::error!(
            consumer = event.consumer.name(),
            error = event.error.as_deref().unwrap_or_default(),
            "The Kafka consumer stopped on an error"
        ),
        reason => tracing::info!(consumer = event.consumer.name(), %reason, "The Kafka consumer stopped"),
    }
}

fn main() {}
```

`PartitionsAssigned`, `PartitionsRevoked`, `OffsetsCommitted` and `OffsetCommitFailed` are reported by librdkafka outside the task that consumes, so they are dispatched in the background, without making the consumer wait for their listeners.

Faked consumers dispatch the same message events, along with `ConsumerStarting` and `ConsumerStopped`, see [mocking your Kafka consumer](/testing/mocking-your-kafka-consumer). They have no partitions and never commit, so they don't dispatch the partition and commit events.

### Client events

These events are dispatched for librdkafka reports that are not tied to a single message. They have a `connection` field, the name of the connection, and a `consumer` field, the consumer that reported them, or `None` when the producer of the connection reported them.

| Event | Dispatched when | Other fields |
| --- | --- | --- |
| `StatisticsReported` | librdkafka reported its statistics, every `statistics.interval.ms`. | `statistics`, the decoded `rdkafka::Statistics`, including the lag of each partition of a consumer. |
| `KafkaErrorOccurred` | librdkafka reported an error, such as brokers that can't be reached. It recovers from most of them by itself. | `error_code` and `reason`. |

Statistics are disabled by default. Enable them by setting the `statistics.interval.ms` option, in milliseconds, on a [connection](/advanced-usage/connections) or a consumer:

```rust no_run
use laravel_kafka::ConnectionConfig;

fn analytics_connection() -> ConnectionConfig {
    ConnectionConfig::new("analytics-kafka:9092").with_option("statistics.interval.ms", 10000)
}
```

Consumers report them while consuming, and producers while they are alive. librdkafka errors are still logged under the `librdkafka` target, whether `KafkaErrorOccurred` has listeners or not. Producers only dispatch these events when they are created inside a Laravel application.

The `on_statistics`, `on_error`, `on_rebalance` and `on_offset_commit` callbacks of a consumer builder, and the `on_statistics` and `on_error` callbacks of a connection, are still called when these events are dispatched, so you can use both.

### Testing events

Assert the events with the framework's event fake. Faked producers and consumers dispatch the events like real ones do, so you can combine both fakes:

```rust no_run
use laravel::event;
use laravel::testing::prelude::*;
use laravel_kafka::events::{MessageFailed, MessagePublished};
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider};
use serde_json::json;

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create()
}

#[laravel::test(app = create)]
async fn publishing_an_order_dispatches_an_event() {
    let events = event::fake();
    let _kafka = kafka::fake();

    kafka::publish("orders").with_body(json!({ "id": 1 })).send().await.unwrap();

    events
        .assert_dispatched_times::<MessagePublished>(1)
        .assert_dispatched_where::<MessagePublished>(|event| event.message.topic_name() == Some("orders"));
}

#[laravel::test(app = create)]
async fn a_failed_order_dispatches_an_event() {
    let events = event::fake();
    let kafka = kafka::fake();
    kafka.should_receive_messages([ConsumerMessage::new("orders").with_body(json!({ "id": 1 }))]);

    kafka::consumer(["orders"])
        .with_handler(async |_message: ConsumerMessage| -> laravel::Result<()> {
            Err(laravel::Error::msg("The order is invalid"))
        })
        .skip_failed_messages()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    events.assert_dispatched_where::<MessageFailed>(|event| event.error.message() == "The order is invalid");
}

fn main() {}
```

In your application, the `create` function lives in `src/testing.rs`, and builds the application you ship. The delivery events need a real (or [mock](https://docs.rs/rdkafka/latest/rdkafka/mocking/index.html)) cluster, because the Kafka fake never fails to deliver.
