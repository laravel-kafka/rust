---
title: Events
weight: 10
---

The package dispatches Laravel events while publishing and consuming messages, which you can listen to for logging, monitoring or metrics. All of them are in the `laravel_kafka::events` module.

```+parse
<x-sponsors.request-sponsor/>
```

```rust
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
```

Laravel discovers the `#[listener]` functions of your `app` crate when the application boots, and listeners registered with `events.listen` in the `with_events` callback of your `src/app.rs` file work the same. Events are only dispatched inside a Laravel application. Listeners run before the producer or consumer continues, and a failing listener is logged under the `laravel_kafka` target without failing the message being published or consumed.

To follow a message across events and applications, use its [message id](../producing-messages/configuring-message-payload.md#message-ids), stored in the `laravel-kafka::message-id` header. The delivery events have a `message_identifier` field, `MessageSentToDlq` has a `message_identifier()` method, and consumed messages return it from `message.header("laravel-kafka::message-id")`.

### Producer events

| Event | Dispatched when | Fields |
| --- | --- | --- |
| `PublishingMessage` | A message is about to be queued on the producer. | `message`, the `Message` being published, and `connection`. |
| `MessagePublished` | A message was queued on the producer. It is delivered in the background, so this does not mean Kafka received it. | `message`, the published `Message`, and `connection`. |
| `MessageDelivered` | Kafka acknowledged a queued message. | `topic`, `partition`, `offset`, `key` (as bytes), `message_identifier` and `connection`. |
| `MessageDeliveryFailed` | A queued message could not be delivered, for instance because its topic does not exist or it was not acknowledged in time. | `topic`, `partition`, `key` and `payload` (the bytes sent to Kafka, as the serializer encoded them), `headers`, `error_code`, `error`, `message_identifier` and `connection`. |
| `PublishingFailed` | Flushing the producer failed, for instance because queued messages were not acknowledged before the flush timeout, or a message published with `publish_sync` could not be delivered. The error is also returned by the flush or by `send`, or reported when the flush happens in the background. | `error_code`, `error` (the error message) and `connection`. |

The `connection` of the producer events is the name of the connection the message was published on, so listeners can tell the clusters of an application apart, or publish a message again on the same one.

`MessageDelivered` and `MessageDeliveryFailed` are dispatched as soon as Kafka reports the delivery of a message, in the order the deliveries are reported, each in the application context its message was published in. A flush waits for the messages published before it starts, not for the ones published while it waits. When it returns, the events of every message it flushed have been dispatched, and `publish_sync` returns once the events of its message are dispatched. A listener of these events may flush a producer, but that flush does not wait for the delivery events queued behind the listener, and the listener must not wait for another task that flushes, since that task waits for the listener. A listener that panics is logged, and the next events are still dispatched. See [producing messages](../producing-messages/producing-messages.md) for when queued messages are flushed.

### Consumer events

Every consumer event has a `consumer` field, the `laravel_kafka::Consumer` that dispatched it. Its `name()`, `connection_name()`, `group_id()` and `topics()` methods tell which consumer it is, see [naming consumers](../consuming-messages/class-structure.md#naming-consumers).

| Event | Dispatched when | Other fields |
| --- | --- | --- |
| `ConsumerStarting` | The consumer starts consuming, before it connects to Kafka. | |
| `PartitionsAssigned` | Partitions were assigned to the consumer, on a consumer group rebalance. | `partitions`, a `Vec<TopicPartition>`. |
| `PartitionsRevoked` | Partitions were revoked from the consumer, on a consumer group rebalance. | `partitions`, a `Vec<TopicPartition>`. |
| `ConsumingMessage` | A message was received, before it is deserialized and handled. | `message`, the received `ConsumerMessage`, with its raw payload. |
| `MessageConsumed` | The handler processed a message. | `message`, the `ConsumerMessage` the handler received, with its attempt number. |
| `RetryingMessage` | The handler failed and the message will be [retried](../consuming-messages/handling-failed-messages.md#retrying-failed-messages), after the backoff. | `message`, with the number of the attempt that failed, and `error`, a `HandlerError`. |
| `MessageFailed` | A message is handled as failed, once its retries are used, before it is sent to the dead letter queue, skipped, or stops the consumer. | `message`, the `ConsumerMessage` the handler last received, and `error`. A message that can't be deserialized fails right away, and has its raw payload. |
| `MessageSentToDlq` | A failed message was sent to the dead letter queue. | `message`, the consumed `ConsumerMessage`, `error`, `topic` (the dead letter queue), and `payload`, `key` and `headers`, as published to the dead letter queue, including the [headers describing the failure](../consuming-messages/configuring-consumer-options.md#configuring-a-dead-letter-queue). |
| `MessageSkipped` | A failed message was skipped, because the consumer [skips failed messages](../consuming-messages/handling-failed-messages.md#skipping-failed-messages) and has no dead letter queue. | `message`, the `ConsumerMessage` the handler last received, and `error`. |
| `OffsetsCommitted` | Offsets were committed, either in the background with auto commit, or through `commit` and `commit_async`. | `partitions`, holding the committed offsets. |
| `OffsetCommitFailed` | Offsets could not be committed. | `partitions`, `error_code` and `error`. |
| `ConsumerStopped` | The consumer stopped consuming and left its consumer group. | `reason`, a `laravel_kafka::StopReason`, and `error`, the message of the error that stopped the consumer, if any. |

`ConsumerStopped` is dispatched whether the consumer stopped normally or because of an error, which `consume()` returns right after the event. Its `reason` tells why the consumer stopped:

| Reason | The consumer stopped because |
| --- | --- |
| `StopReason::Requested` | It was asked to stop through [`stop_consuming()`](stopping-a-consumer.md). |
| `StopReason::Signal` | The process received a `SIGTERM`, `SIGINT` or `SIGQUIT` signal, or the future given to `consume_until` completed, see [graceful shutdown](graceful-shutdown.md). |
| `StopReason::Restart` | Consumers were asked to restart through the [`kafka:restart`](running-consumers-in-production.md#restarting-consumers-after-deployments) command. |
| `StopReason::Empty` | There were no messages left in its partitions, with [`stop_when_empty()`](stop-consumer-after-last-message.md). |
| `StopReason::MessageLimit` | It handled the number of messages given to `stop_after_messages()`. |
| `StopReason::TimeLimit` | It ran for the number of seconds given to `stop_after_seconds()`. |
| `StopReason::Failed` | An error was returned while consuming, for instance by a failed message. |

`PartitionsAssigned`, `PartitionsRevoked`, `OffsetsCommitted` and `OffsetCommitFailed` are reported by librdkafka outside the task that consumes, so they are dispatched in the background, without making the consumer wait for their listeners.

Faked consumers dispatch the same message events, along with `ConsumerStarting` and `ConsumerStopped`, see [mocking your kafka consumer](../testing/mocking-your-kafka-consumer.md). They have no partitions and never commit, so they don't dispatch the partition and commit events. Assert the events in your tests with the event fake of the framework, `laravel::event::fake()`.

### Client events

These events are dispatched for librdkafka reports that are not tied to a single message. They have a `connection` field, the name of the connection, and a `consumer` field, the consumer that reported them, or `None` when they were reported by a producer.

| Event | Dispatched when | Other fields |
| --- | --- | --- |
| `StatisticsReported` | librdkafka reported its statistics, every `statistics.interval.ms`. | `statistics`, the decoded `rdkafka::Statistics`, including the lag of each partition of a consumer. |
| `KafkaErrorOccurred` | librdkafka reported an error, such as brokers that can't be reached. It recovers from most of them by itself. | `error_code` and `error`, the description of the error. |

Statistics are disabled by default. Enable them by setting the `statistics.interval.ms` option of a [connection](connections.md) or a consumer, in milliseconds. Consumers report them while consuming, and producers while they are alive.

librdkafka errors are logged under the `librdkafka` target, whether `KafkaErrorOccurred` has listeners or not.

The `on_statistics`, `on_error`, `on_rebalance` and `on_offset_commit` [configuration callbacks](../consuming-messages/configuring-consumer-options.md) are still called when these events are dispatched, so you can use both.
