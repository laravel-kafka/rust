---
title: Mocking your kafka consumer
weight: 7
---

If you want to test that your consumers are working correctly, you can mock and execute the consumer to
ensure that everything works as expected.

```+parse
<x-sponsors.request-sponsor/>
```


You just need to tell kafka which messages the consumer should receive and then start your consumer. This package will
run all the specified messages through your middlewares and handler, and stop after the last message, so you can perform whatever
assertions you want to.

For example, let's say you want to test that a blog post is marked as published after consuming a `post-published` message:

```rust
use std::sync::{Arc, Mutex};

use laravel::testing::prelude::*;
use laravel_kafka::ConsumerMessage;

#[laravel::test]
async fn post_is_marked_as_published() -> laravel::Result<()> {
    // The posts marked as published by the handler:
    let published = Arc::new(Mutex::new(Vec::new()));

    // First, fake Kafka:
    let kafka = kafka::fake();

    // Then, tell Kafka which messages the consumer should receive:
    kafka.should_receive_messages([ConsumerMessage::new("post-published").with_body(json!({ "post_id": 1 }))]);

    // Now, build your consumer and start consuming. It only receives the messages given to
    // `should_receive_messages`, and stops after the last one:
    let handled = published.clone();

    kafka::consumer(["post-published"])
        .with_handler(move |message: ConsumerMessage| {
            let handled = handled.clone();

            async move {
                // Mark the post as published...
                handled.lock().unwrap().push(message.body()["post_id"].as_u64());
            }
        })
        .build()?
        .consume()
        .await?;

    // Finally, assert whatever you need:
    assert_eq!(*published.lock().unwrap(), vec![Some(1)]);

    Ok(())
}
```

Only the topic name and the body of the messages are usually relevant. `ConsumerMessage::new` creates a message on partition `0`, at offset `0`, without headers, key or timestamp, and the `with_key`, `with_header`, `with_partition`, `with_offset` and `with_timestamp` methods set the rest. `with_body` sets the decoded body, which is what your handler reads, as the fake consumer does not run the deserializer. Like a real consumer, a faked consumer gives a message without an [id](../producing-messages/configuring-message-payload.md#message-ids) a new one, in the header named by the `message_id_key` of the configuration, so `message_identifier` works in your handlers. The message keeps that id when it is retried, sent to the dead letter queue, or consumed again by another call to `consume`. The message your handler receives then has a header the message you gave to `should_receive_messages` may not have, so compare them without it.

`should_receive_messages` returns the fake, so you can chain it, and `should_receive_message` adds a single message. Give the fake its messages before the consumer is built: the consumer takes them when it's built, and consumes all of them, whatever their topic.

Handlers that take services with `Inject<T>` or config sections with `Section<T>` need an application, so test them in a test that takes an `Application`, see [testing consumer classes](#testing-consumer-classes). Outside an application, such a handler fails the message with an error saying it must run inside a Laravel application.

The fake consumer handles the messages in order, runs the `before_consuming` and `after_consuming` callbacks once for each message, and respects `stop_after_messages` and `stop_consuming`. Once the messages run out, it stops as if its partitions were empty, runs the `on_stop_consuming` callback, and `consume` returns. The consumer [events](../advanced-usage/events.md), such as `ConsumerStarting`, `ConsumingMessage`, `MessageConsumed`, `MessageFailed` and `ConsumerStopped`, are dispatched for fake messages too. Commits and the rebalance callbacks only apply to consumers connected to Kafka.

### Failed messages

Faked consumers handle failed messages like real ones: they are [retried](../consuming-messages/handling-failed-messages.md), with the attempt number available through `attempts()`, the `failed` hook and the `on_message_failed` callback are notified, and the message is then sent to the dead letter queue, skipped, or stops the consumer, in which case `consume` returns an `Error::StoppedOnFailure` error, with the handler error as its `source`. Messages sent to the dead letter queue are recorded like any published message, with the body and key given to `should_receive_messages`, not serialized, the headers of the consumed message, including its id, and the [headers describing the failure](../consuming-messages/configuring-consumer-options.md#configuring-a-dead-letter-queue). You can assert them like the messages your code publishes:

```rust
use laravel_kafka::DeadLetterHeaders;

let kafka = kafka::fake();

kafka::consumer_for("store_order")?.build()?.consume().await?;

kafka.assert_published_on_where("orders-dlq", |message| {
    message.header(DeadLetterHeaders::EXCEPTION_MESSAGE) == Some("The order does not exist")
});
```

Like the real dead letter queue producer, this never runs in a transaction, so consumers on a connection with a `transactional.id` keep sending failed messages to the dead letter queue, and the `PublishingMessage` and `MessagePublished` events are not dispatched for dead letters. The `MessageSentToDlq` event is dispatched as well. Since dead letters are recorded as published, `assert_nothing_published` and `assert_published_times` count them, so a test of a consumer with a dead letter queue may use `assert_nothing_published_on` and `assert_published_on_times` with the topic it cares about instead.

### Testing consumer classes

[Consumer classes](../consuming-messages/class-structure.md) can be tested the same way, running them with the `kafka:consume` command, which shares the fake of the application, or building them with the `kafka::consumer_for` function, which applies every option of the consumer, including the `configure` hook of a consumer struct. In your application, `#[laravel::test]` builds the application with `app::testing::create`, and the provider discovers the consumers of your `app` crate. This example declares its own `create` function, discovering the consumers of the test crate:

```rust
use std::sync::Mutex;

use laravel::container::Inject;
use laravel::testing::prelude::*;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider, consumer};

#[derive(Default)]
pub struct Orders {
    stored: Mutex<Vec<u64>>,
}

#[consumer(topics = ["orders"], group = "orders")]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) {
    orders.stored.lock().unwrap().push(message.body()["id"].as_u64().unwrap_or_default());
}

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().discover(env!("CARGO_CRATE_NAME")));
        })
        .with_services(|services| {
            services.instance(Orders::default());
        })
        .create()
}

#[laravel::test(app = create)]
async fn orders_are_stored(app: Application) {
    let kafka = kafka::fake();

    kafka.should_receive_messages([ConsumerMessage::new("orders").with_body(json!({ "id": 1 }))]);

    app.command("kafka:consume store_order").await.assert_successful();

    assert_eq!(*app.resolve::<Orders>().await.stored.lock().unwrap(), vec![1]);
}

#[laravel::test(app = create)]
async fn orders_are_stored_by_the_consumer(app: Application) -> laravel::Result<()> {
    let kafka = kafka::fake();

    kafka.should_receive_messages([ConsumerMessage::new("orders").with_body(json!({ "id": 1 }))]);

    kafka::consumer_for("store_order")?.build()?.consume().await?;

    assert_eq!(*app.resolve::<Orders>().await.stored.lock().unwrap(), vec![1]);

    Ok(())
}
```

### Testing queued consumers

A `#[consumer(queued)]` consumer doesn't handle its messages: it pushes a `laravel_kafka::queue::HandleMessage` job for each one, and a queue worker runs the handler, see [queueable handlers](../consuming-messages/queueable-handlers.md). Fake the queue with `laravel::queue::fake()` to assert what the consumer pushes, and run the job with `app.job(..)` to test the handler:

```rust
use laravel::testing::prelude::*;
use laravel_kafka::queue::HandleMessage;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider, consumer};

#[consumer(topics = ["receipts"], queued, queue = "kafka")]
pub async fn send_receipt(message: ConsumerMessage) {
    // Send the receipt...
}

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().discover(env!("CARGO_CRATE_NAME")));
        })
        .create()
}

#[laravel::test(app = create)]
async fn receipts_are_queued(app: Application) {
    let queue = laravel::queue::fake();
    let kafka = kafka::fake();

    kafka.should_receive_message(ConsumerMessage::new("receipts").with_body(json!({ "id": 1 })));

    app.command("kafka:consume send_receipt").await.assert_successful();

    queue.assert_pushed_where::<HandleMessage>(|job| job.consumer == "send_receipt" && job.queue() == "kafka");
}

#[laravel::test(app = create)]
async fn the_job_sends_the_receipt(app: Application) {
    app.job(HandleMessage {
        consumer: "send_receipt".into(),
        message: ConsumerMessage::new("receipts").with_body(json!({ "id": 1 })),
    })
    .await
    .assert_succeeded();
}
```

The job tries a failing message as many times as the `tries` of the consumer, so `app.job(..).attempt(n)` together with `assert_released_after` and `assert_failed` test the retries too.
