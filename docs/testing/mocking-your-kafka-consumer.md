---
title: Mocking your kafka consumer
weight: 7
---

If you want to test that your consumers are working correctly, you can mock and execute the consumer to ensure that everything works as expected.

You just need to tell the fake which messages the consumer should receive, and then run your consumer. The fake consumer runs the given messages through your middlewares and handler, and stops after the last message, so you can perform whatever assertions you want to.

### Testing a consumer through the command

For example, let's say you want to test that a blog post is marked as published after consuming a `post-published` message. The `#[consumer]` takes the message and a `Posts` service from the container. The test fakes Kafka, gives the fake the messages, and runs the consumer the way production does, with `kafka:consume <name>`. The command shares the application's fake, so it consumes the given messages and exits:

```rust no_run
use std::sync::Mutex;

use laravel::container::Inject;
use laravel::testing::prelude::*;
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider, consumer};

#[derive(Default)]
pub struct Posts {
    published: Mutex<Vec<u64>>,
}

#[consumer(topics = ["post-published"])]
pub async fn mark_post_as_published(message: ConsumerMessage, posts: Inject<Posts>) -> laravel::Result<()> {
    let id = message.body()["post_id"].as_u64().unwrap_or_default();

    posts.published.lock().unwrap().push(id);

    Ok(())
}

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().discover(env!("CARGO_CRATE_NAME")));
        })
        .with_services(|services| {
            services.instance(Posts::default());
        })
        .create()
}

#[laravel::test(app = create)]
async fn the_post_is_marked_as_published(app: Application) {
    let kafka = kafka::fake();

    kafka.should_receive_messages([
        ConsumerMessage::new("post-published").with_body(json!({ "post_id": 1 })),
    ]);

    app.command("kafka:consume mark_post_as_published")
        .await
        .assert_successful();

    assert_eq!(*app.resolve::<Posts>().await.published.lock().unwrap(), vec![1]);
}

fn main() {}
```

In an application, the consumer lives in your `app` crate, which `KafkaServiceProvider::new()` discovers on its own, and `#[laravel::test]` builds the application with `app::testing::create`. This example declares the consumer next to the test, so its provider discovers the test crate too.

`should_receive_messages` returns the fake, so you can chain it, and `should_receive_message` adds a single message. Give the fake its messages before the consumer is built: the consumer takes them when it's built, and consumes all of them, whatever their topic.

### Testing consumer classes

A `#[consumer]` can also be built with `kafka::consumer_for`, which returns its builder with every option applied, including the `configure` hook of a struct consumer. This lets you test it without the command, and add more builder methods first:

```rust no_run
use std::sync::Mutex;

use laravel::container::Inject;
use laravel::testing::prelude::*;
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider, consumer};

#[derive(Default)]
pub struct Orders {
    stored: Mutex<Vec<u64>>,
}

#[consumer(topics = ["orders"], group = "orders")]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    let id = message.body()["id"].as_u64().unwrap_or_default();

    orders.stored.lock().unwrap().push(id);

    Ok(())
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
async fn orders_are_stored(app: Application) -> laravel::Result<()> {
    let kafka = kafka::fake();
    kafka.should_receive_message(ConsumerMessage::new("orders").with_body(json!({ "id": 1 })));

    kafka::consumer_for("store_order")?.build()?.consume().await?;

    assert_eq!(*app.resolve::<Orders>().await.stored.lock().unwrap(), vec![1]);

    Ok(())
}

fn main() {}
```

### Testing a consumer built in code

Consumers you build with `kafka::consumer` are faked the same way, as long as the fake is active when you build them:

```rust no_run
use laravel::testing::prelude::*;
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider};

async fn log_order(message: ConsumerMessage) {
    println!("Received order {}", message.body()["id"]);
}

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create()
}

#[laravel::test(app = create)]
async fn orders_are_consumed(_app: Application) -> laravel::Result<()> {
    let kafka = kafka::fake();
    kafka.should_receive_message(ConsumerMessage::new("orders").with_body(json!({ "id": 1 })));

    let consumer = kafka::consumer(["orders"]).with_handler(log_order).build()?;

    consumer.consume().await?;

    assert_eq!(consumer.consumed_messages_count(), 1);

    Ok(())
}

fn main() {}
```

Handlers that take services with `Inject<T>` or config sections with `Section<T>` need an application, so test them in a `#[laravel::test]` test that takes an `Application`. Outside an application, such a handler fails the message with an error saying it must run inside a Laravel application. Handlers that take only the message, or the `Consumer`, also work in a plain `#[tokio::test]`.

### Failed messages

Faked consumers handle failed messages like real ones: they are [retried](/consuming-messages/handling-failed-messages), with the attempt number available through `attempts()`, the `failed` hook and the `on_message_failed` callback are notified, and the message is then sent to the dead letter queue, skipped, or stops the consumer, in which case `consume` returns `Error::StoppedOnFailure`. Instead of publishing messages to the dead letter queue, faked consumers only dispatch the `MessageSentToDlq` event, so you can assert that a message was sent to it:

```rust no_run
use laravel::testing::prelude::*;
use laravel_kafka::events::MessageSentToDlq;
use laravel_kafka::{self as kafka, ConsumerMessage, HandlerError, KafkaServiceProvider};

async fn reject_order(_message: ConsumerMessage) -> laravel::Result<()> {
    Err(HandlerError::msg("The order is invalid").into())
}

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create()
}

#[laravel::test(app = create)]
async fn invalid_orders_go_to_the_dead_letter_queue(_app: Application) -> laravel::Result<()> {
    let events = laravel::event::fake();
    let kafka = kafka::fake();
    kafka.should_receive_message(ConsumerMessage::new("orders").with_body(json!({ "id": 1 })));

    kafka::consumer(["orders"])
        .with_handler(reject_order)
        .with_dlq()
        .build()?
        .consume()
        .await?;

    events.assert_dispatched_where::<MessageSentToDlq>(|event| event.topic == "orders-dlq");
    kafka.assert_nothing_published();

    Ok(())
}

fn main() {}
```

Without a dead letter queue or `skip_failed_messages`, the same test gets `Error::StoppedOnFailure` from `consume`, with the topic, partition and offset of the message, and the handler error as its `source`.

### Testing queued consumers

A `#[consumer(queued)]` consumer doesn't handle its messages: it pushes a `laravel_kafka::queue::HandleMessage` job for each one, and a queue worker runs the handler (see [queueable handlers](/consuming-messages/queueable-handlers)). Test the two halves separately. Fake the queue with `laravel::queue::fake()` to assert what the consumer pushes, and run the job with `app.job(..)` to test the handler:

```rust no_run
use laravel::testing::prelude::*;
use laravel_kafka::queue::HandleMessage;
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider, consumer};

#[consumer(topics = ["receipts"], queued, queue = "kafka")]
pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
    println!("Sending the receipt of order {}", message.body()["id"]);

    Ok(())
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

    app.command("kafka:consume send_receipt")
        .await
        .assert_successful();

    queue.assert_pushed_where::<HandleMessage>(|job| {
        job.consumer == "send_receipt" && job.message.body()["id"] == 1 && job.queue() == "kafka"
    });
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

fn main() {}
```

The job retries a failing message as many times as the consumer's `retries`, so `app.job(..).attempt(n)` together with `assert_released_after` and `assert_failed` test the retries too.

### Building fake messages

`ConsumerMessage::new` creates a message for the given topic, on partition 0, at offset 0, without headers, key or timestamp. Only the topic and the body are usually relevant, and the builder methods set the rest:

```rust no_run
use laravel_kafka::ConsumerMessage;
use serde_json::json;

pub fn order_message() -> ConsumerMessage {
    ConsumerMessage::new("orders")
        .with_body(json!({ "id": 1 }))
        .with_key("order-1")
        .with_header("x-source", "checkout")
        .with_partition(2)
        .with_offset(10)
        .with_timestamp(1_700_000_000_000)
}
```

`with_body` sets the decoded body, which is what your handler reads. The fake consumer does not run the deserializer, so you don't need to encode the payload.

### What the fake consumer does

The fake consumer handles the messages in order, through the middlewares and the handler, runs the `before_consuming` and `after_consuming` callbacks, and respects `stop_after_messages` and `stop_consuming`. Once the messages run out, it stops as if its partitions were empty, runs the `on_stop_consuming` callback, and `consume` returns. The consumer [events](/advanced-usage/events), such as `ConsumerStarting`, `StartedConsumingMessage`, `MessageConsumed`, `MessageFailed` and `ConsumerStopped`, are dispatched for fake messages too. Commits and the rebalance callbacks only apply to consumers connected to Kafka.
