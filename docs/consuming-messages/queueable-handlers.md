---
title: Queued consumers
weight: 11
---

A consumer handles one message at a time, so a slow handler holds up every later message of its partition. When a consumer performs slow work, such as sending an email or calling a third party API, run it on the application's queue with the `queued` option. The consumer then pushes a job for each message, and a queue worker runs the handler.

In the PHP package, a handler is queued by implementing the `ShouldQueue` interface. Here, add `queued` to the `#[consumer]` attribute, with the queue options you need:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], queued, queue = "kafka", retries = 3, backoff = 30.seconds())]
pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
    // Email the receipt...
    Ok(())
}

fn main() {}
```

Run the consumer as usual, and a queue worker for its queue next to it:

```bash
cargo run -- kafka:consume --consumer=send_receipt
cargo run -- queue:work --queue=kafka
```

The `queue` option chooses the queue of the jobs, and `connection` their queue connection, such as `redis`. Without them, the jobs go to the default queue of the default connection. Both need `queued`.

## How queued messages are handled

For each message, the consumer pushes a `laravel_kafka::queue::HandleMessage` job, which holds the name of the consumer and the message, and commits the message once the job is on the queue. When the job can't be pushed, the message fails in the consumer, so its `retries`, `dlq` and `stop_on_failure` options apply to pushing the job.

A queue worker then runs the job. It looks the consumer up by name, so the worker must run the same application, and calls its handler. The handler takes the same arguments as any consumer, services and config sections included, but the `Consumer` it receives is detached, as the handler no longer runs inside the consumer: committing and stopping do nothing.

When the handler fails, the job is released back onto the queue, and runs again after the consumer's `backoff`, up to `retries` times. Each retry is logged as a warning. Once the retries run out, the job runs the `failed` hook of the [consumer struct](/consuming-messages/creating-consumer#consumer-structs), then fails, and is stored with the queue's failed jobs. When `failed` returns `Ok(())`, the message counts as handled and the job succeeds instead. Queued messages are never sent to the dead letter queue.

```rust no_run
use laravel_kafka::{ConsumerMessage, HandlerError, consumer};

pub struct SendReceipt;

#[consumer(topics = ["orders"], queued, queue = "kafka", retries = 3, backoff = 1.minutes())]
impl SendReceipt {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        // Email the receipt...
        Ok(())
    }

    async fn failed(message: &ConsumerMessage, error: &HandlerError) -> laravel::Result<()> {
        tracing::warn!(offset = message.offset(), %error, "Couldn't send the receipt");

        Err(error.clone().into())
    }
}

fn main() {}
```

## Testing queued consumers

To check that the `send_receipt` consumer above pushes its messages to the queue, fake both Kafka and the queue, and run the consumer with `app.command`. To test how the worker handles a message, run the `HandleMessage` job with `app.job`:

```rust no_run
use laravel::testing::prelude::*;
use laravel_kafka::queue::HandleMessage;
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider};

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create()
}

#[laravel::test(app = create)]
async fn orders_are_queued(app: Application) {
    let queue = laravel::queue::fake();
    let kafka = kafka::fake();
    kafka.should_receive_message(ConsumerMessage::new("orders").with_body(serde_json::json!({ "id": 1 })));

    app.command("kafka:consume --consumer=send_receipt")
        .await
        .assert_successful();

    queue.assert_pushed_where::<HandleMessage>(|job| job.consumer == "send_receipt" && job.queue() == "kafka");
}

#[laravel::test(app = create)]
async fn receipts_are_sent(app: Application) {
    app.job(HandleMessage {
        consumer: "send_receipt".into(),
        message: ConsumerMessage::new("orders").with_body(serde_json::json!({ "id": 1 })),
    })
    .await
    .assert_succeeded();
}

fn main() {}
```

Call `attempt(n)` on the job to run a given attempt, and `assert_released_after` or `assert_failed` to check how a failing message is retried. See [mocking your kafka consumer](/testing/mocking-your-kafka-consumer) for the Kafka fake.

## Queueable handlers built in code

A consumer built in code with `kafka::consumer()` can also hand its messages off, with a [handler type](/consuming-messages/message-handlers#handler-types) whose `should_queue` method returns `QueueOptions`:

```rust no_run
use laravel_kafka::{Consumer, ConsumerMessage, Handler, HandlerResult, QueueOptions};

struct ProcessOrder;

#[laravel_kafka::async_trait]
impl Handler for ProcessOrder {
    async fn handle(&self, message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        // Handle the consumed message.
        Ok(())
    }

    fn should_queue(&self) -> Option<QueueOptions> {
        Some(QueueOptions::new().on_connection("sqs").on_queue("kafka-handlers"))
    }
}
```

Instead of running the handler, the consumer gives each message to the `QueueAdapter` service, and the adapter runs the middlewares and the handler later, with a detached `Consumer`.

The default adapter, `TokioQueue`, isn't a queue at all: it handles the message in a background task of the same process. Inside a Laravel application, it uses `laravel::task::background`, so the handler keeps the application context, and the application waits for it when it shuts down. Outside an application, it uses a tokio task. The offset of the message is committed as soon as the task starts, so a message whose work has not finished is lost if the process is killed. A handler that fails is logged, but its `failed` method is not called, it is not retried, and it is not sent to the dead letter queue. The connection and queue names are ignored, and there is no limit on the number of messages handled at the same time. For work that must survive a restart, use a [queued consumer](#how-queued-messages-are-handled) instead.

### Custom queue adapters

To change how these handlers run, implement the `QueueAdapter` trait. Its `dispatch` method receives a `QueuedMessage`, which holds the message and its `QueueOptions`, and whose `handle` method runs the middlewares and the handler. This adapter limits how many messages are handled at the same time:

```rust no_run
use std::process::ExitCode;
use std::sync::Arc;

use laravel::Application;
use laravel_kafka::consumer::QueuedMessage;
use laravel_kafka::{Error, KafkaServiceProvider, QueueAdapter};
use tokio::sync::Semaphore;

struct BoundedQueue {
    permits: Arc<Semaphore>,
}

#[laravel_kafka::async_trait]
impl QueueAdapter for BoundedQueue {
    async fn dispatch(&self, job: QueuedMessage) -> laravel_kafka::Result<()> {
        // Wait for a free slot, which slows the consumer down when every slot is busy.
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|error| Error::Queue(error.to_string()))?;

        laravel::task::background(async move {
            let _permit = permit;

            if let Err(error) = job.handle().await {
                tracing::error!(%error, "A queued Kafka handler failed");
            }

            Ok(())
        })?;

        Ok(())
    }
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            let queue = BoundedQueue {
                permits: Arc::new(Semaphore::new(10)),
            };

            services.instance_as(Arc::new(queue) as Arc<dyn QueueAdapter>);
        })
        .run()
}
```

`laravel::task::background` keeps the application context in the background task, which a plain `tokio::spawn` would lose. Outside an application, give the adapter to the factory with `Factory::with_queue_adapter` instead (see [setting global configurations](/advanced-usage/setting-global-configuration)). A `QueuedMessage` holds the handler itself, so it can't be serialized and pushed to an external queue.
