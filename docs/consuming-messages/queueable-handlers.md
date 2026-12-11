---
title: Queued consumers
weight: 11
---

A consumer handles one message at a time, so a slow handler holds up every later message of its partition. When a consumer performs slow work, such as sending an email or calling a third party API, it can hand each message to the application's queue with the `queued` option of `#[consumer]`. The consumer then pushes a job for each message, and a queue worker runs the handler:

```rust
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], queued, queue = "kafka", tries = 3, backoff = 30.seconds())]
pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
    // Email the receipt...

    Ok(())
}
```

```+parse
<x-sponsors.request-sponsor/>
```

Run the consumer as usual, and a queue worker for its queue next to it:

```bash
laravel kafka:consume send_receipt
laravel queue:work --queue=kafka
```

The `queue` option chooses the queue of the jobs, and `queue_connection` their queue connection, such as `redis`. Without them, the jobs go to the default queue of the default queue connection. Both need `queued`. Don't confuse `queue_connection` with `connection`, which is the Kafka connection the consumer reads from. A consumer [registered manually](class-structure.md#registering-consumers-manually) is queued with the `queued`, `queue` and `queue_connection` methods of `ConsumerOptions`.

## How queued messages are handled

For each message, the consumer pushes a `laravel_kafka::queue::HandleMessage` job, which holds the name of the consumer and the message. The message counts as handled once the job is on the queue, so its offset is committed. When the job can't be pushed, the message fails in the consumer: pushing it is retried with the consumer `tries` and `backoff`, then the message goes to the dead letter queue when the consumer has one, is skipped with the `skip_failed_messages` option or the `should_skip_failed_message` function of a consumer struct, or stops the consumer.

A queue worker then runs the job. It looks the consumer up by name, so the worker must run the same application, and calls its handler. The handler takes the same arguments as any consumer, services and configuration sections included, but the `Consumer` it receives is detached, as the handler no longer runs inside the consumer: committing, pausing and stopping do nothing.

Like a consumer, the job waits until the messages the handler publishes are delivered, and the handler fails when Kafka does not deliver one of them, or when they are still waiting to be delivered after the flush timeout of their connection. See [messages published by the handler](handling-failed-messages.md#messages-published-by-the-handler).

When the handler fails, the job is released back onto the queue, and runs again after the consumer `backoff`, until it has run `tries` times, the first attempt included, like the tries of any job. The attempt number of the job is the one `message.attempts()` would count in a consumer, so the last attempt is attempt `tries`. A list of backoffs gives each retry its own delay, as it does for consumers, and each retry is logged as a warning. Once the tries run out, the job calls the `failed` function of the [consumer struct](class-structure.md#consumer-structs), then fails, and is stored with the failed jobs of the queue. The `failed` function can't change what happens to the job, and an error it returns is reported. Messages that fail in the worker are never sent to the dead letter queue, and `should_skip_failed_message` is not asked about them.

```rust
use laravel_kafka::{ConsumerMessage, HandlerError, consumer};

pub struct SendReceipt;

#[consumer(topics = ["orders"], queued, queue = "kafka", tries = 3, backoff = [1.minutes(), 5.minutes()])]
impl SendReceipt {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        // Email the receipt...

        Ok(())
    }

    async fn failed(message: &ConsumerMessage, error: &HandlerError) {
        tracing::warn!(offset = message.offset(), %error, "Couldn't send the receipt");
    }
}
```

## Testing queued consumers

To check that the `send_receipt` consumer above pushes its messages to the queue, fake both Kafka and the queue, and run the consumer with `app.command`. To test how the worker handles a message, run the `HandleMessage` job with `app.job`. Both tests need an application that registers `KafkaServiceProvider`:

```rust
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

    app.command("kafka:consume send_receipt").await.assert_successful();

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
```

Call `attempt(n)` on the job to run a given attempt, and `assert_released_after` or `assert_failed` to check how a failing message is retried. See [mocking your kafka consumer](../testing/mocking-your-kafka-consumer.md) for the Kafka fake.
