---
title: Queueable handlers
weight: 11
---

Queueable handlers let you handle your kafka messages in the background, so the consumer can move on to the next message right away.

In the PHP package, a handler is queued by implementing the `ShouldQueue` interface. Here, a [handler type](/consuming-messages/message-handlers#handler-types) is queued when its `should_queue` method returns `QueueOptions`. This is how a queueable handler looks like:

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

After creating your handler, use it just as a normal handler, with `using_handler` or by registering it on the service provider for the `kafka:consume` command, and the package knows how to handle it under the hood.

Instead of running the handler, the consumer gives each message to the `QueueAdapter` service, and the adapter runs the middlewares and the handler later. As in the PHP package, a queued handler doesn't run inside the consumer, so the `Consumer` it receives is detached: committing and stopping do nothing.

## The default queue adapter

The default adapter, `TokioQueue`, handles queued messages in the background of the same process. Inside a Laravel application, it uses `laravel::task::background`, so the handler keeps the application context (`laravel::resolve` and the other context functions work), and the application waits for it when it shuts down. Outside an application, it uses a tokio task.

This adapter is not a durable queue. Keep these differences from the PHP package in mind:

The offset of a queued message is committed as soon as the message is handed to the adapter, so a message whose background work has not finished is lost if the process is killed. A queued handler that fails is logged, but its `failed` method is not called, it is not retried, and it is not sent to the dead letter queue. The connection and queue names of `QueueOptions` are ignored by `TokioQueue`. They are only given to custom adapters. There is no limit on the number of messages handled at the same time.

## Durable queued work

For work that must survive a restart, or that needs retries and failed job handling, dispatch a job of the framework's queue from a regular handler. The message is committed once the job is stored on its queue connection, and the queue worker takes it from there:

```rust no_run
use laravel::container::Inject;
use laravel::queue::job;
use laravel_kafka::{ConsumerMessage, HandlerError};

pub struct Orders;

impl Orders {
    async fn process(&self, order_id: u64) -> laravel::Result<()> {
        Ok(())
    }
}

#[derive(laravel::queue::Queueable)]
pub struct ProcessOrder {
    pub order_id: u64,
}

#[job(queue = "kafka-handlers", tries = 3, backoff = 30.seconds())]
impl ProcessOrder {
    async fn handle(self, orders: Inject<Orders>) -> laravel::Result<()> {
        orders.process(self.order_id).await
    }
}

async fn queue_order(message: ConsumerMessage) -> laravel::Result<()> {
    let order_id = message.body()["id"]
        .as_u64()
        .ok_or_else(|| HandlerError::msg("The order has no id"))?;

    ProcessOrder { order_id }.dispatch().on_connection("sqs").await?;

    Ok(())
}
```

Register `queue_order` as usual, for instance with `KafkaServiceProvider::new().consumer("orders", queue_order)`, and run a queue worker with `queue:work` next to the Kafka consumer. Because a failed dispatch fails the message, a dead letter queue or [stopping on failure](/consuming-messages/handling-failed-messages#stopping-the-consumer-on-failure) still protects you from losing messages when the queue backend is down.

## Custom queue adapters

To change how queued handlers are run, implement the `QueueAdapter` trait. Its `dispatch` method receives a `QueuedMessage`, which holds the message and its `QueueOptions`, and whose `handle` method runs the middlewares and the handler. This adapter limits how many queued messages are handled at the same time:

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

`laravel::task::background` keeps the application context in the background task, which a plain `tokio::spawn` would lose. Outside an application, give the adapter to the factory with `Factory::with_queue_adapter` instead (see [setting global configurations](/advanced-usage/setting-global-configuration)).

A `QueuedMessage` holds the handler itself, so it can't be serialized and pushed to an external queue. To push messages to a durable queue, dispatch a job from a regular handler, as shown above.
