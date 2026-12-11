---
title: Consumer functions and structs
weight: 10
---

Consumers can be declared with the `#[consumer]` attribute, and are run by the `kafka:consume` command. Put the attribute on an async function, anywhere in your application's `app` crate. The function receives each consumed message, and the attribute options configure the consumer:

```rust
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], group = "orders", tries = 4, backoff = 1.seconds(), dlq = "orders-dlq")]
pub async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    // Handle your message here

    Ok(())
}
```

```+parse
<x-sponsors.request-sponsor/>
```

The function returns either `()` or `laravel::Result<()>`. After the message, it can take the `Consumer`, any service it needs as `Inject<T>`, and configuration sections as `Section<T>`, in any order. They are resolved for every message, see [handler arguments](message-handlers.md#handler-arguments).

### Available options

Only `topics` is required, unless the consumer subscribes in its [`configure` function](#configuring-the-consumer-builder). The other options have defaults:

| Option | Description |
| --- | --- |
| `topics = ["orders"]` | The topics to consume. |
| `connection = "analytics"` | The [connection](../advanced-usage/connections.md) to consume from. Defaults to the default connection. |
| `group = "orders"` | The consumer group. Defaults to the group of the connection. |
| `tries = 4` | How many times a message may be handled before it is handled as failed, including the first attempt, like the tries of a queued job. Defaults to `1`, which does not retry failed messages. Unlike a job, it must be at least `1`, as a message retried forever would block its partition. The last attempt is the one where `message.attempts()` equals `tries`. See [handling failed messages](handling-failed-messages.md). |
| `backoff = 1.seconds()` | How long to wait before each retry. It also takes a list, to wait for a different time before each retry, like `[1.seconds(), 5.seconds(), 10.seconds()]`. No wait by default. Unlike a job, which is released back to the queue, the consumer waits and consumes nothing else meanwhile, so keep the total wait [below the poll interval](handling-failed-messages.md#retrying-failed-messages). |
| `dlq = "orders-dlq"` | The topic failed messages are sent to, once all their tries fail. Disabled by default. To name it after the first topic followed by `-dlq`, call `with_dlq()` from the [`configure` function](#configuring-the-consumer-builder) of a consumer struct instead. |
| `skip_failed_messages` | Skip failed messages when there is no dead letter queue, instead of stopping the consumer. Consumer functions only: consumer structs use a [`should_skip_failed_message` function](#consumer-structs) instead. |
| `name = "orders"` | The name of the consumer. See [naming consumers](#naming-consumers). |
| `queued`, `queue = "kafka"`, `queue_connection = "redis"` | Handle each message on the application's queue. See [queued consumers](queueable-handlers.md). |

The `backoff` option takes anything that converts into a `Backoff`, such as a `std::time::Duration` or a `laravel::time::Span`. The attribute imports `ToSpan`, so `1.seconds()` needs no `use` line. As the backoff is a duration rather than a number, it has no unit to get wrong.

An option the attribute does not take, or a value it rejects, fails to compile with an error saying what to use instead. For instance `retries = 3` points to `tries = 4`, as `tries` counts the first attempt too, and `tries = 0` or `dlq = ""` are rejected.

### Consumer structs

When a consumer needs more than a handler, put `#[consumer]` on the `impl` block of a unit struct instead. Its functions take no `self`. The `handle` function is required, and takes the same arguments as a consumer function. The `failed`, `should_skip_failed_message` and `configure` functions are optional:

```rust
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, HandlerError, consumer};

pub struct StoreOrder;

#[consumer(topics = ["orders"], group = "orders", tries = 3)]
impl StoreOrder {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        // Handle your message here

        Ok(())
    }

    async fn failed(message: &ConsumerMessage, error: &HandlerError) {
        tracing::warn!(offset = message.offset(), %error, "Couldn't store the order");
    }

    fn should_skip_failed_message(error: &HandlerError) -> bool {
        error.code() == 422
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.with_option("max.poll.interval.ms", 600_000)
    }
}
```

The `failed` function is called when a message is handled as failed. See [handling failed messages](handling-failed-messages.md#being-notified-of-failed-messages).

The `should_skip_failed_message` function decides whether a failed message is skipped when there is no dead letter queue, instead of stopping the consumer. It receives the error that made the message fail, so only some failures can be skipped, and is not async. Without it, failed messages are not skipped. See [skipping failed messages](handling-failed-messages.md#skipping-failed-messages).

### Naming consumers

Every consumer has a name, which identifies it in the `kafka:consume` command, in [events](../advanced-usage/events.md) and when [restarting consumers](../advanced-usage/running-consumers-in-production.md#restarting-consumers-after-deployments). Consumer functions are named after the function, and consumer structs after the struct in snake case, so the struct above is `store_order`. To use another name, set the `name` option:

```rust
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(name = "orders", topics = ["orders"])]
pub async fn store_order(message: ConsumerMessage) {
    // Handle your message here
}
```

Every consumer needs a name of its own. When two consumers share a name, the application stops at boot with an error naming both of them.

When building a consumer yourself, use the `with_name` method of the consumer builder. Consumers without a name are named after the topics they consume, separated by commas:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["orders"])
    .with_name("orders")
    .with_handler(|message: ConsumerMessage| async move {
        // Handle your message here
    })
    .build()?;
```

The consumer passed to handlers, callbacks and events exposes its name, along with its connection, group and topics, through the `name`, `connection_name`, `group_id` and `topics` methods.

### Middlewares

The `configure` function of a consumer struct adds the [middlewares](../advanced-usage/middlewares.md) each message goes through before reaching the `handle` function:

```rust
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, Next};

fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
    builder.with_middleware(|message: ConsumerMessage, next: Next| async move {
        tracing::info!(offset = message.offset(), "Handling an order");

        next.run(message).await
    })
}
```

### Configuring the consumer builder

For any option not covered by the attribute, add a `configure` function to the consumer struct. It receives the consumer builder, with every method described in these docs, after the attribute options are applied:

```rust
use laravel_kafka::ConsumerBuilder;
use laravel_kafka::serializers::RawDeserializer;

fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
    builder
        .with_option("max.poll.interval.ms", 600000)
        .with_deserializer(RawDeserializer)
}
```

### Running the consumer

Use the `kafka:consume` command, passing the consumer name:

```bash
laravel kafka:consume store_order
```

The command accepts the following options:

| Option | Description |
| --- | --- |
| `--max-messages` | Stop after handling the given number of messages, at least 1. |
| `--max-time` | Stop after the given number of seconds, at least 1. |
| `--stop-when-empty` | Stop once there are no messages left in the assigned partitions. |

An invalid limit, such as `--max-messages=0` or `--max-time=1.5`, fails before the consumer is built, with an error naming the option and the value given, and the command exits with status `2`, like for any invalid argument.

Like a queue worker, the command handles each message in a fresh application context, so values memoized with `laravel::once` or added to the context while handling a message never leak into the next one. It stops on Ctrl+C and `SIGTERM` after the message being handled, and fails when the consumer stops because of an error, for instance a [failed message](handling-failed-messages.md).

Like `queue:work`, the command writes a line for each message, with its topic, partition and offset, the time since it was received, and its outcome: `DONE`, `RETRY` before each retry, `DLQ` when it was sent to the dead letter queue, `SKIPPED`, or `FAIL` when it stopped the consumer. It then writes why the consumer stopped. Only the messages of the consumer the command runs are written, not the ones of a consumer its handler runs. Use the `--quiet` option to write nothing but errors:

```text
Consuming `payments` on the `default` connection as the `payments` group. Press Ctrl+C to stop.
payments-0@0 DONE  0.1ms
payments-0@1 RETRY  0.1ms
payments-0@1 DLQ  848.7ms
Consumer stopped. No messages left.
```

When a failed message stops the consumer, the command writes the error and the error that caused it, and exits with status `1`. Use the `-v` option to write every error of the chain instead. The consumer already reported the failure to the error handler of your application, so the command does not report it again. When your application does not report the error of the message, for instance because of `dont_report`, the command reports the stop itself, so a stopped consumer always leaves a log entry. Any other error, such as one received from Kafka, was not reported, so the command returns it, and the console writes it with its causes and reports it, as it does for any command.

The `kafka:consumers` command lists the registered consumers, with their handler, connection, group and topics:

```bash
laravel kafka:consumers
```

You can also build the consumer yourself, for instance to run it from your own code, with the `consumer_for` function. It returns the consumer builder with the consumer options applied, or an error when no consumer has that name:

```rust
use laravel_kafka as kafka;

kafka::consumer_for("store_order")?.build()?.consume().await?;
```

To keep the consumer process running permanently in the background, use a process monitor such as Supervisor. See [running consumers in production](../advanced-usage/running-consumers-in-production.md) for how to configure it, and how to restart consumers after deployments.

### Discovering consumers

`KafkaServiceProvider` discovers the `#[consumer]` functions and structs of your application's `app` crate when the application boots, as long as their module is compiled. To discover the consumers of another crate too, such as a package, pass its name to the `discover` method:

```rust
use laravel::Application;
use laravel_kafka::KafkaServiceProvider;

Application::configure().with_providers(|providers| {
    providers.add(KafkaServiceProvider::new().discover("billing"));
});
```

### Registering consumers manually

To register a consumer without the attribute, such as a function of another crate, use the `consumer` method of the provider. It takes the name, the handler, and a `ConsumerOptions`, whose methods match the attribute options, plus `skip_failed_messages_when`, which the `should_skip_failed_message` function of a consumer struct is passed to, and `configure` for the consumer builder. A type implementing the [`Handler` trait](message-handlers.md#handler-types) is registered with the `handler` method instead:

```rust
use laravel::Application;
use laravel::time::ToSpan;
use laravel_kafka::{ConsumerMessage, ConsumerOptions, KafkaServiceProvider};

async fn store_refund(message: ConsumerMessage) {
    // Handle the refund...
}

Application::configure().with_providers(|providers| {
    providers.add(KafkaServiceProvider::new().consumer(
        "refunds",
        store_refund,
        ConsumerOptions::new()
            .topics(["refunds"])
            .dlq_topic("refunds-dlq")
            .tries(4)
            .backoff([1.seconds(), 5.seconds()])
            .configure(|builder| builder.with_auto_commit(false)),
    ));
});
```

### Writing your own consumer command

To run a consumer built in code from a console command of your own, let the console handle the termination signals, and give each message a fresh application context with `with_application`, as `kafka:consume` does:

```rust
use laravel::Application;
use laravel::console::{Console, command};
use laravel_kafka::{self as kafka, ConsumerMessage};

/// Consume Kafka messages from my-topic.
#[command("consume:my-topic", long_running)]
async fn consume_my_topic(console: &mut Console, app: &Application) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;

    kafka::consumer(["my-topic"])
        .with_group_id("my-group")
        .with_handler(|message: ConsumerMessage| async move {
            // Handle your message here
        })
        .with_application(app)
        .without_signal_handling()
        .build()?
        .consume_until(async move { shutdown.wait().await })
        .await?;

    Ok(())
}
```

See [graceful shutdown](../advanced-usage/graceful-shutdown.md) for how `without_signal_handling` and `consume_until` work together. Without `with_application`, every message is handled in the context of the command.

When a failed message stops the consumer, the consumer has reported its failure already, and the `reported` field of the returned `Error::StoppedOnFailure` is `true`. Returning that error from your command reports it a second time, so write it and return a failure status instead, as `kafka:consume` does:

```rust
use laravel::Application;
use laravel::console::{Console, command};
use laravel_kafka::{self as kafka, ConsumerMessage, Error};

/// Consume Kafka messages from my-topic.
#[command("consume:my-topic", long_running)]
async fn consume_my_topic(console: &mut Console, app: &Application) -> laravel::Result<u8> {
    let shutdown = console.trap_shutdown()?;

    let consumer = kafka::consumer(["my-topic"])
        .with_group_id("my-group")
        .with_handler(|message: ConsumerMessage| async move {
            // Handle your message here
        })
        .with_application(app)
        .without_signal_handling()
        .build()?;

    match consumer.consume_until(async move { shutdown.wait().await }).await {
        Ok(()) => Ok(0),
        Err(error @ Error::StoppedOnFailure { reported: true, .. }) => {
            console.error(error.to_string());
            Ok(1)
        }
        Err(error) => Err(error.into()),
    }
}
```

### Consumers outside an application

A consumer built in code also works without a Laravel application, in any tokio program. It then reads its configuration from the process environment, and stops on `SIGTERM`, `SIGINT` and `SIGQUIT` by itself:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

kafka::consumer(["my-topic"])
    .with_brokers("localhost:9092")
    .with_handler(|message: ConsumerMessage| async move {
        // Handle your message here
    })
    .build()?
    .consume()
    .await?;
```

Outside an application, handlers can only take the message and the `Consumer`, and no events are dispatched.
