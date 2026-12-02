---
title: Consumer functions and structs
weight: 10
---

In the PHP package, consumers can be defined as classes extending `KafkaConsumer`, which the `kafka:consume` command runs. Here, you declare them with the `#[consumer]` attribute, on an async function or on the `impl` block of a unit struct, and `laravel kafka:consume` runs them by name.

A consumer function takes the `ConsumerMessage`, and returns either `()` or `laravel::Result<()>`. After the message, it may take the `Consumer`, services as `Inject<T>` and config sections as `Section<T>`, in any order (see [message handlers](/consuming-messages/message-handlers#handler-arguments)). The attribute options configure the consumer:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, consumer};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        Ok(())
    }
}

#[consumer(topics = ["orders"], group = "orders", retries = 3, backoff = 1.seconds(), dlq)]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() {}
```

### Available options

Only `topics` is required by the `kafka:consume` command, unless the consumer sets its topics in a [`configure` function](#configuring-the-consumer-builder). The other options have defaults:

| Option | Description |
| --- | --- |
| `topics = ["orders"]` | The topics to consume. |
| `connection = "analytics"` | The [connection](/advanced-usage/connections) to consume from. Defaults to the default connection. |
| `group = "orders"` | The consumer group. Defaults to the group of the connection. |
| `retries = 3` | How many times a failed message is retried before it is handled as failed. Defaults to `0`. See [handling failed messages](/consuming-messages/handling-failed-messages). |
| `backoff = 1.seconds()` | How long to wait before each retry. It also takes a list, to wait for a different time before each retry, like `[1.seconds(), 5.seconds(), 10.seconds()]`. No wait by default. |
| `dlq`, `dlq = "orders-dlq"` | The dead letter queue topic. Without a topic, the name of the first topic followed by `-dlq` is used. Disabled by default. |
| `skip_failed_messages` | Skip failed messages when there is no dead letter queue, instead of stopping the consumer. |
| `name = "orders"` | The name of the consumer. See [naming consumers](#naming-consumers). |
| `queued`, `queue = "kafka"`, `queue_connection = "redis"` | Handle each message on the application's queue. See [queued consumers](/consuming-messages/queueable-handlers). |

The `backoff` option takes anything that converts into a `Backoff`, such as a `std::time::Duration` or a `laravel::time::Span`. The attribute imports `ToSpan`, so `1.seconds()` needs no `use` line.

### Consumer structs

When a consumer needs more than a handler, put `#[consumer]` on the `impl` block of a unit struct instead. Its functions take no `self`. `handle` is required, and takes the same arguments as a consumer function. `failed` and `configure` are optional:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, HandlerError, consumer};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        Ok(())
    }
}

pub struct StoreOrder;

#[consumer(topics = ["orders"], group = "orders", retries = 3, dlq)]
impl StoreOrder {
    async fn handle(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
        orders.store(message.body()).await
    }

    async fn failed(message: &ConsumerMessage, error: &HandlerError) {
        tracing::warn!(offset = message.offset(), %error, "Couldn't store the order");
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.with_option("max.poll.interval.ms", 600_000)
    }
}

fn main() {}
```

`failed` receives the message and the error once the message is handled as failed, after its retries. It returns `()` or `laravel::Result<()>`, and can't change what happens to the message. See [being notified of failed messages](/consuming-messages/handling-failed-messages#being-notified-of-failed-messages).

### Naming consumers

Every consumer has a name, which `kafka:consume` runs it with, and which identifies it in [events](/advanced-usage/events) and when [restarting consumers](/advanced-usage/running-consumers-in-production). A consumer function is named after the function, and a consumer struct after the struct, in snake case, so the struct above is `store_order`. To use another name, set the `name` option:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(name = "orders", topics = ["orders"])]
pub async fn store_order(message: ConsumerMessage) {}

fn main() {}
```

Every consumer needs a name of its own. When two consumers share a name, the application stops at boot with an error naming both of them.

When building a consumer yourself, use the `with_name` method of the consumer builder. Consumers without a name are named after the topics they consume, separated by commas:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn handle(message: ConsumerMessage) {}

fn example() -> laravel_kafka::Result<()> {
    let consumer = kafka::consumer(["orders"])
        .with_name("orders")
        .with_handler(handle)
        .build()?;

    Ok(())
}
```

The `Consumer` given to handlers, callbacks and events exposes its name, connection, group and topics through the `name`, `connection_name`, `group_id` and `topics` methods.

### Middlewares

A consumer struct adds [middlewares](/advanced-usage/middlewares), which each message goes through before reaching `handle`, in its `configure` function:

```rust no_run
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, Next, consumer};

pub struct StoreOrder;

#[consumer(topics = ["orders"])]
impl StoreOrder {
    async fn handle(message: ConsumerMessage) {}

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.with_middleware(|message: ConsumerMessage, next: Next| async move {
            tracing::info!(offset = message.offset(), "Handling an order");
            next.run(message).await
        })
    }
}

fn main() {}
```

### Configuring the consumer builder

For any option not covered by the attribute, add a `configure` function. It receives the consumer builder, with every method described in these docs, after the attribute options are applied:

```rust no_run
use laravel_kafka::serializers::RawDeserializer;
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, consumer};

pub struct StoreLog;

#[consumer(topics = ["logs"])]
impl StoreLog {
    async fn handle(message: ConsumerMessage) {}

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder
            .with_option("max.poll.interval.ms", 600_000)
            .using_deserializer(RawDeserializer)
    }
}

fn main() {}
```

### Discovering consumers

`KafkaServiceProvider` discovers the `#[consumer]` functions and structs of your application's `app` library crate when the application boots, so you don't register them yourself. They can live in any module, as long as `src/lib.rs` declares the module so it is compiled.

To discover the consumers of another crate too, such as a package, or an application whose library crate isn't named `app`, pass the crate name to `discover`:

```rust no_run
use laravel::Application;
use laravel_kafka::KafkaServiceProvider;

fn configure() {
    Application::configure().with_providers(|providers| {
        providers.add(KafkaServiceProvider::new().discover("billing"));
    });
}
```

### Registering consumers manually

To register a consumer without `#[consumer]`, such as a function defined in another crate, call `consumer` on the provider. It takes the name, the handler and a `ConsumerOptions`, whose methods match the attribute options, plus `configure` for the consumer builder. A type implementing the [`Handler` trait](/consuming-messages/message-handlers#handler-types) is registered with `handler` instead:

```rust no_run
use laravel::Application;
use laravel::time::ToSpan;
use laravel_kafka::{Consumer, ConsumerMessage, ConsumerOptions, Handler, HandlerResult, KafkaServiceProvider};

async fn store_refund(message: ConsumerMessage) -> laravel::Result<()> {
    Ok(())
}

struct ProcessPayment;

#[laravel_kafka::async_trait]
impl Handler for ProcessPayment {
    async fn handle(&self, message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        Ok(())
    }
}

fn configure() {
    Application::configure().with_providers(|providers| {
        providers.add(
            KafkaServiceProvider::new()
                .consumer(
                    "refunds",
                    store_refund,
                    ConsumerOptions::new()
                        .topics(["refunds"])
                        .dlq()
                        .retries(3)
                        .backoff([1.seconds(), 5.seconds()]),
                )
                .handler(
                    "payments",
                    ProcessPayment,
                    ConsumerOptions::new()
                        .topics(["payments"])
                        .configure(|builder| builder.with_manual_commit()),
                ),
        );
    });
}
```

### Running the consumer

Use the `kafka:consume` command, passing the name of the consumer:

```bash
laravel kafka:consume store_order
```

The command accepts the following options:

| Option | Description |
| --- | --- |
| `--max-messages` | Stop after handling the given number of messages. |
| `--max-time` | Stop after the given number of seconds. |
| `--stop-when-empty` | Stop once there are no messages left in the assigned partitions. |

Like a queue worker, the command runs the application's ticks while it consumes, and handles each message in a fresh application context, so values memoized with `laravel::once` or added to the context while handling a message never leak into the next one. It stops cleanly on Ctrl+C and `SIGTERM`, through the console's signal traps, after the message being handled. It fails when the consumer stops because of an error, for instance a [failed message](/consuming-messages/handling-failed-messages).

The `kafka:consumers` command lists the registered consumers, with the function or type that handles their messages, and their connection, group and topics:

```bash
laravel kafka:consumers
```

```text
store_order  app::consumers::store_order  (connection: default, group: orders, topics: orders)
```

You can also build a registered consumer yourself, for instance to run it from your own code, with `kafka::consumer_for`. It returns the consumer builder with the consumer's options applied, so you can chain more methods before calling `build`. It returns an error when no consumer is registered with that name:

```rust no_run
use laravel_kafka as kafka;

async fn example() -> laravel_kafka::Result<()> {
    kafka::consumer_for("store_order")?
        .stop_after_messages(100)
        .build()?
        .consume()
        .await
}
```

To keep the consumer process running permanently in the background, use a process monitor such as Supervisor. See [running consumers in production](/advanced-usage/running-consumers-in-production) for how to configure it, and how to restart consumers after deployments.

### Writing your own consumer command

To run a consumer built in code from the console, write a command of your own:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::console::{Console, command};
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider};

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    // Handle your message here.
    Ok(())
}

/// Consume Kafka messages from my-topic.
#[command("consume:my-topic", long_running)]
async fn consume_my_topic(console: &mut Console, app: &Application) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;

    kafka::consumer(["my-topic"])
        .with_group_id("my-group")
        .with_dlq()
        .with_handler(handle)
        .with_application(app)
        .without_signal_handling()
        .build()?
        .consume_until(async move { shutdown.wait().await })
        .await?;

    Ok(())
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_commands(|commands, _| {
            commands.add::<consume_my_topic>();
        })
        .run()
}
```

Three calls tie the consumer to the command. `without_signal_handling` stops the consumer from listening for termination signals itself. Instead, `console.trap_shutdown()` traps them through the console, and `consume_until` stops the consumer once the shutdown signal arrives. `with_application` is optional: it gives each message a fresh application context, as `kafka:consume` does. Without it, every message is handled in the context of the command. Mark the command `long_running`, since it runs until something stops it.

### Consumers outside an application

A consumer built in code also works without a Laravel application, in any tokio program. It then uses a global configuration read from the process environment, and stops on `SIGTERM`, `SIGINT` and `SIGQUIT` by itself, after the message being handled:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    kafka::consumer(["my-topic"])
        .with_brokers("localhost:9092")
        .with_handler(|message: ConsumerMessage| async move {
            // Handle your message here.
        })
        .build()?
        .consume()
        .await
}
```

Handlers that take services as `Inject<T>` or configuration as `Section<T>` need an application, so outside one, use handlers that only take the message and the `Consumer`. Events are not dispatched outside an application either.
