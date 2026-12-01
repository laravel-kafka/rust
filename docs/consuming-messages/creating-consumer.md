---
title: Creating a kafka consumer
weight: 1
---

A consumer reads the messages of one or more Kafka topics and hands each of them to a handler. In a Laravel application, you declare consumers with the `#[consumer]` attribute, much like listeners and jobs, and run them with the [`kafka:consume` command](/consuming-messages/class-structure). When you need full control over a consumer, you can also [build it in code](#building-consumers-in-code) with `kafka::consumer()`.

## Declaring consumers

A consumer is an async function annotated with `#[consumer]`. Its first parameter is the `ConsumerMessage`, and it returns either `()` or `laravel::Result<()>`. After the message, it may accept services as `Inject<T>`, config sections as `Section<T>` and the `Consumer` itself, in any order (see [message handlers](/consuming-messages/message-handlers)):

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, consumer};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        Ok(())
    }
}

#[consumer(topics = ["orders"], group_id = "orders", dlq)]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() {}
```

The consumer is named after the function, so you run it with:

```bash
cargo run -- kafka:consume --consumer=store_order
```

### Consumer options

The attribute takes these options, all of them optional:

| Option | Means |
|---|---|
| `name = "orders"` | The name `kafka:consume --consumer` takes. Defaults to the name of the function. |
| `topics = ["orders"]` | The topics to subscribe to. |
| `group_id = "orders"` | The consumer group id. Defaults to `KAFKA_CONSUMER_GROUP_ID`. |
| `dlq` | Send failed messages to a dead letter queue named after the first topic, with the `-dlq` suffix. |
| `dlq = "orders-dlq"` | Send failed messages to the given dead letter queue topic. |
| `commit = 10` | Commit offsets once every ten messages. |
| `retries = 3` | Retry a failed message three times before it fails. |
| `backoff = 1.seconds()` | How long to wait before each retry. |
| `stop_on_failure` | Stop consuming when a message fails. |
| `manual_commit` | Commit offsets from the handler, which takes the `Consumer`. |
| `queued` | Handle each message on the application's queue. See [queued consumers](/consuming-messages/queueable-handlers). |
| `connection = "redis"` | The queue connection of a queued consumer. |
| `queue = "kafka"` | The queue of a queued consumer. |

The `kafka:consume` command can replace the topics, the group id, the dead letter queue and the commit batch size from the command line. The other pages of this section describe each option in detail: [consumer groups](/consuming-messages/consumer-groups), [configuring consumer options](/consuming-messages/configuring-consumer-options) and [handling failed messages](/consuming-messages/handling-failed-messages).

### Consumer structs

When a consumer needs hooks besides `handle`, place `#[consumer]` on the `impl` block of a unit struct. The struct implements an async `handle` function, which takes the same arguments as a consumer function, and any of the optional hooks below. None of them take `self`:

| Function | Parameters | Purpose |
|---|---|---|
| `handle` | `ConsumerMessage`, plus the `Consumer`, services and config sections | Handles the message. |
| `failed` | `&ConsumerMessage`, `&HandlerError` | Runs once the message has failed, before it is sent to the dead letter queue. Return the error to keep the message failed, or `Ok(())` to mark it as handled. |
| `dlq_key` | `&ConsumerMessage` | Returns the key of the message sent to the dead letter queue. Defaults to the key of the original message. |

```rust no_run
use laravel_kafka::{ConsumerMessage, HandlerError, consumer};

pub struct StorePayment;

#[consumer(topics = ["payments"], dlq)]
impl StorePayment {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        if message.body()["amount"].is_null() {
            return Err(HandlerError::msg("The payment has no amount").into());
        }

        Ok(())
    }

    async fn failed(message: &ConsumerMessage, error: &HandlerError) -> laravel::Result<()> {
        tracing::warn!(offset = message.offset(), %error, "Couldn't store the payment");

        Err(error.clone().into())
    }

    fn dlq_key(message: &ConsumerMessage) -> Option<Vec<u8>> {
        message.raw_key().map(<[u8]>::to_vec)
    }
}

fn main() {}
```

`failed` must return a `laravel::Result<()>`, so a hook can never mark failed messages as handled by accident. A consumer struct is named after the struct, in snake case, so this one runs with `--consumer=store_payment`. Use the `name` option to choose another name.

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

Every consumer needs a name of its own. When two consumers share a name, the application stops at boot with an error naming both of them.

### Registering consumers manually

To register a consumer without `#[consumer]`, such as a closure or a function defined in another crate, call `consumer` on the provider. It takes the name, the handler and a `ConsumerOptions`, whose methods match the options of the attribute. A type implementing the [`Handler` trait](/consuming-messages/message-handlers#handler-types) is registered with `handler` instead:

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
                    ConsumerOptions::new().topics(["refunds"]).dlq().retries(3).backoff(1.seconds()),
                )
                .handler("payments", ProcessPayment, ConsumerOptions::new().topics(["payments"])),
        );
    });
}
```

## Building consumers in code

To create a consumer in your own code, call `kafka::consumer`, passing the topics it should consume:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["topic-1", "topic-2"]);
}
```

The PHP package also accepts the group id and the brokers as arguments. Here, set them on the builder instead:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::consumer(["topic-1", "topic-2"])
        .with_consumer_group_id("group-id")
        .with_brokers("kafka-1:9092,kafka-2:9092");
}
```

When you don't set them, the consumer uses the `brokers` and `consumer_group_id` of your `KafkaConfig`, read from the `KAFKA_BROKERS` and `KAFKA_CONSUMER_GROUP_ID` environment variables.

To start without topics, for instance to [assign partitions](/consuming-messages/assigning-partitions) instead of subscribing, use `kafka::create_consumer`:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::create_consumer();
}
```

Both functions return a `ConsumerBuilder`, which you use to configure the consumer. Call `build` once it is configured, then [consume the messages](/consuming-messages/consuming-messages). The `kafka:consume` command doesn't run consumers built this way, so run them from [a command of your own](/consuming-messages/class-structure#writing-your-own-consumer-command).

Inside a Laravel application that registers `KafkaServiceProvider`, these functions use the application's configuration and services. Handlers and commands can also take the factory itself as `Inject<Factory>`, which has the same `consumer` and `create_consumer` methods:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::Factory;

async fn example(factory: Inject<Factory>) {
    let builder = factory.consumer(["orders"]);
}
```
