---
title: Migrating from the PHP package
weight: 6
---

This package follows the API of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) v3 closely, so most of the PHP documentation applies once you translate the names. This page maps the v3 PHP API to the Rust one, and lists the places where the Rust package differs. If your PHP application still uses v2, read the [v3 upgrade guide](https://github.com/mateusjunges/laravel-kafka/blob/master/docs/upgrade-guide.md) first: the Rust package has the v3 behavior, such as named connections, asynchronous publishing and consumers that stop on failed messages.

### Names

The `Kafka` facade becomes the functions of the crate, which you import as `kafka`: `Kafka::publish('orders')` becomes `kafka::publish("orders")`, and `Kafka::fake()` becomes `kafka::fake()`. Import them with `use laravel_kafka as kafka;`, or `use laravel_kafka::{self as kafka, ConsumerMessage};` when you need types too.

Methods are written in snake case: `withKey` becomes `with_key`, `publishSync` becomes `publish_sync`, and `assertPublishedOn` becomes `assert_published_on`. Getters drop the `get` prefix, so `getBody()` becomes `body()`, `getKey()` becomes `key()` and `getMessageIdentifier()` becomes `message_id()`.

Rust has no optional or named arguments, so a PHP method with optional arguments becomes several methods, as the assertions show (see [testing](#testing)), and arguments come in a fixed order: `$connection->transaction($callback, attempts: 5)` becomes `connection.transaction(5, callback)`.

Message bodies are [serde_json](https://crates.io/crates/serde_json) values instead of PHP arrays. Anything that implements `serde::Serialize` can be a body, and `body_as::<T>()` deserializes a body into your own type. Errors are returned as `Result` values instead of thrown exceptions, and the methods that talk to Kafka, such as `send`, `flush` and `consume`, are async.

This table maps the most used parts of the v3 API:

| PHP v3 | Rust |
|---|---|
| `Kafka::publish('orders')` | `kafka::publish("orders")` |
| `Kafka::publishSync('orders')` | `kafka::publish_sync("orders")` |
| `Kafka::flush()` | `kafka::flush().await` |
| `Kafka::connection('analytics')` | `kafka::connection("analytics")` |
| `Kafka::connection()` | `kafka::default_connection()` |
| `Kafka::connection()->producer()` | `kafka::default_connection().producer()` |
| `Kafka::connection('payments')->transaction($callback)` | `kafka::connection("payments").transaction(3, callback)` |
| `Kafka::connection()->lag('orders', ['orders'])` | `kafka::default_connection().lag("orders", ["orders"], timeout)`, see [consumer lag](/advanced-usage/consumer-lag) |
| `Kafka::connection()->onDeliveryReport(...)`, `onError`, `onLog`, `onStatistics` | `on_delivery_report`, `on_error`, `on_log` and `on_statistics` on the connection |
| `->withKey()`, `->withBody()`, `->withHeaders()`, `->withHeader()` | `with_key`, `with_body`, `with_headers`, `with_header` |
| `->withMessage($message)`, `->usingSerializer($serializer)` | `with_message(message)`, `using_serializer(serializer)` |
| `new Message(...)` | `Message::new()` and its `with_*` methods |
| `Kafka::consumer(['orders'])` | `kafka::consumer(["orders"])` |
| `Kafka::connection('analytics')->consumer(['page-views'])` | `kafka::connection("analytics").consumer(["page-views"])` |
| `Kafka::consumerFor(OrdersConsumer::class)` | `kafka::consumer_for("orders_consumer")?` |
| `Kafka::consumerMiddleware(...)` | `KafkaServiceProvider::new().consumer_middleware(...)` |
| `Kafka::configureConsumersUsing(...)` | `KafkaServiceProvider::new().configure_consumers_using(...)` |
| `php artisan kafka:consume OrdersConsumer` | `laravel kafka:consume orders_consumer` |
| `php artisan kafka:restart-consumers` | `laravel kafka:restart-consumers` |
| `Kafka::fake()` | `let kafka = kafka::fake();` |
| `Kafka::shouldReceiveMessages([...])` | `kafka.should_receive_messages([...])` |
| `Kafka::assertPublished(...)` and the other assertions | methods of the fake handle, see [testing](#testing) |

### Configuration

There is no `config/kafka.php` file to publish. `KafkaConfig` is a configuration section of the framework, which the `KafkaServiceProvider` reads from the application environment. Like the v3 configuration file, it defines named connections: the `default` connection reads the same environment variables as the PHP package, so your `.env` keeps working, and you add more connections in `with_config`. The keys of the configuration file map to fields:

| `config/kafka.php` | `KafkaConfig` |
|---|---|
| `default` | `default` |
| `connections` | `connections`, changed with `add_connection(name, ConnectionConfig)` and `connection_mut(name)` |
| `connections.*.brokers`, `security_protocol`, `sasl`, `options` | the `brokers`, `security_protocol`, `sasl` and `options` fields of `ConnectionConfig`, or `ConnectionConfig::new(brokers)` with `with_security_protocol`, `with_sasl` and `with_option` |
| `connections.*.producer` | `producer`, a `ProducerSettings`, or `with_producer_option` and `with_serializer` |
| `connections.*.consumer` | `consumer`, a `ConsumerSettings`, or `with_consumer_option`, `with_group_id` and `with_deserializer` |
| `cache_driver` | none, see [the restart signal](#the-restart-signal) |
| `message_id_key` | `message_id_key` |

The `serializer` and `deserializer` keys of a connection take a class name, resolved from the container. Here, they take an instance: `ConnectionConfig::new("kafka:9092").with_serializer(RawSerializer)`. Read the configuration with `Section<KafkaConfig>` or `kafka::config()`. See [installation and setup](/installation-and-setup#configuration) and [connections](/advanced-usage/connections).

Outside a Laravel application, the crate uses a global factory built with `KafkaConfig::from_process_env()`, which you can replace with `kafka::configure` or `kafka::swap`.

### Publishing messages

`kafka::publish(topic)` queues the message on the producer of the connection, like `Kafka::publish` does in v3, and `kafka::publish_sync(topic)` waits for its delivery. The package flushes the queued messages after each queued job, before a consumer stores the offset of a message, and when you call `kafka::flush()`, like the PHP package. Instead of flushing when each PHP request terminates, it flushes every second while the server, queue workers and consumers run, and once more when they shut down. A one off command that doesn't run the application's ticks must call `kafka::flush()` before it returns, or publish with `publish_sync`. See [producing messages](/producing-messages/producing-messages).

The PHP `PendingMessage::getMessage()` method becomes `message()`, which consumes the pending message, so it can't be sent afterwards. To know the id of a message before publishing it, build a `Message` and give it to `with_message` (see [configuring message payload](/producing-messages/configuring-message-payload#message-ids)).

### Consumer classes become `#[consumer]` functions

A PHP consumer class extends `KafkaConsumer`, and its methods configure the consumer. Here, a consumer is an async function marked with `#[consumer]`, which the `KafkaServiceProvider` discovers in your `app` crate, and the methods of the class become options of the attribute:

| `KafkaConsumer` method | `#[consumer]` option |
|---|---|
| `name()` | `name = "orders"`, which defaults to the function's name |
| `topics()` | `topics = ["orders"]` |
| `connection()` | `connection = "analytics"` |
| `group()` | `group = "orders"` |
| `retries()` | `retries = 3` |
| `backoff()` | `backoff = 1.seconds()`, or `backoff = [1.seconds(), 5.seconds()]` |
| `dlq()` | `dlq`, or `dlq = "orders-dlq"` |
| `skipFailedMessages()` | `skip_failed_messages` |

The function takes the `ConsumerMessage`, followed by services as `Inject<T>`, config sections as `Section<T>` or the `Consumer`, in any order, and returns `()` or `laravel::Result<()>`. Where the PHP class receives its dependencies in its constructor, the function takes them as arguments:

```rust no_run
use laravel::container::Inject;
use laravel::time::ToSpan;
use laravel_kafka::{ConsumerMessage, consumer};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        println!("Stored order {}", order["id"]);

        Ok(())
    }
}

#[consumer(topics = ["orders"], group = "orders", dlq, retries = 3, backoff = [1.seconds(), 5.seconds()])]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() {}
```

Run it by its name, with the same `--max-messages`, `--max-time` and `--stop-when-empty` options as the PHP command. `kafka:consumers` lists the discovered consumers:

```bash
laravel kafka:consume store_order
laravel kafka:consumers
```

A consumer class with a `failed` method, or a `configure` method, becomes a unit struct with `#[consumer]` on its `impl` block, named after the struct in snake case unless you set `name`. Its functions take no `self`: `handle` takes the same arguments as a consumer function, `failed` is notified when a message is handled as failed, and `configure` receives the consumer builder. The `middleware()` method of the PHP class has no equivalent of its own: add the middlewares in `configure`, with `with_middleware` or `using_middleware`:

```rust no_run
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, HandlerError, Next, consumer};

pub struct StorePayment;

#[consumer(topics = ["payments"], dlq)]
impl StorePayment {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        println!("Storing payment {}", message.body()["id"]);

        Ok(())
    }

    async fn failed(message: &ConsumerMessage, error: &HandlerError) {
        tracing::warn!(offset = message.offset(), %error, "Couldn't store the payment");
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder
            .with_option("max.poll.interval.ms", 600000)
            .with_middleware(|message: ConsumerMessage, next: Next| async move {
                tracing::info!(offset = message.offset(), "Handling a payment");

                next.run(message).await
            })
    }
}

fn main() {}
```

There is no `make:kafka-consumer` command: declare the function, or the struct, in any module of your `app` crate. Consumers built in code, as `Kafka::consumer()->withHandler(...)->build()->consume()` does in PHP, still work: `kafka::consumer(["orders"]).with_handler(store_order).build()?.consume().await?` takes a function or a closure. See [consumer classes](/consuming-messages/class-structure) for both styles.

### Queued consumers

Queued consumers have no PHP equivalent. A consumer with the `queued` option pushes a `laravel_kafka::queue::HandleMessage` job to the application's queue for each message, and stores the offset of the message once the job is on the queue. Your queue workers (`laravel queue:work`) run the consumer, retrying a failing message as many times as its `retries`, waiting its `backoff` between attempts:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], queued, queue_connection = "redis", queue = "kafka", retries = 3)]
pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
    println!("Sending the receipt of order {}", message.body()["id"]);

    Ok(())
}

fn main() {}
```

`queue_connection` and `queue` are optional, and `connection` still names the Kafka connection. Queued messages never reach the dead letter queue: a job that fails for good is stored with the queue's failed jobs instead. See [queueable handlers](/consuming-messages/queueable-handlers).

### Failed messages are reported

The PHP package logs consumer errors with its logger. Here, inside an application, a failed message is also reported through the application's error handler, the way failed jobs are, and retries are logged as warnings. Outside an application, errors are logged with [tracing](https://crates.io/crates/tracing), under the `laravel_kafka` target. You can replace the logger (see [custom loggers](/advanced-usage/custom-loggers)). Like in v3, a failed message stops the consumer unless it goes to a dead letter queue or the consumer skips failed messages, and `consume()` returns `Error::StoppedOnFailure`.

### The restart signal

`kafka:restart-consumers` stores the restart signal in the application's default cache store, under the same keys as the PHP package, for every consumer or for the ones named after the command. There is no `cache_driver` option: the signal uses the default store, so pick one every server shares, such as `database` or `redis`. Outside an application, the signal is stored in the file at `restart_signal_path` instead.

### Testing

`Kafka::fake()` becomes `kafka::fake()`, which returns a guard. Like in v3, the fake replaces every connection, and connections that are not configured can be used. The fake stays active while the handle lives, so bind it to a variable, and there is nothing to restore: the fake ends when the handle is dropped, and a nested fake restores the outer one when it's dropped. The assertions are methods of the handle instead of static methods of the facade, and they return the handle, so they chain:

```rust no_run
use laravel::testing::prelude::*;
use laravel_kafka::{self as kafka, KafkaServiceProvider};

fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .create()
}

#[laravel::test(app = create)]
async fn the_order_is_published(_app: Application) -> laravel::Result<()> {
    let kafka = kafka::fake();

    kafka::publish("orders").with_body(json!({ "id": 1 })).send().await?;

    kafka
        .assert_published_on("orders")
        .assert_published_times(1)
        .assert_nothing_published_on("payments");

    Ok(())
}

fn main() {}
```

The PHP assertions take an optional expected message, an optional callback, or both. Here, each variant has a method of its own, and there is no method taking both: check the message in the callback instead.

| PHP v3 | Rust |
|---|---|
| `assertPublished()` | `assert_published()` |
| `assertPublished($message)` | `assert_published_message(&message)` |
| `assertPublished(null, $callback)` | `assert_published_where(callback)` |
| `assertPublishedOn('orders', $message, $callback)` | `assert_published_on("orders")`, `assert_published_on_message("orders", &message)`, `assert_published_on_where("orders", callback)` |
| `assertPublishedTimes(2, $message, $callback)` | `assert_published_times(2)`, `assert_published_message_times(2, &message)`, `assert_published_times_where(2, callback)` |
| `assertPublishedOnTimes('orders', 2, ...)` | `assert_published_on_times("orders", 2)`, `assert_published_on_times_where("orders", 2, callback)` |
| `assertNotPublished($message, $callback)` | `assert_not_published_message(&message)`, `assert_not_published_where(callback)` |
| `assertNothingPublishedOn('orders')` | `assert_nothing_published_on("orders")` |
| `assertNothingPublished()` | `assert_nothing_published()` |

Like in v3, messages are compared without their id. Faked consumers go through the whole failure pipeline: retries, the `failed` hook and `on_message_failed` callback, then the dead letter queue (which only dispatches the `MessageSentToDlq` event), skipping, or stopping with `Error::StoppedOnFailure`.

Inside an application, the fake belongs to that application only, so tests run in parallel. Requests and commands of the application share it, so `app.command("kafka:consume store_order")` consumes the messages given to `should_receive_messages`. The fake dispatches the package's events, so `laravel::event::fake()` works together with it. Outside an application, the fake belongs to the current thread, and plain `#[tokio::test]` tests work. See [Kafka fake](/testing/fake) and [mocking your kafka consumer](/testing/mocking-your-kafka-consumer).

### Events

Events are dispatched through the framework's event dispatcher. The event types live in `laravel_kafka::events` and keep the PHP names, with `MessageSentToDLQ` written `MessageSentToDlq`. Listen for them with `#[listener]` functions, or with `with_events`:

```rust no_run
use laravel::Application;
use laravel::event::Event;
use laravel::foundation::ApplicationBuilder;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::MessageConsumed;

pub async fn audit(event: Event<MessageConsumed>) {
    println!("Consumed offset {} of {}", event.message.offset(), event.message.topic_name());
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _| {
            events.listen(audit);
        })
}
```

Events are not dispatched outside a Laravel application. A failing listener is logged, and does not fail the message. See [events](/advanced-usage/events) for the fields of each event.

### No OAuth token refresh callback

The PHP `onOAuthBearerTokenRefresh` method has no equivalent, because the package does not expose the librdkafka OAUTHBEARER token refresh callback. If your provider supports it, librdkafka can fetch the tokens itself with its OIDC support, configured with plain options (`sasl.mechanisms=OAUTHBEARER`, `sasl.oauthbearer.method=oidc` and the `sasl.oauthbearer.*` options) given to `with_option` on the connection or on the consumer builder. The other SASL mechanisms work as in the PHP package (see [SASL authentication](/advanced-usage/sasl-authentication)).

### No Telescope page

Laravel Telescope does not exist for Rust, so the PHP page about disabling Telescope for long running consumers has no equivalent. The package logs through [tracing](https://crates.io/crates/tracing), under the `laravel_kafka` target, and you can replace the logger (see [custom loggers](/advanced-usage/custom-loggers)).
