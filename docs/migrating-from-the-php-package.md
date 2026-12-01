---
title: Migrating from the PHP package
weight: 6
---

This package follows the API of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) v2.11 closely, so most of the PHP documentation applies once you translate the names. This page lists the places where the Rust package differs.

### Names

The `Kafka` facade becomes the functions of the crate, which you import as `kafka`: `Kafka::publish()` becomes `kafka::publish()`, `Kafka::consumer()` becomes `kafka::consumer()`, and `Kafka::fake()` becomes `kafka::fake()`. Import them with `use laravel_kafka as kafka;`, or `use laravel_kafka::{self as kafka, ConsumerMessage};` when you need types too.

Methods are written in snake case: `withBodyKey` becomes `with_body_key`, `onTopic` becomes `on_topic`, `asyncPublish` becomes `async_publish`, and `assertPublishedOn` becomes `assert_published_on`. Getters drop the `get` prefix, so `getBody()` becomes `body()` and `getKey()` becomes `key()`.

Rust has no optional or default arguments, so a PHP method with optional arguments becomes several methods. `Kafka::publish('broker')` becomes `kafka::publish()`, which uses the configured brokers, or `kafka::publish_on("broker")`. `withDebugEnabled()` always takes a boolean. The assertions that take an optional message or callback have a variant for each (see [testing](#testing)).

Message bodies are [serde_json](https://crates.io/crates/serde_json) values instead of PHP arrays. Anything that implements `serde::Serialize` can be a body, and `body_as::<T>()` deserializes a body into your own type. Errors are returned as `Result` values instead of thrown exceptions.

### Configuration

There is no `config/kafka.php` file to publish. `KafkaConfig` is a configuration section of the framework, and the `KafkaServiceProvider` reads it from the application environment, with the same variables as the PHP configuration file, so your `.env` keeps working. Change it in code with `with_config(|config, _| { config.section_mut::<KafkaConfig>().brokers = "kafka:9092".into(); })`, and read it with `Section<KafkaConfig>` or `kafka::config()`. See [installation and setup](/installation-and-setup).

Outside a Laravel application, the crate uses a global factory built with `KafkaConfig::from_process_env()`, which you can replace with `kafka::configure` or `kafka::swap`.

### Consumer classes become `#[consumer]` functions

The PHP `kafka:consume` command takes the class name of a consumer, `--consumer=App\\Kafka\\StoreOrder`, and resolves it from the container. Here, a consumer is an async function marked with `#[consumer]`, which the `KafkaServiceProvider` discovers in your `app` crate. It takes the `ConsumerMessage`, followed by services as `Inject<T>`, config sections as `Section<T>` or the `Consumer`, in any order, and returns `()` or `laravel::Result<()>`. The settings you used to pass to the command or the builder, such as the topics, the group id and the dead letter queue, are options of the attribute:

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

#[consumer(topics = ["orders"], group_id = "orders", dlq, retries = 3, backoff = 1.seconds())]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() {}
```

Run it by its name, which is the function's name unless you set `name`. The topics are optional on the command line when the consumer declares them, and every option of the command replaces the one the consumer declares:

```bash
laravel kafka:consume --consumer=store_order
laravel kafka:consumers
```

`kafka:consumers` lists the discovered consumers. The command keeps the PHP option names, such as `--groupId` and `--maxMessage`, and accepts their kebab case spelling too (`--group-id`, `--max-message`). It runs from your application binary instead of `php artisan`.

A consumer class with a `failed` method, or one that picks the key of the dead letter queue message, becomes a unit struct with `#[consumer]` on its `impl` block. Its functions take no `self`: `handle` takes the same arguments as a consumer function, `failed` runs when the message fails, and `dlq_key` returns the key of the dead letter queue message:

```rust no_run
use laravel_kafka::{ConsumerMessage, HandlerError, consumer};

pub struct StorePayment;

#[consumer(topics = ["payments"], dlq)]
impl StorePayment {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        println!("Storing payment {}", message.body()["id"]);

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

Consumers built in code, as `Kafka::consumer()->withHandler(...)->build()->consume()` does in PHP, still work: `kafka::consumer(["orders"]).with_handler(store_order).build()?.consume().await?` takes a function or a closure. See [consuming messages](/consuming-messages/class-structure) for both styles. Deserializers for `--deserializer=<name>` are registered by name on the provider, with `KafkaServiceProvider::new().deserializer("raw", RawDeserializer)`.

### Queued handlers become queued consumers

A PHP handler that implements `ShouldQueue` becomes a consumer with the `queued` option. The consumer then pushes a `laravel_kafka::queue::HandleMessage` job to the application's queue for each message, and commits the message once the job is on the queue. Your queue workers (`laravel queue:work`) run the handler, retrying a failing message as many times as the consumer's `retries`:

```rust no_run
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], queued, connection = "redis", queue = "kafka", retries = 3)]
pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
    println!("Sending the receipt of order {}", message.body()["id"]);

    Ok(())
}

fn main() {}
```

`connection` and `queue` are optional. Queued messages never reach the dead letter queue: a job that fails for good is stored with the queue's failed jobs instead. See [queueable handlers](/consuming-messages/queueable-handlers).

### Failed messages are reported

The PHP package logs consumer errors with its logger. Here, inside an application, a failed message is reported through the application's error handler, the way failed jobs are, and retries are logged as warnings. Outside an application, errors are logged with [tracing](https://crates.io/crates/tracing), under the `laravel_kafka` target. You can replace the logger (see [custom loggers](/advanced-usage/custom-loggers)).

### The restart signal

`kafka:restart-consumers` stores the restart signal in the application's default cache store, under the same key as the PHP package. There is no `cache_driver` option: the signal uses the default store, so pick one every server shares, such as `database` or `redis`. Outside an application, the signal is stored in the file at `restart_signal_path` instead.

### Testing

`Kafka::fake()` becomes `kafka::fake()`, which returns a guard. The fake stays active while the handle lives, so bind it to a variable, and there is no `restore` to call: the fake ends when the handle is dropped, and a nested fake restores the outer one when it's dropped. The assertions are methods of the handle instead of static methods of the facade, and they return the handle, so they chain:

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

    kafka::publish().on_topic("orders").with_body_key("id", 1).send().await?;

    kafka
        .assert_published_on("orders")
        .assert_published_times(1)
        .assert_not_published_on("payments");

    Ok(())
}

fn main() {}
```

The PHP assertions that take an optional message or callback have a variant for each. `assertPublished($message)` becomes `assert_published_message(&message)`, and `assertPublished(null, $callback)` becomes `assert_published_where(callback)`. The same goes for `assert_published_on_message` and `assert_published_on_where`, and for `assert_published_times_where` and `assert_published_on_times_where`. `assert_not_published_on(topic)` has no PHP equivalent.

Inside an application, the fake belongs to that application only, so tests run in parallel. Requests and commands of the application share it, so `app.command("kafka:consume --consumer=store_order")` consumes the messages given to `should_receive_messages`. The fake dispatches the package's events, so `laravel::event::fake()` works together with it. Outside an application, the fake belongs to the current thread, and plain `#[tokio::test]` tests work. See [Kafka fake](/testing/fake) and [mocking your kafka consumer](/testing/mocking-your-kafka-consumer).

### Events

Events are dispatched through the framework's event dispatcher. The event types live in `laravel_kafka::events` and keep the PHP names: `PublishingMessage`, `MessagePublished`, `CouldNotPublishMessage`, `StartedConsumingMessage`, `MessageConsumed` and `MessageSentToDlq`. Listen for them with `#[listener]` functions, or with `with_events`:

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

The PHP `withOAuthBearerTokenRefreshCallback` method has no equivalent, because the package does not expose the librdkafka OAUTHBEARER token refresh callback. If your provider supports it, librdkafka can fetch the tokens itself with its OIDC support, configured with plain options (`sasl.mechanisms=OAUTHBEARER`, `sasl.oauthbearer.method=oidc` and the `sasl.oauthbearer.*` options) given to `with_config_option` or `with_option`. The other SASL mechanisms work as in the PHP package (see [SASL authentication](/advanced-usage/sasl-authentication)).

### No Telescope page

Laravel Telescope does not exist for Rust, so the PHP page about disabling Telescope for long running consumers has no equivalent. The package logs through [tracing](https://crates.io/crates/tracing), under the `laravel_kafka` target, and you can replace the logger (see [custom loggers](/advanced-usage/custom-loggers)).
