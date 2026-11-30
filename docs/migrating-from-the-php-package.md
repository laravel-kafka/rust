---
title: Migrating from the PHP package
weight: 6
---

This package follows the API of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) v2.11 closely, so most of the PHP documentation applies once you translate the names. This page lists the places where the Rust package differs.

### Names

Methods are written in snake case: `withBodyKey` becomes `with_body_key`, `onTopic` becomes `on_topic`, `asyncPublish` becomes `async_publish`, and `assertPublishedOn` becomes `assert_published_on`. Getters drop the `get` prefix, so `getBody()` becomes `body()` and `getKey()` becomes `key()`.

Rust has no optional or default arguments, so a PHP method with optional arguments becomes several methods. `Kafka::publish('broker')` becomes `Kafka::publish()`, which uses the configured brokers, or `Kafka::publish_on("broker")`. `withDebugEnabled()` always takes a boolean. The assertions that take an optional message or callback have a variant for each, such as `assert_published`, `assert_published_message` and `assert_published_matching` (see [assert published](/testing/assert-published)).

Message bodies are [serde_json](https://crates.io/crates/serde_json) values instead of PHP arrays. Anything that implements `serde::Serialize` can be a body, and `body_as::<T>()` deserializes a body into your own type. Errors are returned as `Result` values instead of thrown exceptions.

### Configuration

There is no `config/kafka.php` file to publish. The `KafkaServiceProvider` builds the `KafkaConfig` section from the application environment, reading the same variables as the PHP configuration file, so your `.env` keeps working. Change it in code with `with_config`, and read it with `Section<KafkaConfig>` or `Kafka::config()`. See [installation and setup](/installation-and-setup).

Outside a Laravel application, the facade uses a global factory built from the process environment, which you can replace with `Kafka::configure` or `Kafka::swap`.

### Handlers instead of consumer classes

The PHP package handles messages with closures or invokable consumer classes, resolved from the container. Here, a handler is an async function or closure. It takes the `ConsumerMessage`, followed by any services it needs as `Inject<T>`, config sections as `Section<T>`, or the `Consumer`, and returns `()` or `laravel::Result<()>`:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, Kafka};

pub struct Orders;

impl Orders {
    fn store(&self, id: u64) {
        println!("Stored order {id}");
    }
}

async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()["id"].as_u64().unwrap_or_default());

    Ok(())
}

async fn example() -> laravel_kafka::Result<()> {
    Kafka::consumer(["orders"])
        .with_handler(store_order)
        .build()?
        .consume()
        .await?;

    Kafka::consumer(["payments"])
        .with_handler(|message: ConsumerMessage| async move {
            println!("Received payment {}", message.body()["id"]);
        })
        .build()?
        .consume()
        .await
}
```

Handlers that inject services must run inside a Laravel application (a console command, a request or `Application::scope`). To customize what happens when a message fails, the key used for the dead letter queue, or to queue the handler, implement the `Handler` trait instead, and give it to `using_handler`. See [message handlers](/consuming-messages/message-handlers).

### Named consumers for kafka:consume

The PHP `kafka:consume` command takes the class name of the consumer, `--consumer=App\\Kafka\\Handler`, and resolves it from the container. Rust has no runtime class lookup, so handlers and deserializers are registered by name on the provider, and the command looks them up by that name:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel_kafka::serializers::RawDeserializer;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};

async fn store_order(message: ConsumerMessage) -> laravel::Result<()> {
    println!("Storing order {}", message.body()["id"]);

    Ok(())
}

fn main() -> ExitCode {
    // cargo run -- kafka:consume --topics=orders --consumer=orders --deserializer=raw
    Application::configure()
        .with_providers(|providers| {
            providers.add(
                KafkaServiceProvider::new()
                    .consumer("orders", store_order)
                    .deserializer("raw", RawDeserializer),
            );
        })
        .run()
}
```

`consumer` registers a handler function, `handler` registers a `Handler` type, and `deserializer` registers a deserializer for `--deserializer=<name>`. The command keeps the PHP option names, such as `--groupId` and `--maxMessage`, and accepts their kebab case spelling too (`--group-id`, `--max-message`). It runs from your application binary instead of `php artisan`.

### The restart signal

`kafka:restart-consumers` stores the restart signal in the application's default cache store, under the same key as the PHP package. There is no `cache_driver` option: the signal uses the default store, so pick one every server shares, such as `database` or `redis`. Outside an application, the signal is stored in the file at `restart_signal_path` instead.

### Fakes belong to the application

`Kafka::fake()` inside a Laravel application fakes Kafka for that application only. Requests, commands and scopes of the application share the fake, and other applications never see it, so tests can run in parallel. Call it inside `app.scope(...)` or a `#[laravel::test]` test that takes an `Application`. Outside an application, the fake belongs to the current thread. See [Kafka fake](/testing/fake).

### Events

Events are dispatched through the framework's event dispatcher, instead of Laravel's. The event types live in `laravel_kafka::events` and keep the PHP names: `PublishingMessage`, `MessagePublished`, `CouldNotPublishMessage`, `StartedConsumingMessage`, `MessageConsumed` and `MessageSentToDlq`. Listen for them with `with_events`:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::event::Event;
use laravel_kafka::KafkaServiceProvider;
use laravel_kafka::events::MessageConsumed;

async fn audit(event: Event<MessageConsumed>) {
    println!("Consumed offset {} of {}", event.message.offset(), event.message.topic_name());
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_events(|events, _| {
            events.listen(audit);
        })
        .run()
}
```

Assert them in tests with the framework's `laravel::event::fake()`. Events are not dispatched outside a Laravel application. They are dispatched while Kafka is faked, so `Kafka::fake()` and `laravel::event::fake()` work together. A failing listener is logged, and does not fail the message. See [events](/advanced-usage/events) for the fields of each event.

### Queued handlers run as background tasks

A `Handler` whose `should_queue` method returns `QueueOptions` is the equivalent of a PHP handler implementing `ShouldQueue`. The default queue adapter does not push the message to a queue connection. Inside an application, it handles the message as a background task of the application (`laravel::task::background`), so the handler keeps the application context and the application's shutdown waits for it. Outside an application, it runs on a tokio task. The connection and queue names of `QueueOptions` are passed to the adapter, but the default adapter does not use them. To dispatch the messages somewhere else, implement `QueueAdapter` and bind it as `Arc<dyn QueueAdapter>`. See [queueable handlers](/consuming-messages/queueable-handlers).

### No OAuth token refresh callback

The PHP `withOAuthBearerTokenRefreshCallback` method has no equivalent, because the package does not expose the librdkafka OAUTHBEARER token refresh callback. If your provider supports it, librdkafka can fetch the tokens itself with its OIDC support, configured with plain options (`sasl.mechanisms=OAUTHBEARER`, `sasl.oauthbearer.method=oidc` and the `sasl.oauthbearer.*` options) given to `with_config_option` or `with_option`. The other SASL mechanisms work as in the PHP package (see [SASL authentication](/advanced-usage/sasl-authentication)).

### No Telescope page

Laravel Telescope does not exist for Rust, so the PHP page about disabling Telescope for long running consumers has no equivalent. The package logs through [tracing](https://crates.io/crates/tracing), under the `laravel_kafka` target, and you can replace the logger (see [custom loggers](/advanced-usage/custom-loggers)).
