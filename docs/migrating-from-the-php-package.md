---
title: Migrating from the PHP package
weight: 6
---

## Migrating from Laravel Kafka v3

This package follows the API of [Laravel Kafka](https://github.com/mateusjunges/laravel-kafka) v3 closely, so most of the PHP documentation applies once you translate the names. If your PHP application still uses v2, read the [v3 upgrade guide](https://github.com/mateusjunges/laravel-kafka/blob/master/docs/upgrade-guide.md) first: this package has the v3 behavior, such as named connections, asynchronous publishing and consumers that stop on failed messages.

The differences most likely to affect your application are:

- **Names**: the `Kafka` facade becomes the functions of the crate, and methods are written in snake case. See [names](#names).
- **Configuration**: there is no `config/kafka.php` file to publish, the configuration is a section read from the environment. See [configuration](#configuration).
- **Consumer classes** become `#[consumer]` functions, and the `kafka:consume` command runs them by name. See [consumer classes](#consumer-classes).
- **Testing**: `kafka::fake()` returns a guard, and the assertions are methods of it. See [testing](#testing).

Differences that affect fewer applications:

- Queued messages are flushed every second instead of when each request terminates, see [publishing messages](#publishing-messages).
- Consumers can push each message to the application's queue, see [queued consumers](#queued-consumers).
- Failed messages are reported through the application's error handler, see [failed messages](#failed-messages).
- Three environment variables were renamed in v3, and the old names are no longer read, see [environment variables](#environment-variables).
- Events go through the framework's event dispatcher, see [events](#events).
- There is no OAuth token refresh callback and no Telescope page, see [OAuth token refresh](#oauth-token-refresh) and [Telescope](#telescope).

### Names

The `Kafka` facade becomes the functions of the crate, which you import as `kafka`. Methods are written in snake case: `withKey` becomes `with_key`, `publishSync` becomes `publish_sync`, and `assertPublishedOn` becomes `assert_published_on`. Getters drop the `get` prefix, so `getBody()` becomes `body()`, `getKey()` becomes `key()` and `getMessageIdentifier()` becomes `message_id()`.

```php
use Junges\Kafka\Facades\Kafka;

Kafka::publish('orders')->withKey('order-1')->withBody(['id' => 1])->send();
```

```rust
use laravel_kafka as kafka;
use serde_json::json;

kafka::publish("orders").with_key("order-1").with_body(json!({ "id": 1 })).send().await?;
```

Message bodies are [serde_json](https://crates.io/crates/serde_json) values instead of PHP arrays. Anything that implements `serde::Serialize` can be a body, and `body_as::<T>()` deserializes a body into your own type. Errors are returned as `Result` values instead of thrown exceptions, and the methods that talk to Kafka, such as `send`, `flush` and `consume`, are async.

Rust has no optional or named arguments, so a PHP method with optional arguments becomes several methods, as the [assertions](#testing) show, and arguments come in a fixed order: `$connection->transaction($callback, attempts: 5)` becomes `connection.transaction(5, callback)`.

The transaction exceptions become variants of `laravel_kafka::Error`: `TransactionShouldBeRetriedException` is `Error::TransactionShouldBeRetried`, `TransactionShouldBeAbortedException` is `Error::TransactionShouldBeAborted`, and `TransactionFatalErrorException` is `Error::TransactionFatal`. Other transaction errors, thrown as the original `RdKafka\KafkaErrorException` in PHP, are returned as `Error::Kafka`, and the `LogicException` thrown when nesting transactions on a connection is `Error::InvalidArgument`. As tasks can share a connection, the same error is returned when another task is running a transaction on the connection. The `TransactionRequired` exception, thrown when publishing through a connection with a `transactional.id` outside a transaction, is `Error::TransactionRequired`.

The `$timeoutInMilliseconds` argument of the `beginTransaction()`, `commitTransaction()` and `abortTransaction()` methods of the producer is an `Option<Duration>`: `producer.commit_transaction(None)` uses the `producer.transaction_timeout_ms` of the connection, 30 seconds by default, and `producer.commit_transaction(Some(Duration::from_secs(5)))` waits for 5 seconds. A `transaction_timeout_ms` of 0 is rejected with `Error::InvalidArgument` when the producer of the connection is created, instead of an `InvalidArgumentException` when the configuration is read. There is no empty value to fall back from, as the field is a number, and no environment variable, like the other producer settings.

| PHP v3 | Rust |
| --- | --- |
| `Kafka::publish('orders')` | `kafka::publish("orders")` |
| `Kafka::publishSync('orders')` | `kafka::publish_sync("orders")` |
| `Kafka::flush()` | `kafka::flush().await` |
| `Kafka::connection('analytics')` | `kafka::connection("analytics")` |
| `Kafka::connection()` | `kafka::default_connection()` |
| `Kafka::connection()->producer()` | `kafka::default_connection().producer()` |
| `Kafka::connection('payments')->transaction($callback)` | `kafka::connection("payments").transaction(3, callback)` |
| `Kafka::transaction($callback)` | `kafka::transaction(3, callback)`, on the default connection |
| `$producer->hasFatalError()` | `producer.has_fatal_error()` |
| `Kafka::connection()->lag('orders', ['orders'])` | `kafka::default_connection().lag("orders", ["orders"], timeout)`, see [consumer lag](advanced-usage/consumer-lag.md) |
| `Kafka::lag('orders', ['orders'])` | `kafka::lag("orders", ["orders"], timeout)` |
| `onDeliveryReport()`, `onError()`, `onLog()` and `onStatistics()` on a connection | `on_delivery_report`, `on_error`, `on_log` and `on_statistics` |
| `withKey()`, `withBody()`, `withHeaders()`, `withHeader()` | `with_key`, `with_body`, `with_headers`, `with_header` |
| `withMessage($message)`, `withSerializer($serializer)` | `with_message(message)`, `with_serializer(serializer)` |
| `new Message(...)` | `Message::new()` and its `with_*` methods |
| `Kafka::consumer(['orders'])` | `kafka::consumer(["orders"])` |
| `Kafka::connection('analytics')->consumer(['page-views'])` | `kafka::connection("analytics").consumer(["page-views"])` |
| `withHandler($handler)` | `with_handler(handler)`, which takes a function, a closure or a `Handler` type |
| `withMiddleware($middleware)` | `with_middleware(middleware)`, which takes a closure or a `Middleware` type. Call it once for each middleware instead of giving a list. |
| `withDeserializer($deserializer)`, `withCommitterFactory($factory)` | `with_deserializer(deserializer)`, `with_committer_factory(factory)` |
| `withAutoCommit(false)` | `with_auto_commit(false)` |
| `Kafka::consumerFor(OrdersConsumer::class)` | `kafka::consumer_for("orders_consumer")?` |
| `Kafka::consumerMiddleware(...)` | `KafkaServiceProvider::new().consumer_middleware(...)` |
| `Kafka::configureConsumersUsing(...)` | `KafkaServiceProvider::new().configure_consumers_using(...)` |
| `php artisan kafka:consume OrdersConsumer` | `laravel kafka:consume orders_consumer` |
| `php artisan kafka:restart` (`kafka:restart-consumers` before v3) | `laravel kafka:restart` |
| `Kafka::fake()` | `let kafka = kafka::fake();` |
| `Kafka::shouldReceiveMessages([...])` | `kafka.should_receive_messages([...])` |

### Configuration

There is no `config/kafka.php` file to publish. `KafkaConfig` is a configuration section, which the `KafkaServiceProvider` reads from the application environment. Like the v3 configuration file, it defines named connections: the `default` connection reads the same environment variables as the PHP package, plus [`KAFKA_DEBUG`](#environment-variables), so your `.env` file keeps working once it uses the [variables renamed in v3](#environment-variables), and you add more connections in `with_config`, see [installation and setup](installation-and-setup.md).

| `config/kafka.php` | `KafkaConfig` |
| --- | --- |
| `default` | `default` |
| `connections` | `connections`, changed with `add_connection(name, ConnectionConfig)` and `connection_mut(name)` |
| `connections.*.brokers`, `security_protocol`, `sasl`, `options` | The `brokers`, `security_protocol`, `sasl` and `options` fields of `ConnectionConfig`, or `ConnectionConfig::new(brokers)` with `with_security_protocol`, `with_sasl` and `with_option`. |
| `connections.*.producer` | `producer`, a `ProducerSettings`, or `with_producer_option`, `with_transaction_timeout` and `with_serializer`. |
| `connections.*.consumer` | `consumer`, a `ConsumerSettings`, or `with_consumer_option`, `with_group_id` and `with_deserializer`. |
| `cache_store` (`cache_driver` before v3) | `cache_store`, see [the restart signal](#the-restart-signal). |
| `message_id_key` | `message_id_key` |

The `serializer` and `deserializer` keys of a connection take a class name, resolved from the container. Here, they take an instance: `ConnectionConfig::new("kafka:9092").with_serializer(RawSerializer)`. Read the configuration with `Section<KafkaConfig>` or `kafka::config()`.

Outside a Laravel application, the crate uses a global factory built with `KafkaConfig::from_process_env()`, which you can replace with `kafka::configure` or `kafka::swap`.

#### Environment variables

The variables follow the names of v3, where three of them were renamed. If your `.env` files or deployment configuration still use the old names, rename them, as they are no longer read:

| Before v3 | v3 and this package |
| --- | --- |
| `KAFKA_MECHANISMS` | `KAFKA_MECHANISM` |
| `MESSAGE_ID_KEY` | `KAFKA_MESSAGE_ID_KEY` |
| `KAFKA_CACHE_DRIVER` | `KAFKA_CACHE_STORE` |

This package also reads `KAFKA_DEBUG`, which the PHP package never used: when it is true, the librdkafka `debug` option of the `default` connection is set to `all`, which enables every librdkafka debug log. If your `.env` files still set `KAFKA_DEBUG` from v2, remove it, unless you want those logs.

**If you set `MESSAGE_ID_KEY`, rename it before deploying**: otherwise, messages are published with their id in the default `laravel-kafka::message-id` header, and the applications consuming them, PHP ones included, no longer find it. The cache store does not fall back to `CACHE_DRIVER` either: without `KAFKA_CACHE_STORE`, the default cache store of the application is used, which reads `CACHE_STORE`.

### Publishing messages

`kafka::publish` queues the message on the producer of the connection, like `Kafka::publish()` does in v3, and `kafka::publish_sync` waits for its delivery. Queued messages are flushed after each queued job, before a consumer stores the offset of a message, and when you call `kafka::flush()`, like in the PHP package. Instead of flushing when each request terminates, the package flushes every second while the server, queue workers and consumers run, and once more when they shut down. A one off command that doesn't run the application's ticks must call `kafka::flush()` before it returns, or publish with `publish_sync`. See [producing messages](producing-messages/producing-messages.md).

Like in v3, flushing reports each queued message Kafka did not deliver to the application's error handler, as a `laravel_kafka::error::MessageNotDelivered` error, the `MessageNotDelivered` exception of PHP. It is a type of its own rather than a variant of `Error`, so `errors.dont_report::<MessageNotDelivered>()` stops reporting only those, and its fields replace the context of the PHP exception. `publish_sync`, consumers and `commit` return it as `Error::MessageNotDelivered`, which takes the place of the `CouldNotPublishMessage` exception PHP throws for a delivery failure. `Error::CouldNotPublishMessage` remains for flushes that fail, such as one that times out. `kafka::flush()`, `Connection::flush` and `Producer::flush` all report the undelivered messages of the producers they flush, and only return the first flush that failed, while `Connection::flush()` of PHP leaves them for the next `Kafka::flush()`. As the producer reports them itself, the internal `pullFailedDeliveries()` method of the PHP producer has no equivalent.

The `getMessage()` method of a pending message becomes `message()`, which consumes the pending message, so it can't be sent afterwards. To know the id of a message before publishing it, build a `Message` and give it to `with_message`, see [message ids](producing-messages/configuring-message-payload.md#message-ids).

### Consumer classes

A PHP consumer class extends `KafkaConsumer`, and its methods configure the consumer. Here, a consumer is an async function marked with `#[consumer]`, which the `KafkaServiceProvider` discovers in your `app` crate, and the methods of the class become options of the attribute:

| `KafkaConsumer` method | `#[consumer]` option |
| --- | --- |
| `name()` | `name = "orders"`, which defaults to the name of the function |
| `topics()` | `topics = ["orders"]` |
| `connection()` | `connection = "analytics"` |
| `group()` | `group = "orders"` |
| `tries()` | `tries = 3`, which counts the first attempt too, defaults to `1` and must be at least `1` |
| `backoff()` | `backoff = 1.seconds()`, or `backoff = [1.seconds(), 5.seconds()]` |
| `dlq()` | `dlq = "orders-dlq"` |
| `shouldSkipFailedMessage(Throwable $exception)` | `skip_failed_messages` on a function, or a `should_skip_failed_message` function on a consumer struct |

The `backoff()` method of the PHP class returns seconds, while the `backoff` option takes durations, such as `1.seconds()` or `500.milliseconds()`, so it has no unit to convert, and a backoff below a second needs no `configure` function. The `dlq()` method returns the topic, and the option takes it the same way. To name the dead letter queue after the first topic followed by `-dlq`, call `with_dlq()` from the `configure` function of a consumer struct, as PHP consumer classes call `$builder->withDlq()` from `configure`. A function can't receive the error like `shouldSkipFailedMessage` does, so it takes the `skip_failed_messages` flag, which skips every failed message like returning `true`, and a consumer struct decides per error with its `should_skip_failed_message` function.

The function takes the `ConsumerMessage`, followed by services as `Inject<T>`, config sections as `Section<T>` or the `Consumer`, in any order, and returns `()` or `laravel::Result<()>`. Where the PHP class receives its dependencies in its constructor, the function takes them as arguments:

```rust
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, consumer};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        // Store the order...

        Ok(())
    }
}

#[consumer(topics = ["orders"], group = "orders", dlq = "orders-dlq", tries = 4, backoff = [1.seconds(), 5.seconds()])]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}
```

Run it by its name, with the same `--max-messages`, `--max-time` and `--stop-when-empty` options as the PHP command. Like in v3, the command writes a line for each message and why the consumer stopped, and exits with a failure status code when consuming fails, see [running the consumer](consuming-messages/class-structure.md#running-the-consumer). The lines follow the format of `queue:work` in Laravel for Rust, so they have no date and no dots, and errors are still written with `--quiet`, as for any command. `kafka:consumers` lists the discovered consumers:

```bash
# PHP
php artisan kafka:consume OrdersConsumer

# Rust
laravel kafka:consume store_order
```

As in v3, `--max-messages` and `--max-time` must be whole numbers of at least 1. An invalid value fails with an error naming the option and the value given, without reporting it to the error handler, as clap rejects it before the command runs, so the command exits with status `2` for invalid arguments instead of `1`. Likewise, `stop_after_messages` and `stop_after_seconds` reject 0. They take a `u64`, so negative numbers can't be given, and as builder methods return the builder, `build` returns the `Error::InvalidArgument` instead of the methods throwing an `InvalidArgumentException`. `ConsumerConfig::max_messages()` and `max_time()`, the `getMaxMessages()` and `getMaxTime()` of the PHP `Config`, return `None` when there is no limit. The limits and `consumed_messages_count()` are counted again on each call to `consume()`.

A consumer class with a `failed` or a `configure` method becomes a unit struct with `#[consumer]` on its `impl` block, named after the struct in snake case unless you set `name`. Its functions take no `self`: `handle` takes the same arguments as a consumer function, `failed` is notified when a message is handled as failed, `should_skip_failed_message` receives the error of a failed message, like `shouldSkipFailedMessage`, and `configure` receives the consumer builder. The `middleware()` method of the PHP class has no equivalent of its own, add the middlewares in `configure` with `with_middleware`:

```rust
use laravel_kafka::{ConsumerBuilder, ConsumerMessage, HandlerError, Next, consumer};

pub struct StorePayment;

#[consumer(topics = ["payments"], tries = 3)]
impl StorePayment {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        // Store the payment...

        Ok(())
    }

    async fn failed(message: &ConsumerMessage, error: &HandlerError) {
        tracing::warn!(offset = message.offset(), %error, "Couldn't store the payment");
    }

    fn should_skip_failed_message(error: &HandlerError) -> bool {
        error.code() == 422
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder
            .with_dlq()
            .with_option("max.poll.interval.ms", 600000)
            .with_middleware(|message: ConsumerMessage, next: Next| async move {
                tracing::info!(offset = message.offset(), "Handling a payment");

                next.run(message).await
            })
    }
}
```

There is no `make:kafka-consumer` command: declare the function, or the struct, in any module of your `app` crate. Consumers built in code, as `Kafka::consumer()->withHandler(...)->build()->consume()` does in PHP, still work with `kafka::consumer(["orders"]).with_handler(store_order).build()?.consume().await?`, which takes a function or a closure. See [consumer classes](consuming-messages/class-structure.md).

### Queued consumers

Queued consumers have no PHP equivalent. A consumer with the `queued` option pushes a `laravel_kafka::queue::HandleMessage` job to the application's queue for each message, and stores the offset of the message once the job is on the queue. Your queue workers (`laravel queue:work`) run the consumer, trying a failing message as many times as its `tries`, the first attempt included, waiting its `backoff` between attempts:

```rust
use laravel_kafka::{ConsumerMessage, consumer};

#[consumer(topics = ["orders"], queued, queue_connection = "redis", queue = "kafka", tries = 3)]
pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
    // Send the receipt...

    Ok(())
}
```

`queue_connection` and `queue` are optional, and `connection` still names the Kafka connection. Queued messages never reach the dead letter queue: a job that fails for good is stored with the failed jobs of the queue instead. See [queueable handlers](consuming-messages/queueable-handlers.md).

### Failed messages

Like in v3, there is no consumer logger, so the `Logger` contract has no equivalent. A failed message, and an error returned by the `failed` function of its handler, are only reported through the application's error handler, once, as the error the handler returned, so `dont_report` still applies to it. PHP adds the failed message to the `kafka` key of the log context. Here, the error is reported in a `kafka` tracing span holding the consumer, connection, group, topic, partition, offset and attempts, without the payload, since the log context of Laravel for Rust belongs to the whole task rather than to one report. Retries dispatch the `RetryingMessage` event and are not logged. Outside an application, the error is logged once with [tracing](https://crates.io/crates/tracing), under the `laravel_kafka` target, with the same fields. Errors received from Kafka are returned by `consume()` as `Error::Consumer`, without being logged first. Unlike PHP, they don't carry the topic and partition, since the rdkafka crate drops them from consumer errors. Like in v3, a failed message stops the consumer unless it goes to a dead letter queue or the consumer skips failed messages, and `consume()` returns `Error::StoppedOnFailure`. PHP marks the `ConsumerException` it throws then as reported, so the exception handler skips it wherever it is caught. The error handler of Laravel for Rust only skips errors by type or status, with no way for one error to say it was reported, so `Error::StoppedOnFailure` has a `reported` field instead, which `kafka:consume` checks: it only reports the stop when the reporting rules of the application skipped the error of the message. The consumer knows whether that error was reported from a reporter the service provider registers, since the error handler only passes the errors it reports to its reporters. See [handling failed messages](consuming-messages/handling-failed-messages.md).

Like in v3, delivering the messages a handler publishes is part of handling a message: when Kafka does not deliver one of them, the message fails with an `Error::MessageNotDelivered`, the `MessageNotDelivered` exception of PHP, so it is retried, sent to the dead letter queue, skipped or stops the consumer, and `commit` and `commit_async` return that error. Messages stuck in the producer after the flush timeout stop the consumer with `Error::StoppedOnFailure`, which replaces the `ConsumerException` of PHP. The PHP package tells the messages queued during the handler by their position in the producer, which is enough for a single threaded process. As tasks share the producers of a Rust application, the messages are told by the task publishing them instead, so the messages other tasks publish meanwhile don't fail the message, and neither do the messages published by tasks the handler spawns. The internal `producedMessages()` method of the PHP producer has no equivalent, and the failures of the messages the handler published are never reported, even when the producers are flushed while it runs. The jobs of queued consumers deliver the messages their handler publishes the same way, so a message Kafka does not deliver fails the job. A flush, including the one after a transaction is committed, does not report the delivery failures of messages published in a transaction, as committing the transaction already fails.

Like in v3, dead letters carry the original topic, partition, offset and timestamp, the consumer group, the number of attempts and the failure time, next to the type name, message and code of the error, in headers with the same names, so PHP and Rust services can read the dead letters of each other. Their names are constants of `laravel_kafka::DeadLetterHeaders`, which replaces `Junges\Kafka\Consumers\DeadLetterHeaders`. The `exception-class` header holds the type name of the error instead of a PHP class name, see [configuring a dead letter queue](consuming-messages/configuring-consumer-options.md#configuring-a-dead-letter-queue). Earlier versions of both packages named the headers describing the error differently. If something reads them, such as a consumer of the dead letter queue, update it:

| Before | Now |
| --- | --- |
| `kafka_throwable_message` | `laravel-kafka::exception-message`, now cut to its first 4 KB. |
| `kafka_throwable_code` | `laravel-kafka::exception-code` |
| `kafka_throwable_class_name` | `laravel-kafka::exception-class` |

Messages already in the dead letter queue keep the old headers, so a consumer of the dead letter queue should read both names until they are processed. The context of a `HandlerError` can no longer overwrite these headers.

### The restart signal

`kafka:restart` stores the restart signal in a cache store of the application, under the same keys as the PHP package, for every consumer or for the ones named after the command. Like the `cache_store` key of v3, the `cache_store` field of `KafkaConfig`, read from `KAFKA_CACHE_STORE`, names the store, and the default cache store of the application is used when it is not set. Pick a store every server shares, such as `database` or `redis`. Unlike PHP, an application whose `KAFKA_CACHE_STORE` names a store that is not defined does not start, instead of failing on the first restart check. Outside an application, the signal is stored in the file at `restart_signal_path`.

### Testing

`Kafka::fake()` becomes `kafka::fake()`, which returns a guard. Like in v3, the fake replaces every connection, and connections that are not configured can be used. The fake stays active while the handle lives, so bind it to a variable. There is nothing to restore: the fake ends when the handle is dropped, and a nested fake restores the outer one when it's dropped. The assertions are methods of the handle instead of static methods of the facade, and they return the handle, so they chain:

```rust
use laravel::testing::prelude::*;

#[laravel::test]
async fn the_order_is_published() -> laravel::Result<()> {
    let kafka = kafka::fake();

    kafka::publish("orders").with_body(json!({ "id": 1 })).send().await?;

    kafka
        .assert_published_on("orders")
        .assert_published_times(1)
        .assert_nothing_published_on("payments");

    Ok(())
}
```

The PHP assertions take an optional expected message, an optional callback, or both. Here, each variant has a method of its own, and there is no method taking both: check the message in the callback instead.

| PHP v3 | Rust |
| --- | --- |
| `assertPublished()` | `assert_published()` |
| `assertPublished($message)` | `assert_published_message(&message)` |
| `assertPublished($callback)` | `assert_published_where(callback)` |
| `assertPublishedOn('orders', $message, $callback)` | `assert_published_on("orders")`, `assert_published_on_message("orders", &message)`, `assert_published_on_where("orders", callback)` |
| `assertPublishedTimes(2, $message, $callback)` | `assert_published_times(2)`, `assert_published_message_times(2, &message)`, `assert_published_times_where(2, callback)` |
| `assertPublishedOnTimes('orders', 2, ...)` | `assert_published_on_times("orders", 2)`, `assert_published_on_times_where("orders", 2, callback)` |
| `assertNotPublished($message, $callback)` | `assert_not_published_message(&message)`, `assert_not_published_where(callback)` |
| `assertNothingPublishedOn('orders')` | `assert_nothing_published_on("orders")` |
| `assertNothingPublished()` | `assert_nothing_published()` |

Like in v3, messages are compared without their id, and faked consumers go through the whole failure pipeline: retries, the `failed` hook and the `on_message_failed` callback, then the dead letter queue, skipping, or stopping with `Error::StoppedOnFailure`. Messages sent to the dead letter queue are recorded as published, so `assert_published_on` sees them, and `assert_nothing_published` fails when a message is sent to the dead letter queue. Like the real dead letter queue producer, this is never transactional and dispatches no publishing events. Like real consumers, they give a message without an id a new one, so `message_identifier` never returns `Error::MessageIdNotSet` in handlers. `ConsumerMessage` already has `with_headers` and `with_header`, which return the changed message, so there is no `withHeaders()` contract method to add.

Inside an application, the fake belongs to that application only, so tests run in parallel. Requests and commands of the application share it, so `app.command("kafka:consume store_order")` consumes the messages given to `should_receive_messages`. The fake dispatches the events of the package, so `laravel::event::fake()` works together with it. Outside an application, the fake belongs to the current thread. See [Kafka fake](testing/fake.md) and [mocking your kafka consumer](testing/mocking-your-kafka-consumer.md).

### Events

Events are dispatched through the framework's event dispatcher. The event types live in `laravel_kafka::events` and follow the names of v3, which renamed three v2 events: `CouldNotPublishMessage` became `PublishingFailed`, so it no longer shares its name with `Error::CouldNotPublishMessage`, `StartedConsumingMessage` became `ConsumingMessage`, and `MessageSentToDLQ` became `MessageSentToDlq`. Their fields are written in snake case, and where a PHP event has a `throwable` property, the Rust event has an `error` field, holding a `HandlerError` or the error message, with an `error_code` field when the error comes from librdkafka. Listen for them with `#[listener]` functions, or with `events.listen` in `with_events`:

```rust
use laravel::event::{Event, listener};
use laravel_kafka::events::MessageConsumed;

#[listener]
pub async fn audit(event: Event<MessageConsumed>) {
    tracing::info!(offset = event.message.offset(), topic = event.message.topic_name(), "Consumed a message");
}
```

Events are not dispatched outside a Laravel application. A failing listener is logged, and does not fail the message. See [events](advanced-usage/events.md) for the fields of each event.

### OAuth token refresh

The `onOAuthBearerTokenRefresh()` method has no equivalent, because the package does not expose the librdkafka OAUTHBEARER token refresh callback. If your provider supports it, librdkafka can fetch the tokens itself with its OIDC support, configured with plain options (`sasl.mechanisms=OAUTHBEARER`, `sasl.oauthbearer.method=oidc` and the `sasl.oauthbearer.*` options) given to `with_option` on the connection or on the consumer builder. The other SASL mechanisms work as in the PHP package, see [SASL authentication](advanced-usage/sasl-authentication.md).

### Telescope

Laravel Telescope does not exist for Rust, so the PHP page about disabling Telescope for long running consumers has no equivalent. The package logs through [tracing](https://crates.io/crates/tracing), under the `laravel_kafka` target, and reports failed messages through the application's error handler, see [handling failed messages](consuming-messages/handling-failed-messages.md).
