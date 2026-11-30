---
title: Mocking your kafka consumer
weight: 7
---

If you want to test that your consumers are working correctly, you can mock and execute the consumer to ensure that everything works as expected.

You just need to tell Kafka which messages the consumer should receive, and then start your consumer. The fake consumer runs the given messages through your middlewares and handler, and stops after the last message, so you can perform whatever assertions you want to.

For example, let's say you want to test that a blog post is marked as published after consuming a `post-published` message. The handler takes the message and a `Posts` service from the container:

```rust no_run
use std::sync::Mutex;

use laravel::Application;
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, Kafka, KafkaServiceProvider};
use serde_json::json;

#[derive(Default)]
struct Posts {
    published: Mutex<Vec<u64>>,
}

async fn mark_post_as_published(message: ConsumerMessage, posts: Inject<Posts>) -> laravel::Result<()> {
    let id = message.body()["post_id"].as_u64().unwrap_or_default();

    posts.published.lock().unwrap().push(id);

    Ok(())
}

fn application() -> Application {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance(Posts::default());
        })
        .create()
}

#[laravel::test(app = application)]
async fn post_is_marked_as_published(app: Application) -> laravel::Result<()> {
    // First, fake Kafka:
    let fake = Kafka::fake();

    // Then, tell Kafka what messages the consumer should receive:
    fake.should_receive_messages([
        ConsumerMessage::new("mark-post-as-published-topic").with_body(json!({ "post_id": 1 })),
    ]);

    // Now, build your consumer and start consuming messages. It consumes only the messages
    // given to `should_receive_messages`:
    Kafka::consumer(["mark-post-as-published-topic"])
        .with_handler(mark_post_as_published)
        .build()?
        .consume()
        .await?;

    // Now, you can test that the post was published, or anything else you want to test:
    assert_eq!(*app.resolve::<Posts>().await.published.lock().unwrap(), vec![1]);

    Ok(())
}
```

Call `should_receive_messages` before building the consumer, because the consumer takes the messages when it is built. `Kafka::should_receive_messages` does the same through the facade, and `should_receive_message` adds a single message.

### Building fake messages

`ConsumerMessage::new` creates a message for the given topic, on partition 0 and at offset 0. The builder methods set the rest:

```rust no_run
use laravel_kafka::ConsumerMessage;
use serde_json::json;

fn example() -> ConsumerMessage {
    ConsumerMessage::new("orders")
        .with_body(json!({ "id": 1 }))
        .with_key("order-1")
        .with_header("x-source", "checkout")
        .with_partition(2)
        .with_offset(10)
        .with_timestamp(1_700_000_000_000)
}
```

`with_body` sets the decoded body, which is what your handler reads. The fake consumer does not run the deserializer, so you don't need to encode the payload.

### Testing the console command

Named consumers, registered on the provider for the `kafka:consume` command, can be tested through the command itself. Fake Kafka in a scope of the application, then run the command with the framework's `MakesConsoleRequests` trait. The command shares the application's fake, so it consumes the given messages and exits:

```rust no_run
use std::sync::Mutex;

use laravel::Application;
use laravel::container::Inject;
use laravel::testing::MakesConsoleRequests;
use laravel_kafka::{ConsumerMessage, Kafka, KafkaServiceProvider};
use serde_json::json;

#[derive(Default)]
struct Orders(Mutex<Vec<u64>>);

async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.0.lock().unwrap().push(message.body()["id"].as_u64().unwrap_or_default());

    Ok(())
}

fn application() -> Application {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().consumer("orders", store_order));
        })
        .with_services(|services| {
            services.instance(Orders::default());
        })
        .create()
}

#[tokio::test]
async fn the_command_stores_the_orders() {
    let app = application();

    app.scope(async || {
        Kafka::fake().should_receive_messages([
            ConsumerMessage::new("orders").with_body(json!({ "id": 1 })),
            ConsumerMessage::new("orders").with_body(json!({ "id": 2 })),
        ]);
    })
    .await;

    app.command("kafka:consume --topics=orders --consumer=orders")
        .await
        .assert_successful();

    assert_eq!(*app.resolve::<Orders>().await.0.lock().unwrap(), vec![1, 2]);
}
```

### What the fake consumer does

The fake consumer handles the messages in order, through the middlewares and the handler, and respects `with_max_messages` and `stop_consuming`. Once the messages run out, it runs the `on_stop_consuming` callback and `consume` returns. When a handler fails, `consume` returns the handler error (`Error::Handler`) right away. Retries, the dead letter queue and commits only apply to consumers connected to Kafka. The `StartedConsumingMessage` and `MessageConsumed` [events](/advanced-usage/events) are dispatched for fake messages too.

Handlers that inject services with `Inject<T>` or `Section<T>` need an application, so consume inside a scope of the application, as the examples above do. Outside an application, the message fails with an error saying the handler must run inside a Laravel application.
