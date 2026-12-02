---
title: Assert not published
weight: 4
---

To assert that a given message was not published, use the `assert_not_published_where` method, with a callback that receives each published message and returns whether it is the one that should not have been published:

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
async fn cancelled_orders_are_not_published(app: Application) {
    let kafka = kafka::fake();

    app.post("/orders/1/cancel").await.assert_redirect();

    kafka.assert_not_published_where(|message| {
        message.topic_name() == Some("orders") && message.body()["id"] == 1
    });
}

fn main() {}
```

To compare the published messages with an expected message instead, use `assert_not_published_message`. Like `assert_published_message`, it compares the body, key and headers, without the message id:

```rust no_run
use laravel_kafka::{self as kafka, Message};
use serde_json::json;

#[tokio::test]
async fn the_refund_is_not_published() {
    let kafka = kafka::fake();

    kafka::publish("orders")
        .with_key("order-1")
        .with_body(json!({ "status": "paid" }))
        .send()
        .await
        .unwrap();

    kafka.assert_not_published_message(
        &Message::new()
            .with_key("order-1")
            .with_body(json!({ "status": "refunded" })),
    );
}
```

To assert that nothing was published on a topic, use the `assert_nothing_published_on` method. It passes when no message was published on the topic, even if other topics received messages:

```rust no_run
use laravel_kafka as kafka;

#[tokio::test]
async fn only_orders_are_published() {
    let kafka = kafka::fake();

    kafka::publish("orders").send().await.unwrap();

    kafka
        .assert_published_on("orders")
        .assert_nothing_published_on("payments");
}
```
