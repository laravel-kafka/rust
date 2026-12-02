---
title: Assert nothing published
weight: 4
---

You can assert that nothing was published at all, using `assert_nothing_published`:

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
async fn nothing_is_published_for_invalid_orders(app: Application) {
    let kafka = kafka::fake();

    app.post("/orders").await.assert_unprocessable();

    kafka.assert_nothing_published();
}

fn main() {}
```

Creating a pending message with `kafka::publish` does not publish anything: messages are recorded when they are sent. To assert that nothing was published on one topic only, use [`assert_nothing_published_on`](/testing/assert-not-published).
