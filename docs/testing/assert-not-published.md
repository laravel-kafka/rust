---
title: Assert not published
weight: 4
---

To assert that a given message was not published, use the `assert_not_published_where` method, with a callback receiving each published message and returning whether it matches, or the `assert_not_published_message` method, with the expected message:

```rust
use laravel::testing::prelude::*;

#[laravel::test]
async fn cancelled_orders_are_not_published() {
    let kafka = kafka::fake();

    // Cancel the order...

    kafka.assert_not_published_where(|message| {
        message.topic_name() == Some("orders") && message.body()["id"] == 1
    });
}
```

To assert that nothing was published on a topic, use the `assert_nothing_published_on` method. It passes even if other topics received messages:

```rust
let kafka = kafka::fake();

kafka.assert_nothing_published_on("orders");
```

```+parse
<x-sponsors.request-sponsor/>
```
