---
title: Assert nothing published
weight: 4
---

You can assert that nothing was published at all, using the `assert_nothing_published` method:

```rust
use laravel::testing::prelude::*;

#[laravel::test]
async fn nothing_is_published_for_invalid_orders() {
    let kafka = kafka::fake();

    // Place an invalid order...

    kafka.assert_nothing_published();
}
```

Creating a pending message with `kafka::publish` does not publish anything, as messages are recorded when they are sent.

```+parse
<x-sponsors.request-sponsor/>
```
