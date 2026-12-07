---
title: Stop consumer on demand
weight: 6
---

Sometimes, you may want to stop your consumer based on a given message or any other condition.

You can do it by calling the `stop_consuming()` method of the `laravel_kafka::Consumer` your message handler receives as argument:

```rust
use laravel_kafka::{self as kafka, Consumer, ConsumerMessage};

let consumer = kafka::consumer(["topic"])
    .with_handler(async |message: ConsumerMessage, consumer: Consumer| {
        if message.body()["last"] == true {
            consumer.stop_consuming();
        }
    })
    .build()?;

consumer.consume().await?;
```

The consumer finishes handling the current message before it stops, and the `on_stop_consuming` callback is executed before it closes. The `Consumer` is cheap to clone, and every clone controls the same consumer, so you can also stop it from another task, a [middleware](middlewares.md) or the [before and after callbacks](before-callbacks.md).

```+parse
<x-sponsors.request-sponsor/>
```
