---
title: Subscribing to kafka topics
weight: 2
---

Consumers declared with `#[consumer]` subscribe to the topics of their `topics` option, as in `#[consumer(topics = ["topic-1", "topic-2"])]`.

With a consumer builder, you can subscribe to a kafka topic using the `subscribe` method. It accepts anything that iterates over topic names, such as an array, a `Vec<String>` or a slice:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::create_consumer().subscribe(["topic"]);
}
```

Of course, you can subscribe to more than one topic at once, and call `subscribe` as many times as you need. Topics that are already subscribed are ignored:

```rust no_run
use laravel_kafka as kafka;

fn example() {
    let builder = kafka::create_consumer().subscribe(["topic-1", "topic-2", "topic-n"]);

    // Or, one call at a time:
    let builder = kafka::consumer(["topic-1"])
        .subscribe(["topic-2"])
        .subscribe(vec![String::from("topic-n")]);
}
```

An empty topic name is rejected. The error is returned by `build`, so the builder chain stays fluent.
