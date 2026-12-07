---
title: Subscribing to kafka topics
weight: 2
---

```+parse
<x-sponsors.request-sponsor/>
```

With a consumer created, you can subscribe to a kafka topic using the `subscribe` method:

```rust
use laravel_kafka as kafka;

let consumer = kafka::create_consumer().subscribe(["topic"]);
```

Of course, you can subscribe to more than one topic at once, either passing several topics or calling `subscribe` once for each topic. It accepts anything that iterates over topic names, such as an array, a `Vec<String>` or a slice, and ignores topics that are already subscribed:

```rust
use laravel_kafka as kafka;

let consumer = kafka::create_consumer().subscribe(["topic-1", "topic-2", "topic-n"]);

// Or, one by one:
let consumer = kafka::create_consumer()
    .subscribe(["topic-1"])
    .subscribe(["topic-2"])
    .subscribe(vec![String::from("topic-n")]);
```

An empty topic name is rejected by the `build` method. Consumers declared with `#[consumer]` subscribe to the topics of their `topics` option, as in `#[consumer(topics = ["topic-1", "topic-2"])]`.
