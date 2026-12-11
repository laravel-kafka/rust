---
title: Sending multiple messages with the same producer
weight: 9
---

Every connection has a single producer, created the first time you publish a message and shared by every message published through that connection afterwards. You don't need to do anything to reuse it:

```rust
use laravel_kafka as kafka;
use serde_json::json;

for id in [1, 2, 3] {
    kafka::publish("orders").with_key(id.to_string()).with_body(json!({ "id": id })).send().await?;
}
```

The messages are delivered in the background, and flushed regularly, see [running consumers in production](running-consumers-in-production.md#producers-in-long-running-processes). If you need to wait until all of them are delivered before moving on, call `kafka::flush().await`, which flushes every connection, reports the messages Kafka did not deliver to your exception handler, and returns an error when a flush failed, for instance because it timed out. To flush a single connection, call `flush` on it, and to get its producer, call `producer()` on it.

```+parse
<x-sponsors.request-sponsor/>
```
