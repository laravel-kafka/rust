---
title: Graceful shutdown
weight: 2
---

Stopping consumers gracefully ensures you don't kill a process halfway through processing a consumed message.

Consumers listen to the `SIGTERM`, `SIGINT` and `SIGQUIT` signals (Ctrl+C on Windows). When one of them is received, the consumer finishes the message it is handling, stops consuming, and closes, committing the stored offsets and leaving the consumer group. The `kafka:consume` command traps Ctrl+C and `SIGTERM` through the console instead, so a consumer declared with `#[consumer]` stops the same way.

```+parse
<x-sponsors.request-sponsor/>
```

If the process running the consumer handles these signals itself, for example your own console command, disable the signal handlers of the consumer with `without_signal_handling()`, and pass the shutdown of the console to `consume_until`, which stops the consumer once the given future completes:

```rust
use laravel::console::{Console, command};
use laravel_kafka::{self as kafka, ConsumerMessage};

/// Consume the orders topic until stopped.
#[command("orders:consume", long_running)]
pub async fn consume_orders(console: &mut Console) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;

    kafka::consumer(["orders"])
        .with_handler(async |message: ConsumerMessage| {
            // Store the order...
        })
        .without_signal_handling()
        .build()?
        .consume_until(async move { shutdown.wait().await })
        .await?;

    Ok(())
}
```

The signal handlers of `consume()` are registered with tokio, which keeps them for the lifetime of the process, so once a consumer ran, the process no longer exits on `SIGINT` by itself. Make sure your program returns once `consume()` does.

When a signal arrives while a failed message is being [retried](../consuming-messages/handling-failed-messages.md), the remaining retries are skipped and the message is handled as failed right away. A wait between two attempts is not interrupted, so the consumer may make one more attempt first.

Process monitors such as Supervisor send a signal and wait for the process to exit before killing it. Make sure they wait longer than the time your handler takes to process a message, see [running consumers in production](running-consumers-in-production.md).

### Running callbacks when the consumer stops
If your app needs to run some code when the consumer stops consuming messages, use the `on_stop_consuming` method of the consumer builder. The callback runs when the consumer stops normally, for instance after a signal or once it reached the limits set with `stop_after_messages` or `stop_after_seconds`, but not when it stops because of an error:

```rust
use laravel_kafka::{self as kafka, ConsumerMessage};

let consumer = kafka::consumer(["topic"])
    .with_handler(async |message: ConsumerMessage| {
        // Handle the message...
    })
    .on_stop_consuming(|| {
        // Do something when the consumer stops consuming messages
    })
    .build()?;

consumer.consume().await?;
```

For a consumer declared with `#[consumer]`, register the callback in the `configure` function of a [consumer struct](../consuming-messages/class-structure.md).

To run code whenever any consumer stops, including when it stops because of an error, listen to the `ConsumerStopped` [event](events.md). Its `reason` field tells why the consumer stopped.
