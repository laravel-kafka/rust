---
title: Graceful shutdown
weight: 2
---

Stopping consumers gracefully ensures you don't kill a process halfway through processing a consumed message. When a consumer is asked to stop, it finishes the message it is handling, stops consuming, and closes, which commits the stored offsets (with auto commit) and leaves the consumer group.

### The `kafka:consume` command

The `kafka:consume` command stops gracefully on its own. It traps Ctrl+C and, on Unix, `SIGTERM` through the console, so a consumer declared with `#[consumer]` finishes its current message before the command exits:

```bash
laravel kafka:consume store_order
```

Process monitors such as Supervisor send a signal and wait for the process to exit before killing it. Make sure they wait longer than the time your handler takes to process a message, see [running consumers in production](/advanced-usage/running-consumers-in-production).

### Inside your own command

When you build a consumer in your own command, let the console handle the signals too. Trap them with `console.trap_shutdown()`, disable the consumer's own signal handlers with `without_signal_handling()`, and pass the shutdown to `consume_until`, which stops the consumer once the given future completes. Declare the command as `long_running`, so it runs without an enclosing span:

```rust no_run
use laravel::console::{Console, command};
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

/// Consume the orders topic until stopped.
#[command("orders:consume", long_running)]
pub async fn consume_orders(console: &mut Console) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;

    kafka::consumer(["orders"])
        .with_handler(print_order)
        .without_signal_handling()
        .build()?
        .consume_until(async move { shutdown.wait().await })
        .await?;

    Ok(())
}

fn main() {}
```

Laravel discovers the command in your `app` crate, like any other `#[command]` function. `kafka:consume` stops its consumers the same way. A consumer stopped by the future given to `consume_until` stops with the `StopReason::Signal` reason.

### Outside an application

Without a console, `consume()` listens for the `SIGTERM`, `SIGINT` and `SIGQUIT` signals while it runs (Ctrl+C on Windows), so you can stop your consumers using those signals:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    // Runs until the process receives SIGTERM, SIGINT or SIGQUIT.
    kafka::consumer(["orders"])
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

The signal handlers are registered with tokio, which keeps them for the lifetime of the process. Once a consumer ran, the process no longer exits on `SIGINT` by itself, so make sure your program returns once `consume()` does. If your process already handles these signals, use `without_signal_handling()` and `consume_until` as shown above.

### Signals while retrying a message

When the consumer is asked to stop while a failed message is being [retried](/consuming-messages/handling-failed-messages), the retries left are skipped and the message is handled as failed: it is sent to the dead letter queue, skipped, or stops the consumer. A wait between two attempts is not interrupted, so the consumer may make one more attempt first.

### Running callbacks when the consumer stops

If a consumer you build in code needs to run some code when it stops consuming messages, use `on_stop_consuming`. The callback runs when the consumer stops normally, for instance after a signal or once it reached the limits set with `stop_after_messages` or `stop_after_seconds`, but not when it stops because of an error. It runs before the consumer closes and leaves its consumer group:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn consume_orders() -> laravel_kafka::Result<()> {
    kafka::consumer(["orders"])
        .with_group_id("orders")
        .with_handler(print_order)
        .on_stop_consuming(|| {
            println!("The consumer stopped");
        })
        .build()?
        .consume()
        .await
}
```

For a consumer declared with `#[consumer]`, register the callback in the `configure` function of a [consumer struct](/consuming-messages/class-structure).

To run code whenever any consumer stops, including when it stops because of an error, listen to the `ConsumerStopped` [event](/advanced-usage/events). Its `reason` field tells why the consumer stopped.
