---
title: Graceful shutdown
weight: 2
---

Stopping consumers gracefully ensures you don't kill a process halfway through processing a message. When a consumer is asked to stop, it finishes the message it is handling, closes its connection (which commits the stored offsets and leaves the consumer group) and returns from `consume()`.

### Signals

Outside a console command, `consume()` listens for the `SIGTERM`, `SIGINT` and `SIGQUIT` signals while it runs (Ctrl+C on Windows), so you can stop your consumers using those signals:

```rust no_run
use laravel_kafka::{ConsumerMessage, Kafka};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    // Runs until the process receives SIGTERM, SIGINT or SIGQUIT.
    Kafka::consumer(["orders"])
        .with_handler(print_order)
        .build()?
        .consume()
        .await
}
```

The signal handlers are registered with tokio, which keeps them for the lifetime of the process. Once a consumer ran, the process no longer exits on `SIGINT` by itself, so make sure your program returns once `consume()` does.

If your process already handles these signals, call `without_signal_handling()` and tell the consumer when to stop with `consume_until`. It stops once the given future completes, after the message being handled:

```rust no_run
use laravel_kafka::{ConsumerMessage, Kafka};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    Kafka::consumer(["orders"])
        .with_handler(print_order)
        .without_signal_handling()
        .build()?
        .consume_until(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
}
```

### Inside a console command

Laravel commands handle signals through the console, so a consumer running in a command should not install handlers of its own. Trap the shutdown signals with `console.trap_shutdown()`, disable the consumer's handlers, and pass the shutdown to `consume_until`. `trap_shutdown` traps Ctrl+C and, on Unix, `SIGTERM`. Declare the command as `long_running`:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::console::{Console, command};
use laravel_kafka::{ConsumerMessage, Kafka, KafkaServiceProvider};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

/// Consume the orders topic until stopped.
#[command("orders:consume", long_running)]
async fn consume_orders(console: &mut Console) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;

    Kafka::consumer(["orders"])
        .with_handler(print_order)
        .without_signal_handling()
        .build()?
        .consume_until(async move { shutdown.wait().await })
        .await?;

    Ok(())
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_commands(|commands, _| {
            commands.add::<consume_orders>();
        })
        .run()
}
```

The `kafka:consume` command does exactly this, so it stops gracefully on its own.

### Restarting consumers

When you deploy new code, long running consumers keep running the old code until they are restarted. The `kafka:restart-consumers` command asks every consumer to stop after the message it is handling:

```bash
cargo run -- kafka:restart-consumers
```

Consumers do not restart themselves. They return from `consume()`, so run them under a process monitor such as Supervisor or systemd, which starts them again with the new code.

Inside a Laravel application, the signal is stored with `CacheRestartSignalStore` in the default cache store, under the `laravel-kafka:consumer:restart` key, like the PHP package does. Each consumer checks it between messages, at most once per second. The default `memory` store is not shared between processes, so for the signal to reach every consumer, set `CACHE_STORE` to a store every server shares, such as `database` or `redis`:

```bash
CACHE_STORE=redis
```

Outside an application, the signal is stored in the file at `KafkaConfig::restart_signal_path` (`KAFKA_RESTART_SIGNAL_PATH`). Send it with the restart signal store of the factory:

```rust no_run
use std::time::{SystemTime, UNIX_EPOCH};

use laravel_kafka::Kafka;
use laravel_kafka::restart::RestartSignalStore;

async fn restart_consumers() -> laravel_kafka::Result<()> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default();

    Kafka::factory().restart_signal_store().signal_restart(now).await
}
```

To store the signal somewhere else, implement the `RestartSignalStore` trait and bind it as `Arc<dyn RestartSignalStore>` in the container, or pass it to `Factory::with_restart_signal_store` outside an application.

### Running callbacks when the consumer stops

If your app needs to do some work when a consumer stops consuming messages, use `on_stop_consuming`. The callback runs once the consumer stops without an error:

```rust no_run
use laravel_kafka::{ConsumerMessage, Kafka};

async fn print_order(message: ConsumerMessage) {
    println!("{}", message.body());
}

async fn example() -> laravel_kafka::Result<()> {
    Kafka::consumer(["orders"])
        .with_consumer_group_id("orders")
        .with_handler(print_order)
        .on_stop_consuming(|| {
            println!("The consumer stopped");
        })
        .build()?
        .consume()
        .await
}
```
