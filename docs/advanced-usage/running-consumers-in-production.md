---
title: Running consumers in production
weight: 3
---

Consumers are long running processes. In production, they need a process monitor that keeps them running, restarts them when they exit, and stops them gracefully during deployments.

While you develop, run a consumer with the `laravel` CLI:

```bash
laravel kafka:consume store_order
```

In production, run the binary you built with the same arguments, such as `/var/www/app/app kafka:consume store_order`.

### Supervisor

Supervisor is a process monitor commonly used in Linux environments. To install it on Ubuntu, you may use the following command:

```bash
sudo apt-get install supervisor
```

On macOS, you can use Homebrew:

```bash
brew install supervisor
```

Supervisor configuration files are typically stored in the `/etc/supervisor/conf.d` directory. Within this directory, you may create any number of configuration files that instruct Supervisor how your processes should be monitored. For example, let's create an `orders-consumer.conf` file that starts and monitors the [`store_order` consumer](/consuming-messages/class-structure):

```ini
[program:orders-consumer]
directory=/var/www/app
process_name=%(program_name)s_%(process_num)02d
command=/var/www/app/app kafka:consume store_order
numprocs=3
autostart=true
autorestart=true
startsecs=1
startretries=10
stopsignal=TERM
stopwaitsecs=60
redirect_stderr=true
stdout_logfile=/var/log/supervisor/orders-consumer.log
```

Once the configuration file has been created, update the Supervisor configuration and start the processes:

```bash
sudo supervisorctl reread

sudo supervisorctl update

sudo supervisorctl start orders-consumer:*
```

### systemd

With systemd, write a unit for each consumer. `Restart=always` starts the consumer again whenever it exits, and `TimeoutStopSec` plays the role of `stopwaitsecs`:

```ini
# /etc/systemd/system/orders-consumer.service
[Unit]
Description=Kafka orders consumer
After=network.target

[Service]
WorkingDirectory=/var/www/app
ExecStart=/var/www/app/app kafka:consume store_order
Restart=always
KillSignal=SIGTERM
TimeoutStopSec=60

[Install]
WantedBy=multi-user.target
```

### How many processes to run

Consumers of the same group share the partitions of the topics they consume, and each partition is consumed by a single consumer of the group. Running more consumer processes than partitions leaves the extra processes idle, so `numprocs` should not exceed the number of partitions.

### Stopping gracefully

When Supervisor stops a process, it sends a `SIGTERM` signal, and the consumer finishes the message it is handling before exiting, see [graceful shutdown](/advanced-usage/graceful-shutdown). Supervisor waits `stopwaitsecs` seconds before killing the process, so set it higher than the longest time your handler may take to process a message, including the [retries](/consuming-messages/handling-failed-messages) of a failed message and the waits between them.

### Restarting after failures

When a message fails and there is no dead letter queue, the consumer stops, and `kafka:consume` exits with an error, so the message is consumed again once the process is restarted. Supervisor considers a process that exits within `startsecs` seconds of starting as a failed start, and gives up on it after `startretries` failed starts. Keep `startsecs` low, so a consumer that stops on a failed message is restarted, and monitor the logs, since a message that always fails stops the consumer every time it is consumed.

### Restarting consumers after deployments

Consumers run the code they were compiled with, so they must be restarted after you deploy a new build. The `kafka:restart-consumers` command asks every running consumer to stop gracefully once it finishes the message it is handling, and your process monitor starts them again with the new binary:

```bash
laravel kafka:restart-consumers
```

To restart only some consumers, pass their names. Consumers declared with `#[consumer]` are named after their function, or their struct in snake case, unless they set the `name` option, like with the `kafka:consume` command. A consumer you build in code is named with `with_name`, or after its topics, joined with commas:

```bash
laravel kafka:restart-consumers store_order process_payment
```

The command stores the restart time in the application's default cache store, under the same keys as the PHP package, and consumers check it every second. The `memory` store is not shared between processes, so for the signal to reach every consumer, set `CACHE_STORE` to a store every process and server shares, such as `database` or `redis`:

```ini
CACHE_STORE=redis
```

Outside a Laravel application, the signal is stored in the file at `KafkaConfig::restart_signal_path`, read from `KAFKA_RESTART_SIGNAL_PATH`, so every consumer must run on the same machine. Send it with the restart signal store of the factory:

```rust no_run
use std::time::{SystemTime, UNIX_EPOCH};

use laravel_kafka as kafka;

async fn restart_consumers() -> laravel_kafka::Result<()> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default();

    let store = kafka::factory().restart_signal_store();

    // Every consumer.
    store.signal_restart(None, now).await?;

    // Only the consumers named `store_order`.
    store.signal_restart(Some("store_order"), now).await
}
```

To store the signal somewhere else, implement the `laravel_kafka::restart::RestartSignalStore` trait, and bind it as `Arc<dyn RestartSignalStore>` in `with_services`, or pass it to `Factory::with_restart_signal_store` outside an application.

### Stopping after a limit

Consumers can also stop on their own after a number of messages, or an amount of time, and let the process monitor start them again:

```bash
laravel kafka:consume store_order --max-messages=10000 --max-time=3600
```

The `--stop-when-empty` option stops the consumer once there are no messages left in its partitions, see [stop consumer when there are no messages left](/advanced-usage/stop-consumer-after-last-message). Don't use it with a process monitor that restarts the consumer right away.

### Producers in long running processes

Messages published with `kafka::publish` are queued, and delivered in the background. Long running processes flush them at these points:

| Process | Queued messages are flushed |
| --- | --- |
| Consumers | Before the offset of the message being handled is stored or committed, so the messages a handler publishes are delivered before the consumed message is committed. `kafka:consume` also flushes them every second. |
| Queue workers | After each processed job, every second, and when the worker stops. |
| The HTTP server | Every second, and when the server stops. |
| Your own long running commands | Every second, and when the command exits, if the command runs the application's ticks, with `with_ticks` as in `#[command("orders:watch", long_running, with_ticks)]`. |

Other commands should call `kafka::flush()` whenever they need their messages to be delivered, and before they return:

```rust no_run
use laravel::console::{Console, command};
use laravel_kafka as kafka;
use serde_json::json;

/// Publish the orders of the day again.
#[command("orders:republish")]
pub async fn republish_orders(console: &mut Console) -> laravel::Result<()> {
    for id in 1..=100 {
        kafka::publish("orders").with_body(json!({ "id": id })).send().await?;
    }

    kafka::flush().await?;

    console.success("Orders published.");

    Ok(())
}

fn main() {}
```

To wait for the delivery of a single message, publish it with `kafka::publish_sync` instead.
