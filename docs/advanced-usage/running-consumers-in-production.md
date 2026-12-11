---
title: Running consumers in production
weight: 3
---

Consumers are long running processes. In production, they need a process monitor that keeps them running, restarts them when they exit, and stops them gracefully during deployments.

```+parse
<x-sponsors.request-sponsor/>
```

## Supervisor

Supervisor is a process monitor commonly used in Linux environments. To install it on Ubuntu, you may use the following command:

```bash
sudo apt-get install supervisor
```

On macOS, you can use Homebrew:

```bash
brew install supervisor
```

Supervisor configuration files are typically stored in the `/etc/supervisor/conf.d` directory. Within this directory, you may create any number of configuration files that instruct Supervisor how your processes should be monitored. For example, let's create an `orders-consumer.conf` file that starts and monitors a [consumer declared with `#[consumer]`](../consuming-messages/class-structure.md). In production, run the binary of your application with the arguments you give to `laravel` while you develop:

```text
[program:orders-consumer]
directory=/var/www/app
process_name=%(program_name)s_%(process_num)02d
command=/var/www/app/app kafka:consume store_order
numprocs=3
autostart=true
autorestart=true
startsecs=1
startretries=10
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

### How many processes to run

Consumers of the same group share the partitions of the topics they consume, and each partition is consumed by a single consumer of the group. Running more consumer processes than partitions leaves the extra processes idle, so `numprocs` should not exceed the number of partitions.

### Stopping gracefully

When Supervisor stops a process, it sends a `SIGTERM` signal, and the consumer finishes the message it is handling before exiting, see [graceful shutdown](graceful-shutdown.md). Supervisor waits `stopwaitsecs` seconds before killing the process, so set it higher than the longest time your handler may take to process a message, including the [retries](../consuming-messages/handling-failed-messages.md#retrying-failed-messages) of a failed message and the wait between them.

### Restarting after failures

When a message fails and there is no dead letter queue, the consumer stops and `kafka:consume` writes the error and exits with status `1`, so the message is consumed again once the process is restarted. The failure is reported once, by the consumer, to the error handler of your application. Supervisor considers a process that exits within `startsecs` seconds of starting as a failed start, and gives up on it after `startretries` failed starts. Keep `startsecs` low, so a consumer that stops on a failed message is restarted, and monitor the logs, since a message that always fails stops the consumer every time it is consumed.

## Restarting consumers after deployments

Consumers run the code they were compiled with, so they must be restarted after deploying a new build. The `kafka:restart-consumers` command asks every running consumer to stop gracefully once it finishes the message it is handling, and your process monitor starts them again:

```bash
laravel kafka:restart-consumers
```

To restart only some consumers, pass their names. [Consumers declared with `#[consumer]`](../consuming-messages/class-structure.md#naming-consumers) are named after their function, or their struct in snake case, unless they set the `name` option, like with the `kafka:consume` command. A consumer you build in code is named with `with_name`, or after its topics, joined with commas:

```bash
laravel kafka:restart-consumers store_order process_payment
```

The command stores the restart time in the cache store named by the `cache_store` field of `KafkaConfig`, or the `KAFKA_CACHE_STORE` environment variable, which defaults to the default cache store of your application. Consumers check it every second. All consumers must share that store, so it can't be a store local to each process, such as `memory`. Set `KAFKA_CACHE_STORE`, or `CACHE_STORE` for the default store, to a store every process and server shares, such as `database` or `redis`. The command warns when the store is `memory`, and fails when it is `discard`, since no running consumer would receive the signal. A custom `RestartSignalStore` can do the same by implementing `reaches_other_processes`.

Outside a Laravel application, the restart time is stored in the file at `KafkaConfig::restart_signal_path`, read from `KAFKA_RESTART_SIGNAL_PATH`, so every consumer must run on the same machine, and you send it with `kafka::factory().restart_signal_store().signal_restart(None, now)`. To store it somewhere else, implement the `laravel_kafka::restart::RestartSignalStore` trait, and bind it as `Arc<dyn RestartSignalStore>` in `with_services`.

## Limiting memory usage

To keep the memory of long running processes in check, make consumers stop after a number of messages or an amount of time, and let the process monitor start them again:

```bash
laravel kafka:consume store_order --max-messages=10000 --max-time=3600
```

## Producers in long running processes

Messages published with `kafka::publish` are queued and delivered in the background. Long running processes flush them at these points:

- **Consumers** flush the messages published while handling a message before its offset is stored or committed. `kafka:consume` also flushes them every second.
- **Queue workers** flush them after each job, every second, and when the worker stops.
- **The HTTP server** flushes them every second, and when the server stops.
- **Your own long running commands** flush them every second, and when the command exits, if the command runs the ticks of the application, with `with_ticks` as in `#[command("orders:watch", long_running, with_ticks)]`.
- **Other commands** should call `kafka::flush()` whenever they need their messages to be delivered, and before they return.

To wait for the delivery of a single message, publish it with `kafka::publish_sync` instead.
