---
title: Consumer commands
weight: 10
---

In the PHP package, a consumer is a Laravel command class, or a handler class given to the `kafka:consume` command with `--consumer=App\Kafka\Handler`. Rust has no runtime class lookup, so in a Laravel for Rust application you [declare consumers](/consuming-messages/creating-consumer#declaring-consumers) with `#[consumer]`, and `kafka:consume` runs them by name. When you need full control over the consumer, write your own console command.

## The kafka:consume command

`KafkaServiceProvider` registers the `kafka:consume` command, and discovers the consumers it runs. Pass the name of the consumer with `--consumer`:

```rust no_run
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, consumer};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        Ok(())
    }
}

#[consumer(topics = ["orders"], group_id = "orders", dlq, retries = 3, backoff = 1.seconds())]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() {}
```

```bash
cargo run -- kafka:consume --consumer=store_order
```

The command consumes with the options the consumer declares. Each option given on the command line replaces the declared one, so the same consumer can run against another topic or group:

```bash
cargo run -- kafka:consume --consumer=store_order --topics=orders-replay --groupId=orders-replay
```

The options keep the names of the PHP command, and also accept their kebab case spelling (`--group-id`, `--max-message`, `--max-time` and `--security-protocol`):

| Option | Description |
|---|---|
| `--consumer` | The name of the consumer. Required. |
| `--topics` | The topics to consume, separated by commas. Required when the consumer declares no topics. |
| `--groupId` | The consumer group id. Defaults to the declared `group_id`, then to `KAFKA_CONSUMER_GROUP_ID`. |
| `--commit` | The commit batch size. Defaults to the declared `commit`, then to `1`. |
| `--dlq` | The dead letter queue topic. Defaults to the declared `dlq`. |
| `--deserializer` | The name of a [registered deserializer](/consuming-messages/custom-deserializers#replacing-the-default-deserializer-in-an-application). Defaults to the application's deserializer. |
| `--maxMessage` | The max number of messages to handle before stopping. |
| `--maxTime` | The max number of seconds to run. Defaults to `0`, which runs forever. |
| `--securityProtocol` | The security protocol. Defaults to the `KAFKA_SECURITY_PROTOCOL` value. |

The command reads the brokers and the SASL credentials from your `KafkaConfig`, and uses auto commit unless the consumer declares `manual_commit`. The declared retries, backoff and `stop_on_failure` apply too. It handles each message in a fresh application context, as the framework's queue workers handle each job, so values memoized with `laravel::once` or added to the context while handling a message never leak into the next one. It stops cleanly on Ctrl+C and `SIGTERM`, through the console's signal traps, after the message being handled.

## Listing consumers

The `kafka:consumers` command lists the registered consumers, with the function or type that handles their messages and the topics they declare:

```bash
cargo run -- kafka:consumers
```

```text
store_order  app::consumers::store_order  (orders)
store_payment  app::consumers::StorePayment  (payments)
```

## Writing your own consumer command

When you need options the attribute doesn't have, such as middlewares, partition callbacks or [retrying only some failures](/consuming-messages/handling-failed-messages#retrying-failed-messages), build the consumer in a console command of your own:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::console::{Console, command};
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider};

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    // Handle your message here.
    Ok(())
}

/// Consume Kafka messages from my-topic.
#[command("consume:my-topic", long_running)]
async fn consume_my_topic(console: &mut Console, app: &Application) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;

    kafka::consumer(["my-topic"])
        .with_consumer_group_id("my-group")
        .with_middleware(|message: ConsumerMessage, next: kafka::Next| async move {
            tracing::info!(offset = message.offset(), "Handling a message");
            next.run(message).await
        })
        .with_dlq()
        .with_handler(handle)
        .with_application(app)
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
            commands.add::<consume_my_topic>();
        })
        .run()
}
```

Three calls tie the consumer to the command. `without_signal_handling` stops the consumer from listening for termination signals itself. Instead, `console.trap_shutdown()` traps them through the console, and `consume_until` stops the consumer once the shutdown signal arrives. `with_application` is optional: it gives each message a fresh application context, as `kafka:consume` does. Without it, every message is handled in the context of the command. Mark the command `long_running`, since it runs until something stops it.

## Consumers outside an application

A consumer built in code also works without a Laravel application, in any tokio program. There, it stops on `SIGTERM`, `SIGINT` and `SIGQUIT` by itself, after the message being handled:

```rust no_run
use laravel_kafka::{self as kafka, ConsumerMessage};

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    kafka::consumer(["my-topic"])
        .with_brokers("localhost:9092")
        .with_auto_commit(true)
        .with_handler(|message: ConsumerMessage| async move {
            // Handle your message here.
        })
        .build()?
        .consume()
        .await
}
```

Handlers that take services as `Inject<T>` or configuration as `Section<T>` need an application, so outside one, use handlers that only take the message and the `Consumer`.

## Supervisor configuration

In production, you need a way to keep your consumer processes running. For this reason, you need to configure a process monitor that can detect when your consumer processes exit and automatically restart them. In addition, process monitors can allow you to specify how many consumer processes you would like to run concurrently. Supervisor is a process monitor commonly used in Linux environments, and we will discuss how to configure it below.

### Installing supervisor

To install supervisor on Ubuntu, you may use the following command:

```bash
sudo apt-get install supervisor
```

On mac, you can use homebrew:

```bash
brew install supervisor
```

### Configuring supervisor

Supervisor configuration files are typically stored in the `/etc/supervisor/conf.d` directory. Within this directory, you may create any number of configuration files that instruct supervisor how your processes should be monitored. For example, let's create a `store-order-consumer.conf` file that starts and monitors the `store_order` consumer, using the release binary of the application:

```text
[program:store-order-consumer]
directory=/var/www/my-app
process_name=%(program_name)s_%(process_num)02d
command=/var/www/my-app/target/release/my-app kafka:consume --consumer=store_order
autostart=true
autorestart=true
redirect_stderr=true
stdout_logfile=/var/log/supervisor-store-order-consumer.log
stopwaitsecs=3600
```

Supervisor stops processes with `SIGTERM`, which makes the consumer finish the message it is handling and exit. Set `stopwaitsecs` higher than the time your slowest message takes to handle, so supervisor doesn't kill the process in the middle of a message.

### Starting supervisor

Once the configuration file has been created, you may update the Supervisor configuration and start the processes using the following commands:

```bash
sudo supervisorctl reread

sudo supervisorctl update

sudo supervisorctl start store-order-consumer:*
```

After deploying a new version of your application, run `kafka:restart-consumers` to ask every running consumer to stop gracefully, so supervisor restarts them with the new code. See [graceful shutdown](/advanced-usage/graceful-shutdown).
