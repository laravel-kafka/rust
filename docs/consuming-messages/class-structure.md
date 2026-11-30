---
title: Consumer commands
weight: 10
---

In the PHP package, a consumer is a Laravel command class, or a handler class given to the `kafka:consume` command with `--consumer=App\Kafka\Handler`. Rust has no runtime class lookup, so in a Laravel for Rust application you register your handlers by name on the service provider, and run them with the `kafka:consume` command. When you need full control over the consumer, write your own console command.

## The kafka:consume command

Add `KafkaServiceProvider` to your application, and register each handler under a name. `consumer` registers a handler function (see [message handlers](/consuming-messages/message-handlers)), `handler` registers a `Handler` type, and `deserializer` registers a deserializer:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::container::Inject;
use laravel_kafka::serializers::RawDeserializer;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};

pub struct Orders;

impl Orders {
    async fn store(&self, order: &serde_json::Value) -> laravel::Result<()> {
        Ok(())
    }
}

async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(message.body()).await
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(
                KafkaServiceProvider::new()
                    .consumer("orders", store_order)
                    .deserializer("raw", RawDeserializer),
            );
        })
        .with_services(|services| {
            services.instance(Orders);
        })
        .run()
}
```

Then run the command, passing the topics and the name of the consumer:

```bash
cargo run -- kafka:consume --topics=orders --consumer=orders --groupId=orders
```

The options keep the names of the PHP command, and also accept their kebab case spelling (`--group-id`, `--max-message`, `--max-time` and `--security-protocol`):

| Option | Description |
|---|---|
| `--topics` | The topics to consume, separated by commas. Required. |
| `--consumer` | The name of the registered handler. Required. |
| `--deserializer` | The name of a registered deserializer. Defaults to the application's deserializer. |
| `--groupId` | The consumer group id. Defaults to `anonymous`. |
| `--commit` | The commit batch size. Defaults to `1`. |
| `--dlq` | The dead letter queue topic. No dead letter queue by default. |
| `--maxMessage` | The max number of messages to handle before stopping. |
| `--maxTime` | The max number of seconds to run. Defaults to `0`, which runs forever. |
| `--securityProtocol` | The security protocol. Defaults to the `KAFKA_SECURITY_PROTOCOL` value. |

The command reads the brokers and the SASL credentials from your `KafkaConfig`, and always uses auto commit. It handles each message in a fresh application context, as the framework's queue workers handle each job, so values memoized with `laravel::once` or added to the context while handling a message never leak into the next one. It stops cleanly on Ctrl+C and `SIGTERM`, through the console's signal traps, after the message being handled.

## Writing your own consumer command

When you need options the command doesn't have, such as [retrying failed messages](/consuming-messages/handling-failed-messages), middlewares or partition callbacks, build the consumer in a console command of your own:

```rust no_run
use std::process::ExitCode;

use laravel::Application;
use laravel::console::{Console, command};
use laravel_kafka::{ConsumerMessage, Kafka, KafkaServiceProvider};

async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
    // Handle your message here.
    Ok(())
}

/// Consume Kafka messages from my-topic.
#[command("consume:my-topic", long_running)]
async fn consume_my_topic(console: &mut Console, app: &Application) -> laravel::Result<()> {
    let shutdown = console.trap_shutdown()?;

    Kafka::consumer(["my-topic"])
        .with_consumer_group_id("my-group")
        .retry_failed_messages(3, 1000)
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

The consumer also works without a Laravel application, in any tokio program. There, it stops on `SIGTERM`, `SIGINT` and `SIGQUIT` by itself, after the message being handled:

```rust no_run
use laravel_kafka::{ConsumerMessage, Kafka};

#[tokio::main]
async fn main() -> laravel_kafka::Result<()> {
    Kafka::consumer(["my-topic"])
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

Supervisor configuration files are typically stored in the `/etc/supervisor/conf.d` directory. Within this directory, you may create any number of configuration files that instruct supervisor how your processes should be monitored. For example, let's create a `my-topic-consumer.conf` file that starts and monitors our consumer, using the release binary of the application:

```text
[program:my-topic-consumer]
directory=/var/www/my-app
process_name=%(program_name)s_%(process_num)02d
command=/var/www/my-app/target/release/my-app kafka:consume --topics=my-topic --consumer=my-topic --groupId=my-group
autostart=true
autorestart=true
redirect_stderr=true
stdout_logfile=/var/log/supervisor-my-topic-consumer.log
stopwaitsecs=3600
```

Supervisor stops processes with `SIGTERM`, which makes the consumer finish the message it is handling and exit. Set `stopwaitsecs` higher than the time your slowest message takes to handle, so supervisor doesn't kill the process in the middle of a message.

### Starting supervisor

Once the configuration file has been created, you may update the Supervisor configuration and start the processes using the following commands:

```bash
sudo supervisorctl reread

sudo supervisorctl update

sudo supervisorctl start my-topic-consumer:*
```

After deploying a new version of your application, run `kafka:restart-consumers` to ask every running consumer to stop gracefully, so supervisor restarts them with the new code. See [graceful shutdown](/advanced-usage/graceful-shutdown).
