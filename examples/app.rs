//! A Laravel application that publishes and consumes orders.
//!
//! ```shell
//! cargo run --example app -- orders:publish 42
//! cargo run --example app -- kafka:consume --topics=orders --consumer=orders
//! cargo run --example app -- kafka:restart-consumers
//! ```

use std::process::ExitCode;

use laravel::Application;
use laravel::console::{Console, command};
use laravel::container::Inject;
use laravel_kafka::{ConsumerMessage, Kafka, KafkaServiceProvider};

pub struct Orders;

impl Orders {
    fn store(&self, id: u64) {
        tracing::info!(id, "Stored the order");
    }
}

async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    let id = message.body()["id"].as_u64().unwrap_or_default();

    orders.store(id);

    Ok(())
}

/// Publish an order on the orders topic.
#[command("orders:publish")]
async fn publish_order(
    /// The order id.
    id: u64,
    console: &mut Console,
) -> laravel::Result<()> {
    Kafka::publish()
        .on_topic("orders")
        .with_kafka_key(id.to_string())
        .with_body_key("id", id)
        .send()
        .await?;

    console.success(format!("Published order {id}."));

    Ok(())
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().consumer("orders", store_order));
        })
        .with_services(|services| {
            services.instance(Orders);
        })
        .with_commands(|commands, _| {
            commands.add::<publish_order>();
        })
        .run()
}
