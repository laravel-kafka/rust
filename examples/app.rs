//! A Laravel application that publishes and consumes orders.
//!
//! ```shell
//! cargo run --example app -- orders:publish 42
//! cargo run --example app -- kafka:consume store_order
//! cargo run --example app -- kafka:restart-consumers store_order
//! ```

use std::process::ExitCode;

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::container::Inject;
use laravel_kafka::{self as kafka, ConsumerMessage, KafkaServiceProvider, consumer};

pub struct Orders;

impl Orders {
    fn store(&self, id: u64) {
        tracing::info!(id, "Stored the order");
    }
}

#[consumer(topics = ["orders"], group = "orders", dlq = "orders-dlq", tries = 4, backoff = [1.seconds(), 5.seconds()])]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    let id = message.body()["id"].as_u64().unwrap_or_default();

    orders.store(id);

    Ok(())
}

/// Publish an order on the orders topic.
#[derive(clap::Parser)]
#[command(name = "orders:publish")]
struct PublishOrder {
    /// The order id.
    id: u64,
}

#[laravel::console::command]
impl PublishOrder {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        kafka::publish_sync("orders")
            .with_key(self.id.to_string())
            .with_body(serde_json::json!({ "id": self.id }))
            .send()
            .await?;

        console.success(format!("Published order {}.", self.id));

        Ok(())
    }
}

fn main() -> ExitCode {
    Application::configure()
        .with_providers(|providers| {
            // An application's `app` crate is discovered by default. An example is a crate of
            // its own, so it's discovered by name.
            providers.add(KafkaServiceProvider::new().discover(env!("CARGO_CRATE_NAME")));
        })
        .with_services(|services| {
            services.instance(Orders);
        })
        .with_commands(|commands, _| {
            commands.add::<PublishOrder>();
        })
        .run()
}
