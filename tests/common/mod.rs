//! The test application, shared by the test files that boot Laravel.

#![allow(dead_code)]

use std::sync::Mutex;

use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_kafka::{ConsumerMessage, KafkaServiceProvider};
use serde_json::json;

/// Records the ids of the orders it stores.
#[derive(Default)]
pub struct Orders(Mutex<Vec<i64>>);

impl Orders {
    pub fn store(&self, message: &ConsumerMessage) {
        self.0.lock().unwrap().push(message.body()["id"].as_i64().unwrap());
    }

    pub fn ids(&self) -> Vec<i64> {
        self.0.lock().unwrap().clone()
    }
}

/// The application, with Kafka's provider discovering the consumers of the test crate.
pub fn configure() -> ApplicationBuilder {
    configure_with(provider())
}

/// Kafka's provider, discovering the consumers of the test crate.
pub fn provider() -> KafkaServiceProvider {
    KafkaServiceProvider::new().discover(env!("CARGO_CRATE_NAME"))
}

/// The application, with the given Kafka provider.
pub fn configure_with(provider: KafkaServiceProvider) -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(provider);
        })
        .with_services(|services| {
            services.instance(Orders::default());
        })
}

pub fn create() -> Application {
    configure().create()
}

pub fn order(id: i64) -> ConsumerMessage {
    ConsumerMessage::new("orders").with_body(json!({ "id": id }))
}
