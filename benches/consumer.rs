//! Run with `cargo bench --bench consumer`. Set LARAVEL_KAFKA_TEST_BROKERS to use
//! a test broker with topic auto-creation instead of the in-process mock cluster.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use laravel_kafka::rdkafka::mocking::MockCluster;
use laravel_kafka::restart::MemoryRestartSignalStore;
use laravel_kafka::{
    self as kafka, ConnectionConfig, ConsumerMessage, Factory, KafkaConfig, Message, Offset, TopicPartition,
};
use serde_json::json;

const WARMUP: u64 = 1_000;
const MESSAGES: u64 = 20_000;

#[tokio::main]
async fn main() {
    println!("Standalone");
    run().await;

    println!("With Laravel event dispatch");
    laravel::Application::configure()
        .replace_env(laravel::config::Env::default())
        .create()
        .scope(async || run().await)
        .await;
}

async fn run() {
    let topic = format!("orders-{}", uuid::Uuid::new_v4());
    let cluster;
    let brokers = match std::env::var("LARAVEL_KAFKA_TEST_BROKERS") {
        Ok(brokers) if !brokers.is_empty() => brokers,
        _ => {
            cluster = MockCluster::new(1).unwrap();
            cluster.create_topic(&topic, 1, 1).unwrap();
            cluster.bootstrap_servers()
        }
    };

    let mut config = KafkaConfig::default();
    config.add_connection("default", ConnectionConfig::new(brokers).with_group_id(&topic));
    let factory = || Factory::new(config.clone()).with_restart_signal_store(MemoryRestartSignalStore::default());
    let publisher = factory();

    for id in 0..WARMUP + MESSAGES {
        let message = Message::create(&topic).on_partition(0).with_body(json!({ "id": id }));
        publisher.publish(&topic).with_message(message).send().await.unwrap();
    }
    publisher.flush().await.unwrap();

    // Replay identical records with and without an existing producer on the consumer's connection.
    for (label, factory) in [("consumer only", factory()), ("idle producer", publisher)] {
        kafka::swap(factory);
        let mut samples = [Duration::ZERO; 5];
        for elapsed in &mut samples {
            *elapsed = consume(&topic).await;
        }
        samples.sort();
        let median = samples[samples.len() / 2];
        println!(
            "{label}: {:.0} messages/s ({MESSAGES} messages in {median:?}, median of 5)",
            MESSAGES as f64 / median.as_secs_f64()
        );
    }
    kafka::swap(factory());
}

async fn consume(topic: &str) -> Duration {
    // Time the consume loop, excluding the initial fetch and closing the consumer.
    let start = OnceLock::new();
    let elapsed = Arc::new(OnceLock::new());
    let result = elapsed.clone();

    let consumer = kafka::consumer([topic])
        .assign_partitions([TopicPartition::new(topic, 0).with_offset(Offset::Beginning)])
        .with_handler(|message: ConsumerMessage| async move {
            assert_eq!(message.body()["id"].as_i64(), Some(message.offset()));
        })
        .after_consuming(move |consumer| {
            let count = consumer.consumed_messages_count();
            if count == WARMUP {
                start.get_or_init(Instant::now);
            } else if count == WARMUP + MESSAGES {
                result.set(start.get().unwrap().elapsed()).unwrap();
            }
        })
        .stop_after_messages(WARMUP + MESSAGES)
        .stop_after_seconds(30)
        .build()
        .unwrap();
    consumer.consume().await.unwrap();
    *elapsed.get().expect("consumer did not finish")
}
