//! Tests against a real Kafka cluster. They are skipped unless `LARAVEL_KAFKA_TEST_BROKERS` is
//! set, and the Avro tests also need `LARAVEL_KAFKA_TEST_SCHEMA_REGISTRY`.
//!
//! ```sh
//! docker compose up -d
//! LARAVEL_KAFKA_TEST_BROKERS=localhost:9092 \
//! LARAVEL_KAFKA_TEST_SCHEMA_REGISTRY=http://localhost:8081 \
//! cargo test --all-features --test live
//! ```

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_kafka::{
    Conditionable, Connection, ConnectionConfig, Consumer, ConsumerMessage, DeadLetterHeaders, Error, Factory,
    HandlerError, KafkaConfig, Message,
};
use serde_json::json;

fn brokers() -> Option<String> {
    std::env::var("LARAVEL_KAFKA_TEST_BROKERS")
        .ok()
        .filter(|brokers| !brokers.is_empty())
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4())
}

fn factory(brokers: String) -> Factory {
    let mut connection = ConnectionConfig::new(brokers)
        .with_group_id(unique("group"))
        .with_consumer_option("auto.offset.reset", "earliest");
    connection.consumer.timeout_ms = 1000;

    let mut config = KafkaConfig::default();
    config.add_connection("default", connection);

    Factory::new(config).with_restart_signal_store(laravel_kafka::restart::MemoryRestartSignalStore::default())
}

type Received = Arc<Mutex<Vec<ConsumerMessage>>>;

/// A fresh broker loads its transaction coordinator on the first transaction, and asks for it to
/// be retried meanwhile.
async fn wait_for_the_transaction_coordinator(connection: &Connection) {
    for attempt in 1.. {
        match connection.transaction(1, async |_connection| Ok::<_, Error>(())).await {
            Ok(()) => break,
            Err(Error::TransactionShouldBeRetried(_)) if attempt < 30 => {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(error) => panic!("The transaction coordinator is not available: {error}"),
        }
    }
}

async fn drain(factory: &Factory, topic: &str) -> Vec<ConsumerMessage> {
    let received: Received = Arc::new(Mutex::new(Vec::new()));
    let handled = received.clone();

    factory
        .consumer([topic])
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(60)
        .with_handler(move |message: ConsumerMessage, _consumer: Consumer| {
            let handled = handled.clone();
            async move {
                handled.lock().unwrap().push(message);
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    received.lock().unwrap().clone()
}

#[tokio::test]
async fn messages_round_trip_through_a_real_cluster() {
    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let factory = factory(brokers);
    let topic = unique("orders");

    for id in 0..3 {
        factory
            .publish_sync(&topic)
            .with_key(format!("order-{id}"))
            .with_body(json!({ "id": id }))
            .send()
            .await
            .unwrap();
    }

    let messages = drain(&factory, &topic).await;
    let ids: Vec<i64> = messages
        .iter()
        .map(|message| message.body()["id"].as_i64().unwrap())
        .collect();

    assert_eq!(ids, vec![0, 1, 2]);
    assert_eq!(messages[0].key_str(), Some("order-0"));
}

#[tokio::test]
async fn a_stopped_consumer_leaves_the_failed_message_for_the_next_consumer() {
    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let factory = factory(brokers);
    let topic = unique("orders");

    for id in 0..3 {
        factory
            .publish_sync(&topic)
            .with_body(json!({ "id": id }))
            .send()
            .await
            .unwrap();
    }

    let error = factory
        .consumer([topic.as_str()])
        .stop_after_seconds(60)
        .with_handler(|message: ConsumerMessage, _consumer: Consumer| async move {
            match message.body()["id"].as_i64() {
                Some(1) => Err(HandlerError::msg("failed").into()),
                _ => Ok(()),
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    assert!(matches!(error, Error::StoppedOnFailure { offset: 1, .. }));

    let ids: Vec<i64> = drain(&factory, &topic)
        .await
        .iter()
        .map(|message| message.body()["id"].as_i64().unwrap())
        .collect();

    assert_eq!(ids, vec![1, 2]);
}

#[tokio::test]
async fn consumers_stopping_when_empty_stop_at_an_open_transaction() {
    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let mut factory = factory(brokers.clone());
    let topic = unique("orders");

    for id in 0..2 {
        factory
            .publish_sync(&topic)
            .with_body(json!({ "id": id }))
            .send()
            .await
            .unwrap();
    }

    let mut config = factory.config().clone();
    config.add_connection(
        "transactional",
        ConnectionConfig::new(brokers).with_producer_option("transactional.id", unique("tx")),
    );
    factory =
        Factory::new(config).with_restart_signal_store(laravel_kafka::restart::MemoryRestartSignalStore::default());

    wait_for_the_transaction_coordinator(&factory.connection("transactional")).await;

    let started = std::time::Instant::now();
    let received: Received = Arc::new(Mutex::new(Vec::new()));
    let handled = received.clone();

    factory
        .connection("transactional")
        .transaction(1, async |connection| {
            connection.publish(&topic).with_body(json!({ "id": 2 })).send().await?;
            connection.flush().await?;

            // The transaction stays open while the consumer runs, so the last stable offset of
            // the partition is below its high watermark.
            factory
                .consumer([topic.as_str()])
                .with_option("isolation.level", "read_committed")
                .stop_when_empty()
                .stop_after_seconds(60)
                .with_handler({
                    let handled = handled.clone();
                    move |message: ConsumerMessage, _consumer: Consumer| {
                        let handled = handled.clone();
                        async move {
                            handled.lock().unwrap().push(message);
                            Ok(())
                        }
                    }
                })
                .build()?
                .consume()
                .await?;

            Ok::<_, Error>(())
        })
        .await
        .unwrap();

    assert_eq!(received.lock().unwrap().len(), 2);
    assert!(started.elapsed() < Duration::from_secs(30), "{:?}", started.elapsed());
}

#[tokio::test]
async fn failed_messages_reach_the_dead_letter_queue() {
    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let factory = factory(brokers);
    let topic = unique("orders");
    let failures = Arc::new(AtomicUsize::new(0));

    factory
        .publish_sync(&topic)
        .with_key("order-1")
        .with_body(json!({"id": 1}))
        .send()
        .await
        .unwrap();

    let counter = failures.clone();
    factory
        .consumer([topic.as_str()])
        .with_dlq()
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(60)
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Err(HandlerError::msg("invalid order").with_context("reason", "test").into())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(failures.load(Ordering::SeqCst), 1);

    let dead_letters = drain(&factory, &format!("{topic}-dlq")).await;

    assert_eq!(dead_letters.len(), 1);
    assert_eq!(dead_letters[0].key_str(), Some("order-1"));
    assert_eq!(
        dead_letters[0].header(DeadLetterHeaders::ORIGINAL_TOPIC),
        Some(topic.as_str())
    );
    assert_eq!(dead_letters[0].header(DeadLetterHeaders::ORIGINAL_OFFSET), Some("0"));
    assert_eq!(dead_letters[0].header(DeadLetterHeaders::ATTEMPTS), Some("1"));
    assert_eq!(
        dead_letters[0].header(DeadLetterHeaders::EXCEPTION_MESSAGE),
        Some("invalid order")
    );
    assert_eq!(dead_letters[0].header("reason"), Some("test"));
}

#[cfg(feature = "avro")]
#[tokio::test]
async fn avro_messages_round_trip_through_the_schema_registry() {
    use laravel_kafka::serializers::avro::{
        AvroDeserializer, AvroSchemaRegistry, AvroSerializer, CachedSchemaRegistry, KafkaAvroSchema,
    };

    let (Some(brokers), Ok(registry_url)) = (brokers(), std::env::var("LARAVEL_KAFKA_TEST_SCHEMA_REGISTRY")) else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS or LARAVEL_KAFKA_TEST_SCHEMA_REGISTRY is not set.");
        return;
    };

    let topic = unique("orders");
    let subject = format!("{topic}-value");
    let schema =
        r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"int"},{"name":"customer","type":"string"}]}"#;

    let response = reqwest::Client::new()
        .post(format!("{registry_url}/subjects/{subject}/versions"))
        .header("Content-Type", "application/vnd.schemaregistry.v1+json")
        .json(&json!({ "schema": schema }))
        .send()
        .await
        .unwrap();
    assert!(
        response.status().is_success(),
        "The schema could not be registered: {}",
        response.status()
    );

    let mut registry = AvroSchemaRegistry::new(CachedSchemaRegistry::new(registry_url));
    registry.add_body_schema_mapping_for_topic(topic.clone(), KafkaAvroSchema::new(subject));
    let registry = Arc::new(registry);

    let factory = factory(brokers);

    factory
        .publish_sync(&topic)
        .with_serializer(AvroSerializer::new(registry.clone()))
        .with_body(json!({"id": 1, "customer": "Mateus"}))
        .send()
        .await
        .unwrap();

    let received: Received = Arc::new(Mutex::new(Vec::new()));
    let handled = received.clone();

    factory
        .consumer([topic.as_str()])
        .with_deserializer(AvroDeserializer::new(registry))
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(60)
        .with_handler(move |message: ConsumerMessage, _consumer: Consumer| {
            let handled = handled.clone();
            async move {
                handled.lock().unwrap().push(message);
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    let received = received.lock().unwrap();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].body(), &json!({"id": 1, "customer": "Mateus"}));
    assert_eq!(received[0].payload().unwrap()[0], 0);
}

#[derive(Default)]
struct Orders(Mutex<Vec<i64>>);

async fn store_order(message: ConsumerMessage, orders: laravel::container::Inject<Orders>) -> laravel::Result<()> {
    orders
        .0
        .lock()
        .unwrap()
        .push(message.body()["id"].as_i64().unwrap_or_default());
    Ok(())
}

#[tokio::test]
async fn an_application_publishes_and_its_consume_command_consumes() {
    use laravel::testing::MakesConsoleRequests;

    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let topic = unique("orders");
    let group = unique("group");
    let app = laravel::Application::configure()
        .replace_env(laravel::config::Env::from_iter([
            ("KAFKA_BROKERS", brokers),
            ("KAFKA_OFFSET_RESET", "earliest".to_owned()),
            ("KAFKA_CONSUMER_DEFAULT_TIMEOUT", "1000".to_owned()),
        ]))
        .with_providers(|providers| {
            providers.add(
                laravel_kafka::KafkaServiceProvider::new().consumer(
                    "orders",
                    store_order,
                    laravel_kafka::ConsumerOptions::new()
                        .topics([topic.clone()])
                        .group(group),
                ),
            );
        })
        .with_services(|services| {
            services.instance(Orders::default());
        })
        .create();

    app.scope(async || {
        for id in 1..=2 {
            laravel_kafka::publish_sync(&topic)
                .with_body(json!({ "id": id }))
                .send()
                .await
                .unwrap();
        }
    })
    .await;

    app.command("kafka:consume orders --max-messages=2 --max-time=60")
        .await
        .assert_successful();

    assert_eq!(*app.resolve::<Orders>().await.0.lock().unwrap(), vec![1, 2]);
}

#[tokio::test]
async fn a_fenced_connection_commits_its_next_transaction_with_a_new_producer() {
    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let factory = factory(brokers.clone());
    let mut config = factory.config().clone();
    config.add_connection(
        "transactional",
        ConnectionConfig::new(brokers).with_producer_option("transactional.id", unique("tx")),
    );
    let connection = Factory::new(config.clone()).connection("transactional");
    let topic = unique("ledger");

    wait_for_the_transaction_coordinator(&connection).await;

    let transaction = |id: i64| {
        let topic = topic.clone();
        move |connection: Connection| {
            let topic = topic.clone();
            async move {
                connection.publish(&topic).with_body(json!({ "id": id })).send().await?;
                Ok::<_, Error>(id)
            }
        }
    };

    let mut committed = Vec::new();

    for round in 0..3 {
        // Another process using the same transactional id fences off the producer of the connection.
        Factory::new(config.clone())
            .connection("transactional")
            .transaction(3, async |_connection| Ok::<_, Error>(()))
            .await
            .unwrap();

        let fenced = connection.producer().unwrap();
        let error = connection.transaction(3, transaction(round * 2)).await.unwrap_err();
        assert!(fenced.has_fatal_error(), "{error}");

        committed.push(connection.transaction(3, transaction(round * 2 + 1)).await.unwrap());
        assert!(!connection.producer().unwrap().has_fatal_error());
    }

    // Consumers only read committed messages by default.
    let ids: Vec<i64> = drain(&factory, &topic)
        .await
        .iter()
        .map(|message| message.body()["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, committed);
}

/// Begin a transaction on the producer of the connection, waiting for its transactions to be
/// initialized for longer than the transaction timeout of the connection.
async fn begin_waiting_for_the_transaction_coordinator(connection: &Connection) {
    let producer = connection.producer().unwrap();

    for attempt in 1.. {
        match producer.begin_transaction(Some(Duration::from_secs(30))).await {
            Ok(()) => break,
            Err(Error::TransactionShouldBeRetried(_)) if attempt < 30 => {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(error) => panic!("The transaction coordinator is not available: {error}"),
        }
    }
}

/// Create a topic with the given number of partitions.
async fn create_topic(brokers: &str, topic: &str, partitions: i32) {
    create_topic_with(brokers, topic, partitions, &[]).await;
}

/// Create a topic with the given number of partitions and topic configs.
async fn create_topic_with(brokers: &str, topic: &str, partitions: i32, configs: &[(&str, &str)]) {
    use laravel_kafka::rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use laravel_kafka::rdkafka::client::DefaultClientContext;

    let admin: AdminClient<DefaultClientContext> = laravel_kafka::rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();

    for result in admin
        .create_topics(
            &[configs.iter().fold(
                NewTopic::new(topic, partitions, TopicReplication::Fixed(1)),
                |new_topic, (name, value)| new_topic.set(name, value),
            )],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(30))),
        )
        .await
        .unwrap()
    {
        result.unwrap();
    }
}

#[tokio::test]
async fn a_connection_whose_transaction_timed_out_commits_the_next_one_with_a_new_producer() {
    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    // Delivering a message to each partition, and committing, which writes a marker to each of
    // them, usually takes longer than a millisecond.
    let partitions = 100;
    let topic = unique("ledger");
    create_topic(&brokers, &topic, partitions).await;

    let factory = factory(brokers.clone());
    let mut config = factory.config().clone();
    config.add_connection(
        "transactional",
        ConnectionConfig::new(brokers)
            .with_producer_option("transactional.id", unique("tx"))
            .with_transaction_timeout(Duration::from_millis(1)),
    );
    let connection = Factory::new(config).connection("transactional");

    // A millisecond is too short to initialize transactions, but not to begin one afterwards.
    begin_waiting_for_the_transaction_coordinator(&connection).await;
    connection
        .producer()
        .unwrap()
        .abort_transaction(Some(Duration::from_secs(30)))
        .await
        .unwrap();

    // A transaction can still end within a millisecond, so they run until one times out, either
    // committing, or aborting after its messages could not be delivered in time.
    let mut stuck = None;

    for _ in 0..20 {
        let producer = connection.producer().unwrap();
        let _ = connection
            .transaction(3, async |connection| {
                for partition in 0..partitions {
                    connection
                        .publish(&topic)
                        .with_message(Message::new().on_partition(partition))
                        .with_body(json!({"id": 0}))
                        .send()
                        .await?;
                }

                Ok::<_, Error>(())
            })
            .await;

        let replaced = connection.producer().unwrap();

        if !std::ptr::eq(producer.kafka_producer().unwrap(), replaced.kafka_producer().unwrap()) {
            stuck = Some(producer);
            break;
        }
    }

    let stuck = stuck.expect("No transaction timed out.");

    // librdkafka rejects anything else until the commit or abort ends, so this producer could
    // never run another transaction.
    let error = stuck.begin_transaction(None).await.unwrap_err();
    assert!(error.to_string().contains("Conflicting"), "{error}");

    let replaced = connection.producer().unwrap();
    begin_waiting_for_the_transaction_coordinator(&connection).await;
    connection
        .publish(&topic)
        .with_message(Message::new().on_partition(0))
        .with_body(json!({"id": 1}))
        .send()
        .await
        .unwrap();
    replaced
        .commit_transaction(Some(Duration::from_secs(30)))
        .await
        .unwrap();

    // Transactions that committed before, and a commit that timed out, may have published
    // messages as well.
    let ids: Vec<i64> = drain(&factory, &topic)
        .await
        .iter()
        .map(|message| message.body()["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids.iter().filter(|id| **id == 1).count(), 1, "{ids:?}");
}

/// A consumer of the topic whose handler publishes each message to the topic its body names.
async fn consume_publishing(factory: &Factory, topic: &str, skip: bool) -> Result<(), Error> {
    let publisher = factory.clone();

    factory
        .consumer([topic])
        .stop_after_messages(1)
        .stop_after_seconds(60)
        .when(skip, |consumer| consumer.skip_failed_messages())
        .with_handler(move |message: ConsumerMessage, _consumer: Consumer| {
            let publisher = publisher.clone();
            async move {
                let target = message.body()["to"].as_str().unwrap().to_owned();
                // Random, so compression does not shrink it.
                let padding: String = std::iter::repeat_with(|| uuid::Uuid::new_v4().simple().to_string())
                    .take(message.body()["size"].as_u64().unwrap_or(0) as usize / 32)
                    .collect();

                publisher
                    .publish(target)
                    .with_body(json!({ "padding": padding }))
                    .send()
                    .await?;

                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
}

#[tokio::test]
async fn a_message_whose_handler_publishes_a_record_too_large_for_its_topic_is_not_committed() {
    use laravel_kafka::rdkafka::error::RDKafkaErrorCode;

    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let factory = factory(brokers.clone());
    let topic = unique("orders");
    let invoices = unique("invoices");

    // The broker accepts records of up to 1 KiB on the topic, while the producer accepts larger ones.
    create_topic_with(&brokers, &invoices, 1, &[("max.message.bytes", "1024")]).await;

    factory
        .publish_sync(&topic)
        .with_body(json!({ "id": 0, "to": invoices, "size": 4096 }))
        .send()
        .await
        .unwrap();

    let error = consume_publishing(&factory, &topic, false).await.unwrap_err();

    let Error::StoppedOnFailure { offset: 0, source, .. } = &error else {
        panic!("Unexpected error: {error}");
    };
    assert_eq!(
        source.downcast_ref::<Error>().and_then(Error::kafka_error_code),
        Some(RDKafkaErrorCode::MessageSizeTooLarge),
        "{}",
        source.message()
    );

    // The message was not committed, so the next consumer of the group receives it again.
    assert_eq!(drain(&factory, &topic).await.len(), 1);
}

#[tokio::test]
async fn a_message_whose_handler_publishes_to_an_invalid_topic_can_be_skipped() {
    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let factory = factory(brokers);
    let topic = unique("orders");

    for id in 0..2 {
        factory
            .publish_sync(&topic)
            .with_body(json!({ "id": id, "to": "an invalid topic name!" }))
            .send()
            .await
            .unwrap();
    }

    let error = consume_publishing(&factory, &topic, false).await.unwrap_err();

    let Error::StoppedOnFailure { offset: 0, source, .. } = &error else {
        panic!("Unexpected error: {error}");
    };
    // The message is queued, and its delivery fails.
    assert!(
        matches!(source.downcast_ref::<Error>(), Some(Error::MessageNotDelivered(failure)) if failure.topic == "an invalid topic name!"),
        "{}",
        source.message()
    );

    // Skipping the message commits it, so the next consumer starts from the second message.
    consume_publishing(&factory, &topic, true).await.unwrap();

    let messages = drain(&factory, &topic).await;
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].body()["id"], 1);
}

#[tokio::test]
async fn messages_kafka_does_not_deliver_are_reported_when_flushing() {
    use laravel_kafka::error::MessageNotDelivered;

    let Some(brokers) = brokers() else {
        eprintln!("Skipped: LARAVEL_KAFKA_TEST_BROKERS is not set.");
        return;
    };

    let factory = factory(brokers);
    let topic = unique("orders");
    let reported = Arc::new(Mutex::new(Vec::new()));
    let recorded = reported.clone();

    let app = laravel::Application::configure()
        .replace_env(laravel::config::Env::default())
        .with_errors(move |errors, _| {
            errors.report::<MessageNotDelivered>(move |failure| recorded.lock().unwrap().push(failure.clone()));
        })
        .create();

    app.scope(async || {
        factory
            .publish("an invalid topic name!")
            .with_key("order-1")
            .with_body(json!({ "id": 1 }))
            .send()
            .await
            .unwrap();
        factory
            .publish(&topic)
            .with_body(json!({ "id": 2 }))
            .send()
            .await
            .unwrap();

        factory.flush().await.unwrap();
    })
    .await;

    let reported = reported.lock().unwrap();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].topic, "an invalid topic name!");
    assert_eq!(reported[0].key.as_deref(), Some(b"order-1".as_slice()));
}
