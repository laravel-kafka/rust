//! Tests against the librdkafka mock cluster, which speaks the Kafka protocol in process.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_kafka::events::{
    MessageConsumed, MessagePublished, MessageSentToDlq, PublishingMessage, StartedConsumingMessage,
};
use laravel_kafka::rdkafka::mocking::MockCluster;
use laravel_kafka::rdkafka::producer::DefaultProducerContext;
use laravel_kafka::restart::{MemoryRestartSignalStore, RestartSignalStore};
use laravel_kafka::{
    CommitOffsets, ConnectionConfig, Consumer, ConsumerBuilder, ConsumerMessage, Error, Factory, HandlerError,
    KafkaConfig, Message, Offset, TopicPartition,
};
use serde_json::json;

struct Cluster {
    cluster: MockCluster<'static, DefaultProducerContext>,
    factory: Factory,
}

impl Cluster {
    fn new() -> Self {
        let cluster = MockCluster::new(1).expect("the mock cluster could not be created");

        let connection = || {
            let mut connection = ConnectionConfig::new(cluster.bootstrap_servers())
                .with_group_id(format!("group-{}", uuid()))
                .with_producer_option("compression.codec", "none")
                .with_consumer_option("auto.offset.reset", "earliest");
            connection.consumer.timeout_ms = 500;
            connection
        };

        let mut config = KafkaConfig::default();
        config.add_connection("default", connection());
        config.add_connection(
            "transactional",
            connection().with_producer_option("transactional.id", format!("tx-{}", uuid())),
        );

        let factory = Factory::new(config).with_restart_signal_store(MemoryRestartSignalStore::default());

        Self { cluster, factory }
    }

    /// The mock cluster does not remove members leaving the group, so the session timeout is
    /// shortened for the next consumer of the group to get partitions assigned quickly.
    fn consumer<'a>(&self, topics: impl IntoIterator<Item = &'a str>) -> ConsumerBuilder {
        self.factory
            .consumer(topics)
            .with_option("session.timeout.ms", 6000)
            .with_option("heartbeat.interval.ms", 500)
    }

    fn topic(&self, partitions: i32) -> String {
        let topic = format!("topic-{}", uuid());
        self.cluster
            .create_topic(&topic, partitions, 1)
            .expect("the topic could not be created");
        topic
    }

    async fn publish(&self, topic: &str, count: usize) {
        for id in 0..count {
            self.factory
                .publish(topic)
                .with_key(format!("key-{id}"))
                .with_body(json!({ "id": id }))
                .send()
                .await
                .unwrap();
        }

        self.factory.flush().await.unwrap();
    }
}

/// An application without Kafka's provider, to record the events the cluster's factory
/// dispatches.
fn application() -> laravel::Application {
    laravel::Application::configure()
        .replace_env(laravel::config::Env::default())
        .create()
}

fn uuid() -> String {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        .to_string()
}

type Received = Arc<Mutex<Vec<ConsumerMessage>>>;

fn recorder() -> Received {
    Arc::new(Mutex::new(Vec::new()))
}

fn ids(received: &Received) -> Vec<i64> {
    received
        .lock()
        .unwrap()
        .iter()
        .map(|message| message.body()["id"].as_i64().unwrap())
        .collect()
}

#[tokio::test]
async fn messages_are_published_and_consumed() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    cluster
        .factory
        .publish_sync(&topic)
        .with_key("order-1")
        .with_header("x-source", "checkout")
        .with_body(json!({"id": 1, "items": ["book"]}))
        .send()
        .await
        .unwrap();

    let received = recorder();
    let handled = received.clone();

    let consumer = cluster
        .consumer([topic.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
        .with_handler(move |message: ConsumerMessage, _consumer: Consumer| {
            let handled = handled.clone();
            async move {
                handled.lock().unwrap().push(message);
                Ok(())
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    let received = received.lock().unwrap();
    assert_eq!(received.len(), 1);

    let message = &received[0];
    assert_eq!(message.topic_name(), topic);
    assert_eq!(message.key_str(), Some("order-1"));
    assert_eq!(message.header("x-source"), Some("checkout"));
    assert_eq!(message.body(), &json!({"id": 1, "items": ["book"]}));
    assert_eq!(message.payload(), Some(br#"{"id":1,"items":["book"]}"#.as_slice()));
    assert!(message.message_identifier("laravel-kafka::message-id").is_ok());
    assert!(message.timestamp().is_some());
}

#[tokio::test]
async fn the_consumer_stops_after_the_max_messages_limit() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 5).await;

    let received = recorder();
    let handled = received.clone();

    let consumer = cluster
        .consumer([topic.as_str()])
        .with_max_messages(3)
        .with_max_time(20)
        .with_handler(move |message: ConsumerMessage, _consumer: Consumer| {
            let handled = handled.clone();
            async move {
                handled.lock().unwrap().push(message);
                Ok(())
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(ids(&received), vec![0, 1, 2]);
    assert_eq!(consumer.consumed_messages_count(), 3);
}

#[tokio::test]
async fn the_consumer_stops_once_every_partition_is_drained() {
    let cluster = Cluster::new();
    let topic = cluster.topic(3);
    cluster.publish(&topic, 9).await;

    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();

    let consumer = cluster
        .consumer([topic.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(count.load(Ordering::SeqCst), 9);
}

#[tokio::test]
async fn failed_messages_are_sent_to_the_dead_letter_queue() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let dlq = format!("{topic}-dlq");
    cluster.cluster.create_topic(&dlq, 1, 1).unwrap();
    cluster.publish(&topic, 1).await;

    let app = application();
    let events = app.scope(async || laravel::event::fake()).await;

    let consumer = cluster
        .consumer([topic.as_str()])
        .with_dlq()
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
        .with_handler(|_message: ConsumerMessage, _consumer: Consumer| async {
            Err(HandlerError::msg("The order is invalid")
                .with_code(422)
                .with_context("order_id", "1")
                .into())
        })
        .build()
        .unwrap();

    app.scope(async || consumer.consume().await).await.unwrap();

    events
        .assert_dispatched_times::<MessageSentToDlq>(1)
        .assert_dispatched_where::<MessageSentToDlq>(|event| event.message_identifier.is_some());

    let received = recorder();
    let handled = received.clone();

    cluster
        .consumer([dlq.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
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

    let message = &received[0];
    assert_eq!(message.key_str(), Some("key-0"));
    assert_eq!(message.body(), &json!({"id": 0}));
    assert_eq!(message.header("kafka_throwable_message"), Some("The order is invalid"));
    assert_eq!(message.header("kafka_throwable_code"), Some("422"));
    assert_eq!(message.header("kafka_throwable_class_name"), Some("HandlerError"));
    assert_eq!(message.header("order_id"), Some("1"));
}

#[tokio::test]
async fn failed_messages_are_retried() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 1).await;

    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = attempts.clone();

    let consumer = cluster
        .consumer([topic.as_str()])
        .retry_failed_messages(2, 10)
        .with_max_messages(1)
        .with_max_time(20)
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let counter = counter.clone();
            async move {
                match counter.fetch_add(1, Ordering::SeqCst) {
                    0 | 1 => Err(HandlerError::msg("Temporary failure").into()),
                    _ => Ok(()),
                }
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[derive(Debug)]
struct PermanentError;

impl std::fmt::Display for PermanentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("permanent")
    }
}

impl std::error::Error for PermanentError {}

#[tokio::test]
async fn retries_stop_when_the_error_does_not_match_the_condition() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 1).await;

    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = attempts.clone();

    let consumer = cluster
        .consumer([topic.as_str()])
        .retry_failed_messages_when(5, 0, |error| !error.is::<PermanentError>())
        .with_max_messages(1)
        .with_max_time(20)
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Err(PermanentError.into())
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn the_consumer_stops_on_failure_without_committing_the_failed_message() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 3).await;

    let consumer = cluster
        .consumer([topic.as_str()])
        .stop_on_failure(true)
        .with_max_time(20)
        .with_handler(|message: ConsumerMessage, _consumer: Consumer| async move {
            match message.body()["id"].as_i64() {
                Some(1) => Err(HandlerError::msg("Unable to process the message").into()),
                _ => Ok(()),
            }
        })
        .build()
        .unwrap();

    let error = consumer.consume().await.unwrap_err();

    match &error {
        Error::StoppedOnFailure {
            topic: failed_topic,
            partition,
            offset,
            source,
        } => {
            assert_eq!(failed_topic, &topic);
            assert_eq!(*partition, 0);
            assert_eq!(*offset, 1);
            assert_eq!(source.message(), "Unable to process the message");
        }
        error => panic!("Unexpected error: {error}"),
    }

    // The failed message is consumed again by the next consumer of the group.
    let received = recorder();
    let handled = received.clone();

    cluster
        .consumer([topic.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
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

    assert_eq!(ids(&received), vec![1, 2]);
}

#[tokio::test]
async fn messages_can_be_committed_manually() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 4).await;

    let consumer = cluster
        .consumer([topic.as_str()])
        .with_manual_commit()
        .with_max_messages(2)
        .with_max_time(20)
        .with_handler(|message: ConsumerMessage, consumer: Consumer| async move {
            consumer.commit(&message).await?;
            Ok(())
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    let received = recorder();
    let handled = received.clone();

    cluster
        .consumer([topic.as_str()])
        .with_manual_commit()
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
        .with_handler(move |message: ConsumerMessage, consumer: Consumer| {
            let handled = handled.clone();
            async move {
                handled.lock().unwrap().push(message);
                consumer.commit(CommitOffsets::Current).await?;
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(ids(&received), vec![2, 3]);
}

#[tokio::test]
async fn partitions_can_be_assigned_with_offsets() {
    let cluster = Cluster::new();
    let topic = cluster.topic(2);

    let producer = cluster.factory.default_connection().producer().unwrap();
    for id in 0..4 {
        producer
            .produce(
                Message::create(topic.as_str())
                    .on_partition(1)
                    .with_body(json!({ "id": id })),
                None,
            )
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();

    let received = recorder();
    let handled = received.clone();

    cluster
        .factory
        .create_consumer()
        .assign_partitions([TopicPartition::new(topic.as_str(), 1).with_offset(Offset::Offset(2))])
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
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

    assert_eq!(ids(&received), vec![2, 3]);
}

#[tokio::test]
async fn the_offset_provider_chooses_where_assigned_partitions_start() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 4).await;

    let received = recorder();
    let handled = received.clone();
    let assignments = Arc::new(AtomicUsize::new(0));
    let assigned = assignments.clone();

    cluster
        .consumer([topic.as_str()])
        .assign_partitions_with_offsets(|partitions| {
            partitions
                .into_iter()
                .map(|partition| partition.with_offset(Offset::Offset(3)))
                .collect()
        })
        .with_partition_assignment_callback(move |partitions| {
            assert_eq!(partitions[0].offset(), Offset::Offset(3));
            assigned.fetch_add(1, Ordering::SeqCst);
        })
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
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

    assert_eq!(ids(&received), vec![3]);
    assert!(assignments.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn events_are_dispatched_to_the_application() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let app = application();

    app.scope(async || {
        let events = laravel::event::fake();

        cluster.publish(&topic, 1).await;

        cluster
            .consumer([topic.as_str()])
            .with_max_messages(1)
            .with_max_time(20)
            .with_handler(|_message: ConsumerMessage| async {})
            .build()
            .unwrap()
            .consume()
            .await
            .unwrap();

        events
            .assert_dispatched_times::<PublishingMessage>(1)
            .assert_dispatched_where::<MessagePublished>(|event| {
                event.message.header("laravel-kafka::message-id").is_some()
            })
            .assert_dispatched_times::<StartedConsumingMessage>(1)
            .assert_dispatched_where::<MessageConsumed>(|event| event.message.body() == &json!({"id": 0}));
    })
    .await;
}

#[tokio::test]
async fn events_are_not_dispatched_outside_an_application() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    // Without an application context, publishing and consuming still work.
    cluster.publish(&topic, 1).await;

    cluster
        .consumer([topic.as_str()])
        .with_max_messages(1)
        .with_max_time(20)
        .with_handler(|_message: ConsumerMessage| async {})
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();
}

#[tokio::test]
async fn published_messages_are_queued_until_flushed() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let reports = Arc::new(AtomicUsize::new(0));

    let counter = reports.clone();
    cluster.factory.default_connection().on_delivery_report(move |report| {
        assert!(report.error.is_none());
        counter.fetch_add(1, Ordering::SeqCst);
    });

    for id in 0..3 {
        cluster
            .factory
            .publish(&topic)
            .with_body(json!({ "id": id }))
            .send()
            .await
            .unwrap();
    }

    // Every message is published through the single producer of the connection.
    cluster.factory.flush().await.unwrap();
    assert_eq!(reports.load(Ordering::SeqCst), 3);

    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();

    cluster
        .consumer([topic.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[tokio::test]
#[should_panic(expected = "before its producer is created")]
async fn connection_callbacks_must_be_registered_before_publishing() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let connection = cluster.factory.default_connection();

    connection.publish_sync(&topic).send().await.unwrap();
    connection.on_delivery_report(|_| {});
}

#[tokio::test]
async fn the_lag_of_a_consumer_group_is_measured() {
    let cluster = Cluster::new();
    let topic = cluster.topic(2);
    cluster.publish(&topic, 4).await;

    let connection = cluster.factory.default_connection();
    let lag = connection
        .lag("not-consuming", [topic.as_str()], Duration::from_secs(10))
        .await
        .unwrap();

    assert_eq!(lag.len(), 2);
    assert_eq!(lag[0].partition, 0);
    assert_eq!(lag.iter().map(|partition| partition.high_watermark).sum::<i64>(), 4);
    assert!(
        lag.iter()
            .all(|partition| partition.committed_offset.is_none() && partition.lag.is_none())
    );

    let group = format!("lag-{}", uuid());
    cluster
        .consumer([topic.as_str()])
        .with_consumer_group_id(group.clone())
        .with_option("enable.partition.eof", true)
        .stop_after_last_message(true)
        .with_max_time(20)
        .with_manual_commit()
        .with_handler(|message: ConsumerMessage, consumer: Consumer| async move {
            if message.body()["id"] == 0 {
                consumer.commit(&message).await?;
            }
            Ok(())
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    let lag = connection
        .lag(group, [topic.as_str()], Duration::from_secs(10))
        .await
        .unwrap();
    let committed: Vec<_> = lag
        .iter()
        .filter(|partition| partition.committed_offset.is_some())
        .collect();

    assert_eq!(committed.len(), 1);
    assert_eq!(
        committed[0].lag,
        Some(committed[0].high_watermark - committed[0].committed_offset.unwrap())
    );
}

#[tokio::test]
async fn messages_are_published_in_transactions() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let connection = cluster.factory.connection("transactional");

    let committed = connection
        .transaction(3, async |connection| {
            connection.publish(&topic).with_body(json!({"id": 0})).send().await?;

            Ok::<_, Error>("committed")
        })
        .await
        .unwrap();
    assert_eq!(committed, "committed");

    let error = connection
        .transaction(3, async |connection| {
            connection.publish(&topic).with_body(json!({"id": 1})).send().await?;

            Err::<(), _>(Error::InvalidArgument("rolled back".into()))
        })
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "rolled back");

    let error = cluster
        .factory
        .default_connection()
        .transaction(1, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("require a [transactional.id]"), "{error}");

    let received = recorder();
    let handled = received.clone();

    cluster
        .consumer([topic.as_str()])
        .with_option("isolation.level", "read_committed")
        .with_max_messages(1)
        .with_max_time(5)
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

    assert_eq!(ids(&received), vec![0]);
}

#[tokio::test]
async fn consumers_stop_when_a_restart_signal_is_sent() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let store = Arc::new(MemoryRestartSignalStore::default());

    struct SharedStore(Arc<MemoryRestartSignalStore>);

    #[laravel_kafka::async_trait]
    impl RestartSignalStore for SharedStore {
        async fn last_restart(&self) -> laravel_kafka::Result<i64> {
            self.0.last_restart().await
        }

        async fn signal_restart(&self, time: i64) -> laravel_kafka::Result<()> {
            self.0.signal_restart(time).await
        }
    }

    let factory = cluster
        .factory
        .clone()
        .with_restart_signal_store(SharedStore(store.clone()));

    let consumer = factory
        .consumer([topic.as_str()])
        .with_max_time(30)
        .with_handler(|_message: ConsumerMessage, _consumer: Consumer| async { Ok(()) })
        .build()
        .unwrap();

    let signal = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        store.signal_restart(42).await.unwrap();
    });

    let started = std::time::Instant::now();
    consumer.consume().await.unwrap();
    signal.await.unwrap();

    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn consumers_can_be_stopped_from_another_task() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    let consumer = cluster
        .consumer([topic.as_str()])
        .with_max_time(30)
        .with_handler(|_message: ConsumerMessage, _consumer: Consumer| async { Ok(()) })
        .build()
        .unwrap();

    let stopper = consumer.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        stopper.stop_consuming();
    });

    let started = std::time::Instant::now();
    consumer.consume().await.unwrap();

    assert!(started.elapsed() < Duration::from_secs(5));
}
