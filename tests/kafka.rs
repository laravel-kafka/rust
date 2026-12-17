//! Tests against the librdkafka mock cluster, which speaks the Kafka protocol in process.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_kafka::error::MessageNotDelivered;
use laravel_kafka::events::{
    ConsumerStopped, ConsumingMessage, MessageConsumed, MessageDelivered, MessageDeliveryFailed, MessagePublished,
    MessageSentToDlq, OffsetsCommitted, PartitionsAssigned, PartitionsRevoked, PublishingFailed, PublishingMessage,
};
use laravel_kafka::rdkafka::mocking::MockCluster;
use laravel_kafka::rdkafka::producer::DefaultProducerContext;
use laravel_kafka::restart::{MemoryRestartSignalStore, RestartSignalStore};
use laravel_kafka::{
    CommitOffsets, ConnectionConfig, Consumer, ConsumerBuilder, ConsumerMessage, DeadLetterHeaders, Error, Factory,
    HandlerError, KafkaConfig, Message, Offset, StopReason, TopicPartition,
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
        config.add_connection("billing", connection());

        // No broker listens on the port, so messages stay queued until their flush times out.
        let mut unreachable = ConnectionConfig::new("127.0.0.1:1");
        unreachable.producer.flush_timeout_ms = 100;
        unreachable.producer.flush_retries = 1;
        config.add_connection("unreachable", unreachable);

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

    /// A topic Kafka rejects every message of, as when the application may not write to it.
    fn rejecting_topic(&self) -> String {
        let topic = format!("rejecting-{}", uuid());
        self.cluster
            .topic_error(
                &topic,
                laravel_kafka::rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
            )
            .unwrap();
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

/// The errors an application reports, recorded by its error handler.
#[derive(Clone, Default)]
struct Reports(Arc<Mutex<Vec<laravel::Error>>>);

impl Reports {
    fn all(&self) -> Vec<laravel::Error> {
        self.0.lock().unwrap().clone()
    }

    /// The reported messages Kafka did not deliver.
    fn undelivered(&self) -> Vec<MessageNotDelivered> {
        self.all()
            .iter()
            .filter_map(|error| error.downcast_ref::<MessageNotDelivered>().cloned())
            .collect()
    }
}

/// Like [`application`], recording the errors it reports.
fn reporting_application() -> (laravel::Application, Reports) {
    let reports = Reports::default();
    let recorded = reports.clone();

    let app = laravel::Application::configure()
        .replace_env(laravel::config::Env::default())
        .with_errors(move |errors, _| {
            errors.report_all(move |error| recorded.0.lock().unwrap().push(error.clone()));
        })
        .create();

    (app, reports)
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
        .stop_when_empty()
        .stop_after_seconds(20)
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
        .stop_after_messages(3)
        .stop_after_seconds(20)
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
async fn the_consumer_counts_the_message_limit_again_on_each_call_to_consume() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 3).await;

    let received = recorder();
    let handled = received.clone();

    let consumer = cluster
        .consumer([topic.as_str()])
        .stop_after_messages(1)
        .stop_after_seconds(20)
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
    consumer.consume().await.unwrap();

    assert_eq!(ids(&received), vec![0, 1]);
    assert_eq!(consumer.consumed_messages_count(), 1);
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
        .stop_when_empty()
        .stop_after_seconds(20)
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
async fn consumers_stopping_when_empty_wait_for_the_first_fetch() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 3).await;

    // Looking up where the partition starts takes longer than the consumer timeout of 500ms, so
    // the consumer times out after partitions are assigned, but before it fetched any message.
    cluster
        .cluster
        .broker_round_trip_time(1, Duration::from_millis(700))
        .unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();

    cluster
        .consumer([topic.as_str()])
        .stop_when_empty()
        .stop_after_seconds(60)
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

fn counting_handler(
    count: &Arc<AtomicUsize>,
) -> impl Fn(ConsumerMessage, Consumer) -> std::future::Ready<laravel::Result<()>> + Send + Sync + 'static {
    let count = count.clone();
    move |_message, _consumer| {
        count.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(()))
    }
}

#[tokio::test]
async fn consumers_stopping_when_empty_replay_from_their_assigned_offsets() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 3).await;

    let drained = Arc::new(AtomicUsize::new(0));
    cluster
        .consumer([topic.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(60)
        .with_handler(counting_handler(&drained))
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();
    assert_eq!(drained.load(Ordering::SeqCst), 3);

    // The group committed every offset, but the partition is assigned from its beginning, and
    // its first fetch is slower than the consumer timeout.
    cluster
        .cluster
        .broker_round_trip_time(1, Duration::from_millis(700))
        .unwrap();

    let replayed = Arc::new(AtomicUsize::new(0));
    cluster
        .consumer([topic.as_str()])
        .assign_partitions([TopicPartition::new(topic.clone(), 0).with_offset(Offset::Beginning)])
        .stop_when_empty()
        .stop_after_seconds(60)
        .with_handler(counting_handler(&replayed))
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(replayed.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn consumers_stopping_when_empty_reset_out_of_range_offsets() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 3).await;

    // The partition ends at offset 3, so offset 100 is out of range, and the consumer starts
    // from the beginning, as `auto.offset.reset` is `earliest`. Its first fetch is slower than
    // the consumer timeout.
    cluster
        .cluster
        .broker_round_trip_time(1, Duration::from_millis(700))
        .unwrap();

    let count = Arc::new(AtomicUsize::new(0));
    cluster
        .consumer([topic.as_str()])
        .assign_partitions([TopicPartition::new(topic.clone(), 0).with_offset(Offset::Offset(100))])
        .stop_when_empty()
        .stop_after_seconds(60)
        .with_handler(counting_handler(&count))
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn consumers_resolving_their_offsets_stop_when_empty() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    let started = std::time::Instant::now();
    let count = Arc::new(AtomicUsize::new(0));
    cluster
        .consumer([topic.as_str()])
        .resolve_offsets_using(|partitions: Vec<TopicPartition>| {
            partitions
                .into_iter()
                .map(|partition| partition.with_offset(Offset::Beginning))
                .collect()
        })
        .stop_when_empty()
        .stop_after_seconds(30)
        .with_handler(counting_handler(&count))
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(started.elapsed() < Duration::from_secs(20), "{:?}", started.elapsed());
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
    let group = format!("group-{}", uuid());
    let started_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    let consumer = cluster
        .consumer([topic.as_str()])
        .with_group_id(group.clone())
        .with_dlq()
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(20)
        .with_handler(|_message: ConsumerMessage, _consumer: Consumer| async {
            Err(HandlerError::msg("The order is invalid")
                .with_code(422)
                .with_context("order_id", "1")
                .with_context(DeadLetterHeaders::ORIGINAL_OFFSET, "spoofed")
                .into())
        })
        .build()
        .unwrap();

    app.scope(async || consumer.consume().await).await.unwrap();

    events
        .assert_dispatched_times::<MessageSentToDlq>(1)
        .assert_dispatched_where::<MessageSentToDlq>(|event| {
            !event.message_identifier().is_empty()
                && event.topic == dlq
                && event.message.topic_name() == topic
                && event.message.offset() == 0
                && event.key.as_deref() == Some(b"key-0".as_slice())
                && event.headers.get(DeadLetterHeaders::EXCEPTION_CODE).map(String::as_str) == Some("422")
                && event.headers.get("order_id").map(String::as_str) == Some("1")
                && event.error.code() == 422
        });

    let received = recorder();
    let handled = received.clone();

    cluster
        .consumer([dlq.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(20)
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
    assert_eq!(message.header(DeadLetterHeaders::ORIGINAL_TOPIC), Some(topic.as_str()));
    assert_eq!(message.header(DeadLetterHeaders::ORIGINAL_PARTITION), Some("0"));
    assert_eq!(message.header(DeadLetterHeaders::ORIGINAL_OFFSET), Some("0"));
    assert!(
        message
            .header(DeadLetterHeaders::ORIGINAL_TIMESTAMP)
            .is_some_and(|timestamp| timestamp.parse::<i64>().is_ok_and(|timestamp| timestamp > 0))
    );
    assert_eq!(message.header(DeadLetterHeaders::CONSUMER_GROUP), Some(group.as_str()));
    assert_eq!(message.header(DeadLetterHeaders::ATTEMPTS), Some("1"));
    assert!(
        message
            .header(DeadLetterHeaders::FAILED_AT)
            .is_some_and(|failed_at| failed_at.parse::<i64>().is_ok_and(|failed_at| failed_at >= started_at))
    );
    assert_eq!(message.header(DeadLetterHeaders::EXCEPTION_CLASS), Some("HandlerError"));
    assert_eq!(
        message.header(DeadLetterHeaders::EXCEPTION_MESSAGE),
        Some("The order is invalid")
    );
    assert_eq!(message.header(DeadLetterHeaders::EXCEPTION_CODE), Some("422"));
    assert_eq!(message.header("order_id"), Some("1"));
    assert_eq!(message.header("kafka_throwable_message"), None);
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
        .retry_failed_messages(2, std::time::Duration::from_millis(10))
        .stop_after_messages(1)
        .stop_after_seconds(20)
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
        .retry_failed_messages_when(5, Duration::ZERO, |error| !error.is::<PermanentError>())
        .skip_failed_messages()
        .stop_after_messages(1)
        .stop_after_seconds(20)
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
        .stop_after_seconds(20)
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
            reported,
        } => {
            assert_eq!(failed_topic, &topic);
            assert_eq!(*partition, 0);
            assert_eq!(*offset, 1);
            assert_eq!(source.message(), "Unable to process the message");
            // Outside an application, the failure is logged.
            assert!(*reported);
        }
        error => panic!("Unexpected error: {error}"),
    }

    // The failed message is consumed again by the next consumer of the group.
    let received = recorder();
    let handled = received.clone();

    cluster
        .consumer([topic.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(20)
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
        .with_auto_commit(false)
        .stop_after_messages(2)
        .stop_after_seconds(20)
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
        .with_auto_commit(false)
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(20)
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
        .stop_when_empty()
        .stop_after_seconds(20)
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
        .resolve_offsets_using(|partitions| {
            partitions
                .into_iter()
                .map(|partition| partition.with_offset(Offset::Offset(3)))
                .collect()
        })
        .on_partitions_assigned(move |partitions, consumer| {
            assert_eq!(partitions[0].offset(), Offset::Offset(3));
            assert_eq!(consumer.topics().len(), 1);
            assigned.fetch_add(1, Ordering::SeqCst);
        })
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(20)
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
            .stop_after_messages(1)
            .stop_after_seconds(20)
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
            .assert_dispatched_times::<ConsumingMessage>(1)
            .assert_dispatched_where::<MessageConsumed>(|event| event.message.body() == &json!({"id": 0}));
    })
    .await;
}

#[tokio::test]
async fn consuming_does_not_wait_for_an_idle_producer() {
    assert_consumer_finishes_ready_messages(&Cluster::new()).await;
}

#[tokio::test]
async fn consuming_does_not_wait_for_an_idle_producer_with_laravel_events() {
    let cluster = Cluster::new();
    // Both the application's factory and the consumer's connection flush the same producer.
    let factory = cluster.factory.clone();
    let app = laravel::Application::configure()
        .replace_env(laravel::config::Env::default())
        .with_providers(|providers| {
            providers.add(laravel_kafka::KafkaServiceProvider::new());
        })
        .with_services(move |services| {
            services.instance(factory);
        })
        .create();

    app.scope(async || assert_consumer_finishes_ready_messages(&cluster).await)
        .await;
}

async fn assert_consumer_finishes_ready_messages(cluster: &Cluster) {
    const MESSAGES: usize = 8;

    let topic = cluster.topic(1);
    // Publish and flush on the consumer's connection so the producer exists but is idle.
    cluster.publish(&topic, MESSAGES).await;

    let handled = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let after = finished.clone();
    let consumer = cluster
        .consumer([topic.as_str()])
        .assign_partitions([TopicPartition::new(&topic, 0).with_offset(Offset::Beginning)])
        .with_handler(counting_handler(&handled))
        .after_consuming(move |consumer| {
            after.store(consumer.consumed_messages_count() as usize, Ordering::SeqCst);
        })
        .stop_after_messages(MESSAGES as u64)
        .stop_after_seconds(20)
        .build()
        .unwrap();

    // The consumer may wait for a fetch or yield between records. With no deliveries
    // pending, the handler and the after callback should run in the same poll.
    let mut run = std::pin::pin!(consumer.consume());
    std::future::poll_fn(|cx| {
        let result = run.as_mut().poll(cx);
        if result.is_pending() {
            assert_eq!(
                handled.load(Ordering::SeqCst),
                finished.load(Ordering::SeqCst),
                "the consumer suspended after handling a message with no pending deliveries"
            );
        }
        result
    })
    .await
    .unwrap();

    assert_eq!(handled.load(Ordering::SeqCst), MESSAGES);
    assert_eq!(finished.load(Ordering::SeqCst), MESSAGES);
}

#[tokio::test]
async fn flushing_an_idle_producer_completes_without_yielding() {
    use futures::FutureExt;

    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let producer = cluster.factory.default_connection().producer().unwrap();

    cluster.publish(&topic, 1).await;
    assert!(matches!(producer.flush().now_or_never(), Some(Ok(()))));

    // The same holds once a Laravel delivery event has been dispatched.
    application()
        .scope(async || {
            cluster.publish(&topic, 1).await;
            assert!(matches!(producer.flush().now_or_never(), Some(Ok(()))));
        })
        .await;
}

#[tokio::test]
async fn delivery_events_are_dispatched_by_the_time_flush_returns() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let app = application();

    app.scope(async || {
        let events = laravel::event::fake();

        cluster.publish(&topic, 3).await;

        events
            .assert_dispatched_times::<MessageDelivered>(3)
            .assert_dispatched_where::<MessageDelivered>(|event| {
                event.topic == topic
                    && event.partition == 0
                    && event.offset == 2
                    && event.key.as_deref() == Some(b"key-2".as_slice())
                    && event.message_identifier.is_some()
            })
            .assert_not_dispatched::<MessageDeliveryFailed>();
    })
    .await;
}

#[tokio::test]
async fn flush_reports_each_message_kafka_does_not_deliver_once() {
    use laravel_kafka::rdkafka::error::RDKafkaErrorCode;

    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let invoices = cluster.rejecting_topic();
    let (app, reports) = reporting_application();

    app.scope(async || {
        let events = laravel::event::fake();

        for id in 0..2 {
            cluster
                .factory
                .publish(&invoices)
                .with_key(format!("order-{id}"))
                .with_header("x-source", "checkout")
                .with_body(json!({ "id": id }))
                .send()
                .await
                .unwrap();
        }
        cluster.publish(&topic, 1).await;

        // The flush succeeded, so it returns nothing, and the undelivered messages are reported.
        cluster.factory.flush().await.unwrap();

        let undelivered = reports.undelivered();
        assert_eq!(reports.all().len(), 2);
        assert_eq!(
            undelivered
                .iter()
                .map(|failure| failure.key.clone())
                .collect::<Vec<_>>(),
            vec![Some(b"order-0".to_vec()), Some(b"order-1".to_vec())]
        );

        let failure = &undelivered[0];
        assert_eq!(failure.connection, "default");
        assert_eq!(failure.topic, invoices);
        assert_eq!(failure.code, Some(RDKafkaErrorCode::TopicAuthorizationFailed));
        assert!(failure.message_id.is_some());
        assert!(failure.to_string().contains(&format!("[{invoices}]")), "{failure}");
        assert_eq!(
            failure.context().get("message_id"),
            failure.message_id.as_ref(),
            "The context holds the message id"
        );
        assert_eq!(failure.context().get("key").map(String::as_str), Some("order-0"));

        events
            .assert_dispatched_where::<MessageDeliveryFailed>(|event| {
                event.topic == invoices
                    && event.key.as_deref() == Some(b"order-0".as_slice())
                    && event.payload.is_some()
                    && event.headers.get("x-source").map(String::as_str) == Some("checkout")
                    && event.message_identifier == failure.message_id
            })
            .assert_not_dispatched::<PublishingFailed>();

        // Each failure is reported once.
        cluster.factory.flush().await.unwrap();
        assert_eq!(reports.all().len(), 2);
    })
    .await;
}

#[tokio::test]
async fn messages_kafka_does_not_deliver_are_logged_outside_an_application() {
    let cluster = Cluster::new();
    let invoices = cluster.rejecting_topic();

    cluster
        .factory
        .publish(&invoices)
        .with_body(json!({"id": 1}))
        .send()
        .await
        .unwrap();

    cluster.factory.flush().await.unwrap();
}

#[tokio::test]
async fn a_connection_that_fails_to_flush_does_not_keep_the_others_from_being_flushed_and_reported() {
    use laravel_kafka::rdkafka::error::RDKafkaErrorCode;

    let cluster = Cluster::new();
    let invoices = cluster.rejecting_topic();
    let (app, reports) = reporting_application();

    app.scope(async || {
        let events = laravel::event::fake();

        // The unreachable connection is flushed first, and times out.
        cluster
            .factory
            .connection("unreachable")
            .publish("audit")
            .with_body(json!({"id": 1}))
            .send()
            .await
            .unwrap();
        cluster
            .factory
            .connection("billing")
            .publish(&invoices)
            .with_body(json!({"id": 1}))
            .send()
            .await
            .unwrap();

        let error = cluster.factory.flush().await.unwrap_err();
        assert!(matches!(error, Error::CouldNotPublishMessage { .. }), "{error}");
        assert_eq!(error.kafka_error_code(), Some(RDKafkaErrorCode::OperationTimedOut));

        let undelivered = reports.undelivered();
        assert_eq!(undelivered.len(), 1);
        assert_eq!(undelivered[0].connection, "billing");

        events.assert_dispatched_where::<PublishingFailed>(|event| {
            event.connection == "unreachable"
                && event.error_code == Some(RDKafkaErrorCode::OperationTimedOut as i32)
                && event.error == error.to_string()
        });
    })
    .await;
}

#[tokio::test]
async fn messages_the_handler_publishes_are_not_reported_even_when_flushed_while_it_runs() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let invoices = cluster.rejecting_topic();
    cluster.publish(&topic, 1).await;
    let (app, reports) = reporting_application();

    app.scope(async || {
        let factory = cluster.factory.clone();
        let published_to = invoices.clone();

        let error = cluster
            .consumer([topic.as_str()])
            .stop_after_seconds(20)
            .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
                let factory = factory.clone();
                let invoices = published_to.clone();
                async move {
                    factory.publish(&invoices).with_body(json!({"order": 1})).send().await?;

                    // Like a job the handler runs synchronously, which flushes the producers.
                    factory.flush().await?;
                    Ok(())
                }
            })
            .build()
            .unwrap()
            .consume()
            .await
            .unwrap_err();

        let Error::StoppedOnFailure { source, .. } = &error else {
            panic!("Unexpected error: {error}");
        };
        assert!(delivery_failure(source).0.contains(&invoices));

        cluster.factory.flush().await.unwrap();
        assert!(reports.undelivered().is_empty());
    })
    .await;
}

static DELIVERED_LISTENER_CALLS: AtomicUsize = AtomicUsize::new(0);

async fn panic_on_the_first_delivery(_event: laravel::event::Event<MessageDelivered>) {
    if DELIVERED_LISTENER_CALLS.fetch_add(1, Ordering::SeqCst) == 0 {
        panic!("the listener failed");
    }
}

#[tokio::test]
async fn a_panicking_delivery_listener_does_not_stop_the_next_events() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let app = laravel::Application::configure()
        .replace_env(laravel::config::Env::default())
        .with_events(|events, _| {
            events.listen(panic_on_the_first_delivery);
        })
        .create();

    app.scope(async || cluster.publish(&topic, 3).await).await;

    assert_eq!(DELIVERED_LISTENER_CALLS.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_panicking_delivery_report_callback_does_not_stop_the_producer() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let reports = Arc::new(AtomicUsize::new(0));

    let counter = reports.clone();
    cluster.factory.default_connection().on_delivery_report(move |_| {
        if counter.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("the callback failed");
        }
    });

    cluster.publish(&topic, 2).await;
    cluster
        .factory
        .publish_sync(&topic)
        .with_body(json!({"id": 3}))
        .send()
        .await
        .unwrap();

    assert_eq!(reports.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn only_failed_deliveries_are_reported_when_asked() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let reports = Arc::new(AtomicUsize::new(0));
    let mut config = KafkaConfig::default();
    config.add_connection(
        "default",
        ConnectionConfig::new(cluster.cluster.bootstrap_servers())
            .with_producer_option("delivery.report.only.error", "TRUE"),
    );
    let factory = Factory::new(config).with_restart_signal_store(MemoryRestartSignalStore::default());

    let counter = reports.clone();
    factory.default_connection().on_delivery_report(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
    });

    application()
        .scope(async || {
            let events = laravel::event::fake();

            factory
                .publish(&topic)
                .with_body(json!({"id": 1}))
                .send()
                .await
                .unwrap();
            factory.flush().await.unwrap();
            factory
                .publish_sync(&topic)
                .with_body(json!({"id": 2}))
                .send()
                .await
                .unwrap();

            events.assert_not_dispatched::<MessageDelivered>();
        })
        .await;

    assert_eq!(reports.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn delivery_events_are_dispatched_for_a_producer_created_outside_the_application() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    cluster.factory.default_connection().producer().unwrap();

    application()
        .scope(async || {
            let events = laravel::event::fake();

            cluster.publish(&topic, 1).await;

            events.assert_dispatched_times::<MessageDelivered>(1);
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flush_does_not_wait_for_messages_published_while_it_waits() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let mut connection =
        ConnectionConfig::new(cluster.cluster.bootstrap_servers()).with_producer_option("linger.ms", "50");
    connection.producer.flush_timeout_ms = 2000;
    connection.producer.flush_retries = 1;
    let mut config = KafkaConfig::default();
    config.add_connection("default", connection);
    let factory = Factory::new(config).with_restart_signal_store(MemoryRestartSignalStore::default());

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let publishers: Vec<_> = (0..3)
        .map(|_| {
            let (factory, topic, stop) = (factory.clone(), topic.clone(), stop.clone());
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    factory
                        .publish(&topic)
                        .with_body(json!({"id": 0}))
                        .send()
                        .await
                        .unwrap();
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();

    tokio::time::sleep(Duration::from_millis(100)).await;

    for _ in 0..5 {
        factory.flush().await.unwrap();
    }

    stop.store(true, Ordering::SeqCst);
    for publisher in publishers {
        publisher.await.unwrap();
    }
}

#[tokio::test]
async fn a_cancelled_synchronous_send_leaves_its_failure_for_the_next_flush() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    cluster.cluster.request_errors(
        laravel_kafka::rdkafka::types::RDKafkaApiKey::Produce,
        &[laravel_kafka::rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_RECORD],
    );

    // The broker answers slowly, so the send is cancelled before its delivery is reported.
    cluster
        .cluster
        .broker_round_trip_time(1, Duration::from_millis(500))
        .unwrap();

    let (app, reports) = reporting_application();

    app.scope(async || {
        let send = cluster.factory.publish_sync(&topic).with_body(json!({"id": 1})).send();
        assert!(tokio::time::timeout(Duration::from_millis(50), send).await.is_err());

        cluster.factory.flush().await.unwrap();
        assert_eq!(reports.undelivered().len(), 1);
    })
    .await;
}

#[tokio::test]
async fn messages_published_synchronously_return_their_own_delivery_failure() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    cluster.cluster.request_errors(
        laravel_kafka::rdkafka::types::RDKafkaApiKey::Produce,
        &[laravel_kafka::rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_RECORD],
    );

    let (app, reports) = reporting_application();

    app.scope(async || {
        let error = cluster
            .factory
            .publish_sync(&topic)
            .with_body(json!({"id": 1}))
            .send()
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::MessageNotDelivered(failure) if failure.topic == topic),
            "{error}"
        );

        // The failure was returned to the sender, so the next flush does not report it.
        cluster.factory.flush().await.unwrap();
        assert!(reports.all().is_empty());

        cluster
            .factory
            .publish_sync(&topic)
            .with_body(json!({"id": 2}))
            .send()
            .await
            .unwrap();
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
        .stop_after_messages(1)
        .stop_after_seconds(20)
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
        .stop_when_empty()
        .stop_after_seconds(20)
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
        .with_group_id(group.clone())
        .stop_after_messages(4)
        .stop_after_seconds(20)
        .with_auto_commit(false)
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
async fn the_factory_measures_the_lag_on_the_default_connection() {
    let cluster = Cluster::new();
    let topic = cluster.topic(2);
    cluster.publish(&topic, 3).await;

    let lag = cluster
        .factory
        .lag("not-consuming", [topic.as_str()], Duration::from_secs(10))
        .await
        .unwrap();

    assert_eq!(lag.len(), 2);
    assert_eq!(lag.iter().map(|partition| partition.high_watermark).sum::<i64>(), 3);
    assert!(
        lag.iter()
            .all(|partition| partition.topic == topic && partition.lag.is_none())
    );
}

#[tokio::test]
async fn the_factory_runs_transactions_on_the_default_connection() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let mut config = cluster.factory.config().clone();
    config.default = "transactional".into();
    let factory = Factory::new(config);

    let committed = factory
        .transaction(3, async |connection| {
            connection.publish(&topic).with_body(json!({"id": 0})).send().await?;
            connection.publish(&topic).with_body(json!({"id": 1})).send().await?;

            Ok::<_, Error>(connection.name().to_owned())
        })
        .await
        .unwrap();
    assert_eq!(committed, "transactional");

    let lag = factory
        .lag("not-consuming", [topic.as_str()], Duration::from_secs(10))
        .await
        .unwrap();

    // The two messages, and the commit marker of the transaction on a real cluster, which the mock
    // cluster does not write.
    assert!(lag[0].high_watermark >= 2, "{lag:?}");
}

#[tokio::test]
async fn messages_purged_by_an_aborted_transaction_do_not_fail_the_next_flush() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let connection = cluster.factory.connection("transactional");
    let app = application();

    app.scope(async || {
        let events = laravel::event::fake();

        connection
            .transaction(1, async |connection| {
                for id in 0..10 {
                    connection.publish(&topic).with_body(json!({ "id": id })).send().await?;
                }

                Err::<(), _>(Error::InvalidArgument("rolled back".into()))
            })
            .await
            .unwrap_err();

        connection.flush().await.unwrap();
        events.assert_not_dispatched::<PublishingFailed>();
    })
    .await;
}

#[tokio::test]
async fn retriable_errors_beginning_a_transaction_are_retried() {
    use laravel_kafka::rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    // The coordinator keeps loading for longer than a single attempt waits for it.
    let loading = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS; 15];
    let mut config = cluster.factory.config().clone();
    config.connection_mut("transactional").producer.transaction_timeout_ms = 1000;

    cluster.cluster.request_errors(RDKafkaApiKey::InitProducerId, &loading);
    let error = Factory::new(config.clone())
        .connection("transactional")
        .transaction(1, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::TransactionShouldBeRetried(_)), "{error}");

    cluster.cluster.clear_request_errors(RDKafkaApiKey::InitProducerId);
    cluster.cluster.request_errors(RDKafkaApiKey::InitProducerId, &loading);
    let committed = Factory::new(config)
        .connection("transactional")
        .transaction(10, async |connection| {
            connection.publish(&topic).with_body(json!({"id": 0})).send().await?;

            Ok::<_, Error>("committed")
        })
        .await
        .unwrap();
    assert_eq!(committed, "committed");
}

#[tokio::test]
async fn transaction_errors_that_are_not_fatal_keep_the_producer() {
    let cluster = Cluster::new();
    let connection = cluster.factory.connection("transactional");
    let producer = connection.producer().unwrap();
    let timeout = Duration::from_secs(5);

    producer.begin_transaction(Some(timeout)).await.unwrap();
    let error = producer.begin_transaction(Some(timeout)).await.unwrap_err();

    assert!(matches!(error, Error::Kafka(_)), "{error:?}");
    assert!(!producer.has_fatal_error());

    producer.abort_transaction(Some(timeout)).await.unwrap();
    connection
        .transaction(1, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap();
}

fn assert_requires_transaction(result: Result<(), Error>, when: &str) {
    match result {
        Err(error @ Error::TransactionRequired { .. }) => assert!(
            error
                .to_string()
                .starts_with("The [transactional] Kafka connection has a [transactional.id]"),
            "{error}"
        ),
        other => panic!("A message was published outside a transaction {when}: {other:?}"),
    }
}

#[tokio::test]
async fn messages_of_a_transactional_connection_can_only_be_published_inside_a_transaction() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let app = application();

    app.scope(async || {
        let events = laravel::event::fake();
        let connection = cluster.factory.connection("transactional");
        let publish = |id: i64| connection.publish(&topic).with_body(json!({ "id": id })).send();

        assert_requires_transaction(publish(0).await, "before the first transaction");
        assert_requires_transaction(
            connection.publish_sync(&topic).with_body(json!({"id": 0})).send().await,
            "synchronously",
        );
        events.assert_not_dispatched::<PublishingMessage>();

        connection
            .transaction(1, async |connection| {
                connection.publish(&topic).with_body(json!({"id": 1})).send().await
            })
            .await
            .unwrap();
        assert_requires_transaction(publish(2).await, "after a committed transaction");

        connection
            .transaction(1, async |connection| {
                connection.publish(&topic).with_body(json!({"id": 3})).send().await?;

                Err::<(), _>(Error::InvalidArgument("rolled back".into()))
            })
            .await
            .unwrap_err();
        assert_requires_transaction(publish(4).await, "after an aborted transaction");

        // Transactions begun on the producer itself work as well.
        let producer = connection.producer().unwrap();
        producer.begin_transaction(Some(Duration::from_secs(5))).await.unwrap();
        publish(5).await.unwrap();
        producer.commit_transaction(Some(Duration::from_secs(5))).await.unwrap();
        assert_requires_transaction(publish(6).await, "after committing on the producer");

        events.assert_dispatched_times::<PublishingMessage>(3);
    })
    .await;
}

fn connection_with(
    cluster: &Cluster,
    configure: impl FnOnce(ConnectionConfig) -> ConnectionConfig,
) -> laravel_kafka::Connection {
    let mut config = KafkaConfig::default();
    config.add_connection(
        "transactional",
        configure(ConnectionConfig::new(cluster.cluster.bootstrap_servers())),
    );

    Factory::new(config).connection("transactional")
}

#[tokio::test]
async fn a_transactional_id_in_the_connection_options_also_requires_a_transaction() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let connection = connection_with(&cluster, |connection| {
        connection.with_option("transactional.id", format!("tx-{}", uuid()))
    });

    assert_requires_transaction(
        connection.publish(&topic).with_body(json!({"id": 0})).send().await,
        "with the id in the connection options",
    );
}

#[tokio::test]
async fn a_blank_transactional_id_does_not_make_the_connection_transactional() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    for id in ["", " "] {
        let connection = connection_with(&cluster, |connection| {
            connection.with_producer_option("transactional.id", id)
        });

        connection
            .publish_sync(&topic)
            .with_body(json!({"id": 0}))
            .send()
            .await
            .unwrap();

        let error = connection
            .transaction(1, async |_connection| Ok::<_, Error>(()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("require a [transactional.id]"), "{error}");
    }
}

#[tokio::test]
async fn messages_can_not_be_published_once_the_transaction_is_being_aborted_even_if_the_abort_fails() {
    use laravel_kafka::rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let connection = cluster.factory.connection("transactional");
    let producer = connection.producer().unwrap();
    let timeout = Duration::from_secs(5);

    producer.begin_transaction(Some(timeout)).await.unwrap();
    connection
        .publish(&topic)
        .with_body(json!({"id": 0}))
        .send()
        .await
        .unwrap();
    connection.flush().await.unwrap();

    let loading = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS; 15];
    cluster.cluster.request_errors(RDKafkaApiKey::EndTxn, &loading);

    let error = producer
        .abort_transaction(Some(Duration::from_millis(500)))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::TransactionShouldBeRetried(_)), "{error:?}");

    assert_requires_transaction(
        connection.publish(&topic).with_body(json!({"id": 1})).send().await,
        "after a failed abort",
    );
}

#[tokio::test]
async fn retriable_errors_aborting_a_transaction_are_retried() {
    use laravel_kafka::rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let connection = cluster.factory.connection("transactional");

    // The first transaction initializes the producer transactions.
    connection
        .transaction(1, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap();

    // The coordinator keeps loading for longer than a single attempt waits for it.
    let loading = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS; 6];
    cluster.cluster.request_errors(RDKafkaApiKey::EndTxn, &loading);

    let error = connection
        .transaction(10, async |connection| {
            connection.publish(&topic).with_body(json!({"id": 0})).send().await?;
            // The partition is added to the transaction, so the abort is sent to the coordinator.
            connection.flush().await?;

            Err::<(), _>(Error::InvalidArgument("rolled back".into()))
        })
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "rolled back");

    // The transaction was aborted, so the next one begins.
    connection
        .transaction(1, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap();
}

/// A transactional connection waiting for Kafka for the given time in transactions.
fn transactional_connection(cluster: &Cluster, timeout: Duration) -> laravel_kafka::Connection {
    connection_with(cluster, |connection| {
        connection
            .with_producer_option("transactional.id", format!("tx-{}", uuid()))
            .with_transaction_timeout(timeout)
    })
}

/// Make every request to the mock broker take the given time.
fn slow_down(cluster: &Cluster, delay: Duration) {
    cluster.cluster.broker_round_trip_time(1, delay).unwrap();
}

#[tokio::test]
async fn the_transaction_timeout_can_be_configured_and_overridden() {
    let cluster = Cluster::new();

    let producer = cluster.factory.connection("transactional").producer().unwrap();
    assert_eq!(producer.transaction_timeout(), Duration::from_secs(30));

    let connection = transactional_connection(&cluster, Duration::from_millis(100));
    let producer = connection.producer().unwrap();
    assert_eq!(producer.transaction_timeout(), Duration::from_millis(100));

    slow_down(&cluster, Duration::from_millis(500));

    let error = producer.begin_transaction(None).await.unwrap_err();
    assert!(matches!(error, Error::TransactionShouldBeRetried(_)), "{error:?}");

    producer.begin_transaction(Some(Duration::from_secs(10))).await.unwrap();
    producer.abort_transaction(Some(Duration::from_secs(10))).await.unwrap();
}

#[tokio::test]
async fn the_producer_is_replaced_when_the_commit_times_out_on_every_attempt() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let connection = transactional_connection(&cluster, Duration::from_millis(200));

    connection
        .transaction(30, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap();
    let stuck = connection.producer().unwrap();

    let error = connection
        .transaction(2, async |connection| {
            connection.publish(&topic).with_body(json!({"id": 0})).send().await?;
            connection.flush().await?;
            slow_down(&cluster, Duration::from_secs(2));

            Ok::<_, Error>(())
        })
        .await
        .unwrap_err();
    assert!(matches!(error, Error::TransactionShouldBeRetried(_)), "{error:?}");

    // librdkafka rejects anything else until the commit that timed out ends, so the producer
    // could never run another transaction.
    let error = stuck.begin_transaction(None).await.unwrap_err();
    assert!(error.to_string().contains("Conflicting"), "{error}");

    slow_down(&cluster, Duration::ZERO);

    let replaced = connection.producer().unwrap();
    assert!(!std::ptr::eq(
        stuck.kafka_producer().unwrap(),
        replaced.kafka_producer().unwrap()
    ));

    // The new producer may wait for the pending transaction to end when it initializes its
    // transactions, which the attempts allow for.
    let committed = connection
        .transaction(30, async |connection| {
            connection.publish(&topic).with_body(json!({"id": 1})).send().await?;

            Ok::<_, Error>("committed")
        })
        .await
        .unwrap();
    assert_eq!(committed, "committed");
}

#[tokio::test]
async fn the_producer_is_replaced_when_the_abort_times_out_on_every_attempt() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let connection = transactional_connection(&cluster, Duration::from_millis(200));

    connection
        .transaction(30, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap();
    let stuck = connection.producer().unwrap();

    let error = connection
        .transaction(2, async |connection| {
            connection.publish(&topic).with_body(json!({"id": 0})).send().await?;
            connection.flush().await?;
            slow_down(&cluster, Duration::from_secs(2));

            Err::<(), _>(Error::InvalidArgument("rolled back".into()))
        })
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "rolled back");

    slow_down(&cluster, Duration::ZERO);

    let replaced = connection.producer().unwrap();
    assert!(!std::ptr::eq(
        stuck.kafka_producer().unwrap(),
        replaced.kafka_producer().unwrap()
    ));

    connection
        .transaction(30, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap();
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
        .stop_after_messages(1)
        .stop_after_seconds(5)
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
        async fn last_restart(&self, consumer: Option<&str>) -> laravel_kafka::Result<i64> {
            self.0.last_restart(consumer).await
        }

        async fn signal_restart(&self, consumer: Option<&str>, time: i64) -> laravel_kafka::Result<()> {
            self.0.signal_restart(consumer, time).await
        }
    }

    let factory = cluster
        .factory
        .clone()
        .with_restart_signal_store(SharedStore(store.clone()));

    let consumer = factory
        .consumer([topic.as_str()])
        .stop_after_seconds(30)
        .with_handler(|_message: ConsumerMessage, _consumer: Consumer| async { Ok(()) })
        .build()
        .unwrap();

    let signal = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        store.signal_restart(None, 42).await.unwrap();
    });

    let started = std::time::Instant::now();
    consumer.consume().await.unwrap();
    signal.await.unwrap();

    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn a_busy_consumer_still_polls_its_shutdown_signal() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 1000).await;

    let shutdown = Arc::new(tokio::sync::Notify::new());
    let signal = shutdown.clone();
    let consumer = cluster
        .consumer([topic.as_str()])
        .assign_partitions([TopicPartition::new(&topic, 0).with_offset(Offset::Beginning)])
        .stop_after_messages(1000)
        .stop_after_seconds(20)
        .with_handler(move |message: ConsumerMessage| {
            if message.offset() == 0 {
                signal.notify_one();
            }
            std::future::ready(())
        })
        .build()
        .unwrap();

    consumer.consume_until(shutdown.notified()).await.unwrap();
    assert!((1..1000).contains(&consumer.consumed_messages_count()));
}

#[tokio::test]
async fn consumers_can_be_stopped_from_another_task() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);

    let consumer = cluster
        .consumer([topic.as_str()])
        .stop_after_seconds(30)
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

#[tokio::test]
async fn named_consumers_stop_when_their_restart_signal_is_sent() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let store = Arc::new(MemoryRestartSignalStore::default());

    struct SharedStore(Arc<MemoryRestartSignalStore>);

    #[laravel_kafka::async_trait]
    impl RestartSignalStore for SharedStore {
        async fn last_restart(&self, consumer: Option<&str>) -> laravel_kafka::Result<i64> {
            self.0.last_restart(consumer).await
        }

        async fn signal_restart(&self, consumer: Option<&str>, time: i64) -> laravel_kafka::Result<()> {
            self.0.signal_restart(consumer, time).await
        }
    }

    let factory = cluster
        .factory
        .clone()
        .with_restart_signal_store(SharedStore(store.clone()));

    let consumer = factory
        .consumer([topic.as_str()])
        .with_name("orders")
        .stop_after_seconds(4)
        .with_handler(|_message: ConsumerMessage| async {})
        .build()
        .unwrap();

    let app = application();
    let events = app.scope(async || laravel::event::fake()).await;

    let signal = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        // A signal for another consumer doesn't stop this one.
        store.signal_restart(Some("payments"), 41).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        store.signal_restart(Some("orders"), 42).await.unwrap();
    });

    let started = std::time::Instant::now();
    app.scope(async || consumer.consume().await).await.unwrap();
    signal.await.unwrap();

    assert!(
        started.elapsed() >= Duration::from_millis(1800),
        "{:?}",
        started.elapsed()
    );
    assert!(started.elapsed() < Duration::from_secs(4), "{:?}", started.elapsed());
    events.assert_dispatched_where::<ConsumerStopped>(|event| event.reason == StopReason::Restart);
}

#[tokio::test]
async fn partitions_can_be_paused_and_resumed() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 3).await;

    let received = recorder();
    let handled = received.clone();
    let paused_at = Arc::new(Mutex::new(None));
    let resumed_at = paused_at.clone();

    let consumer = cluster
        .consumer([topic.as_str()])
        .stop_after_messages(3)
        .stop_after_seconds(20)
        .with_handler(move |message: ConsumerMessage, consumer: Consumer| {
            let handled = handled.clone();
            let paused_at = paused_at.clone();
            async move {
                handled.lock().unwrap().push(message.clone());

                if message.body()["id"] == 0 {
                    consumer.pause(None)?;
                    *paused_at.lock().unwrap() = Some(std::time::Instant::now());

                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(1500)).await;
                        consumer.resume(None).unwrap();
                    });
                }

                Ok(())
            }
        })
        .build()
        .unwrap();

    assert!(
        consumer.pause(None).is_err(),
        "partitions can only be paused while consuming"
    );

    consumer.consume().await.unwrap();

    assert_eq!(ids(&received), vec![0, 1, 2]);
    let paused_at = resumed_at.lock().unwrap().expect("the partitions were paused");
    assert!(paused_at.elapsed() >= Duration::from_millis(1400));
}

#[tokio::test]
async fn consumers_stopping_when_empty_stop_when_every_partition_is_paused() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 3).await;

    let received = recorder();
    let handled = received.clone();

    let started = std::time::Instant::now();
    cluster
        .consumer([topic.as_str()])
        .stop_when_empty()
        .stop_after_seconds(30)
        .with_handler(move |message: ConsumerMessage, consumer: Consumer| {
            let handled = handled.clone();
            async move {
                handled.lock().unwrap().push(message);
                consumer.pause(None)?;
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    // Messages fetched before the partition was paused may still be handled, but the consumer
    // stops long before its time limit, with messages left in the paused partition.
    assert!(!ids(&received).is_empty());
    assert!(ids(&received).len() < 3, "{:?}", ids(&received));
    assert!(started.elapsed() < Duration::from_secs(20), "{:?}", started.elapsed());
}

#[tokio::test]
async fn partition_and_commit_events_are_dispatched() {
    let cluster = Cluster::new();
    let topic = cluster.topic(2);
    cluster.publish(&topic, 2).await;

    let assigned = Arc::new(Mutex::new(Vec::new()));
    let recorded = assigned.clone();

    let consumer = cluster
        .consumer([topic.as_str()])
        .with_name("partition-events")
        .with_option("auto.commit.interval.ms", 100)
        .stop_after_messages(2)
        .stop_after_seconds(20)
        .on_partitions_assigned(move |partitions, consumer| {
            recorded.lock().unwrap().push((partitions.len(), consumer.name()));
        })
        .with_handler(|_message: ConsumerMessage| async {})
        .build()
        .unwrap();

    let app = application();
    let events = app.scope(async || laravel::event::fake()).await;

    app.scope(async || {
        consumer.consume().await.unwrap();
        // The events raised by librdkafka are dispatched on the runtime, so let them run.
        tokio::time::sleep(Duration::from_millis(200)).await;
    })
    .await;

    assert_eq!(*assigned.lock().unwrap(), vec![(2, "partition-events".to_owned())]);
    events
        .assert_dispatched_where::<PartitionsAssigned>(|event| {
            event.partitions.len() == 2 && event.consumer.name() == "partition-events"
        })
        .assert_dispatched::<PartitionsRevoked>()
        .assert_dispatched_where::<OffsetsCommitted>(|event| {
            event
                .partitions
                .iter()
                .map(|partition| match partition.offset() {
                    Offset::Offset(offset) => offset,
                    _ => 0,
                })
                .sum::<i64>()
                == 2
        })
        .assert_dispatched_where::<ConsumerStopped>(|event| event.reason == StopReason::MessageLimit);
    assert!(consumer.assigned_partitions().is_empty());
}

/// The delivery failure a handler error holds, as its message and code.
fn delivery_failure(error: &HandlerError) -> (String, Option<laravel_kafka::rdkafka::error::RDKafkaErrorCode>) {
    match error.downcast_ref::<Error>() {
        Some(Error::CouldNotPublishMessage { message, code }) => (message.clone(), *code),
        Some(Error::MessageNotDelivered(failure)) => (failure.to_string(), failure.code),
        _ => panic!("Unexpected error: {}", error.message()),
    }
}

#[tokio::test]
async fn a_message_whose_published_message_is_not_delivered_stops_the_consumer_without_being_committed() {
    use laravel_kafka::rdkafka::error::RDKafkaErrorCode;

    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let invoices = cluster.rejecting_topic();
    cluster.publish(&topic, 1).await;

    let factory = cluster.factory.clone();
    let published_to = invoices.clone();
    let error = cluster
        .consumer([topic.as_str()])
        .stop_after_seconds(20)
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let factory = factory.clone();
            let invoices = published_to.clone();
            async move {
                factory.publish(&invoices).with_body(json!({"order": 1})).send().await?;
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    let Error::StoppedOnFailure { offset: 0, source, .. } = &error else {
        panic!("Unexpected error: {error}");
    };
    assert!(matches!(
        source.downcast_ref::<Error>(),
        Some(Error::MessageNotDelivered(_))
    ));
    let (message, code) = delivery_failure(source);
    assert_eq!(code, Some(RDKafkaErrorCode::TopicAuthorizationFailed));
    assert!(message.contains(&format!("[{invoices}]")), "{message}");
    assert_eq!(source.code(), RDKafkaErrorCode::TopicAuthorizationFailed as i64);

    // The message was not committed, so the next consumer of the group receives it again.
    let received = recorder();
    let handled = received.clone();

    cluster
        .consumer([topic.as_str()])
        .with_option("enable.partition.eof", true)
        .stop_when_empty()
        .stop_after_seconds(20)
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
async fn the_handler_is_retried_when_its_published_message_is_not_delivered() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let invoices = cluster.rejecting_topic();
    let receipts = cluster.topic(1);
    cluster.publish(&topic, 1).await;

    let attempts = Arc::new(Mutex::new(Vec::new()));
    let recorded = attempts.clone();
    let factory = cluster.factory.clone();

    cluster
        .consumer([topic.as_str()])
        .stop_after_messages(1)
        .stop_after_seconds(20)
        .retry_failed_messages(1, Duration::ZERO)
        .with_handler(move |message: ConsumerMessage, _consumer: Consumer| {
            let factory = factory.clone();
            let recorded = recorded.clone();
            // The first attempt publishes to a topic Kafka rejects, and the retry does not.
            let target = match message.attempts() {
                1 => invoices.clone(),
                _ => receipts.clone(),
            };
            async move {
                recorded.lock().unwrap().push(message.attempts());
                factory.publish(&target).with_body(json!({"order": 1})).send().await?;
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(*attempts.lock().unwrap(), vec![1, 2]);
}

#[tokio::test]
async fn a_message_not_delivered_on_another_connection_fails_the_message() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let audit = cluster.topic(1);
    let invoices = cluster.rejecting_topic();
    cluster.publish(&topic, 1).await;

    let skipped = Arc::new(Mutex::new(Vec::new()));
    let recorded = skipped.clone();
    let factory = cluster.factory.clone();

    cluster
        .consumer([topic.as_str()])
        .stop_after_messages(1)
        .stop_after_seconds(20)
        .skip_failed_messages_when(move |error| {
            let (message, _) = delivery_failure(error);
            recorded.lock().unwrap().push(message);
            true
        })
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let factory = factory.clone();
            let audit = audit.clone();
            let invoices = invoices.clone();
            async move {
                factory.publish(&audit).with_body(json!({"order": 1})).send().await?;
                factory
                    .connection("billing")
                    .publish(&invoices)
                    .with_body(json!({"order": 1}))
                    .send()
                    .await?;
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    let skipped = skipped.lock().unwrap();
    assert_eq!(skipped.len(), 1);
    assert!(skipped[0].contains("rejecting-"), "{}", skipped[0]);
}

#[tokio::test]
async fn the_consumer_stops_without_retrying_when_published_messages_are_not_delivered_in_time() {
    use laravel_kafka::events::{MessageFailed, MessageSkipped};
    use laravel_kafka::rdkafka::error::RDKafkaErrorCode;

    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    cluster.publish(&topic, 1).await;
    let app = application();

    app.scope(async || {
        let events = laravel::event::fake();
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = attempts.clone();
        let factory = cluster.factory.clone();

        let error = cluster
            .consumer([topic.as_str()])
            .stop_after_seconds(20)
            .retry_failed_messages(2, Duration::ZERO)
            .skip_failed_messages()
            .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
                let factory = factory.clone();
                let counted = counted.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    factory
                        .connection("unreachable")
                        .publish("invoices")
                        .with_body(json!({"order": 1}))
                        .send()
                        .await?;
                    Ok(())
                }
            })
            .build()
            .unwrap()
            .consume()
            .await
            .unwrap_err();

        let Error::StoppedOnFailure { source, .. } = &error else {
            panic!("Unexpected error: {error}");
        };
        assert_eq!(delivery_failure(source).1, Some(RDKafkaErrorCode::OperationTimedOut));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        events
            .assert_not_dispatched::<MessageFailed>()
            .assert_not_dispatched::<MessageSkipped>();
    })
    .await;
}

#[tokio::test]
async fn committing_returns_the_delivery_failure_of_a_published_message() {
    use laravel_kafka::rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let invoices = cluster.topic(1);
    cluster.publish(&topic, 1).await;

    // Reject delivery, since a topic metadata error can fail send() before the handler commits.
    cluster.cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
    );

    let committed = Arc::new(Mutex::new(None));
    let result = committed.clone();
    let factory = cluster.factory.clone();
    let published_to = invoices.clone();

    let error = cluster
        .consumer([topic.as_str()])
        .with_auto_commit(false)
        .stop_after_seconds(20)
        .with_handler(move |message: ConsumerMessage, consumer: Consumer| {
            let factory = factory.clone();
            let invoices = published_to.clone();
            let result = result.clone();
            async move {
                factory.publish(&invoices).with_body(json!({"order": 1})).send().await?;
                let commit = consumer.commit(&message).await;
                *result.lock().unwrap() = Some(commit);

                // Ignoring the error does not keep the message from failing.
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    assert!(matches!(error, Error::StoppedOnFailure { .. }), "{error}");

    let commit = committed.lock().unwrap().take().expect("the handler committed");
    assert!(matches!(commit, Err(Error::MessageNotDelivered(failure)) if failure.topic == invoices));
}

#[tokio::test]
async fn delivery_failures_of_messages_the_handler_did_not_publish_do_not_fail_the_message() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let audit = cluster.topic(1);
    let invoices = cluster.rejecting_topic();
    cluster.publish(&topic, 1).await;

    let handled = Arc::new(AtomicUsize::new(0));
    let counted = handled.clone();
    let factory = cluster.factory.clone();

    cluster
        .consumer([topic.as_str()])
        .stop_after_messages(1)
        .stop_after_seconds(20)
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let factory = factory.clone();
            let audit = audit.clone();
            let invoices = invoices.clone();
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);

                // Another task publishes on the same connection while the message is handled. Its
                // message is delivered while the handler's messages are, but is not the handler's.
                let other = factory.clone();
                tokio::spawn(async move {
                    other
                        .publish(&invoices)
                        .with_body(json!({"order": 0}))
                        .send()
                        .await
                        .unwrap();
                })
                .await
                .unwrap();

                factory.publish(&audit).with_body(json!({"order": 1})).send().await?;
                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(handled.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn messages_published_in_a_transaction_do_not_fail_the_message() {
    let cluster = Cluster::new();
    let topic = cluster.topic(1);
    let invoices = cluster.rejecting_topic();
    let receipts = cluster.topic(1);
    cluster.publish(&topic, 1).await;

    let failed_transactions = Arc::new(AtomicUsize::new(0));
    let counted = failed_transactions.clone();
    let factory = cluster.factory.clone();

    cluster
        .consumer([topic.as_str()])
        .stop_after_messages(1)
        .stop_after_seconds(30)
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let connection = factory.connection("transactional");
            let invoices = invoices.clone();
            let receipts = receipts.clone();
            let counted = counted.clone();
            async move {
                // The transaction itself fails when one of its messages is not delivered, so the
                // handler decides what to do, here running another transaction.
                for target in [&invoices, &receipts] {
                    let published = connection
                        .transaction(1, async |connection| {
                            connection.publish(target).with_body(json!({"order": 1})).send().await
                        })
                        .await;

                    if published.is_err() {
                        counted.fetch_add(1, Ordering::SeqCst);
                    }
                }

                Ok(())
            }
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(failed_transactions.load(Ordering::SeqCst), 1);
}
