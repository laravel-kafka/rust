//! Tests of the integration with a Laravel application: the service provider, `#[consumer]`,
//! the commands, handlers injecting services, and fakes scoped to the application.

mod common;
mod logs;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{Orders, order};
use laravel::console::Signal;
use laravel::container::Inject;
use laravel::testing::prelude::*;
use laravel_kafka::error::MessageNotDelivered;
use laravel_kafka::events::{
    ConsumerStarting, ConsumerStopped, ConsumingMessage, MessageConsumed, MessageFailed, MessagePublished,
    MessageSentToDlq, MessageSkipped, PublishingMessage, RetryingMessage,
};
use laravel_kafka::queue::HandleMessage;
use laravel_kafka::rdkafka::mocking::MockCluster;
use laravel_kafka::rdkafka::producer::DefaultProducerContext;
use laravel_kafka::restart::{RESTART_CACHE_KEY, RestartSignalStore, restart_cache_key};
use laravel_kafka::serializers::MessageDeserializer;
use laravel_kafka::{
    self as kafka, CacheRestartSignalStore, Conditionable, ConnectionConfig, Consumer, ConsumerBuilder,
    ConsumerMessage, ConsumerOptions, ConsumerRegistry, DeadLetterHeaders, Factory, HandlerError, KafkaConfig,
    KafkaServiceProvider, Message, Middleware, Next, StopReason, consumer,
};

#[consumer(topics = ["orders"], group = "orders", tries = 3, backoff = 0.seconds())]
pub async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(&message);
    Ok(())
}

/// Counts the payments it handles and fails the ones without an amount.
pub struct StorePayment;

static FAILED_PAYMENTS: AtomicUsize = AtomicUsize::new(0);

#[consumer(name = "payments", topics = ["payments"])]
impl StorePayment {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        if message.body()["amount"].is_null() {
            return Err(HandlerError::msg("The payment has no amount").into());
        }

        Ok(())
    }

    async fn failed(_message: &ConsumerMessage, _error: &HandlerError) -> laravel::Result<()> {
        FAILED_PAYMENTS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn with_brokers() -> Application {
    common::configure()
        .with_envs([
            ("KAFKA_BROKERS", "kafka-1:9092"),
            ("KAFKA_CONSUMER_GROUP_ID", "orders"),
            ("KAFKA_AUTO_COMMIT", "false"),
        ])
        .create()
}

#[laravel::test(app = with_brokers)]
async fn the_configuration_is_read_from_the_application_environment(app: Application) {
    let config = app.config().section::<KafkaConfig>();
    let connection = config.default_connection().unwrap();
    assert_eq!(connection.brokers, "kafka-1:9092");
    assert_eq!(connection.consumer.group_id, "orders");
    assert!(!connection.consumer.auto_commit);

    assert_eq!(kafka::default_connection().config().brokers, "kafka-1:9092");
    assert_eq!(
        app.resolve::<Factory>().await.default_connection().config().brokers,
        "kafka-1:9092"
    );
}

fn named_after_the_application() -> Application {
    common::configure().with_env("APP_NAME", "Acme Shop").create()
}

#[laravel::test(app = named_after_the_application)]
async fn the_default_consumer_group_is_named_after_the_application() {
    assert_eq!(kafka::default_connection().config().consumer.group_id, "acme-shop");
}

fn with_brokers_in_code() -> Application {
    common::configure()
        .with_config(|config, _env| {
            let kafka = config.section_mut::<KafkaConfig>();
            kafka.connection_mut("default").brokers = "kafka-2:9092".into();
            kafka.add_connection("analytics", ConnectionConfig::new("analytics:9092"));
        })
        .create()
}

#[laravel::test(app = with_brokers_in_code)]
async fn the_application_configuration_replaces_the_environment(_app: Application) {
    assert_eq!(kafka::default_connection().config().brokers, "kafka-2:9092");
    assert_eq!(kafka::connection("analytics").config().brokers, "analytics:9092");
}

fn with_a_transactional_default_connection() -> Application {
    common::configure()
        .with_config(|config, _env| {
            config
                .section_mut::<KafkaConfig>()
                .connection_mut("default")
                .producer
                .options
                .insert("transactional.id".into(), "app".into());
        })
        .create()
}

#[laravel::test(app = with_a_transactional_default_connection)]
async fn faked_transactions_run_on_the_default_connection_and_record_their_messages(_app: Application) {
    let kafka = kafka::fake();

    let result = kafka::transaction(3, async |connection| {
        assert_eq!(connection.name(), "default");
        connection
            .publish("ledger")
            .with_body(json!({ "amount": 10 }))
            .send()
            .await?;

        Ok::<_, kafka::Error>("done")
    })
    .await
    .unwrap();

    assert_eq!(result, "done");
    kafka.assert_published_on_times("ledger", 1);
}

#[laravel::test(app = with_brokers)]
async fn faked_connections_have_no_lag(_app: Application) {
    let _kafka = kafka::fake();

    let lag = kafka::lag("orders", ["orders"], Duration::from_secs(10)).await.unwrap();
    assert!(lag.is_empty());

    let lag = kafka::connection("analytics")
        .lag("orders", ["orders"], Duration::from_secs(10))
        .await
        .unwrap();
    assert!(lag.is_empty());
}

#[laravel::test(app = common::create)]
async fn consumers_are_discovered_with_their_options(app: Application) {
    let registry = app.resolve::<ConsumerRegistry>().await;

    let store_order = registry.get("store_order").expect("store_order is discovered");
    assert_eq!(store_order.options().subscribed_topics(), ["orders"]);
    assert_eq!(store_order.options().consumer_group(), Some("orders"));
    assert!(store_order.path().ends_with("store_order"), "{}", store_order.path());

    let payments = registry.get("payments").expect("the payments consumer is discovered");
    assert_eq!(payments.options().subscribed_topics(), ["payments"]);
}

#[laravel::test(app = common::create)]
async fn the_consume_command_runs_a_discovered_consumer(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([order(1), order(2)]);

    app.command("kafka:consume store_order").await.assert_successful();

    assert_eq!(app.resolve::<Orders>().await.ids(), vec![1, 2]);
}

#[laravel::test(app = common::create)]
async fn consumer_structs_run_their_failed_hook(app: Application) {
    let failed = FAILED_PAYMENTS.load(Ordering::SeqCst);

    let payments = app
        .resolve::<ConsumerRegistry>()
        .await
        .get("payments")
        .unwrap()
        .handler();
    let message = ConsumerMessage::new("payments").with_body(json!({}));
    let error = payments
        .handle(message.clone(), Consumer::detached())
        .await
        .unwrap_err();
    payments.failed(&message, &error).await.unwrap();

    assert_eq!(error.message(), "The payment has no amount");
    assert_eq!(FAILED_PAYMENTS.load(Ordering::SeqCst), failed + 1);
}

#[laravel::test(app = common::create)]
async fn the_consumers_command_lists_the_consumers(app: Application) {
    app.command("kafka:consumers")
        .await
        .assert_successful()
        .assert_output_contains("store_order")
        .assert_output_contains("payments")
        .assert_output_contains("connection: default, group: orders, topics: orders");
}

async fn other_store_order(_message: ConsumerMessage) {}

#[laravel::test]
async fn two_consumers_with_one_name_stop_the_application_from_booting() {
    let error = common::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().discover(env!("CARGO_CRATE_NAME")).consumer(
                "store_order",
                other_store_order,
                ConsumerOptions::new(),
            ));
        })
        .create()
        .boot()
        .await
        .expect_err("booting should fail")
        .to_string();

    assert!(
        error.contains("the Kafka consumer `store_order` is registered by both"),
        "{error}"
    );
}

#[laravel::test(app = common::create)]
async fn fakes_belong_to_the_application(app: Application) {
    let kafka = kafka::fake();

    kafka::publish("orders")
        .with_body(json!({ "id": 1 }))
        .send()
        .await
        .unwrap();

    kafka.assert_published_on_times("orders", 1);

    // Commands of the same application share the fake.
    app.command("kafka:consume store_order").await.assert_successful();

    // Another application has fakes of its own.
    let other = common::create();
    other
        .scope(async || {
            let other_kafka = kafka::fake();
            kafka::publish("payments").send().await.unwrap();
            other_kafka
                .assert_published_on("payments")
                .assert_nothing_published_on("orders");
        })
        .await;

    kafka.assert_published_times(1).assert_nothing_published_on("payments");
}

#[laravel::test(app = common::create)]
async fn handlers_receive_services_from_the_container(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([order(1), order(2)]);

    kafka::consumer(["orders"])
        .with_handler(store_order)
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(app.resolve::<Orders>().await.ids(), vec![1, 2]);
}

fn with_kafka_3() -> Application {
    common::configure().with_env("KAFKA_BROKERS", "kafka-3:9092").create()
}

#[laravel::test(app = with_kafka_3)]
async fn handlers_receive_the_consumer_and_config_sections() {
    let kafka = kafka::fake();
    kafka.should_receive_messages([order(1), order(2)]);
    let brokers = Arc::new(Mutex::new(Vec::new()));

    let seen = brokers.clone();
    kafka::consumer(["orders"])
        .with_handler(
            move |_message: ConsumerMessage, config: laravel::config::Section<KafkaConfig>, consumer: Consumer| {
                let seen = seen.clone();
                async move {
                    seen.lock()
                        .unwrap()
                        .push(config.default_connection().unwrap().brokers.clone());
                    consumer.stop_consuming();
                }
            },
        )
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(*brokers.lock().unwrap(), vec!["kafka-3:9092".to_owned()]);
}

#[tokio::test]
async fn injecting_services_outside_an_application_fails_the_message() {
    let kafka = kafka::fake();
    kafka.should_receive_message(order(1));

    let error = kafka::consumer(["orders"])
        .with_handler(store_order)
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    let laravel_kafka::Error::StoppedOnFailure { source, .. } = error else {
        panic!("expected the consumer to stop on the failure, got {error:?}");
    };

    assert!(
        source.message().contains("must run inside a Laravel application"),
        "{source}"
    );
}

#[derive(Debug)]
struct Permanent;

impl std::fmt::Display for Permanent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The order can never be processed")
    }
}

impl std::error::Error for Permanent {}

#[laravel::test(app = common::create)]
async fn handler_errors_keep_their_code_and_type_through_laravel_errors() {
    let kafka = kafka::fake();
    kafka.should_receive_message(order(1));

    let error = kafka::consumer(["orders"])
        .with_handler(|_message: ConsumerMessage| async {
            Err(HandlerError::msg("The order is invalid")
                .with_code(422)
                .with_context("order_id", "1")
                .into())
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    let laravel_kafka::Error::StoppedOnFailure { source: error, .. } = error else {
        panic!("expected a handler error, got {error:?}");
    };

    assert_eq!(error.code(), 422);
    assert_eq!(error.context().get("order_id").map(String::as_str), Some("1"));
    assert_eq!(error.message(), "The order is invalid");

    let error = kafka::consumer(["orders"])
        .with_handler(|_message: ConsumerMessage| async { Err(Permanent.into()) })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    let laravel_kafka::Error::StoppedOnFailure { source: error, .. } = error else {
        panic!("expected a handler error, got {error:?}");
    };

    assert!(error.is::<Permanent>());
    assert!(error.type_name().ends_with("Permanent"), "{}", error.type_name());
}

static MEMO_CALLS: AtomicUsize = AtomicUsize::new(0);

#[laravel::test(app = common::create)]
async fn each_message_gets_a_fresh_context_with_the_application(app: Application) {
    let consume = async |with_application: bool| {
        let kafka = kafka::fake();
        kafka.should_receive_messages([order(1), order(2)]);
        let memos = Arc::new(Mutex::new(Vec::new()));

        let recorded = memos.clone();
        kafka::consumer(["orders"])
            .when(with_application, |builder| builder.with_application(&app))
            .with_handler(move |_message: ConsumerMessage| {
                let recorded = recorded.clone();
                async move {
                    let memo = laravel::once(|| async { MEMO_CALLS.fetch_add(1, Ordering::SeqCst) }).await;
                    recorded.lock().unwrap().push(memo);
                }
            })
            .build()
            .unwrap()
            .consume()
            .await
            .unwrap();

        memos.lock().unwrap().clone()
    };

    let shared = consume(false).await;
    assert_eq!(shared[0], shared[1], "messages share the context that consumes them");

    let fresh = consume(true).await;
    assert_ne!(fresh[0], fresh[1], "each message has a context of its own");
}

#[laravel::test(app = common::create)]
async fn the_consume_command_requires_a_registered_consumer(app: Application) {
    app.command("kafka:consume").await.assert_exit_code(2);

    app.command("kafka:consume refunds")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("The consumer [refunds] is not registered.");
}

#[laravel::test]
async fn the_consume_command_requires_topics_when_the_consumer_declares_none() {
    let app = common::configure()
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().consumer("refunds", other_store_order, ConsumerOptions::new()));
        })
        .create();

    app.command("kafka:consume refunds")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("The consumer [refunds] has no topics.");
}

#[laravel::test(app = common::create)]
async fn the_restart_command_stores_the_signal_in_the_cache(app: Application) {
    let before: Option<i64> = laravel::cache::get(RESTART_CACHE_KEY).await.unwrap();
    assert_eq!(before, None);

    app.command("kafka:restart")
        .await
        .assert_successful()
        .assert_error_output_contains("Kafka consumers restart signal sent.");

    assert!(CacheRestartSignalStore.last_restart(None).await.unwrap() > 0);
}

#[laravel::test(app = common::create)]
async fn the_restart_command_warns_when_the_cache_store_only_reaches_this_process(app: Application) {
    app.command("kafka:restart")
        .await
        .assert_successful()
        .assert_error_output_contains("The default cache store [memory] only reaches this process")
        .assert_error_output_contains("Set KAFKA_CACHE_STORE to a shared store");
}

fn create_with_discarded_cache() -> Application {
    common::configure().with_env("CACHE_STORE", "discard").create()
}

#[laravel::test(app = create_with_discarded_cache)]
async fn the_restart_command_fails_when_the_cache_store_keeps_nothing(app: Application) {
    app.command("kafka:restart")
        .await
        .assert_failed()
        .assert_error_output_contains("The default cache store [discard] keeps nothing")
        .assert_error_output_missing("restart signal sent");
}

fn create_with_a_kafka_cache_store() -> Application {
    common::configure()
        .with_env("KAFKA_CACHE_STORE", "signals")
        .with_config(|config, _env| {
            config
                .cache
                .add_store("signals", laravel::config::cache::StoreConfig::Memory);
        })
        .create()
}

#[laravel::test(app = create_with_a_kafka_cache_store)]
async fn the_restart_command_stores_the_signal_in_the_kafka_cache_store(app: Application) {
    app.command("kafka:restart orders")
        .await
        .assert_successful()
        .assert_error_output_contains("The cache store [signals] only reaches this process");

    assert_eq!(CacheRestartSignalStore.store_name(), "signals");
    assert!(CacheRestartSignalStore.last_restart_of("orders").await.unwrap() > 0);

    let key = restart_cache_key(Some("orders"));
    let stored: Option<i64> = laravel::cache::store("signals").unwrap().get(&key).await.unwrap();
    let in_default_store: Option<i64> = laravel::cache::get(&key).await.unwrap();
    assert!(stored.is_some());
    assert_eq!(in_default_store, None);
}

#[laravel::test]
async fn an_undefined_kafka_cache_store_stops_the_application_from_booting() {
    let error = common::configure()
        .with_env("KAFKA_CACHE_STORE", "signals")
        .create()
        .boot()
        .await
        .expect_err("booting should fail")
        .to_string();

    assert!(
        error.contains("The cache store [signals] set by KAFKA_CACHE_STORE is not defined"),
        "{error}"
    );
}

#[derive(Default)]
struct SharedRestartStore(Mutex<Option<i64>>);

#[async_trait]
impl RestartSignalStore for SharedRestartStore {
    async fn last_restart(&self, _consumer: Option<&str>) -> laravel_kafka::Result<i64> {
        Ok(self.0.lock().unwrap().unwrap_or(0))
    }

    async fn signal_restart(&self, _consumer: Option<&str>, time: i64) -> laravel_kafka::Result<()> {
        *self.0.lock().unwrap() = Some(time);
        Ok(())
    }
}

fn create_with_shared_restart_store() -> Application {
    common::configure()
        .with_services(|services| {
            services.instance_as(Arc::new(SharedRestartStore::default()) as Arc<dyn RestartSignalStore>);
        })
        .create()
}

#[laravel::test(app = create_with_shared_restart_store)]
async fn the_restart_command_does_not_warn_with_a_custom_restart_store(app: Application) {
    app.command("kafka:restart")
        .await
        .assert_successful()
        .assert_error_output_missing("only reaches this process")
        .assert_error_output_contains("Kafka consumers restart signal sent.");
}

#[laravel::test(app = common::create)]
async fn fakes_dispatch_the_package_events() {
    let events = laravel::event::fake();
    let kafka = kafka::fake();
    kafka.should_receive_message(order(1));

    kafka::publish("orders")
        .with_body(json!({ "id": 1 }))
        .send()
        .await
        .unwrap();
    kafka::consumer(["orders"])
        .with_handler(|_message: ConsumerMessage| async {})
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    events
        .assert_dispatched_times::<PublishingMessage>(1)
        .assert_dispatched_times::<MessagePublished>(1)
        .assert_dispatched_times::<ConsumingMessage>(1)
        .assert_dispatched_where::<MessageConsumed>(|event| event.message.body()["id"] == 1);
}

struct Cluster {
    cluster: MockCluster<'static, DefaultProducerContext>,
}

/// The messages Kafka did not deliver an application reported.
#[derive(Clone, Default)]
struct Undelivered(Arc<Mutex<Vec<MessageNotDelivered>>>);

impl Undelivered {
    fn topics(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|failure| failure.topic.clone())
            .collect()
    }
}

impl Cluster {
    fn new() -> Self {
        Self {
            cluster: MockCluster::new(1).expect("the mock cluster could not be created"),
        }
    }

    fn topic(&self) -> String {
        let topic = format!("topic-{}", uuid::Uuid::new_v4());
        self.cluster.create_topic(&topic, 1, 1).unwrap();
        topic
    }

    fn application(&self) -> Application {
        self.configure(common::provider()).create()
    }

    /// Like [`Cluster::application`], recording the messages Kafka did not deliver it reports.
    fn reporting_application(&self) -> (Application, Undelivered) {
        let undelivered = Undelivered::default();
        let recorded = undelivered.clone();

        let app = self
            .configure(common::provider())
            .with_errors(move |errors, _| {
                errors.report::<MessageNotDelivered>(move |failure| recorded.0.lock().unwrap().push(failure.clone()));
            })
            .create();

        (app, undelivered)
    }

    /// A topic Kafka rejects every message of, as when the application may not write to it.
    fn rejecting_topic(&self) -> String {
        let topic = format!("rejecting-{}", uuid::Uuid::new_v4());
        self.cluster
            .topic_error(
                &topic,
                laravel_kafka::rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
            )
            .unwrap();
        topic
    }

    fn configure(&self, provider: KafkaServiceProvider) -> laravel::foundation::ApplicationBuilder {
        common::configure_with(provider)
            .with_envs([
                ("KAFKA_BROKERS", self.cluster.bootstrap_servers()),
                ("KAFKA_OFFSET_RESET", "earliest".to_owned()),
                ("KAFKA_COMPRESSION_TYPE", "none".to_owned()),
                ("KAFKA_CONSUMER_DEFAULT_TIMEOUT", "500".to_owned()),
            ])
            .with_services(|services| {
                services.instance_as(Arc::new(MarkingDeserializer) as Arc<dyn MessageDeserializer>);
            })
    }
}

/// Marks every message it deserializes, to tell that the application's deserializer ran.
struct MarkingDeserializer;

#[async_trait]
impl MessageDeserializer for MarkingDeserializer {
    async fn deserialize(&self, message: ConsumerMessage) -> laravel_kafka::Result<ConsumerMessage> {
        let message = laravel_kafka::serializers::JsonDeserializer
            .deserialize(message)
            .await?;

        Ok(message.with_header("deserialized-by", "application"))
    }
}

#[laravel::test]
async fn the_application_replaces_the_services_kafka_uses() {
    let cluster = Cluster::new();
    let topic = cluster.topic();
    let headers = Arc::new(Mutex::new(Vec::new()));

    let seen = headers.clone();
    cluster
        .application()
        .scope(async || {
            kafka::publish_sync(&topic)
                .with_message(Message::new().with_body(json!({ "id": 1 })))
                .send()
                .await
                .unwrap();

            kafka::consumer([topic.as_str()])
                .with_group_id("services")
                .stop_after_messages(1)
                .stop_after_seconds(20)
                .with_handler(move |message: ConsumerMessage| {
                    let seen = seen.clone();
                    async move {
                        seen.lock()
                            .unwrap()
                            .push(message.header("deserialized-by").map(str::to_owned));
                    }
                })
                .build()
                .unwrap()
                .consume()
                .await
                .unwrap();
        })
        .await;

    assert_eq!(*headers.lock().unwrap(), vec![Some("application".to_owned())]);
}

#[laravel::test]
async fn the_consume_command_stops_on_a_shutdown_signal() {
    let cluster = Cluster::new();
    let topic = cluster.topic();
    let app = cluster
        .configure(common::provider().consumer(
            "signals",
            store_order,
            ConsumerOptions::new().topics([topic]).group("signals"),
        ))
        .create();

    let result = tokio::time::timeout(
        Duration::from_secs(30),
        app.command("kafka:consume signals")
            .sends_signal(Signal::Interrupt)
            .into_future(),
    )
    .await
    .expect("the consumer did not stop on the signal");

    result.assert_successful();
}

#[laravel::test]
async fn consumers_stop_when_the_restart_signal_changes() {
    let cluster = Cluster::new();
    let topic = cluster.topic();

    let stopped = cluster
        .application()
        .scope(async || {
            let consumer = kafka::consumer([topic.as_str()])
                .with_group_id("restarts")
                .with_handler(|_message: ConsumerMessage| async {})
                .without_signal_handling()
                .build()
                .unwrap();

            let signal = async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                kafka::factory()
                    .restart_signal_store()
                    .signal_restart(None, i64::MAX)
                    .await
                    .unwrap();
            };

            let (result, ()) = tokio::time::timeout(Duration::from_secs(30), async {
                tokio::join!(consumer.consume(), signal)
            })
            .await
            .expect("the consumer did not stop on the restart signal");

            result.is_ok()
        })
        .await;

    assert!(stopped);
}

static RECEIPTS: AtomicUsize = AtomicUsize::new(0);

#[consumer(topics = ["receipts"], queued, queue = "kafka", tries = 3, backoff = 5.seconds())]
pub async fn send_receipt(message: ConsumerMessage) -> laravel::Result<()> {
    if message.body()["fail"] == true {
        return Err(HandlerError::msg("The receipt could not be sent").into());
    }

    RECEIPTS.fetch_add(1, Ordering::SeqCst);

    Ok(())
}

#[laravel::test(app = common::create)]
async fn queued_consumers_push_each_message_to_the_queue(app: Application) {
    let queue = laravel::queue::fake();
    let kafka = kafka::fake();
    kafka.should_receive_messages([
        ConsumerMessage::new("receipts").with_body(json!({ "id": 1 })),
        ConsumerMessage::new("receipts").with_body(json!({ "id": 2 })),
    ]);

    app.command("kafka:consume send_receipt").await.assert_successful();

    queue
        .assert_pushed_times::<HandleMessage>(2)
        .assert_pushed_where::<HandleMessage>(|job| {
            job.consumer == "send_receipt" && job.message.body()["id"] == 2 && job.queue() == "kafka"
        });
}

#[laravel::test(app = common::create)]
async fn queue_workers_run_the_consumer(app: Application) {
    let sent = RECEIPTS.load(Ordering::SeqCst);

    app.job(HandleMessage {
        consumer: "send_receipt".into(),
        message: ConsumerMessage::new("receipts").with_body(json!({ "id": 1 })),
    })
    .await
    .assert_succeeded();

    assert_eq!(RECEIPTS.load(Ordering::SeqCst), sent + 1);
}

#[laravel::test(app = common::create)]
async fn queued_messages_are_retried_then_fail(app: Application) {
    let failing = || HandleMessage {
        consumer: "send_receipt".into(),
        message: ConsumerMessage::new("receipts").with_body(json!({ "fail": true })),
    };

    app.job(failing()).attempt(1).await.assert_released_after(5.seconds());
    app.job(failing()).attempt(2).await.assert_released_after(5.seconds());
    app.job(failing()).attempt(3).await.assert_failed();
}

/// Copies each receipt to the topic its body names.
#[consumer(topics = ["receipt-copies"], queued, tries = 2, backoff = 0.seconds())]
pub async fn copy_receipt(message: ConsumerMessage) -> laravel::Result<()> {
    let topic = message.body()["to"].as_str().unwrap().to_owned();

    kafka::publish(topic).with_body(json!({ "copy": true })).send().await?;

    Ok(())
}

#[laravel::test]
async fn queued_messages_whose_published_messages_are_not_delivered_are_retried_then_fail() {
    let cluster = Cluster::new();
    let copies = cluster.topic();
    let rejecting = cluster.rejecting_topic();
    let (app, undelivered) = cluster.reporting_application();

    let job = |to: &str| HandleMessage {
        consumer: "copy_receipt".into(),
        message: ConsumerMessage::new("receipt-copies").with_body(json!({ "to": to })),
    };

    app.job(job(&copies)).await.assert_succeeded();

    app.job(job(&rejecting))
        .attempt(1)
        .await
        .assert_released_after(0.seconds());
    app.job(job(&rejecting)).attempt(2).await.assert_failed();

    // The jobs failed instead, so neither the flush after each job nor a later flush reports them.
    app.scope(async || kafka::flush().await.unwrap()).await;
    assert!(undelivered.topics().is_empty());
}

#[laravel::test]
async fn flushing_reports_each_message_kafka_does_not_deliver_once() {
    let cluster = Cluster::new();
    let rejecting = cluster.rejecting_topic();
    let (app, undelivered) = cluster.reporting_application();

    app.scope(async || {
        kafka::publish(&rejecting)
            .with_key("order-1")
            .with_body(json!({ "id": 1 }))
            .send()
            .await
            .unwrap();

        assert!(undelivered.topics().is_empty());

        // The flush succeeded, so it returns nothing, like the flush tick, and the message is reported.
        kafka::flush().await.unwrap();
        kafka::flush().await.unwrap();
    })
    .await;

    assert_eq!(undelivered.topics(), vec![rejecting]);
    let failure = undelivered.0.lock().unwrap()[0].clone();
    assert_eq!(failure.connection, "default");
    assert_eq!(failure.key.as_deref(), Some(b"order-1".as_slice()));
    assert!(failure.message_id.is_some());
}

#[laravel::test]
async fn applications_can_stop_reporting_messages_kafka_does_not_deliver() {
    let cluster = Cluster::new();
    let rejecting = cluster.rejecting_topic();
    let reported = Arc::new(AtomicUsize::new(0));
    let counted = reported.clone();

    let app = cluster
        .configure(common::provider())
        .with_errors(move |errors, _| {
            errors.dont_report::<MessageNotDelivered>().report_all(move |_| {
                counted.fetch_add(1, Ordering::SeqCst);
            });
        })
        .create();

    app.scope(async || {
        kafka::publish(&rejecting)
            .with_body(json!({ "id": 1 }))
            .send()
            .await
            .unwrap();
        kafka::flush().await.unwrap();
    })
    .await;

    assert_eq!(reported.load(Ordering::SeqCst), 0);
}

fn failing_order(offset: i64) -> ConsumerMessage {
    ConsumerMessage::new("orders")
        .with_offset(offset)
        .with_key("order-1")
        .with_body(json!({ "fail": true }))
}

async fn fail_marked_orders(message: ConsumerMessage) -> laravel::Result<()> {
    if message.body()["fail"] == true {
        return Err(HandlerError::msg("The order is invalid")
            .with_code(422)
            .with_context("order_id", "1")
            .into());
    }

    Ok(())
}

#[laravel::test(app = common::create)]
async fn failed_messages_dispatch_the_retrying_failed_and_skipped_events() {
    let events = laravel::event::fake();
    let kafka = kafka::fake();
    kafka.should_receive_messages([failing_order(0), order(1)]);

    kafka::consumer(["orders"])
        .with_name("orders-consumer")
        .with_handler(fail_marked_orders)
        .retry_failed_messages(2, Duration::ZERO)
        .skip_failed_messages()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    events
        .assert_dispatched_times::<ConsumerStarting>(1)
        .assert_dispatched_times::<ConsumingMessage>(2)
        .assert_dispatched_times::<RetryingMessage>(2)
        .assert_dispatched_where::<RetryingMessage>(|event| event.message.attempts() == 2)
        .assert_dispatched_where::<MessageFailed>(|event| {
            event.message.attempts() == 3 && event.error.code() == 422 && event.consumer.name() == "orders-consumer"
        })
        .assert_dispatched_where::<MessageSkipped>(|event| event.message.offset() == 0)
        .assert_dispatched_where::<MessageConsumed>(|event| event.message.body()["id"] == 1)
        .assert_dispatched_where::<ConsumerStopped>(|event| event.reason == StopReason::Empty && event.error.is_none())
        .assert_not_dispatched::<MessageSentToDlq>();
}

#[derive(Debug)]
struct InvalidOrder;

impl std::fmt::Display for InvalidOrder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The order is invalid")
    }
}

impl std::error::Error for InvalidOrder {}

/// A handler rejecting every order, whose failed hook fails too.
struct RejectOrders;

#[async_trait]
impl laravel_kafka::Handler for RejectOrders {
    async fn handle(&self, _message: ConsumerMessage, _consumer: Consumer) -> laravel_kafka::HandlerResult {
        Err(HandlerError::from_laravel(InvalidOrder.into()))
    }

    async fn failed(&self, _message: &ConsumerMessage, _error: &HandlerError) -> laravel_kafka::HandlerResult {
        Err(HandlerError::msg("The failed hook failed"))
    }
}

fn order_with_personal_data() -> ConsumerMessage {
    ConsumerMessage::new("orders")
        .with_partition(2)
        .with_offset(7)
        .with_key("order-7")
        .with_body(json!({ "email": "jane@example.com" }))
}

/// An application recording the errors it reports, ignoring `InvalidOrder` when asked.
fn reporting_application(ignore_invalid_orders: bool) -> (Application, Arc<Mutex<Vec<laravel::Error>>>) {
    let reports = Arc::new(Mutex::new(Vec::new()));
    let recorded = reports.clone();

    let app = common::configure()
        .with_errors(move |errors, _| {
            if ignore_invalid_orders {
                errors.dont_report::<InvalidOrder>();
            }

            errors.report_all(move |error| recorded.lock().unwrap().push(error.clone()));
        })
        .create();

    (app, reports)
}

/// Consume the order with personal data, retrying it twice, then skipping it.
async fn reject_the_order_with_personal_data() -> laravel::event::EventFake {
    let events = laravel::event::fake();
    let kafka = kafka::fake();
    kafka.should_receive_message(order_with_personal_data());

    kafka::consumer(["orders"])
        .with_name("orders-consumer")
        .with_handler(RejectOrders)
        .retry_failed_messages(2, Duration::ZERO)
        .skip_failed_messages()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    events
}

#[laravel::test]
async fn failed_messages_are_reported_once_with_the_message_as_context() {
    let (app, reports) = reporting_application(false);

    let (events, logs) = logs::Logs::record(app.scope(reject_the_order_with_personal_data)).await;

    events
        .assert_dispatched_times::<RetryingMessage>(2)
        .assert_dispatched_times::<MessageFailed>(1);

    // The failure is reported once, as the error the handler returned, and so is the error of
    // the failed hook. Retries are not logged.
    let reports = reports.lock().unwrap();
    assert_eq!(reports.len(), 2, "{reports:?}");
    assert!(reports[0].is::<InvalidOrder>(), "{:?}", reports[0]);
    assert_eq!(reports[1].to_string(), "The failed hook failed");
    assert!(logs.of("laravel_kafka").is_empty(), "{:?}", logs.of("laravel_kafka"));

    let lines = logs.of("laravel::errors");
    let messages: Vec<&str> = lines.iter().map(|line| line.message.as_str()).collect();
    assert_eq!(messages, ["The order is invalid", "The failed hook failed"]);

    for line in &lines {
        let kafka = &line.spans["kafka"];
        assert_eq!(kafka["consumer"], "orders-consumer");
        assert_eq!(kafka["connection"], "default");
        assert_eq!(kafka["topic"], "orders");
        assert_eq!(kafka["partition"], "2");
        assert_eq!(kafka["offset"], "7");
        assert_eq!(kafka["attempts"], "3");
    }

    // Neither the payload nor the key of the message is logged.
    for line in logs.all() {
        assert!(!line.values().contains("jane@example.com"), "{line:?}");
        assert!(!line.values().contains("order-7"), "{line:?}");
    }
}

#[laravel::test]
async fn failed_messages_follow_the_reporting_rules_of_the_application() {
    let (app, reports) = reporting_application(true);

    let (events, logs) = logs::Logs::record(app.scope(reject_the_order_with_personal_data)).await;

    // The failure is not reported, but the listeners are still told about it.
    events.assert_dispatched_times::<MessageFailed>(1);

    let reports = reports.lock().unwrap();
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(reports[0].to_string(), "The failed hook failed");
    assert_eq!(logs.of("laravel::errors").len(), 1);
}

#[laravel::test(app = common::create)]
async fn a_consumer_stopping_on_a_failure_dispatches_the_stop_reason() {
    let events = laravel::event::fake();
    let kafka = kafka::fake();
    kafka.should_receive_messages([failing_order(0), order(1)]);

    let error = kafka::consumer(["orders"])
        .with_handler(fail_marked_orders)
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    assert!(matches!(error, laravel_kafka::Error::StoppedOnFailure { .. }));

    events
        .assert_dispatched_times::<MessageFailed>(1)
        .assert_not_dispatched::<MessageSkipped>()
        .assert_not_dispatched::<MessageConsumed>()
        .assert_dispatched_where::<ConsumerStopped>(|event| {
            event.reason == StopReason::Failed
                && event.error.as_deref().is_some_and(|error| error.contains("offset [0]"))
        });
}

#[laravel::test(app = common::create)]
async fn faked_dead_letter_queues_record_the_dead_letter_and_dispatch_the_event_with_the_failure_headers(
    app: Application,
) {
    app.travel_to(laravel::time::Timestamp::from_millisecond(1_800_000_000_123).unwrap());
    let events = laravel::event::fake();
    let kafka = kafka::fake();
    kafka.should_receive_messages([failing_order(7)
        .with_partition(2)
        .with_timestamp(1_700_000_000_000)
        .with_header("laravel-kafka::message-id", "message-7")]);

    kafka::consumer(["orders"])
        .with_group_id("billing")
        .with_handler(fail_marked_orders)
        .retry_failed_messages(1, Duration::ZERO)
        .with_dlq()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    events.assert_dispatched_where::<MessageSentToDlq>(|event| {
        let headers: Vec<(&str, &str)> = event
            .headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();

        event.topic == "orders-dlq"
            && event.message.offset() == 7
            && event.message_identifier() == "message-7"
            && event.key.as_deref() == Some(b"order-1".as_slice())
            && event.payload.as_deref() == Some(br#"{"fail":true}"#.as_slice())
            && event.error.code() == 422
            && headers
                == [
                    ("laravel-kafka::message-id", "message-7"),
                    ("order_id", "1"),
                    (DeadLetterHeaders::ORIGINAL_TOPIC, "orders"),
                    (DeadLetterHeaders::ORIGINAL_PARTITION, "2"),
                    (DeadLetterHeaders::ORIGINAL_OFFSET, "7"),
                    (DeadLetterHeaders::ORIGINAL_TIMESTAMP, "1700000000000"),
                    (DeadLetterHeaders::CONSUMER_GROUP, "billing"),
                    (DeadLetterHeaders::ATTEMPTS, "2"),
                    (DeadLetterHeaders::FAILED_AT, "1800000000123"),
                    (DeadLetterHeaders::EXCEPTION_CLASS, "HandlerError"),
                    (DeadLetterHeaders::EXCEPTION_MESSAGE, "The order is invalid"),
                    (DeadLetterHeaders::EXCEPTION_CODE, "422"),
                ]
    });

    let published = kafka.published_messages();
    assert_eq!(published.len(), 1);
    let dead_letter = &published[0];
    assert_eq!(dead_letter.topic_name(), Some("orders-dlq"));
    assert_eq!(dead_letter.key_str(), Some("order-1"));
    assert_eq!(dead_letter.body(), &json!({ "fail": true }));
    assert_eq!(dead_letter.message_id(), Some("message-7"));
    events.assert_dispatched_where::<MessageSentToDlq>(|event| &event.headers == dead_letter.headers());
    // Like the real dead letter queue producer, the dead letter is published without the publishing events.
    events
        .assert_not_dispatched::<PublishingMessage>()
        .assert_not_dispatched::<MessagePublished>();
}

#[laravel::test(app = with_a_transactional_default_connection)]
async fn faked_consumers_on_transactional_connections_record_their_dead_letters(_app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([failing_order(3), order(4)]);

    kafka::consumer(["orders"])
        .with_handler(fail_marked_orders)
        .with_dlq_topic("failed-orders")
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    kafka
        .assert_published_times(1)
        .assert_published_on_where("failed-orders", |message| {
            message.key_str() == Some("order-1") && message.header(DeadLetterHeaders::ORIGINAL_OFFSET) == Some("3")
        });
}

fn with_a_message_id_key() -> Application {
    common::configure()
        .with_env("KAFKA_MESSAGE_ID_KEY", "x-message-id")
        .create()
}

#[laravel::test(app = with_a_message_id_key)]
async fn faked_messages_keep_the_id_they_are_given_through_retries_and_the_dead_letter_queue() {
    let events = laravel::event::fake();
    // The fake may be created before the consumer, the id uses the key of the application.
    let kafka = kafka::fake();
    kafka.should_receive_message(failing_order(3));

    let ids = Arc::new(Mutex::new(Vec::new()));
    let recorded = ids.clone();
    kafka::consumer(["orders"])
        .with_handler(move |message: ConsumerMessage| {
            let recorded = recorded.clone();
            async move {
                recorded
                    .lock()
                    .unwrap()
                    .push(message.message_identifier("x-message-id")?.to_owned());
                fail_marked_orders(message).await
            }
        })
        .retry_failed_messages(1, Duration::ZERO)
        .with_dlq()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    let ids = ids.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1]);
    events.assert_dispatched_where::<MessageSentToDlq>(|event| event.message_identifier() == ids[0]);
    kafka.assert_published_on_where("orders-dlq", |message| {
        message.message_id_key() == "x-message-id" && message.message_id() == Some(ids[0].as_str())
    });
}

#[laravel::test(app = common::create)]
async fn consumers_stopped_by_their_handler_report_the_requested_reason() {
    let events = laravel::event::fake();
    let kafka = kafka::fake();
    kafka.should_receive_messages([order(1), order(2)]);

    kafka::consumer(["orders"])
        .with_handler(|_message: ConsumerMessage, consumer: Consumer| async move {
            consumer.stop_consuming();
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    events
        .assert_dispatched_times::<MessageConsumed>(1)
        .assert_dispatched_where::<ConsumerStopped>(|event| event.reason == StopReason::Requested);

    let kafka = kafka::fake();
    kafka.should_receive_messages([order(1), order(2), order(3)]);

    kafka::consumer(["orders"])
        .stop_after_messages(2)
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    events.assert_dispatched_where::<ConsumerStopped>(|event| event.reason == StopReason::MessageLimit);
}

#[laravel::test(app = common::create)]
async fn restart_signals_are_stored_for_every_consumer_or_by_name() {
    let store = CacheRestartSignalStore;

    store.signal_restart(None, 100).await.unwrap();
    store.signal_restart(Some("orders"), 200).await.unwrap();

    assert_eq!(store.last_restart_of("orders").await.unwrap(), 200);
    assert_eq!(store.last_restart_of("payments").await.unwrap(), 100);

    let named: Option<i64> = laravel::cache::get(&laravel_kafka::restart::restart_cache_key(Some("orders")))
        .await
        .unwrap();
    assert_eq!(named, Some(200));
}

static CONFIGURED_MIDDLEWARE: AtomicUsize = AtomicUsize::new(0);

/// A consumer struct using every hook: `handle`, `failed` returning `()`, and `configure`.
pub struct TrackOrders;

#[consumer(
    name = "tracked_orders",
    topics = ["orders"],
    connection = "analytics",
    group = "tracking",
    dlq = "orders-tracking-dlq",
    tries = 3,
    backoff = 1.seconds()
)]
impl TrackOrders {
    async fn handle(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
        orders.store(&message);
        Ok(())
    }

    async fn failed(_message: &ConsumerMessage, _error: &HandlerError) {}

    fn should_skip_failed_message(_error: &HandlerError) -> bool {
        true
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder
            .with_auto_commit(false)
            .with_middleware(|message: ConsumerMessage, next: Next| async move {
                CONFIGURED_MIDDLEWARE.fetch_add(1, Ordering::SeqCst);
                next.run(message).await
            })
    }
}

#[laravel::test(app = common::create)]
async fn consumer_for_builds_a_registered_consumer_with_its_options(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([order(1), order(2)]);
    let calls = CONFIGURED_MIDDLEWARE.load(Ordering::SeqCst);

    let consumer = kafka::consumer_for("tracked_orders").unwrap().build().unwrap();

    assert_eq!(consumer.name(), "tracked_orders");
    assert_eq!(consumer.connection_name(), "analytics");
    assert_eq!(consumer.group_id(), Some("tracking"));
    assert_eq!(consumer.topics(), ["orders"]);
    assert_eq!(consumer.config().dlq(), Some("orders-tracking-dlq"));
    assert_eq!(
        consumer.config().failed_message_retries(),
        2,
        "tries counts the first attempt"
    );
    assert_eq!(
        consumer.config().failed_message_retry_backoff().durations(),
        [Duration::from_secs(1)]
    );
    assert!(!consumer.config().is_auto_commit(), "configure enabled manual commits");

    consumer.consume().await.unwrap();

    assert_eq!(app.resolve::<Orders>().await.ids(), vec![1, 2]);
    assert_eq!(CONFIGURED_MIDDLEWARE.load(Ordering::SeqCst), calls + 2);
}

#[laravel::test(app = common::create)]
async fn consumer_for_fails_for_a_consumer_that_is_not_registered() {
    let error = kafka::consumer_for("refunds").err().expect("refunds is not registered");

    assert_eq!(error.to_string(), "The consumer [refunds] is not registered.");
}

#[laravel::test(app = common::create)]
async fn the_consume_command_stops_after_the_given_number_of_messages(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([order(1), order(2), order(3)]);

    app.command("kafka:consume store_order --max-messages=2")
        .await
        .assert_successful();

    assert_eq!(app.resolve::<Orders>().await.ids(), vec![1, 2]);
}

static GLOBAL_MIDDLEWARE: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Records the topic of every message it lets through, before the consumer's own middlewares.
struct RecordTopics;

#[async_trait]
impl Middleware for RecordTopics {
    async fn handle(&self, message: ConsumerMessage, next: Next) -> laravel_kafka::HandlerResult {
        GLOBAL_MIDDLEWARE
            .lock()
            .unwrap()
            .push(format!("global:{}", message.topic_name()));

        next.run(message).await
    }
}

fn with_global_middleware() -> Application {
    common::configure_with(
        common::provider()
            .consumer_middleware(RecordTopics)
            .configure_consumers_using(|builder| builder.with_option("fetch.min.bytes", 1)),
    )
    .create()
}

#[laravel::test(app = with_global_middleware)]
async fn global_middlewares_and_configuration_apply_to_every_consumer(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([ConsumerMessage::new("audits").with_body(json!({ "id": 1 }))]);

    kafka::consumer(["audits"])
        .with_middleware(|message: ConsumerMessage, next: Next| async move {
            GLOBAL_MIDDLEWARE.lock().unwrap().push("own:audits".to_owned());
            next.run(message).await
        })
        .with_handler(|_message: ConsumerMessage| async {})
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    let consumer = kafka::consumer_for("store_order").unwrap().build().unwrap();
    assert_eq!(
        consumer
            .config()
            .consumer_options()
            .get("fetch.min.bytes")
            .map(String::as_str),
        Some("1")
    );

    let kafka = kafka::fake();
    kafka.should_receive_messages([order(7)]);
    app.command("kafka:consume store_order").await.assert_successful();

    let recorded = GLOBAL_MIDDLEWARE.lock().unwrap().clone();
    assert_eq!(recorded, ["global:audits", "own:audits", "global:orders"]);
}

#[laravel::test(app = common::create)]
async fn the_restart_command_restarts_the_named_consumers(app: Application) {
    app.command("kafka:restart store_order payments")
        .await
        .assert_successful()
        .assert_error_output_contains("Kafka consumers restart signal sent to: store_order, payments.");

    assert!(CacheRestartSignalStore.last_restart(Some("store_order")).await.unwrap() > 0);
    assert!(CacheRestartSignalStore.last_restart(Some("payments")).await.unwrap() > 0);
    assert_eq!(CacheRestartSignalStore.last_restart(None).await.unwrap(), 0);
}

static RECEIPT_ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

#[consumer(topics = ["invoices"], queued, tries = 4, backoff = [1.seconds(), 5.seconds()])]
pub async fn send_invoice(_message: ConsumerMessage) -> laravel::Result<()> {
    RECEIPT_ATTEMPTS.fetch_add(1, Ordering::SeqCst);
    Err(HandlerError::msg("The invoice could not be sent").into())
}

#[laravel::test(app = common::create)]
async fn queued_consumers_wait_the_backoff_of_each_retry(app: Application) {
    let failing = || HandleMessage {
        consumer: "send_invoice".into(),
        message: ConsumerMessage::new("invoices").with_body(json!({ "id": 1 })),
    };

    app.job(failing()).attempt(1).await.assert_released_after(1.seconds());
    app.job(failing()).attempt(2).await.assert_released_after(5.seconds());
    app.job(failing()).attempt(3).await.assert_released_after(5.seconds());
    app.job(failing()).attempt(4).await.assert_failed();
}

#[laravel::test]
async fn an_invalid_security_protocol_stops_the_application_from_starting() {
    let error = common::configure()
        .with_env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXTT")
        .try_create()
        .expect_err("the application should not start")
        .to_string();

    assert!(error.contains("KAFKA_SECURITY_PROTOCOL"), "{error}");
}

/// An order that can't be checked out, caused by an `InvalidOrder`.
#[derive(Debug)]
struct CheckoutFailed(InvalidOrder);

impl std::fmt::Display for CheckoutFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The order can't be checked out")
    }
}

impl std::error::Error for CheckoutFailed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// Checks out orders, failing the ones marked as failing with `InvalidOrder`, or with a
/// `CheckoutFailed` caused by it when the order asks for it.
async fn check_out(message: ConsumerMessage) -> laravel::Result<()> {
    match (message.body()["fail"] == true, message.body()["explain"] == true) {
        (true, true) => Err(CheckoutFailed(InvalidOrder).into()),
        (true, false) => Err(InvalidOrder.into()),
        _ => Ok(()),
    }
}

/// Stops on the first order that fails.
pub struct CheckOutOrders;

#[consumer(name = "check_out_orders", topics = ["orders"], group = "orders")]
impl CheckOutOrders {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        check_out(message).await
    }
}

/// Retries a failed order once, then skips it.
pub struct SkipInvalidOrders;

#[consumer(name = "skip_invalid_orders", topics = ["orders"], group = "orders", tries = 2, backoff = 0.seconds())]
impl SkipInvalidOrders {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        check_out(message).await
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.skip_failed_messages()
    }
}

/// Sends a failed order to the dead letter queue.
pub struct QueueInvalidOrders;

#[consumer(name = "queue_invalid_orders", topics = ["orders"], group = "orders")]
impl QueueInvalidOrders {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        check_out(message).await
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.with_dlq_topic("orders-dlq")
    }
}

/// The errors `should_skip_failed_message` received, with the attempts the handler made by then.
static SKIP_DECISIONS: Mutex<Vec<(String, Vec<u32>)>> = Mutex::new(Vec::new());
static SKIP_ATTEMPTS: Mutex<Vec<u32>> = Mutex::new(Vec::new());

/// Tries each order three times, then skips the invalid ones and stops on the others.
pub struct SkipOnlyInvalidOrders;

#[consumer(name = "skip_only_invalid_orders", topics = ["orders"], group = "orders", tries = 3)]
impl SkipOnlyInvalidOrders {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        SKIP_ATTEMPTS.lock().unwrap().push(message.attempts());
        check_out(message).await
    }

    fn should_skip_failed_message(error: &HandlerError) -> bool {
        let attempts = SKIP_ATTEMPTS.lock().unwrap().clone();
        SKIP_DECISIONS.lock().unwrap().push((error.message(), attempts));

        error.is::<InvalidOrder>()
    }
}

static DLQ_SKIP_ASKED: AtomicUsize = AtomicUsize::new(0);

/// Sends failed orders to the dead letter queue, so it is never asked whether to skip them.
pub struct QueueFailedOrders;

#[consumer(name = "queue_failed_orders", topics = ["orders"], group = "orders", dlq = "orders-failed")]
impl QueueFailedOrders {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        check_out(message).await
    }

    fn should_skip_failed_message(_error: &HandlerError) -> bool {
        DLQ_SKIP_ASKED.fetch_add(1, Ordering::SeqCst);
        false
    }
}

/// Names its dead letter queue after its first topic, and retries like `configure` says.
pub struct ConfigureFailedOrders;

#[consumer(name = "configure_failed_orders", topics = ["orders"], tries = 4, backoff = 2.seconds())]
impl ConfigureFailedOrders {
    async fn handle(message: ConsumerMessage) -> laravel::Result<()> {
        check_out(message).await
    }

    fn configure(builder: ConsumerBuilder) -> ConsumerBuilder {
        builder.with_dlq().retry_failed_messages(1, Duration::from_millis(250))
    }
}

#[laravel::test(app = common::create)]
async fn the_consumer_struct_decides_which_failed_messages_are_skipped_once_after_the_last_try(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([failing_order(0), order_at(1)]);

    let consumer = kafka::consumer_for("skip_only_invalid_orders")
        .unwrap()
        .build()
        .unwrap();
    assert_eq!(consumer.config().failed_message_retries(), 2);

    app.command("kafka:consume skip_only_invalid_orders")
        .await
        .assert_successful();

    assert_eq!(
        *SKIP_ATTEMPTS.lock().unwrap(),
        [1, 2, 3, 1],
        "the last try is the third attempt"
    );
    assert_eq!(
        *SKIP_DECISIONS.lock().unwrap(),
        [("The order is invalid".to_owned(), vec![1, 2, 3])],
        "it is asked once, after the third try, with the last error"
    );

    // An order failing with another error is not skipped, so it stops the consumer.
    let kafka = kafka::fake();
    kafka.should_receive_messages([
        failing_order(2).with_body(json!({ "fail": true, "explain": true })),
        order_at(3),
    ]);

    app.command("kafka:consume skip_only_invalid_orders")
        .await
        .assert_exit_code(1);

    assert_eq!(
        *SKIP_ATTEMPTS.lock().unwrap(),
        [1, 2, 3, 1, 1, 2, 3],
        "the next order isn't handled"
    );
    assert_eq!(SKIP_DECISIONS.lock().unwrap().len(), 2);
}

#[laravel::test(app = common::create)]
async fn the_consumer_struct_is_not_asked_whether_to_skip_messages_sent_to_the_dead_letter_queue(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([failing_order(0)]);

    app.command("kafka:consume queue_failed_orders --max-messages=1")
        .await
        .assert_successful();

    assert_eq!(DLQ_SKIP_ASKED.load(Ordering::SeqCst), 0);
}

#[laravel::test(app = common::create)]
async fn consumers_try_each_message_once_and_have_no_dead_letter_queue_by_default() {
    let consumer = kafka::consumer_for("check_out_orders").unwrap().build().unwrap();

    assert_eq!(consumer.config().failed_message_retries(), 0);
    assert_eq!(consumer.config().dlq(), None);
}

#[laravel::test(app = common::create)]
async fn the_configure_function_replaces_the_options_of_the_consumer_struct() {
    let consumer = kafka::consumer_for("configure_failed_orders").unwrap().build().unwrap();

    assert_eq!(
        consumer.config().dlq(),
        Some("orders-dlq"),
        "with_dlq() names it after the first topic"
    );
    assert_eq!(consumer.config().failed_message_retries(), 1);
    assert_eq!(
        consumer.config().failed_message_retry_backoff().durations(),
        [Duration::from_millis(250)]
    );
}

/// The output of a command, with the run time of each message replaced by `<time>`.
fn without_run_times(output: &str) -> String {
    output
        .lines()
        .map(|line| match line.rsplit_once("  ") {
            Some((start, time)) if time.ends_with('s') && time.starts_with(|c: char| c.is_ascii_digit()) => {
                format!("{start}  <time>")
            }
            _ => line.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn order_at(offset: i64) -> ConsumerMessage {
    order(offset).with_offset(offset)
}

#[laravel::test(app = common::create)]
async fn the_consume_command_writes_a_line_for_each_message_and_why_the_consumer_stopped(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([order_at(0), order_at(1)]);

    let result = app.command("kafka:consume store_order").await;

    result.assert_successful();
    assert_eq!(result.output(), "");
    assert_eq!(
        without_run_times(result.error_output()),
        "Consuming `orders` on the `default` connection as the `orders` group. Press Ctrl+C to stop.\n\
         orders-0@0 DONE  <time>\n\
         orders-0@1 DONE  <time>\n\
         Consumer stopped. No messages left."
    );
}

#[laravel::test(app = common::create)]
async fn the_consume_command_writes_the_retries_and_the_skipped_messages(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([failing_order(0), order_at(1)]);

    let result = app.command("kafka:consume skip_invalid_orders").await;

    result.assert_successful();
    assert_eq!(
        without_run_times(result.error_output()),
        "Consuming `orders` on the `default` connection as the `orders` group. Press Ctrl+C to stop.\n\
         orders-0@0 RETRY  <time>\n\
         orders-0@0 SKIPPED  <time>\n\
         orders-0@1 DONE  <time>\n\
         Consumer stopped. No messages left."
    );
}

#[laravel::test(app = common::create)]
async fn the_consume_command_writes_the_messages_sent_to_the_dead_letter_queue(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([failing_order(0)]);

    let result = app.command("kafka:consume queue_invalid_orders --max-messages=1").await;

    result.assert_successful();
    assert_eq!(
        without_run_times(result.error_output()),
        "Consuming `orders` on the `default` connection as the `orders` group. Press Ctrl+C to stop.\n\
         orders-0@0 DLQ  <time>\n\
         Consumer stopped. Maximum messages reached."
    );
}

#[laravel::test]
async fn the_consume_command_fails_with_the_error_when_a_failed_message_stops_the_consumer() {
    let (app, reports) = reporting_application(false);
    let kafka = app.scope(async || kafka::fake()).await;
    kafka.should_receive_messages([order_at(0), failing_order(1), order_at(2)]);

    let result = app.command("kafka:consume check_out_orders").await;

    result.assert_exit_code(1);
    assert_eq!(result.output(), "");
    assert_eq!(
        without_run_times(result.error_output()),
        "Consuming `orders` on the `default` connection as the `orders` group. Press Ctrl+C to stop.\n\
         orders-0@0 DONE  <time>\n\
         orders-0@1 FAIL  <time>\n\
         Consumer stopped. Consuming failed.\n\
         Stopped consuming after the message at offset [1] of topic [orders] partition [0] failed, and its offset was not committed\n\
         Caused by: The order is invalid"
    );

    // The consumer reported the failure, so the command does not report it again.
    let reports = reports.lock().unwrap();
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert!(reports[0].is::<InvalidOrder>(), "{:?}", reports[0]);
}

#[laravel::test]
async fn the_consume_command_writes_every_cause_of_the_error_when_verbose() {
    let (app, _reports) = reporting_application(false);
    let explained = || failing_order(0).with_body(json!({ "fail": true, "explain": true }));
    let kafka = app.scope(async || kafka::fake()).await;
    kafka.should_receive_messages([explained()]);

    let result = app.command("kafka:consume check_out_orders").await;

    result.assert_exit_code(1);
    assert!(
        result.error_output().trim_end().ends_with(
            "Stopped consuming after the message at offset [0] of topic [orders] partition [0] failed, and its offset was not committed\n\
             Caused by: The order can't be checked out"
        ),
        "{}",
        result.error_output()
    );

    let kafka = app.scope(async || kafka::fake()).await;
    kafka.should_receive_messages([explained()]);

    let result = app.command("kafka:consume check_out_orders -v").await;

    result.assert_exit_code(1);
    assert!(
        result.error_output().trim_end().ends_with(
            "Stopped consuming after the message at offset [0] of topic [orders] partition [0] failed, and its offset was not committed\n\
             Caused by: The order can't be checked out\n\
             Caused by: The order is invalid"
        ),
        "{}",
        result.error_output()
    );
}

#[laravel::test]
async fn the_consume_command_reports_the_stop_when_the_application_does_not_report_the_failure() {
    let (app, reports) = reporting_application(true);
    let kafka = app.scope(async || kafka::fake()).await;
    kafka.should_receive_messages([failing_order(0)]);

    let result = app.command("kafka:consume check_out_orders").await;

    // The stop is returned, so the console writes it with its causes, and reports it.
    result.assert_exit_code(1);
    assert_eq!(
        without_run_times(result.error_output()),
        "Consuming `orders` on the `default` connection as the `orders` group. Press Ctrl+C to stop.\n\
         orders-0@0 FAIL  <time>\n\
         Consumer stopped. Consuming failed.\n\
         Stopped consuming after the message at offset [0] of topic [orders] partition [0] failed, and its offset was not committed: The order is invalid"
    );

    let reports = reports.lock().unwrap();
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert!(
        matches!(
            reports[0].downcast_ref::<laravel_kafka::Error>(),
            Some(laravel_kafka::Error::StoppedOnFailure { reported: false, .. })
        ),
        "{:?}",
        reports[0]
    );
}

#[laravel::test(app = common::create)]
async fn the_consume_command_writes_each_message_once_when_it_runs_several_times(app: Application) {
    // Each run gets a new fake, with one message.
    for _ in 0..2 {
        let kafka = kafka::fake();
        kafka.should_receive_messages([order_at(0)]);

        let result = app.command("kafka:consume store_order").await;

        assert_eq!(
            without_run_times(result.error_output()),
            "Consuming `orders` on the `default` connection as the `orders` group. Press Ctrl+C to stop.\n\
             orders-0@0 DONE  <time>\n\
             Consumer stopped. No messages left."
        );
    }
}

/// Runs another consumer for each order, which receives the same faked messages.
#[consumer(topics = ["orders"], group = "orders")]
pub async fn run_nested_consumer(_message: ConsumerMessage) -> laravel::Result<()> {
    kafka::consumer(["orders"])
        .with_handler(|_message: ConsumerMessage| async { laravel::Result::Ok(()) })
        .build()?
        .consume()
        .await?;

    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_consume_command_writes_only_the_messages_of_its_consumer(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([order_at(0)]);

    let result = app.command("kafka:consume run_nested_consumer").await;

    // The consumer the handler runs dispatches the same events, which are left out.
    result.assert_successful();
    assert_eq!(
        without_run_times(result.error_output()),
        "Consuming `orders` on the `default` connection as the `orders` group. Press Ctrl+C to stop.\n\
         orders-0@0 DONE  <time>\n\
         Consumer stopped. No messages left."
    );
}

#[laravel::test(app = common::create)]
async fn the_consume_command_writes_nothing_when_quiet(app: Application) {
    let kafka = kafka::fake();
    kafka.should_receive_messages([order_at(0)]);

    app.command("kafka:consume store_order -q")
        .await
        .assert_successful()
        .assert_no_output();
}

#[laravel::test]
async fn the_consume_command_requires_limits_of_whole_numbers_of_at_least_one() {
    let (app, reports) = reporting_application(false);

    app.scope(async || {
        let kafka = kafka::fake();
        kafka.should_receive_messages([order(1), order(2)]);

        for (option, value) in [
            ("--max-messages", "0"),
            ("--max-messages", "-1"),
            ("--max-messages", "abc"),
            ("--max-messages", "2abc"),
            ("--max-messages", ""),
            ("--max-time", "0"),
            ("--max-time", "1.5"),
        ] {
            app.command(&format!("kafka:consume store_order {option}={value}"))
                .await
                .assert_exit_code(2)
                .assert_error_output_contains(&format!("invalid value `{value}` for `{option}`"))
                .assert_error_output_contains("must be a whole number of at least 1");
        }

        assert!(app.resolve::<Orders>().await.ids().is_empty());
        assert!(reports.lock().unwrap().is_empty(), "{:?}", reports.lock().unwrap());

        app.command("kafka:consume store_order --max-messages=1 --max-time=60")
            .await
            .assert_successful();

        assert_eq!(app.resolve::<Orders>().await.ids(), vec![1]);
    })
    .await;
}
