//! Tests of the integration with a Laravel application: the service provider, the commands,
//! handlers injecting services, and fakes scoped to the application.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use laravel::Application;
use laravel::config::Env;
use laravel::console::Signal;
use laravel::container::Inject;
use laravel::testing::MakesConsoleRequests;
use laravel_kafka::rdkafka::mocking::MockCluster;
use laravel_kafka::rdkafka::producer::DefaultProducerContext;
use laravel_kafka::restart::{RESTART_CACHE_KEY, RestartSignalStore};
use laravel_kafka::serializers::MessageDeserializer;
use laravel_kafka::{
    CacheRestartSignalStore, Conditionable, Consumer, ConsumerMessage, Factory, HandlerError, Kafka, KafkaConfig,
    KafkaServiceProvider, Message,
};
use serde_json::json;

/// Records the ids of the orders it stores.
#[derive(Default)]
struct Orders(Mutex<Vec<i64>>);

impl Orders {
    fn store(&self, message: &ConsumerMessage) {
        self.0.lock().unwrap().push(message.body()["id"].as_i64().unwrap());
    }

    fn ids(&self) -> Vec<i64> {
        self.0.lock().unwrap().clone()
    }
}

async fn store_order(message: ConsumerMessage, orders: Inject<Orders>) -> laravel::Result<()> {
    orders.store(&message);
    Ok(())
}

fn application(env: impl IntoIterator<Item = (&'static str, String)>) -> Application {
    let env: Vec<(&str, String)> = env.into_iter().collect();

    Application::configure()
        .replace_env(Env::from_iter(env))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new().consumer("orders", store_order));
        })
        .with_services(|services| {
            services.instance(Orders::default());
        })
        .create()
}

fn order(id: i64) -> ConsumerMessage {
    ConsumerMessage::new("orders").with_body(json!({ "id": id }))
}

#[tokio::test]
async fn the_configuration_is_read_from_the_application_environment() {
    let app = application([
        ("KAFKA_BROKERS", "kafka-1:9092".to_owned()),
        ("KAFKA_CONSUMER_GROUP_ID", "orders".to_owned()),
        ("KAFKA_AUTO_COMMIT", "false".to_owned()),
    ]);

    let config = app.config().section::<KafkaConfig>();
    assert_eq!(config.brokers, "kafka-1:9092");
    assert_eq!(config.consumer_group_id, "orders");
    assert!(!config.auto_commit);

    let brokers = app.scope(async || Kafka::config().brokers).await;
    assert_eq!(brokers, "kafka-1:9092");

    assert_eq!(app.resolve::<Factory>().await.config().brokers, "kafka-1:9092");
}

#[tokio::test]
async fn the_application_configuration_can_replace_the_environment() {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_config(|config, _env| {
            config.section_mut::<KafkaConfig>().brokers = "kafka-2:9092".into();
        })
        .create();

    assert_eq!(app.scope(async || Kafka::config().brokers).await, "kafka-2:9092");
}

#[tokio::test]
async fn fakes_belong_to_the_application() {
    let app = application([]);
    let other = application([]);

    let fake = app.scope(async || Kafka::fake()).await;

    app.scope(async || {
        Kafka::publish()
            .on_topic("orders")
            .with_body_key("id", 1)
            .send()
            .await
            .unwrap();
    })
    .await;

    fake.assert_published_on_times("orders", 1);

    // The fake belongs to the application, not to the thread or to other applications.
    let faked = |app: &Application| {
        let app = app.clone();
        async move {
            app.scope(async || {
                std::panic::catch_unwind(|| Kafka::assert_nothing_published()).is_ok()
                    || std::panic::catch_unwind(|| Kafka::assert_published()).is_ok()
            })
            .await
        }
    };

    assert!(faked(&app).await);
    assert!(!faked(&other).await);
    assert!(std::panic::catch_unwind(|| Kafka::assert_published()).is_err());

    app.scope(async || Kafka::restore()).await;
    assert!(!faked(&app).await);
}

#[tokio::test]
async fn handlers_receive_services_from_the_container() {
    let app = application([]);

    app.scope(async || {
        Kafka::fake().should_receive_messages([order(1), order(2)]);

        Kafka::consumer(["orders"])
            .with_handler(store_order)
            .build()
            .unwrap()
            .consume()
            .await
            .unwrap();
    })
    .await;

    assert_eq!(app.resolve::<Orders>().await.ids(), vec![1, 2]);
}

#[tokio::test]
async fn handlers_receive_the_consumer_and_config_sections() {
    let app = application([("KAFKA_BROKERS", "kafka-3:9092".to_owned())]);
    let brokers = Arc::new(Mutex::new(Vec::new()));

    let seen = brokers.clone();
    app.scope(async || {
        Kafka::fake().should_receive_messages([order(1), order(2)]);

        Kafka::consumer(["orders"])
            .with_handler(
                move |_message: ConsumerMessage, config: laravel::config::Section<KafkaConfig>, consumer: Consumer| {
                    let seen = seen.clone();
                    async move {
                        seen.lock().unwrap().push(config.brokers.clone());
                        consumer.stop_consuming();
                    }
                },
            )
            .build()
            .unwrap()
            .consume()
            .await
            .unwrap();
    })
    .await;

    assert_eq!(*brokers.lock().unwrap(), vec!["kafka-3:9092".to_owned()]);
}

#[tokio::test]
async fn injecting_services_outside_an_application_fails_the_message() {
    let fake = Kafka::fake();
    fake.should_receive_message(order(1));

    let error = Kafka::consumer(["orders"])
        .with_handler(store_order)
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    Kafka::restore();

    assert!(
        error.to_string().contains("must run inside a Laravel application"),
        "{error}"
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

#[tokio::test]
async fn handler_errors_keep_their_code_and_type_through_laravel_errors() {
    let app = application([]);

    let error = app
        .scope(async || {
            Kafka::fake().should_receive_message(order(1));

            Kafka::consumer(["orders"])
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
                .unwrap_err()
        })
        .await;

    let laravel_kafka::Error::Handler(error) = error else {
        panic!("expected a handler error, got {error:?}");
    };

    assert_eq!(error.code(), 422);
    assert_eq!(error.context().get("order_id").map(String::as_str), Some("1"));
    assert_eq!(error.message(), "The order is invalid");

    let error = app
        .scope(async || {
            Kafka::fake().should_receive_message(order(1));

            Kafka::consumer(["orders"])
                .with_handler(|_message: ConsumerMessage| async { Err(Permanent.into()) })
                .build()
                .unwrap()
                .consume()
                .await
                .unwrap_err()
        })
        .await;

    let laravel_kafka::Error::Handler(error) = error else {
        panic!("expected a handler error, got {error:?}");
    };

    assert!(error.is::<Permanent>());
    assert!(error.type_name().ends_with("Permanent"), "{}", error.type_name());
}

static MEMO_CALLS: AtomicUsize = AtomicUsize::new(0);

#[tokio::test]
async fn each_message_gets_a_fresh_context_with_the_application() {
    let app = application([]);
    let memos = Arc::new(Mutex::new(Vec::new()));

    let consume = |with_application: bool| {
        let memos = memos.clone();
        let app = app.clone();

        async move {
            memos.lock().unwrap().clear();
            let shared = memos.clone();

            app.clone()
                .scope(async move || {
                    Kafka::fake().should_receive_messages([order(1), order(2)]);

                    let recorded = memos.clone();
                    Kafka::consumer(["orders"])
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
                })
                .await;

            shared.lock().unwrap().clone()
        }
    };

    let shared = consume(false).await;
    assert_eq!(shared[0], shared[1], "messages share the context that consumes them");

    let fresh = consume(true).await;
    assert_ne!(fresh[0], fresh[1], "each message has a context of its own");
}

#[tokio::test]
async fn the_consume_command_runs_the_registered_consumer() {
    let app = application([]);
    app.scope(async || Kafka::fake().should_receive_messages([order(1), order(2)]))
        .await;

    app.command("kafka:consume --topics=orders --consumer=orders --groupId=orders")
        .await
        .assert_successful();

    assert_eq!(app.resolve::<Orders>().await.ids(), vec![1, 2]);
}

#[tokio::test]
async fn the_consume_command_requires_a_registered_consumer_and_topics() {
    let app = application([]);

    app.command("kafka:consume --topics=orders")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("The [--consumer] option is required.");

    app.command("kafka:consume --consumer=orders")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("The [--topics] option is required.");

    app.command("kafka:consume --topics=orders --consumer=payments")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("The consumer [payments] is not registered.");

    app.command("kafka:consume --topics=orders --consumer=orders --deserializer=avro")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("The deserializer [avro] is not registered.");
}

#[tokio::test]
async fn the_restart_command_stores_the_signal_in_the_cache() {
    let app = application([]);

    let before: Option<i64> = app
        .scope(async || laravel::cache::get(RESTART_CACHE_KEY).await.unwrap())
        .await;
    assert_eq!(before, None);

    app.command("kafka:restart-consumers")
        .await
        .assert_successful()
        .assert_error_output_contains("Kafka consumers restart signal sent.");

    let after = app
        .scope(async || CacheRestartSignalStore.last_restart().await.unwrap())
        .await;
    assert!(after > 0);
}

struct Cluster {
    cluster: MockCluster<'static, DefaultProducerContext>,
}

impl Cluster {
    fn new() -> Self {
        Self {
            cluster: MockCluster::new(1).expect("the mock cluster could not be created"),
        }
    }

    fn topic(&self) -> String {
        let topic = format!(
            "topic-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        self.cluster.create_topic(&topic, 1, 1).unwrap();
        topic
    }

    fn env(&self) -> Vec<(&'static str, String)> {
        vec![
            ("KAFKA_BROKERS", self.cluster.bootstrap_servers()),
            ("KAFKA_OFFSET_RESET", "earliest".to_owned()),
            ("KAFKA_COMPRESSION_TYPE", "none".to_owned()),
            ("KAFKA_CONSUMER_DEFAULT_TIMEOUT", "500".to_owned()),
        ]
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

#[tokio::test]
async fn the_application_replaces_the_services_kafka_uses() {
    let cluster = Cluster::new();
    let topic = cluster.topic();
    let env = cluster.env();
    let headers = Arc::new(Mutex::new(Vec::new()));

    let app = Application::configure()
        .replace_env(Env::from_iter(env))
        .with_providers(|providers| {
            providers.add(KafkaServiceProvider::new());
        })
        .with_services(|services| {
            services.instance_as(Arc::new(MarkingDeserializer) as Arc<dyn MessageDeserializer>);
        })
        .create();

    let seen = headers.clone();
    app.scope(async || {
        Kafka::publish()
            .on_topic(&topic)
            .with_message(Message::new().with_body_key("id", 1))
            .send()
            .await
            .unwrap();

        Kafka::consumer([topic.as_str()])
            .with_consumer_group_id("services")
            .with_max_messages(1)
            .with_max_time(20)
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

#[tokio::test]
async fn the_consume_command_stops_on_a_shutdown_signal() {
    let cluster = Cluster::new();
    let topic = cluster.topic();
    let app = application(cluster.env());

    let result = tokio::time::timeout(
        Duration::from_secs(30),
        app.command(&format!(
            "kafka:consume --topics={topic} --consumer=orders --groupId=signals"
        ))
        .sends_signal(Signal::Interrupt)
        .into_future(),
    )
    .await
    .expect("the consumer did not stop on the signal");

    result.assert_successful();
}

#[tokio::test]
async fn consumers_stop_when_the_restart_signal_changes() {
    let cluster = Cluster::new();
    let topic = cluster.topic();
    let app = application(cluster.env());

    let stopped = app
        .scope(async || {
            let consumer = Kafka::consumer([topic.as_str()])
                .with_consumer_group_id("restarts")
                .with_handler(|_message: ConsumerMessage| async {})
                .without_signal_handling()
                .build()
                .unwrap();

            let signal = async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                Kafka::factory()
                    .restart_signal_store()
                    .signal_restart(i64::MAX)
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

#[tokio::test]
async fn fakes_dispatch_the_package_events() {
    use laravel_kafka::events::{MessageConsumed, MessagePublished, PublishingMessage, StartedConsumingMessage};

    let app = application([]);

    app.scope(async || {
        let events = laravel::event::fake();
        Kafka::fake().should_receive_message(order(1));

        Kafka::publish()
            .on_topic("orders")
            .with_body_key("id", 1)
            .send()
            .await
            .unwrap();
        Kafka::consumer(["orders"])
            .with_handler(|_message: ConsumerMessage| async {})
            .build()
            .unwrap()
            .consume()
            .await
            .unwrap();

        events
            .assert_dispatched_times::<PublishingMessage>(1)
            .assert_dispatched_times::<MessagePublished>(1)
            .assert_dispatched_times::<StartedConsumingMessage>(1)
            .assert_dispatched_where::<MessageConsumed>(|event| event.message.body()["id"] == 1);
    })
    .await;
}
