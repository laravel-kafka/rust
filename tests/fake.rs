//! Tests of the fakes, which do not need a Kafka cluster.

mod logs;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use laravel_kafka::{self as kafka, ConnectionConfig, DeadLetterHeaders, Error, Factory, prelude::*};
use serde_json::json;

#[tokio::test]
async fn published_messages_are_recorded() {
    let fake = kafka::fake();

    kafka::publish("orders")
        .with_key("order-1")
        .with_header("x-source", "checkout")
        .with_body(json!({"id": 1}))
        .send()
        .await
        .unwrap();

    fake.assert_published();
    fake.assert_published_times(1);
    fake.assert_published_on("orders");
    fake.assert_published_on_times("orders", 1);
    fake.assert_published_on_times("payments", 0);
    fake.assert_nothing_published_on("payments");
    fake.assert_not_published_where(|message| message.body()["id"] == 2);
    fake.assert_not_published_message(&Message::new().with_key("order-2"));
    fake.assert_published_where(|message| message.key_str() == Some("order-1"));
    fake.assert_published_on_where("orders", |message| message.body()["id"] == 1);
    fake.assert_published_message(
        &Message::new()
            .with_key("order-1")
            .with_header("x-source", "checkout")
            .with_body(json!({"id": 1})),
    );

    let published = fake.published_messages();
    assert_eq!(published[0].topic_name(), Some("orders"));
}

#[tokio::test]
async fn nothing_is_published_until_a_message_is_sent() {
    let fake = kafka::fake();

    let _pending = kafka::publish("orders").with_body(json!({"id": 1}));

    fake.assert_nothing_published();
}

#[tokio::test]
#[should_panic(expected = "The expected message was not published on the [payments] topic.")]
async fn assert_published_on_fails_for_other_topics() {
    let fake = kafka::fake();

    kafka::publish("orders").send().await.unwrap();

    fake.assert_published_on("payments");
}

#[tokio::test]
#[should_panic(expected = "Kafka published 1 messages instead of 2.")]
async fn assert_published_times_fails_with_the_php_message() {
    let fake = kafka::fake();

    kafka::publish("orders").send().await.unwrap();

    fake.assert_published_times(2);
}

#[tokio::test]
#[should_panic(expected = "Messages were published unexpectedly.")]
async fn assert_nothing_published_fails_when_messages_were_published() {
    let fake = kafka::fake();

    kafka::publish("orders").send().await.unwrap();

    fake.assert_nothing_published();
}

#[tokio::test]
async fn the_producer_of_a_connection_is_faked() {
    let fake = kafka::fake();
    let producer = kafka::default_connection().producer().unwrap();

    for id in 0..3 {
        producer
            .produce(Message::create("orders").with_body(json!({"id": id})), None)
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();

    fake.assert_published_on_times("orders", 3);
}

#[tokio::test]
async fn every_connection_is_faked() {
    let fake = kafka::fake();

    kafka::publish_sync("orders").send().await.unwrap();
    kafka::connection("analytics")
        .publish("page-views")
        .send()
        .await
        .unwrap();
    kafka::flush().await.unwrap();

    fake.assert_published_on("orders").assert_published_on("page-views");
}

#[tokio::test]
#[should_panic(expected = "The unexpected message was published.")]
async fn assert_not_published_fails_when_a_matching_message_was_published() {
    let fake = kafka::fake();

    kafka::publish("orders").with_key("order-1").send().await.unwrap();

    fake.assert_not_published_where(|message| message.key_str() == Some("order-1"));
}

#[tokio::test]
async fn messages_are_compared_without_their_id() {
    let fake = kafka::fake();
    let message = Message::create("orders").with_body(json!({"id": 1}));

    kafka::publish("orders")
        .with_body(json!({"id": 1}))
        .send()
        .await
        .unwrap();

    fake.assert_published_message(&message);
}

#[tokio::test]
async fn changes_are_applied_to_the_given_message() {
    let fake = kafka::fake();
    let message = Message::new().with_key("given").with_body(json!({"id": 1}));
    let id = message.message_id().unwrap().to_owned();

    kafka::publish("orders")
        .with_header("x-source", "checkout")
        .with_message(message)
        .with_key("changed")
        .send()
        .await
        .unwrap();

    fake.assert_published_on_where("orders", |published| {
        published.key_str() == Some("changed")
            && published.header("x-source") == Some("checkout")
            && published.message_id() == Some(id.as_str())
    });
}

#[tokio::test]
async fn fake_consumers_handle_the_given_messages() {
    let fake = kafka::fake();
    fake.should_receive_messages([
        ConsumerMessage::new("orders").with_body(json!({"id": 1})),
        ConsumerMessage::new("orders").with_body(json!({"id": 2})),
    ]);

    let received = Arc::new(Mutex::new(Vec::new()));
    let stopped = Arc::new(AtomicUsize::new(0));

    let handled = received.clone();
    let stop_counter = stopped.clone();
    let consumer = kafka::consumer(["orders"])
        .with_handler(move |message: ConsumerMessage, _consumer: Consumer| {
            let handled = handled.clone();
            async move {
                handled.lock().unwrap().push(message.body()["id"].as_i64().unwrap());
                Ok(())
            }
        })
        .on_stop_consuming(move || {
            stop_counter.fetch_add(1, Ordering::SeqCst);
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(*received.lock().unwrap(), vec![1, 2]);
    assert_eq!(consumer.consumed_messages_count(), 2);
    assert_eq!(stopped.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fake_consumers_give_messages_without_an_id_one_like_real_consumers() {
    let fake = kafka::fake();
    let config = KafkaConfig {
        message_id_key: "x-message-id".into(),
        ..Default::default()
    };
    fake.should_receive_messages([
        ConsumerMessage::new("orders").with_header("tenant", "acme"),
        ConsumerMessage::new("orders")
            .with_offset(1)
            .with_header("x-message-id", "given-id"),
    ]);

    let handled = Arc::new(Mutex::new(Vec::new()));
    let recorded = handled.clone();
    let consumer = Factory::new(config)
        .consumer(["orders"])
        .with_handler(move |message: ConsumerMessage| {
            let recorded = recorded.clone();
            async move {
                // Handlers can rely on the id, as they do with a real consumer.
                let id = message.message_identifier("x-message-id")?.to_owned();
                recorded.lock().unwrap().push((id, message));
                Ok(())
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();
    consumer.consume().await.unwrap();

    let handled = handled.lock().unwrap();
    assert_eq!(handled.len(), 4);
    assert!(uuid::Uuid::parse_str(&handled[0].0).is_ok(), "{}", handled[0].0);
    assert_eq!(handled[0].1.header("tenant"), Some("acme"));
    assert_eq!(handled[1].0, "given-id");
    assert_eq!(
        handled[2].0, handled[0].0,
        "A message keeps its id when consumed again."
    );
    assert_eq!(handled[3].0, "given-id");
}

#[tokio::test]
async fn a_message_keeps_its_id_through_retries() {
    let fake = kafka::fake();
    fake.should_receive_message(ConsumerMessage::new("orders"));

    let ids = Arc::new(Mutex::new(Vec::new()));
    let recorded = ids.clone();
    let failed = Arc::new(Mutex::new(None));
    let failed_id = failed.clone();
    kafka::consumer(["orders"])
        .with_handler(move |message: ConsumerMessage| {
            let recorded = recorded.clone();
            async move {
                let id = message.message_identifier(&kafka::config().message_id_key)?.to_owned();
                recorded.lock().unwrap().push(id);
                Err(HandlerError::msg("The order is invalid").into())
            }
        })
        .retry_failed_messages(1, std::time::Duration::ZERO)
        .on_message_failed(move |message, _error| {
            *failed_id.lock().unwrap() = message.header(&kafka::config().message_id_key).map(str::to_owned);
        })
        .skip_failed_messages()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    let ids = ids.lock().unwrap();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1]);
    assert_eq!(failed.lock().unwrap().as_deref(), Some(ids[0].as_str()));
}

#[tokio::test]
async fn fake_consumers_respect_the_max_messages_limit() {
    let fake = kafka::fake();
    fake.should_receive_messages((0..5).map(|offset| ConsumerMessage::new("orders").with_offset(offset)));

    let consumer = kafka::consumer(["orders"])
        .stop_after_messages(2)
        .with_handler(|_message: ConsumerMessage, _consumer: Consumer| async { Ok(()) })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(consumer.consumed_messages_count(), 2);
}

#[tokio::test]
async fn fake_consumers_count_the_message_limit_again_on_each_call_to_consume() {
    let fake = kafka::fake();
    fake.should_receive_messages((0..2).map(|offset| ConsumerMessage::new("orders").with_offset(offset)));

    let handled = Arc::new(Mutex::new(Vec::new()));
    let recorded = handled.clone();

    let consumer = kafka::consumer(["orders"])
        .stop_after_messages(1)
        .with_handler(move |message: ConsumerMessage, _consumer: Consumer| {
            let recorded = recorded.clone();
            async move {
                recorded.lock().unwrap().push(message.offset());
                Ok(())
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();
    consumer.consume().await.unwrap();

    // Faked consumers replay their messages from the first one on each run.
    assert_eq!(*handled.lock().unwrap(), vec![0, 0]);
    assert_eq!(consumer.consumed_messages_count(), 1);
}

#[test]
fn consumers_have_no_limits_by_default() {
    let _fake = kafka::fake();

    let consumer = kafka::consumer(["orders"]).build().unwrap();

    assert_eq!(consumer.config().max_messages(), None);
    assert_eq!(consumer.config().max_time(), None);
}

#[test]
fn consumers_can_stop_after_a_number_of_messages_or_seconds() {
    let _fake = kafka::fake();

    let consumer = kafka::consumer(["orders"])
        .stop_after_messages(2)
        .stop_after_seconds(30)
        .build()
        .unwrap();

    assert_eq!(consumer.config().max_messages(), Some(2));
    assert_eq!(consumer.config().max_time(), Some(30));
}

#[test]
fn consumers_reject_a_message_limit_of_zero() {
    let _fake = kafka::fake();

    let error = kafka::consumer(["orders"]).stop_after_messages(0).build().unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
    assert_eq!(
        error.to_string(),
        "The consumer can only stop after at least 1 message, [0] given."
    );
}

#[test]
fn consumers_reject_a_time_limit_of_zero_seconds() {
    let _fake = kafka::fake();

    let error = kafka::consumer(["orders"]).stop_after_seconds(0).build().unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
    assert_eq!(
        error.to_string(),
        "The consumer can only stop after at least 1 second, [0] given."
    );
}

#[tokio::test]
async fn handlers_can_stop_the_consumer() {
    let fake = kafka::fake();
    fake.should_receive_messages((0..5).map(|offset| ConsumerMessage::new("orders").with_offset(offset)));

    let consumer = kafka::consumer(["orders"])
        .with_handler(|message: ConsumerMessage, consumer: Consumer| async move {
            if message.offset() == 1 {
                consumer.stop_consuming();
            }

            Ok(())
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(consumer.consumed_messages_count(), 2);
}

#[tokio::test]
async fn middlewares_run_in_order_around_the_handler() {
    let fake = kafka::fake();
    fake.should_receive_message(ConsumerMessage::new("orders"));

    let calls = Arc::new(Mutex::new(Vec::new()));

    let (first, second, handler) = (calls.clone(), calls.clone(), calls.clone());
    let consumer = kafka::consumer(["orders"])
        .with_middleware(move |message: ConsumerMessage, next: Next| {
            let calls = first.clone();
            async move {
                calls.lock().unwrap().push("first:before");
                let result = next.run(message).await;
                calls.lock().unwrap().push("first:after");
                result
            }
        })
        .with_middleware(move |message: ConsumerMessage, next: Next| {
            let calls = second.clone();
            async move {
                calls.lock().unwrap().push("second");
                next.run(message).await
            }
        })
        .with_handler(move |_message: ConsumerMessage, _consumer: Consumer| {
            let calls = handler.clone();
            async move {
                calls.lock().unwrap().push("handler");
                Ok(())
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(
        *calls.lock().unwrap(),
        vec!["first:before", "second", "handler", "first:after"]
    );
}

struct RejectEverything;

#[async_trait]
impl Middleware for RejectEverything {
    async fn handle(&self, _message: ConsumerMessage, _next: Next) -> HandlerResult {
        Err(HandlerError::msg("rejected"))
    }
}

#[tokio::test]
async fn handler_errors_are_returned_by_fake_consumers() {
    let fake = kafka::fake();
    fake.should_receive_message(ConsumerMessage::new("orders"));

    let consumer = kafka::consumer(["orders"])
        .with_middleware(RejectEverything)
        .build()
        .unwrap();

    let error = consumer.consume().await.unwrap_err();

    let laravel_kafka::Error::StoppedOnFailure { source, topic, .. } = error else {
        panic!("expected the consumer to stop on the failure, got {error:?}");
    };
    assert_eq!(source.message(), "rejected");
    assert_eq!(topic, "orders");
}

#[tokio::test]
async fn middleware_closures_and_types_are_given_the_same_way() {
    let fake = kafka::fake();
    fake.should_receive_message(ConsumerMessage::new("orders"));

    let calls = Arc::new(Mutex::new(Vec::new()));
    let (global, shared, handler) = (calls.clone(), calls.clone(), calls.clone());

    // Closures are middlewares, so they can be global or shared like middleware types.
    let shared_middleware: Arc<dyn Middleware> = Arc::new(move |message: ConsumerMessage, next: Next| {
        let calls = shared.clone();
        async move {
            calls.lock().unwrap().push("shared");
            next.run(message).await
        }
    });

    let consumer = Factory::new(KafkaConfig::default())
        .with_consumer_middleware(move |message: ConsumerMessage, next: Next| {
            let calls = global.clone();
            async move {
                calls.lock().unwrap().push("global");
                next.run(message).await
            }
        })
        .consumer(["orders"])
        .with_shared_middleware(shared_middleware)
        .with_handler(move |_message: ConsumerMessage| {
            let calls = handler.clone();
            async move {
                calls.lock().unwrap().push("handler");
            }
        })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(*calls.lock().unwrap(), vec!["global", "shared", "handler"]);
}

#[test]
fn auto_commit_can_be_changed_for_a_single_consumer() {
    let consumer = kafka::consumer(["orders"]).with_auto_commit(false).build().unwrap();
    assert!(!consumer.config().is_auto_commit());

    // It overrides the auto_commit field of the connection both ways.
    let mut config = KafkaConfig::default();
    config.connection_mut("default").consumer.auto_commit = false;
    let consumer = Factory::new(config)
        .consumer(["orders"])
        .with_auto_commit(true)
        .build()
        .unwrap();
    assert!(consumer.config().is_auto_commit());
}

struct CountOrders(Arc<AtomicUsize>);

#[async_trait]
impl Handler for CountOrders {
    async fn handle(&self, _message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn handler_types_can_be_used() {
    let fake = kafka::fake();
    fake.should_receive_messages([ConsumerMessage::new("orders"), ConsumerMessage::new("orders")]);

    let count = Arc::new(AtomicUsize::new(0));
    let consumer = kafka::consumer(["orders"])
        .with_handler(CountOrders(count.clone()))
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn builders_are_conditionable() {
    let fake = kafka::fake();

    kafka::publish("orders")
        .when(true, |pending| pending.with_body(json!({"applied": true})))
        .unless(true, |pending| pending.with_body(json!({"skipped": true})))
        .send()
        .await
        .unwrap();

    fake.assert_published_where(|message| message.body() == &json!({"applied": true}));
}

#[test]
fn the_dlq_may_be_set_before_subscribing() {
    let consumer = kafka::create_consumer()
        .with_dlq()
        .subscribe(["orders", "payments"])
        .build()
        .unwrap();

    assert_eq!(consumer.config().dlq(), Some("orders-dlq"));

    let assigned = kafka::create_consumer()
        .with_dlq()
        .assign_partitions([TopicPartition::new("refunds", 0)])
        .build()
        .unwrap();

    assert_eq!(assigned.config().dlq(), Some("refunds-dlq"));
}

#[test]
fn a_blank_dlq_topic_is_rejected() {
    for topic in ["", "  "] {
        let error = kafka::consumer(["orders"]).with_dlq_topic(topic).build().err().unwrap();

        assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
        assert_eq!(
            error.to_string(),
            "The dead letter queue topic can not be blank. Call with_dlq() to name it after the first consumed topic."
        );

        let error = ConsumerOptions::new()
            .dlq_topic(topic)
            .apply(kafka::consumer(["orders"]))
            .build()
            .err()
            .unwrap();

        assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    }
}

#[test]
fn consumer_options_set_the_dlq_topic() {
    let consumer = ConsumerOptions::new()
        .dlq_topic("orders-failed")
        .apply(kafka::consumer(["orders"]))
        .build()
        .unwrap();

    assert_eq!(consumer.config().dlq(), Some("orders-failed"));
}

#[test]
fn consumer_options_count_every_try_including_the_first() {
    let consumer = ConsumerOptions::new()
        .apply(kafka::consumer(["orders"]))
        .build()
        .unwrap();
    assert_eq!(
        consumer.config().failed_message_retries(),
        0,
        "a message is tried once by default"
    );

    let consumer = ConsumerOptions::new()
        .tries(4)
        .backoff([std::time::Duration::from_secs(1), std::time::Duration::from_secs(5)])
        .apply(kafka::consumer(["orders"]))
        .build()
        .unwrap();
    assert_eq!(consumer.config().failed_message_retries(), 3);
    assert_eq!(
        consumer.config().failed_message_retry_backoff().durations(),
        [std::time::Duration::from_secs(1), std::time::Duration::from_secs(5)]
    );
}

#[test]
fn consumer_options_try_each_message_at_least_once() {
    let error = ConsumerOptions::new()
        .tries(0)
        .apply(kafka::consumer(["orders"]))
        .build()
        .err()
        .unwrap();

    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
    assert_eq!(
        error.to_string(),
        "The consumer must try each message at least once, [0] given. Messages can't be retried forever, as they \
         block their partition."
    );
}

#[tokio::test]
async fn consumer_options_call_the_handler_as_many_times_as_the_tries() {
    let fake = kafka::fake();
    fake.should_receive_messages([ConsumerMessage::new("orders").with_body(json!({"fail": true}))]);
    let attempts = Arc::new(Mutex::new(Vec::new()));

    let recorded = attempts.clone();
    ConsumerOptions::new()
        .tries(3)
        .skip_failed_messages()
        .apply(kafka::consumer(["orders"]))
        .with_handler(move |message: ConsumerMessage| {
            recorded.lock().unwrap().push(message.attempts());
            std::future::ready(laravel::Result::<()>::Err(
                HandlerError::msg("The order is invalid").into(),
            ))
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(*attempts.lock().unwrap(), [1, 2, 3]);
}

#[tokio::test]
async fn consumer_options_decide_which_failed_messages_are_skipped() {
    let skipped = Arc::new(Mutex::new(Vec::new()));
    let consume = |skip_when: &'static str| {
        let fake = kafka::fake();
        fake.should_receive_messages(orders());
        let recorded = skipped.clone();

        let consumer = ConsumerOptions::new()
            .skip_failed_messages_when(move |error| {
                recorded.lock().unwrap().push(error.message());
                error.message().contains(skip_when)
            })
            .apply(kafka::consumer(["orders"]))
            .with_handler(failing_handler(&Calls::default()))
            .build()
            .unwrap();

        async move {
            let _fake = fake;
            consumer.consume().await
        }
    };

    assert!(consume("invalid").await.is_ok());
    assert!(consume("timeout").await.is_err());
    assert_eq!(
        *skipped.lock().unwrap(),
        ["The order is invalid", "The order is invalid"]
    );
}

#[tokio::test]
async fn configure_replaces_the_skipping_of_the_consumer_options() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders());

    let consumed = ConsumerOptions::new()
        .skip_failed_messages_when(|_| false)
        .configure(|builder| builder.skip_failed_messages())
        .apply(kafka::consumer(["orders"]))
        .with_handler(failing_handler(&Calls::default()))
        .build()
        .unwrap()
        .consume()
        .await;

    assert!(consumed.is_ok(), "{consumed:?}");
}

#[test]
fn the_dlq_requires_a_subscribed_topic() {
    let error = kafka::create_consumer().with_dlq().build().err().unwrap();

    assert_eq!(
        error.to_string(),
        "You must subscribe to a kafka topic before specifying the DLQ."
    );
}

#[tokio::test]
async fn the_fake_ends_when_its_handle_is_dropped() {
    let fake = kafka::fake();
    kafka::publish("orders").send().await.unwrap();
    fake.assert_published_on_times("orders", 1);
    drop(fake);

    let fake = kafka::fake();
    fake.assert_nothing_published();

    let nested = kafka::fake();
    kafka::publish("orders").send().await.unwrap();
    nested.assert_published_times(1);
    drop(nested);

    // The enclosing fake is active again once the nested one is dropped.
    kafka::publish("orders").send().await.unwrap();
    fake.assert_published_times(1);
}

type Calls = Arc<Mutex<Vec<String>>>;

/// A handler failing the messages whose body has `"fail": true`, recording every attempt.
fn failing_handler(
    calls: &Calls,
) -> impl Fn(ConsumerMessage) -> std::future::Ready<laravel::Result<()>> + Send + Sync + 'static {
    let calls = calls.clone();

    move |message: ConsumerMessage| {
        calls
            .lock()
            .unwrap()
            .push(format!("{}:{}", message.offset(), message.attempts()));

        std::future::ready(match message.body()["fail"] == true {
            true => Err(HandlerError::msg("The order is invalid").into()),
            false => Ok(()),
        })
    }
}

struct Failing(Calls);

#[async_trait]
impl Handler for Failing {
    async fn handle(&self, message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        failing_handler(&self.0)(message)
            .await
            .map_err(HandlerError::from_laravel)
    }

    async fn failed(&self, message: &ConsumerMessage, error: &HandlerError) -> HandlerResult {
        self.0
            .lock()
            .unwrap()
            .push(format!("failed:{}:{}", message.offset(), error.message()));

        // An error returned by the failed hook is reported, and changes nothing.
        Err(HandlerError::msg("The failed hook failed"))
    }
}

fn orders() -> Vec<ConsumerMessage> {
    vec![
        ConsumerMessage::new("orders")
            .with_offset(0)
            .with_body(json!({"fail": false})),
        ConsumerMessage::new("orders")
            .with_offset(1)
            .with_body(json!({"fail": true})),
        ConsumerMessage::new("orders")
            .with_offset(2)
            .with_body(json!({"fail": false})),
    ]
}

#[tokio::test]
async fn a_failed_message_stops_the_consumer_by_default() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders());
    let calls = Calls::default();

    let error = kafka::consumer(["orders"])
        .with_handler(Failing(calls.clone()))
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    assert!(
        matches!(error, laravel_kafka::Error::StoppedOnFailure { offset: 1, .. }),
        "{error:?}"
    );
    assert_eq!(*calls.lock().unwrap(), ["0:1", "1:1", "failed:1:The order is invalid"]);
}

#[tokio::test]
async fn failures_are_logged_once_with_the_message_as_context_outside_an_application() {
    let fake = kafka::fake();
    fake.should_receive_messages([ConsumerMessage::new("orders")
        .with_partition(2)
        .with_offset(7)
        .with_key("order-7")
        .with_body(json!({"fail": true, "email": "jane@example.com"}))]);
    let calls = Calls::default();

    let (consumed, logs) = logs::Logs::record(
        kafka::consumer(["orders"])
            .with_name("orders-consumer")
            .with_handler(Failing(calls.clone()))
            .retry_failed_messages(2, std::time::Duration::ZERO)
            .skip_failed_messages()
            .build()
            .unwrap()
            .consume(),
    )
    .await;
    consumed.unwrap();

    // Retries are not logged, and the failure and the error of the failed hook are logged once each.
    let lines = logs.of("laravel_kafka");
    let messages: Vec<&str> = lines.iter().map(|line| line.message.as_str()).collect();
    assert_eq!(messages, ["The order is invalid", "The failed hook failed"]);

    for line in &lines {
        assert_eq!(line.fields["consumer"], "orders-consumer");
        assert_eq!(line.fields["connection"], "default");
        assert_eq!(line.fields["topic"], "orders");
        assert_eq!(line.fields["partition"], "2");
        assert_eq!(line.fields["offset"], "7");
        assert_eq!(line.fields["attempts"], "3");
    }

    // Neither the payload nor the key of the message is logged.
    for line in logs.all() {
        assert!(!line.values().contains("jane@example.com"), "{line:?}");
        assert!(!line.values().contains("order-7"), "{line:?}");
    }
}

#[tokio::test]
async fn failed_messages_are_skipped_when_asked() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders());
    let calls = Calls::default();

    kafka::consumer(["orders"])
        .with_handler(Failing(calls.clone()))
        .skip_failed_messages()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(
        *calls.lock().unwrap(),
        ["0:1", "1:1", "failed:1:The order is invalid", "2:1"]
    );
}

#[tokio::test]
async fn only_the_failed_messages_matching_the_condition_are_skipped() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders());
    let calls = Calls::default();

    let skipped = kafka::consumer(["orders"])
        .with_handler(failing_handler(&calls))
        .skip_failed_messages_when(|error| error.message().contains("invalid"))
        .build()
        .unwrap()
        .consume()
        .await;
    assert!(skipped.is_ok());

    let fake = kafka::fake();
    fake.should_receive_messages(orders());

    let stopped = kafka::consumer(["orders"])
        .with_handler(failing_handler(&calls))
        .skip_failed_messages_when(|error| error.message().contains("timeout"))
        .build()
        .unwrap()
        .consume()
        .await;
    assert!(stopped.is_err());
}

#[tokio::test]
async fn failed_messages_are_retried_with_the_attempt_number() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders());
    let calls = Calls::default();
    let failures = Calls::default();

    let recorded = failures.clone();
    let started = std::time::Instant::now();
    let error = kafka::consumer(["orders"])
        .with_handler(failing_handler(&calls))
        .retry_failed_messages(
            3,
            [
                std::time::Duration::from_millis(10),
                std::time::Duration::from_millis(30),
            ],
        )
        .on_message_failed(move |message, error| {
            recorded.lock().unwrap().push(format!(
                "{}:{}:{}",
                message.offset(),
                message.attempts(),
                error.message()
            ));
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        laravel_kafka::Error::StoppedOnFailure { offset: 1, .. }
    ));
    assert_eq!(*calls.lock().unwrap(), ["0:1", "1:1", "1:2", "1:3", "1:4"]);
    assert_eq!(*failures.lock().unwrap(), ["1:4:The order is invalid"]);
    // The backoff list waits 10ms, then 30ms for the remaining retries.
    assert!(started.elapsed() >= std::time::Duration::from_millis(70));
}

#[tokio::test]
async fn retries_stop_when_the_error_does_not_match_the_condition() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders());
    let calls = Calls::default();

    let result = kafka::consumer(["orders"])
        .with_handler(failing_handler(&calls))
        .retry_failed_messages_when(5, std::time::Duration::ZERO, |error| {
            error.message().contains("timeout")
        })
        .skip_failed_messages()
        .build()
        .unwrap()
        .consume()
        .await;

    assert!(result.is_ok());
    assert_eq!(*calls.lock().unwrap(), ["0:1", "1:1", "2:1"]);
}

#[tokio::test]
async fn faked_consumers_send_failed_messages_to_the_dead_letter_queue() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders());
    let calls = Calls::default();

    kafka::consumer(["orders"])
        .with_handler(failing_handler(&calls))
        .with_dlq()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(*calls.lock().unwrap(), ["0:1", "1:1", "2:1"]);
    fake.assert_published_times(1);
    fake.assert_published_on_times("orders-dlq", 1);
    fake.assert_published_on_where("orders-dlq", |message| {
        message.body() == &json!({"fail": true}) && message.header(DeadLetterHeaders::ORIGINAL_OFFSET) == Some("1")
    });
}

#[tokio::test]
async fn faked_dead_letters_keep_the_body_key_and_headers_of_the_consumed_message() {
    let fake = kafka::fake();
    fake.should_receive_message(
        ConsumerMessage::new("orders")
            .with_offset(7)
            .with_key("order-1")
            .with_header("x-trace", "trace")
            .with_header("laravel-kafka::message-id", "message-7")
            .with_body(json!({"fail": true, "id": 1})),
    );

    kafka::consumer(["orders"])
        .with_handler(failing_handler(&Calls::default()))
        .with_dlq_topic("failed-orders")
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    let published = fake.published_messages();
    assert_eq!(published.len(), 1);
    let dead_letter = &published[0];
    assert_eq!(dead_letter.topic_name(), Some("failed-orders"));
    assert_eq!(dead_letter.partition(), None);
    assert_eq!(dead_letter.key_str(), Some("order-1"));
    assert_eq!(dead_letter.body(), &json!({"fail": true, "id": 1}));
    assert_eq!(dead_letter.header("x-trace"), Some("trace"));
    assert_eq!(dead_letter.message_id(), Some("message-7"));
    assert_eq!(dead_letter.header(DeadLetterHeaders::ORIGINAL_TOPIC), Some("orders"));
    assert_eq!(dead_letter.header(DeadLetterHeaders::ORIGINAL_OFFSET), Some("7"));
    assert_eq!(dead_letter.header(DeadLetterHeaders::ATTEMPTS), Some("1"));
    assert_eq!(
        dead_letter.header(DeadLetterHeaders::EXCEPTION_MESSAGE),
        Some("The order is invalid")
    );

    // Messages are compared without their id, so a message with the same body, key and headers matches.
    let expected = Message::create("failed-orders")
        .with_key("order-1")
        .with_body(json!({"fail": true, "id": 1}))
        .with_headers(
            dead_letter
                .headers()
                .iter()
                .filter(|(name, _)| *name != "laravel-kafka::message-id"),
        );
    fake.assert_published_message(&expected);
    fake.assert_published_on_message("failed-orders", &expected);
}

#[tokio::test]
async fn faked_consumers_on_transactional_connections_record_their_dead_letters() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders());
    let mut config = KafkaConfig::default();
    config.add_connection(
        "default",
        ConnectionConfig::new("localhost:9092").with_producer_option("transactional.id", "app"),
    );
    let connection = Factory::new(config).default_connection();

    // Like the real one, the dead letter queue producer is never transactional.
    connection
        .consumer(["orders"])
        .with_handler(failing_handler(&Calls::default()))
        .with_dlq()
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    fake.assert_published_on_times("orders-dlq", 1);
}

#[tokio::test]
async fn faked_consumers_run_the_before_and_after_callbacks() {
    let fake = kafka::fake();
    fake.should_receive_messages(orders().into_iter().take(2));
    let calls = Calls::default();

    let (before, after) = (calls.clone(), calls.clone());
    kafka::consumer(["orders"])
        .with_handler(|_message: ConsumerMessage| async {})
        .before_consuming(move |consumer| {
            before
                .lock()
                .unwrap()
                .push(format!("before:{}", consumer.consumed_messages_count()))
        })
        .after_consuming(move |consumer| {
            after
                .lock()
                .unwrap()
                .push(format!("after:{}", consumer.consumed_messages_count()))
        })
        .build()
        .unwrap()
        .consume()
        .await
        .unwrap();

    assert_eq!(*calls.lock().unwrap(), ["before:0", "after:1", "before:1", "after:2"]);
}

#[test]
fn consumers_are_named_after_their_topics_unless_named() {
    let unnamed = kafka::consumer(["orders", "payments"]).build().unwrap();
    assert_eq!(unnamed.name(), "orders,payments");
    assert_eq!(unnamed.topics(), ["orders", "payments"]);
    assert_eq!(unnamed.connection_name(), "default");

    let named = kafka::consumer(["orders"])
        .with_name("billing")
        .with_group_id("billing")
        .build()
        .unwrap();
    assert_eq!(named.name(), "billing");
    assert_eq!(named.group_id(), Some("billing"));
}

#[test]
fn a_rebalance_callback_can_not_be_combined_with_the_partition_callbacks() {
    let error = kafka::consumer(["orders"])
        .on_rebalance(|_consumer, _event| {})
        .on_partitions_assigned(|_partitions, _consumer| {})
        .build()
        .err()
        .unwrap();

    assert!(error.to_string().contains("can not be combined"), "{error}");
}

#[tokio::test]
async fn transactions_can_not_be_nested() {
    let _fake = kafka::fake();
    let mut config = KafkaConfig::default();
    config.add_connection(
        "default",
        ConnectionConfig::new("localhost:9092").with_producer_option("transactional.id", "app"),
    );
    let connection = Factory::new(config).default_connection();

    let error = connection
        .transaction(1, async |connection| {
            connection.transaction(1, async |_connection| Ok::<_, Error>(())).await
        })
        .await
        .unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
    assert_eq!(
        error.to_string(),
        "A transaction is already running on the [default] Kafka connection."
    );

    let done = connection
        .transaction(1, async |_connection| Ok::<_, Error>("done"))
        .await
        .unwrap();
    assert_eq!(done, "done");
}

#[tokio::test]
async fn the_factory_runs_transactions_on_the_default_connection() {
    let fake = kafka::fake();
    let mut config = KafkaConfig::default();
    config.add_connection(
        "payments",
        ConnectionConfig::new("localhost:9092").with_producer_option("transactional.id", "app"),
    );
    config.default = "payments".into();
    let factory = Factory::new(config);

    let name = factory
        .transaction(1, async |connection| {
            connection
                .publish("ledger")
                .with_body(json!({"amount": 10}))
                .send()
                .await?;

            Ok::<_, Error>(connection.name().to_owned())
        })
        .await
        .unwrap();

    assert_eq!(name, "payments");
    fake.assert_published_on_times("ledger", 1);

    // Failing callbacks abort the transaction and return their error.
    let error = factory
        .transaction(1, async |_connection| {
            Err::<(), _>(Error::InvalidArgument("rolled back".into()))
        })
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "rolled back");
}

#[tokio::test]
async fn the_factory_requires_a_transactional_default_connection() {
    let _fake = kafka::fake();

    let error = Factory::new(KafkaConfig::default())
        .transaction(1, async |_connection| Ok::<_, Error>(()))
        .await
        .unwrap_err();

    assert_eq!(
        error.to_string(),
        "Transactions require a [transactional.id] in the producer options of the [default] Kafka connection."
    );
}

#[tokio::test]
async fn faked_connections_have_no_lag() {
    let _fake = kafka::fake();
    // No broker listens on the port, so measuring the lag would fail if it connected to Kafka.
    let mut config = KafkaConfig::default();
    config.add_connection("default", ConnectionConfig::new("127.0.0.1:1"));
    let factory = Factory::new(config);

    let lag = factory
        .lag("orders", ["orders"], std::time::Duration::from_millis(100))
        .await
        .unwrap();
    assert!(lag.is_empty());
}

#[tokio::test]
async fn faked_transactional_connections_only_publish_inside_a_transaction() {
    let fake = kafka::fake();
    let mut config = KafkaConfig::default();
    config.add_connection(
        "default",
        ConnectionConfig::new("localhost:9092").with_producer_option("transactional.id", "app"),
    );
    let connection = Factory::new(config).default_connection();

    let error = connection
        .publish("ledger")
        .with_body(json!({"amount": 10}))
        .send()
        .await
        .unwrap_err();
    assert!(matches!(error, Error::TransactionRequired { .. }), "{error:?}");
    assert_eq!(
        error.to_string(),
        "The [default] Kafka connection has a [transactional.id], so its messages can only be published inside a transaction. Publish them in the closure of kafka::connection(\"default\").transaction()."
    );
    fake.assert_nothing_published();

    connection
        .transaction(1, async |connection| {
            connection
                .publish("ledger")
                .with_body(json!({"amount": 20}))
                .send()
                .await
        })
        .await
        .unwrap();
    fake.assert_published_times(1);

    let error = connection
        .publish_sync("ledger")
        .with_body(json!({"amount": 30}))
        .send()
        .await
        .unwrap_err();
    assert!(matches!(error, Error::TransactionRequired { .. }), "{error:?}");

    // Transactions begun on the producer itself work as well.
    let producer = connection.producer().unwrap();
    producer.begin_transaction(None).await.unwrap();
    connection
        .publish("ledger")
        .with_body(json!({"amount": 40}))
        .send()
        .await
        .unwrap();
    producer.abort_transaction(None).await.unwrap();
    fake.assert_published_times(2);

    assert!(matches!(
        connection.publish("ledger").send().await,
        Err(Error::TransactionRequired { .. })
    ));
}
