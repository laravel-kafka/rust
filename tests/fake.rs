//! Tests of the fakes, which do not need a Kafka cluster.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use laravel_kafka::prelude::*;
use serde_json::json;

#[tokio::test]
async fn published_messages_are_recorded() {
    let fake = Kafka::fake();

    Kafka::publish()
        .on_topic("orders")
        .with_kafka_key("order-1")
        .with_header("x-source", "checkout")
        .with_body_key("id", 1)
        .send()
        .await
        .unwrap();

    fake.assert_published();
    fake.assert_published_times(1);
    fake.assert_published_on("orders");
    fake.assert_published_on_times("orders", 1);
    fake.assert_published_on_times("payments", 0);
    fake.assert_published_matching(|message| message.key_str() == Some("order-1"));
    fake.assert_published_on_matching("orders", |message| message.body()["id"] == 1);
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
async fn the_facade_forwards_assertions_to_the_fake() {
    Kafka::fake();

    Kafka::publish()
        .on_topic("orders")
        .with_body_key("id", 1)
        .send()
        .await
        .unwrap();
    Kafka::publish()
        .on_topic("orders")
        .with_body_key("id", 2)
        .send()
        .await
        .unwrap();

    Kafka::assert_published_times(2);
    Kafka::assert_published_on_times("orders", 2);
    Kafka::assert_published_on_matching("orders", |message| message.body()["id"] == 2);
}

#[tokio::test]
async fn nothing_is_published_until_a_message_is_sent() {
    let fake = Kafka::fake();

    let _builder = Kafka::publish().on_topic("orders").with_body_key("id", 1);

    fake.assert_nothing_published();
}

#[tokio::test]
#[should_panic(expected = "The expected message was not published.")]
async fn assert_published_on_fails_for_other_topics() {
    let fake = Kafka::fake();

    Kafka::publish().on_topic("orders").send().await.unwrap();

    fake.assert_published_on("payments");
}

#[tokio::test]
#[should_panic(expected = "Kafka published 1 messages instead of 2.")]
async fn assert_published_times_fails_with_the_php_message() {
    let fake = Kafka::fake();

    Kafka::publish().on_topic("orders").send().await.unwrap();

    fake.assert_published_times(2);
}

#[tokio::test]
#[should_panic(expected = "Messages were published unexpectedly.")]
async fn assert_nothing_published_fails_when_messages_were_published() {
    let fake = Kafka::fake();

    Kafka::publish().on_topic("orders").send().await.unwrap();

    fake.assert_nothing_published();
}

#[tokio::test]
#[should_panic(expected = "Kafka is not faked")]
async fn facade_assertions_require_a_fake() {
    Kafka::restore();
    Kafka::assert_nothing_published();
}

#[tokio::test]
async fn producers_built_while_faked_publish_several_messages() {
    let fake = Kafka::fake();
    let flushed = Arc::new(AtomicUsize::new(0));

    let counter = flushed.clone();
    let producer = Kafka::publish()
        .with_flush_callback(move |messages| {
            counter.fetch_add(messages.len(), Ordering::SeqCst);
        })
        .build()
        .await
        .unwrap();

    for id in 0..3 {
        producer
            .produce(Message::create("orders").with_body_key("id", id))
            .await
            .unwrap();
    }

    fake.assert_published_on_times("orders", 3);
    assert_eq!(flushed.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn async_producers_are_faked() {
    let fake = Kafka::fake();

    Kafka::async_publish()
        .on_topic("orders")
        .with_body_key("id", 1)
        .send()
        .await
        .unwrap();
    Kafka::flush().await.unwrap();

    fake.assert_published_on("orders");
}

#[tokio::test]
async fn fake_consumers_handle_the_given_messages() {
    let fake = Kafka::fake();
    fake.should_receive_messages([
        ConsumerMessage::new("orders").with_body(json!({"id": 1})),
        ConsumerMessage::new("orders").with_body(json!({"id": 2})),
    ]);

    let received = Arc::new(Mutex::new(Vec::new()));
    let stopped = Arc::new(AtomicUsize::new(0));

    let handled = received.clone();
    let stop_counter = stopped.clone();
    let consumer = Kafka::consumer(["orders"])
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
async fn fake_consumers_respect_the_max_messages_limit() {
    Kafka::fake();
    Kafka::should_receive_messages((0..5).map(|offset| ConsumerMessage::new("orders").with_offset(offset)));

    let consumer = Kafka::consumer(["orders"])
        .with_max_messages(2)
        .with_handler(|_message: ConsumerMessage, _consumer: Consumer| async { Ok(()) })
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(consumer.consumed_messages_count(), 2);
}

#[tokio::test]
async fn handlers_can_stop_the_consumer() {
    Kafka::fake();
    Kafka::should_receive_messages((0..5).map(|offset| ConsumerMessage::new("orders").with_offset(offset)));

    let consumer = Kafka::consumer(["orders"])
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
    let fake = Kafka::fake();
    fake.should_receive_message(ConsumerMessage::new("orders"));

    let calls = Arc::new(Mutex::new(Vec::new()));

    let (first, second, handler) = (calls.clone(), calls.clone(), calls.clone());
    let consumer = Kafka::consumer(["orders"])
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
    let fake = Kafka::fake();
    fake.should_receive_message(ConsumerMessage::new("orders"));

    let consumer = Kafka::consumer(["orders"])
        .using_middleware(RejectEverything)
        .build()
        .unwrap();

    let error = consumer.consume().await.unwrap_err();

    assert_eq!(error.to_string(), "rejected");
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
    let fake = Kafka::fake();
    fake.should_receive_messages([ConsumerMessage::new("orders"), ConsumerMessage::new("orders")]);

    let count = Arc::new(AtomicUsize::new(0));
    let consumer = Kafka::consumer(["orders"])
        .using_handler(CountOrders(count.clone()))
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    assert_eq!(count.load(Ordering::SeqCst), 2);
}

struct QueuedHandler(Arc<AtomicUsize>);

#[async_trait]
impl Handler for QueuedHandler {
    async fn handle(&self, _message: ConsumerMessage, _consumer: Consumer) -> HandlerResult {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn should_queue(&self) -> Option<QueueOptions> {
        Some(QueueOptions::new().on_queue("kafka"))
    }
}

#[tokio::test]
async fn queued_handlers_run_in_the_background() {
    let fake = Kafka::fake();
    fake.should_receive_message(ConsumerMessage::new("orders"));

    let count = Arc::new(AtomicUsize::new(0));
    let consumer = Kafka::consumer(["orders"])
        .using_handler(QueuedHandler(count.clone()))
        .build()
        .unwrap();

    consumer.consume().await.unwrap();

    for _ in 0..100 {
        if count.load(Ordering::SeqCst) == 1 {
            return;
        }

        tokio::task::yield_now().await;
    }

    panic!("The queued handler did not run.");
}

#[tokio::test]
async fn builders_are_conditionable() {
    let fake = Kafka::fake();

    Kafka::publish()
        .on_topic("orders")
        .when(true, |builder| builder.with_body_key("applied", true))
        .unless(true, |builder| builder.with_body_key("skipped", true))
        .send()
        .await
        .unwrap();

    fake.assert_published_matching(|message| message.body() == &json!({"applied": true}));
}

#[test]
fn the_dlq_requires_a_subscribed_topic() {
    let error = Kafka::create_consumer().with_dlq().build().err().unwrap();

    assert_eq!(
        error.to_string(),
        "You must subscribe to a kafka topic before specifying the DLQ."
    );
}
