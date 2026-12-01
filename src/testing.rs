//! Fakes for testing code that produces and consumes messages.
//!
//! ```no_run
//! use laravel::testing::prelude::*;
//! use laravel_kafka as kafka;
//!
//! fn create() -> Application {
//!     Application::configure()
//!         .for_testing(env!("CARGO_MANIFEST_DIR"))
//!         .with_providers(|providers| {
//!             providers.add(laravel_kafka::KafkaServiceProvider::new());
//!         })
//!         .create()
//! }
//!
//! #[laravel::test(app = create)]
//! async fn orders_are_published(app: Application) {
//!     let kafka = kafka::fake();
//!
//!     kafka::publish().on_topic("orders").with_body_key("id", 1).send().await.unwrap();
//!
//!     kafka
//!         .assert_published_on("orders")
//!         .assert_published_times(1);
//! }
//! # fn main() {}
//! ```
//!
//! [`fake()`] returns a handle that keeps the fake active until it's dropped, like the
//! framework's own fakes. Inside a Laravel application, the fake belongs to the application:
//! HTTP requests, console commands and application scopes of the same application share it,
//! and separate applications never do. Outside an application, the fake belongs to the
//! current thread.

use std::cell::RefCell;
use std::sync::{Arc, Mutex, Weak};

use crate::message::{ConsumerMessage, Message};
use crate::provider::Runtime;

thread_local! {
    static THREAD_FAKES: RefCell<Fakes> = RefCell::default();
}

/// The active fakes, newest last. A fake stays active while a handle to it is alive.
#[derive(Default)]
pub(crate) struct Fakes(Vec<Weak<FakeState>>);

impl Fakes {
    fn current(&mut self) -> Option<KafkaFake> {
        self.0.retain(|fake| fake.strong_count() > 0);

        self.0.last().and_then(Weak::upgrade).map(|state| KafkaFake { state })
    }

    fn push(&mut self, fake: &KafkaFake) {
        self.0.push(Arc::downgrade(&fake.state));
    }
}

/// The fake of the current application, or of the current thread outside an application.
pub(crate) fn current_fake() -> Option<KafkaFake> {
    match Runtime::with_current(|runtime, _| runtime.with_fakes(Fakes::current)) {
        Some(fake) => fake,
        None => THREAD_FAKES.with(|fakes| fakes.borrow_mut().current()),
    }
}

/// Fake Kafka until the returned handle, and every clone of it, is dropped.
///
/// Published messages are recorded instead of being sent, and consumers handle the messages
/// given to [`KafkaFake::should_receive_messages`]. Inside a Laravel application, the fake
/// belongs to the application. Outside an application, it belongs to the current thread.
/// Bind the handle to a variable, as in `let kafka = laravel_kafka::fake();`, so the fake
/// stays active while the test runs.
pub fn fake() -> KafkaFake {
    let fake = KafkaFake::new();

    if Runtime::with_current(|runtime, _| runtime.with_fakes(|fakes| fakes.push(&fake))).is_none() {
        THREAD_FAKES.with(|fakes| fakes.borrow_mut().push(&fake));
    }

    fake
}

#[derive(Default)]
pub(crate) struct FakeState {
    published: Mutex<Vec<Message>>,
    messages_to_consume: Mutex<Vec<ConsumerMessage>>,
}

/// Records published messages and provides the messages consumed by fake consumers.
/// Create one with [`fake`].
#[derive(Clone, Default)]
pub struct KafkaFake {
    state: Arc<FakeState>,
}

impl KafkaFake {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn record_published(&self, message: Message) {
        self.state
            .published
            .lock()
            .expect("the fake lock is poisoned")
            .push(message);
    }

    pub(crate) fn messages_to_consume(&self) -> Vec<ConsumerMessage> {
        self.state
            .messages_to_consume
            .lock()
            .expect("the fake lock is poisoned")
            .clone()
    }

    /// Set the messages received by consumers built while Kafka is faked.
    pub fn should_receive_messages(&self, messages: impl IntoIterator<Item = ConsumerMessage>) -> &Self {
        self.state
            .messages_to_consume
            .lock()
            .expect("the fake lock is poisoned")
            .extend(messages);

        self
    }

    /// Add a message received by consumers built while Kafka is faked.
    pub fn should_receive_message(&self, message: ConsumerMessage) -> &Self {
        self.should_receive_messages([message])
    }

    /// The messages published while Kafka is faked.
    pub fn published_messages(&self) -> Vec<Message> {
        self.state.published.lock().expect("the fake lock is poisoned").clone()
    }

    fn published(&self, topic: Option<&str>, filter: impl Fn(&Message) -> bool) -> usize {
        self.published_messages()
            .iter()
            .filter(|message| topic.is_none_or(|topic| message.topic_name() == Some(topic)))
            .filter(|message| filter(message))
            .count()
    }

    #[track_caller]
    fn expect_some(&self, topic: Option<&str>, filter: impl Fn(&Message) -> bool) -> &Self {
        assert!(
            self.published(topic, filter) > 0,
            "The expected message was not published{}.",
            on(topic)
        );

        self
    }

    #[track_caller]
    fn expect_times(&self, topic: Option<&str>, times: usize, filter: impl Fn(&Message) -> bool) -> &Self {
        let count = self.published(topic, filter);

        assert_eq!(
            count,
            times,
            "Kafka published {count} matching messages{} instead of {times}.",
            on(topic)
        );

        self
    }

    /// Assert that a message was published.
    #[track_caller]
    pub fn assert_published(&self) -> &Self {
        self.expect_some(None, |_| true)
    }

    /// Assert that the given message was published. Messages are compared by body, key and headers.
    #[track_caller]
    pub fn assert_published_message(&self, expected: &Message) -> &Self {
        self.expect_some(None, |message| same_message(message, expected))
    }

    /// Assert that a message passing the given truth test was published.
    #[track_caller]
    pub fn assert_published_where(&self, callback: impl Fn(&Message) -> bool) -> &Self {
        self.expect_some(None, callback)
    }

    /// Assert that messages were published the given number of times.
    #[track_caller]
    pub fn assert_published_times(&self, times: usize) -> &Self {
        self.expect_times(None, times, |_| true)
    }

    /// Assert that the given message was published the given number of times.
    #[track_caller]
    pub fn assert_published_message_times(&self, times: usize, expected: &Message) -> &Self {
        self.expect_times(None, times, |message| same_message(message, expected))
    }

    /// Assert that messages passing the truth test were published the given number of times.
    #[track_caller]
    pub fn assert_published_times_where(&self, times: usize, callback: impl Fn(&Message) -> bool) -> &Self {
        self.expect_times(None, times, callback)
    }

    /// Assert that a message was published on the given topic.
    #[track_caller]
    pub fn assert_published_on(&self, topic: &str) -> &Self {
        self.expect_some(Some(topic), |_| true)
    }

    /// Assert that the given message was published on the given topic.
    #[track_caller]
    pub fn assert_published_on_message(&self, topic: &str, expected: &Message) -> &Self {
        self.expect_some(Some(topic), |message| same_message(message, expected))
    }

    /// Assert that a message passing the truth test was published on the given topic.
    #[track_caller]
    pub fn assert_published_on_where(&self, topic: &str, callback: impl Fn(&Message) -> bool) -> &Self {
        self.expect_some(Some(topic), callback)
    }

    /// Assert that messages were published on the given topic the given number of times.
    #[track_caller]
    pub fn assert_published_on_times(&self, topic: &str, times: usize) -> &Self {
        self.expect_times(Some(topic), times, |_| true)
    }

    /// Assert that messages passing the truth test were published on the topic the given number of times.
    #[track_caller]
    pub fn assert_published_on_times_where(
        &self,
        topic: &str,
        times: usize,
        callback: impl Fn(&Message) -> bool,
    ) -> &Self {
        self.expect_times(Some(topic), times, callback)
    }

    /// Assert that no message was published on the given topic.
    #[track_caller]
    pub fn assert_not_published_on(&self, topic: &str) -> &Self {
        self.expect_times(Some(topic), 0, |_| true)
    }

    /// Assert that no messages were published.
    #[track_caller]
    pub fn assert_nothing_published(&self) -> &Self {
        assert!(
            self.published_messages().is_empty(),
            "Messages were published unexpectedly."
        );

        self
    }
}

fn on(topic: Option<&str>) -> String {
    topic.map(|topic| format!(" on [{topic}]")).unwrap_or_default()
}

fn same_message(message: &Message, expected: &Message) -> bool {
    message.to_array() == expected.to_array()
}
