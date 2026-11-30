//! Fakes for testing code that produces and consumes messages.
//!
//! ```
//! use laravel::Application;
//! use laravel_kafka::{Kafka, KafkaServiceProvider};
//!
//! fn application() -> Application {
//!     Application::configure()
//!         .with_providers(|providers| {
//!             providers.add(KafkaServiceProvider::new());
//!         })
//!         .create()
//! }
//!
//! #[tokio::test]
//! async fn it_publishes_the_order() {
//!     application()
//!         .scope(async || {
//!             let fake = Kafka::fake();
//!
//!             Kafka::publish().on_topic("orders").with_body_key("id", 1).send().await.unwrap();
//!
//!             fake.assert_published_on("orders");
//!             fake.assert_published_times(1);
//!         })
//!         .await;
//! }
//! ```
//!
//! Inside a Laravel application, the fake belongs to the application, like the framework's
//! own fakes: HTTP requests, console commands and application scopes of the same application
//! share it, and separate applications never do. Outside an application, the fake is
//! installed for the current thread. `#[tokio::test]` runs tasks on the test thread, so tasks
//! spawned by the code under test are faked as well.

use std::cell::RefCell;
use std::sync::{Arc, Mutex};

use crate::message::{ConsumerMessage, Message};
use crate::provider::Runtime;

thread_local! {
    static CURRENT_FAKE: RefCell<Option<KafkaFake>> = const { RefCell::new(None) };
}

/// The fake of the current application, or of the current thread outside an application.
pub(crate) fn current_fake() -> Option<KafkaFake> {
    match Runtime::with_current(|runtime, _| runtime.fake()) {
        Some(fake) => fake,
        None => CURRENT_FAKE.with(|fake| fake.borrow().clone()),
    }
}

pub(crate) fn install(fake: KafkaFake) {
    if Runtime::with_current(|runtime, _| runtime.set_fake(Some(fake.clone()))).is_none() {
        CURRENT_FAKE.with(|current| *current.borrow_mut() = Some(fake));
    }
}

pub(crate) fn uninstall() {
    if Runtime::with_current(|runtime, _| runtime.set_fake(None)).is_none() {
        CURRENT_FAKE.with(|current| *current.borrow_mut() = None);
    }
}

#[derive(Default)]
struct FakeState {
    published: Mutex<Vec<Message>>,
    messages_to_consume: Mutex<Vec<ConsumerMessage>>,
}

/// Records published messages and provides the messages consumed by fake consumers.
/// Create one with [`crate::Kafka::fake`].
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
    pub fn should_receive_messages(&self, messages: impl IntoIterator<Item = ConsumerMessage>) {
        self.state
            .messages_to_consume
            .lock()
            .expect("the fake lock is poisoned")
            .extend(messages);
    }

    /// Add a message received by consumers built while Kafka is faked.
    pub fn should_receive_message(&self, message: ConsumerMessage) {
        self.should_receive_messages([message]);
    }

    /// The messages published while Kafka is faked.
    pub fn published_messages(&self) -> Vec<Message> {
        self.state.published.lock().expect("the fake lock is poisoned").clone()
    }

    fn published<F>(&self, topic: Option<&str>, filter: F) -> usize
    where
        F: Fn(&Message) -> bool,
    {
        self.published_messages()
            .iter()
            .filter(|message| topic.is_none_or(|topic| message.topic_name() == Some(topic)))
            .filter(|message| filter(message))
            .count()
    }

    /// Assert that a message was published.
    #[track_caller]
    pub fn assert_published(&self) {
        assert!(
            self.published(None, |_| true) > 0,
            "The expected message was not published."
        );
    }

    /// Assert that the given message was published. Messages are compared by body, key and headers.
    #[track_caller]
    pub fn assert_published_message(&self, expected: &Message) {
        assert!(
            self.published(None, |message| same_message(message, expected)) > 0,
            "The expected message was not published."
        );
    }

    /// Assert that a message passing the given truth test was published.
    #[track_caller]
    pub fn assert_published_matching<F>(&self, callback: F)
    where
        F: Fn(&Message) -> bool,
    {
        assert!(
            self.published(None, callback) > 0,
            "The expected message was not published."
        );
    }

    /// Assert that messages were published the given number of times.
    #[track_caller]
    pub fn assert_published_times(&self, times: usize) {
        let count = self.published(None, |_| true);
        assert!(count == times, "Kafka published {count} messages instead of {times}.");
    }

    /// Assert that the given message was published the given number of times.
    #[track_caller]
    pub fn assert_published_message_times(&self, times: usize, expected: &Message) {
        let count = self.published(None, |message| same_message(message, expected));
        assert!(count == times, "Kafka published {count} messages instead of {times}.");
    }

    /// Assert that messages passing the truth test were published the given number of times.
    #[track_caller]
    pub fn assert_published_times_matching<F>(&self, times: usize, callback: F)
    where
        F: Fn(&Message) -> bool,
    {
        let count = self.published(None, callback);
        assert!(count == times, "Kafka published {count} messages instead of {times}.");
    }

    /// Assert that a message was published on the given topic.
    #[track_caller]
    pub fn assert_published_on(&self, topic: &str) {
        assert!(
            self.published(Some(topic), |_| true) > 0,
            "The expected message was not published."
        );
    }

    /// Assert that the given message was published on the given topic.
    #[track_caller]
    pub fn assert_published_on_message(&self, topic: &str, expected: &Message) {
        assert!(
            self.published(Some(topic), |message| same_message(message, expected)) > 0,
            "The expected message was not published."
        );
    }

    /// Assert that a message passing the truth test was published on the given topic.
    #[track_caller]
    pub fn assert_published_on_matching<F>(&self, topic: &str, callback: F)
    where
        F: Fn(&Message) -> bool,
    {
        assert!(
            self.published(Some(topic), callback) > 0,
            "The expected message was not published."
        );
    }

    /// Assert that messages were published on the given topic the given number of times.
    #[track_caller]
    pub fn assert_published_on_times(&self, topic: &str, times: usize) {
        let count = self.published(Some(topic), |_| true);
        assert_eq!(count, times, "Kafka published {count} messages instead of {times}.");
    }

    /// Assert that messages passing the truth test were published on the topic the given number of times.
    #[track_caller]
    pub fn assert_published_on_times_matching<F>(&self, topic: &str, times: usize, callback: F)
    where
        F: Fn(&Message) -> bool,
    {
        let count = self.published(Some(topic), callback);
        assert_eq!(count, times, "Kafka published {count} messages instead of {times}.");
    }

    /// Assert that no messages were published.
    #[track_caller]
    pub fn assert_nothing_published(&self) {
        assert!(
            self.published_messages().is_empty(),
            "Messages were published unexpectedly."
        );
    }
}

fn same_message(message: &Message, expected: &Message) -> bool {
    message.to_array() == expected.to_array()
}
