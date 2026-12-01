//! Events dispatched while producing and consuming messages.
//!
//! The events are dispatched through the application's event dispatcher, so listen for them
//! like any other event, and assert them with [`laravel::event::fake`]:
//!
//! ```
//! use laravel::Application;
//! use laravel::event::Event;
//! use laravel_kafka::events::MessagePublished;
//!
//! async fn audit(event: Event<MessagePublished>) {
//!     println!("Published a message on {:?}", event.message.topic_name());
//! }
//!
//! let app = Application::configure()
//!     .with_providers(|providers| {
//!         providers.add(laravel_kafka::KafkaServiceProvider::new());
//!     })
//!     .with_events(|events, _| {
//!         events.listen(audit);
//!     })
//!     .create();
//! ```
//!
//! Events are not dispatched outside a Laravel application.

use std::any::Any;
use std::fmt::Debug;

use crate::error::HandlerError;
use crate::message::{ConsumerMessage, Headers, Message};

/// An event dispatched by the package.
pub trait Event: Any + Debug + Send + Sync {
    /// The event name, like the class name of the PHP event.
    fn name(&self) -> &'static str;

    fn as_any(&self) -> &dyn Any;
}

macro_rules! event {
    ($type:ident, $name:literal) => {
        impl Event for $type {
            fn name(&self) -> &'static str {
                $name
            }

            fn as_any(&self) -> &dyn Any {
                self
            }
        }
    };
}

/// Dispatched before a message is published.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct PublishingMessage {
    pub message: Message,
}

/// Dispatched after a message is handed to librdkafka.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessagePublished {
    pub message: Message,
}

/// Dispatched when a message could not be delivered.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct CouldNotPublishMessage {
    pub error_code: Option<i32>,
    pub message: String,
}

/// Dispatched when a message is received, before it is deserialized and handled.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct StartedConsumingMessage {
    pub message: ConsumerMessage,
}

/// Dispatched after a message is handled successfully.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessageConsumed {
    pub message: ConsumerMessage,
}

/// Dispatched after a failed message is sent to the dead letter queue.
#[derive(Clone, Debug, laravel::event::Event)]
pub struct MessageSentToDlq {
    pub payload: Option<Vec<u8>>,
    pub key: Option<Vec<u8>>,
    pub headers: Headers,
    pub error: Option<HandlerError>,
    pub message_identifier: Option<String>,
}

event!(PublishingMessage, "Junges\\Kafka\\Events\\PublishingMessage");
event!(MessagePublished, "Junges\\Kafka\\Events\\MessagePublished");
event!(CouldNotPublishMessage, "Junges\\Kafka\\Events\\CouldNotPublishMessage");
event!(
    StartedConsumingMessage,
    "Junges\\Kafka\\Events\\StartedConsumingMessage"
);
event!(MessageConsumed, "Junges\\Kafka\\Events\\MessageConsumed");
event!(MessageSentToDlq, "Junges\\Kafka\\Events\\MessageSentToDLQ");

/// Dispatch an event to the application's listeners.
///
/// Events are dispatched through [`laravel::event::dispatch`], so they are only dispatched
/// inside a Laravel application. A failing listener is logged, and does not fail the message.
pub(crate) async fn dispatch<E: Event + Clone>(event: E) {
    if laravel::context::Context::current().is_none() {
        return;
    }

    let name = event.name();

    if let Err(error) = laravel::event::dispatch(event).await {
        tracing::error!(target: "laravel_kafka", event = name, error = %format!("{error:#}"), "A Kafka event listener failed");
    }
}
