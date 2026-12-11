//! Records the lines logged with `tracing`, with the fields of the spans they are logged in.
//!
//! A single global subscriber records the lines of every test, for the test running on the
//! thread. Subscribers set for a scope only would race with each other, as `tracing` caches
//! whether each log line is enabled for every subscriber at once.

#![allow(dead_code)]

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::sync::{Arc, Mutex, Once};

use tracing::Subscriber;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;

/// A logged line.
#[derive(Clone, Debug)]
pub struct Line {
    pub target: String,
    pub message: String,
    /// The fields of the line.
    pub fields: BTreeMap<String, String>,
    /// The fields of each span the line was logged in, by the name of the span.
    pub spans: BTreeMap<String, BTreeMap<String, String>>,
}

impl Line {
    /// Every field and value of the line and its spans, to check that a value was not logged.
    pub fn values(&self) -> String {
        format!("{} {:?} {:?}", self.message, self.fields, self.spans)
    }
}

/// The lines logged while running a future.
#[derive(Clone, Default)]
pub struct Logs(Arc<Mutex<Vec<Line>>>);

impl Logs {
    /// Run the future, recording what it logs on the thread of the test, which runs the whole
    /// test with a current thread runtime.
    pub async fn record<F: Future>(future: F) -> (F::Output, Logs) {
        static INSTALL: Once = Once::new();
        INSTALL.call_once(|| {
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Recorder))
                .expect("no other subscriber is installed");
        });

        let logs = Logs::default();
        let _recording = Recording::start(logs.clone());
        let output = future.await;

        (output, logs)
    }

    /// The lines logged under the target.
    pub fn of(&self, target: &str) -> Vec<Line> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.target == target)
            .cloned()
            .collect()
    }

    pub fn all(&self) -> Vec<Line> {
        self.0.lock().unwrap().clone()
    }
}

thread_local! {
    static RECORDING: RefCell<Option<Logs>> = const { RefCell::new(None) };
}

/// Records the lines logged on this thread until it is dropped.
struct Recording;

impl Recording {
    fn start(logs: Logs) -> Self {
        RECORDING.with(|recording| *recording.borrow_mut() = Some(logs));
        Recording
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        RECORDING.with(|recording| *recording.borrow_mut() = None);
    }
}

#[derive(Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

struct Recorder;

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Recorder {
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let mut fields = Fields::default();
        attributes.record(&mut fields);

        if let Some(span) = context.span(id) {
            span.extensions_mut().insert(fields);
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, context: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);

        let spans = context
            .event_scope(event)
            .into_iter()
            .flat_map(|scope| scope.from_root())
            .map(|span| {
                let fields = span
                    .extensions()
                    .get::<Fields>()
                    .map(|fields| fields.0.clone())
                    .unwrap_or_default();

                (span.name().to_owned(), fields)
            })
            .collect();

        let message = fields.0.remove("message").unwrap_or_default();
        let line = Line {
            target: event.metadata().target().to_owned(),
            message,
            fields: fields.0,
            spans,
        };

        RECORDING.with(|recording| {
            if let Some(logs) = &*recording.borrow() {
                logs.0.lock().unwrap().push(line);
            }
        });
    }
}
