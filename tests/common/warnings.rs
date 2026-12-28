//! The warnings of a test's thread, for the tests that say how often a call
//! warns and in which words.
use std::sync::{Arc, Mutex};

/// Every warning of this thread while the guard lives, its fields as
/// `name=value` text.
pub struct Warnings(
    Arc<Mutex<Vec<String>>>,
    #[allow(dead_code)] tracing::Dispatch,
);

/// The subscriber of the thread that listens.
struct Listener(Arc<Mutex<Vec<String>>>);

impl Warnings {
    /// Heard from here on, by the thread that holds the guard.
    pub fn heard() -> (Self, tracing::subscriber::DefaultGuard) {
        // With a single dispatcher alive, tracing asks the thread that meets a
        // warning first whether anyone listens, and keeps a "no" from a test
        // of another thread for all: a second one has it ask every dispatcher.
        let second = tracing::Dispatch::new(Listener(Arc::default()));
        let heard = Self(Arc::default(), second);
        let guard = tracing::subscriber::set_default(Listener(heard.0.clone()));
        (heard, guard)
    }

    /// Those since the last call that hold `words`.
    pub fn with(&self, words: &str) -> Vec<String> {
        let mut heard = std::mem::take(&mut *self.0.lock().unwrap());
        heard.retain(|said| said.contains(words));
        heard
    }
}

impl tracing::Subscriber for Listener {
    fn enabled(&self, of: &tracing::Metadata<'_>) -> bool {
        *of.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={value:?} ", field.name()));
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
