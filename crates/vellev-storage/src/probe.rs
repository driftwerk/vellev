//! Scratch: marks between a build's stages, and notes of what it reckons,
//! given to whatever a measurement sets to hear them.

use std::sync::OnceLock;

/// Told a line, and whether a stage ends at it.
pub type Sink = fn(bool, &dyn Fn() -> String);

pub static SINK: OnceLock<Sink> = OnceLock::new();

pub(crate) fn mark(name: &str) {
    if let Some(sink) = SINK.get() {
        sink(true, &|| name.to_string());
    }
}

pub(crate) fn note(line: impl Fn() -> String) {
    if let Some(sink) = SINK.get() {
        sink(false, &line);
    }
}
