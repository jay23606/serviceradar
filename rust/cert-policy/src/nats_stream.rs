//! Start rules for a collector whose JetStream stream configuration is managed
//! by another component.
//!
//! A broker does not answer a stream update the client may not make, so the
//! refusal reaches the client as a request without a reply. The collector may
//! then keep the stream as it is, but only when the stream already stores every
//! subject the collector publishes to.

use async_nats::jetstream;
use async_nats::jetstream::context::{UpdateStreamError, UpdateStreamErrorKind};
use std::time::Duration;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// Size bound for a shared stream that a collector creates or finds unlimited.
/// It matches the OpenTelemetry collector's default, so whichever collector
/// starts first leaves the same limits.
pub const DEFAULT_MAX_BYTES: i64 = 2 * 1024 * 1024 * 1024;

/// Age bound that goes with [`DEFAULT_MAX_BYTES`].
pub const DEFAULT_MAX_AGE: Duration = Duration::from_secs(30 * 60);

/// Gives an unlimited stream the default size bound, with the oldest messages
/// discarded when it is full, and the default age bound. A stream that already
/// has a size limit is left alone, so limits an operator set are kept. Returns
/// whether `config` changed.
pub fn apply_default_retention(config: &mut jetstream::stream::Config) -> bool {
    if config.max_bytes > 0 {
        return false;
    }
    config.max_bytes = DEFAULT_MAX_BYTES;
    config.discard = jetstream::stream::DiscardPolicy::Old;
    if config.max_age.is_zero() {
        config.max_age = DEFAULT_MAX_AGE;
    }
    true
}

/// True when the broker left a stream update unanswered. A broker that accepts
/// the request and rejects the configuration answers with a JetStream error,
/// which is not a refusal.
pub fn update_refused(err: &UpdateStreamError) -> bool {
    matches!(
        err.kind(),
        UpdateStreamErrorKind::TimedOut | UpdateStreamErrorKind::JetStreamUnavailable
    )
}

/// The `published` subjects that a stream storing `stored` would not store.
fn uncovered_subjects(stored: &[String], published: &[String]) -> Vec<String> {
    published
        .iter()
        .filter(|subject| !stored.iter().any(|pattern| covers(pattern, subject)))
        .cloned()
        .collect()
}

/// Reads the stream after a refused update and fails unless it stores every
/// `published` subject. A broker that is down does not answer the read either,
/// so an outage is never taken for a refusal.
pub async fn require_stream_covers(
    js: &jetstream::Context,
    stream: &str,
    published: &[String],
) -> Result<(), Error> {
    let existing = js.get_stream(stream).await.map_err(|err| {
        format!(
            "the update of stream '{stream}' got no answer and the stream cannot be read: {err}"
        )
    })?;
    let uncovered = uncovered_subjects(&existing.cached_info().config.subjects, published);
    if uncovered.is_empty() {
        return Ok(());
    }
    Err(format!(
        "stream '{stream}' does not cover subject(s) {uncovered:?} and the broker did not accept an update"
    )
    .into())
}

/// Whether `pattern` matches every subject that `subject` matches. `*` stands
/// for exactly one token and `>` for one or more trailing tokens.
fn covers(pattern: &str, subject: &str) -> bool {
    let mut pattern = pattern.split('.');
    let mut subject = subject.split('.');
    loop {
        match (pattern.next(), subject.next()) {
            (None, None) | (Some(">"), Some(_)) => return true,
            (Some("*"), Some(token)) if token != ">" => {}
            (Some(expected), Some(token)) if expected == token => {}
            _ => return false,
        }
    }
}

#[cfg(test)]
#[path = "nats_stream_tests.rs"]
mod tests;
