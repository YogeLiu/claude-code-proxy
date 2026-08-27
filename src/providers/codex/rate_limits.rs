//! Latest Codex rate-limit snapshot, captured from `codex.rate_limits`
//! stream events and served by the proxy's `GET /usage` endpoint.
//!
//! The upstream pushes a snapshot on responses whether or not a limit is
//! reached; before this module, the `limit_reached: false` snapshots were
//! discarded, so the only way to see remaining quota was an unofficial
//! side-channel API. The upstream payload shape is undocumented and can
//! change, so the `rate_limits` object is stored and served verbatim
//! rather than being re-modeled field by field.
//!
//! Snapshots intentionally remain process-local. Persisting them would let
//! stale data (or synthetic events from tests) look like the signed-in
//! account's current quota after a restart. A freshly started proxy therefore
//! returns null until its first upstream rate-limit event arrives.

use serde_json::{Value, json};
use std::sync::RwLock;

static LATEST: RwLock<Option<Value>> = RwLock::new(None);

/// Record the snapshot when `payload` is a `codex.rate_limits` event.
/// Returns true when a snapshot was captured.
pub fn record_event(payload: &Value) -> bool {
    let Some(snapshot) = snapshot_from_event(payload) else {
        return false;
    };
    if let Ok(mut guard) = LATEST.write() {
        *guard = Some(snapshot);
        return true;
    }
    false
}

/// The most recent snapshot produced by this process, or None before the
/// first upstream rate-limit event arrives.
pub fn latest() -> Option<Value> {
    LATEST.read().ok()?.clone()
}

fn snapshot_from_event(payload: &Value) -> Option<Value> {
    if payload.get("type").and_then(Value::as_str) != Some("codex.rate_limits") {
        return None;
    }
    let rate_limits = payload.get("rate_limits")?;
    Some(json!({
        "rate_limits": rate_limits.clone(),
        "captured_at": jiff::Timestamp::now().to_string(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ignores_non_rate_limit_events() {
        assert!(snapshot_from_event(&json!({"type": "keepalive"})).is_none());
        assert!(
            snapshot_from_event(&json!({"type": "response.output_text.delta", "delta": "x"}))
                .is_none()
        );
        assert!(snapshot_from_event(&json!({"type": "codex.rate_limits"})).is_none());
    }

    #[test]
    fn builds_snapshot_from_event() {
        let first = json!({
            "type": "codex.rate_limits",
            "rate_limits": {
                "limit_reached": false,
                "primary": {"used_percent": 16.0, "window_minutes": 10080}
            }
        });
        let stored = snapshot_from_event(&first).expect("snapshot built");
        assert_eq!(
            stored.pointer("/rate_limits/primary/used_percent"),
            Some(&json!(16.0))
        );
        assert!(stored.get("captured_at").and_then(Value::as_str).is_some());
    }
}
