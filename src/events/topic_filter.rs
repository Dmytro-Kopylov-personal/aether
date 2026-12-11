//! MQTT topic filter with wildcard support.
//!
//! Supports MQTT-style wildcards:
//! - `+` matches exactly one topic level
//! - `#` matches zero or more topic levels (must be the final character)
//!
//! Patterns are comma-separated in config.
//! An event without a topic (e.g. Connection, Transport) always passes through.

use crate::events::{Event, EventEmitter, EventKind};
use std::sync::Arc;

/// Decorator that drops MQTT events whose topic doesn't match any configured pattern.
/// Non-MQTT events and events without a topic always pass through.
pub struct FilteredEmitter {
    inner: Arc<dyn EventEmitter>,
    filter: Option<TopicFilter>,
}

impl FilteredEmitter {
    pub fn new(inner: Arc<dyn EventEmitter>, filter: Option<TopicFilter>) -> Self {
        Self { inner, filter }
    }
}

impl EventEmitter for FilteredEmitter {
    fn emit(&self, event: Event) {
        if let Some(ref filter) = self.filter {
            if !filter.matches(&event) {
                return;
            }
        }
        self.inner.emit(event);
    }
}

#[derive(Debug, Clone)]
pub struct TopicFilter {
    patterns: Vec<String>,
}

impl TopicFilter {
    /// Parse a comma-separated list of MQTT wildcard patterns.
    /// Returns `None` if the string is empty or whitespace-only.
    pub fn parse(spec: &str) -> Option<Self> {
        let patterns: Vec<String> = spec
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if patterns.is_empty() {
            None
        } else {
            Some(Self { patterns })
        }
    }

    /// Returns `true` if the event should be captured.
    /// Non-MQTT events (no topic) always pass through.
    /// MQTT events must match at least one pattern.
    pub fn matches(&self, event: &Event) -> bool {
        let topic = match &event.kind {
            EventKind::Mqtt(mqtt) => match &mqtt.topic {
                Some(t) => t.as_str(),
                None => return true, // MQTT events without a topic (e.g. PINGREQ) pass through
            },
            // Non-MQTT events always pass through
            _ => return true,
        };
        self.patterns.iter().any(|pat| topic_matches(topic, pat))
    }
}

/// MQTT wildcard matching: `+` matches one level, `#` matches any suffix.
fn topic_matches(topic: &str, pattern: &str) -> bool {
    let topic_segments: Vec<&str> = topic.split('/').collect();
    let pat_segments: Vec<&str> = pattern.split('/').collect();

    let plen = pat_segments.len();
    let tlen = topic_segments.len();

    for (i, &pseg) in pat_segments.iter().enumerate() {
        match pseg {
            "#" => {
                // '#' must be the last segment and matches everything from here on
                return i == plen - 1;
            }
            "+" => {
                // '+' matches exactly one level — topic must have a segment here
                if i >= tlen {
                    return false;
                }
            }
            _ => {
                // literal match
                if i >= tlen || topic_segments[i] != pseg {
                    return false;
                }
            }
        }
    }

    // All pattern segments consumed. Match only if topic has exactly the same number of segments.
    plen == tlen
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_topic_matches_literal() {
        assert!(topic_matches("sensors/temp", "sensors/temp"));
        assert!(!topic_matches("sensors/humidity", "sensors/temp"));
        assert!(!topic_matches("sensors/temp", "sensors/temp/extra"));
        assert!(!topic_matches("sensors/temp/extra", "sensors/temp"));
    }

    #[test]
    fn test_topic_matches_single_level_wildcard() {
        assert!(topic_matches("sensors/temp", "sensors/+"));
        assert!(topic_matches("sensors/humidity", "sensors/+"));
        assert!(!topic_matches("sensors/temp/extra", "sensors/+"));
        assert!(!topic_matches("sensors", "sensors/+"));
        assert!(topic_matches("a/b/c", "a/+/c"));
        assert!(topic_matches("a/x/c", "a/+/c"));
        assert!(!topic_matches("a/b/c/d", "a/+/c"));
    }

    #[test]
    fn test_topic_matches_multi_level_wildcard() {
        assert!(topic_matches("sensors/temp", "sensors/#"));
        assert!(topic_matches("sensors/temp/extra", "sensors/#"));
        assert!(topic_matches("sensors", "sensors/#"));
        assert!(!topic_matches("alerts/critical", "sensors/#"));
        assert!(topic_matches("a/b/c/d", "a/b/#"));
    }

    #[test]
    fn test_topic_matches_hash_only() {
        assert!(topic_matches("anything", "#"));
        assert!(topic_matches("a/b/c", "#"));
    }

    #[test]
    fn test_topic_matches_plus_only() {
        assert!(topic_matches("anything", "+"));
        assert!(!topic_matches("a/b", "+"));
    }

    #[test]
    fn test_filter_parse_empty() {
        assert!(TopicFilter::parse("").is_none());
        assert!(TopicFilter::parse("  , , ").is_none());
    }

    #[test]
    fn test_filter_parse_multiple() {
        let f = TopicFilter::parse("sensors/+, alerts/#").unwrap();
        assert_eq!(f.patterns.len(), 2);
        assert!(f.patterns[0] == "sensors/+");
        assert!(f.patterns[1] == "alerts/#");
    }

    use crate::events::MqttEvent;

    fn mqtt_event(topic: Option<&str>) -> Event {
        Event {
            timestamp: 0,
            connection_id: "test".into(),
            direction: crate::events::Direction::Inbound,
            kind: EventKind::Mqtt(MqttEvent {
                packet_type: "PUBLISH".into(),
                topic: topic.map(|t| t.to_string()),
                qos: Some(0),
                payload_len: None,
                payload: None,
                user_properties: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                message_expiry_interval: None,
                payload_format_indicator: None,
                reason_code: None,
                reason_string: None,
            }),
            session_id: None,
        }
    }

    #[test]
    fn test_filter_matches() {
        let f = TopicFilter::parse("sensors/+, alerts/#").unwrap();
        assert!(f.matches(&mqtt_event(Some("sensors/temp"))));
        assert!(f.matches(&mqtt_event(Some("sensors/humidity"))));
        assert!(f.matches(&mqtt_event(Some("alerts/critical"))));
        assert!(f.matches(&mqtt_event(Some("alerts/critical/sub"))));
        assert!(!f.matches(&mqtt_event(Some("debug/log"))));
        assert!(!f.matches(&mqtt_event(Some("other"))));
    }

    #[test]
    fn test_filter_mqtt_no_topic_passes() {
        let f = TopicFilter::parse("sensors/+").unwrap();
        // MQTT events without a topic (e.g. PINGREQ, CONNACK) pass through
        assert!(f.matches(&mqtt_event(None)));
    }

    #[test]
    fn test_filter_non_mqtt_always_passes() {
        let f = TopicFilter::parse("sensors/+").unwrap();
        let conn_event = Event {
            timestamp: 0,
            connection_id: "test".into(),
            direction: crate::events::Direction::Inbound,
            kind: EventKind::Connection(crate::events::ConnectionEvent::new("connected".into())),
            session_id: None,
        };
        assert!(f.matches(&conn_event));
    }
}
