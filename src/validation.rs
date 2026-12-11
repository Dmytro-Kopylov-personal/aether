//! JSON Schema validation for MQTT payloads.
//!
//! Loads JSON Schema files from a directory and validates PUBLISH payloads
//! against the matching schema. Emits `EventKind::Validation` events with
//! pass/fail status and any validation errors.

use crate::events::{Direction, Event, EventKind, ValidationEvent};
use jsonschema::JSONSchema;
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use tracing::{info, warn};

/// Manages schema compilation and topic→schema mapping.
pub struct SchemaValidator {
    /// Map from MQTT topic pattern to compiled JSON Schema.
    schemas: HashMap<String, Arc<JSONSchema>>,
}

impl SchemaValidator {
    /// Load schemas from a directory.
    ///
    /// Schema files should be named `<topic-pattern>.json` where the topic
    /// pattern uses `_` instead of `/` and `#` for multi-level wildcards.
    /// For example:
    /// - `sensors_temperature.json` matches topic `sensors/temperature`
    /// - `sensors_#.json` matches all topics under `sensors/`
    pub fn load_from_dir(dir: &Path) -> Result<Self, String> {
        let mut schemas = HashMap::new();

        let entries = std::fs::read_dir(dir)
            .map_err(|e| format!("Cannot read schema dir {}: {}", dir.display(), e))?;

        for entry in entries {
            let entry = entry.map_err(|e| format!("Dir entry error: {}", e))?;
            let path = entry.path();
            if path.extension().is_none_or(|e| e != "json") {
                continue;
            }

            let stem = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or_default();

            // Convert file name to topic pattern: underscores → slashes
            let topic_pattern = stem.replace('_', "/");

            let content = std::fs::read_to_string(&path)
                .map_err(|e| format!("Cannot read {}: {}", path.display(), e))?;
            let schema_value: Value = serde_json::from_str(&content)
                .map_err(|e| format!("Invalid JSON in {}: {}", path.display(), e))?;

            match JSONSchema::compile(&schema_value) {
                Ok(schema) => {
                    info!(topic = %topic_pattern, schema = %path.display(), "Loaded schema");
                    schemas.insert(topic_pattern, Arc::new(schema));
                }
                Err(e) => {
                    warn!(error = %e, path = %path.display(), "Failed to compile schema, skipping");
                }
            }
        }

        info!(count = schemas.len(), "Schemas loaded");
        Ok(Self { schemas })
    }

    /// Validate a payload against the schema matching the given topic.
    /// Returns `None` if no schema matches the topic.
    pub fn validate(&self, topic: &str, payload: &str) -> Option<ValidationResult> {
        let schema = self.find_schema(topic)?;

        let instance: Value = match serde_json::from_str(payload) {
            Ok(v) => v,
            Err(e) => {
                return Some(ValidationResult {
                    valid: false,
                    errors: vec![format!("JSON parse error: {}", e)],
                });
            }
        };

        let errors: Vec<String> = match schema.validate(&instance) {
            Ok(()) => Vec::new(),
            Err(errors) => errors.map(|e| e.to_string()).collect(),
        };

        Some(ValidationResult {
            valid: errors.is_empty(),
            errors,
        })
    }

    /// Find the best-matching schema for a topic.
    /// Exact match takes priority, then `#` wildcard matches.
    fn find_schema(&self, topic: &str) -> Option<&Arc<JSONSchema>> {
        // Exact match
        if let Some(schema) = self.schemas.get(topic) {
            return Some(schema);
        }
        // Prefix match (equivalent to # wildcard)
        let segments: Vec<&str> = topic.split('/').collect();
        for i in (1..segments.len()).rev() {
            let prefix = segments[..i].join("/");
            let pattern = format!("{}/#", prefix);
            if let Some(schema) = self.schemas.get(&pattern) {
                return Some(schema);
            }
        }
        // Root wildcard
        self.schemas.get("#")
    }
}

#[derive(Debug, Clone)]
pub struct ValidationResult {
    pub valid: bool,
    pub errors: Vec<String>,
}

/// Validate a PUBLISH event's payload and emit a validation event if a schema matches.
pub fn validate_event(
    validator: &Option<Arc<SchemaValidator>>,
    connection_id: &str,
    direction: Direction,
    topic: &str,
    payload: &str,
) -> Option<Event> {
    let v = validator.as_ref()?;
    let result = v.validate(topic, payload)?;
    let kind = if result.valid {
        EventKind::Validation(ValidationEvent {
            status: "pass".to_string(),
            topic: topic.to_string(),
            errors: None,
        })
    } else {
        EventKind::Validation(ValidationEvent {
            status: "fail".to_string(),
            topic: topic.to_string(),
            errors: Some(result.errors),
        })
    };
    Some(Event::new(connection_id.to_string(), direction, kind))
}
