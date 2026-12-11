//! Event schema for MQTT capture.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub timestamp: u64,
    pub connection_id: String,
    pub direction: Direction,
    pub kind: EventKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<i64>,
}

impl Event {
    pub fn new(connection_id: String, direction: Direction, kind: EventKind) -> Self {
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;

        Self {
            timestamp,
            connection_id,
            direction,
            kind,
            session_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Direction {
    Inbound,
    Outbound,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EventKind {
    Mqtt(MqttEvent),
    Transport(TransportEvent),
    Tls(TlsEvent),
    Error(ErrorEvent),
    Connection(ConnectionEvent),
    Validation(ValidationEvent),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MqttEvent {
    pub packet_type: String,
    pub topic: Option<String>,
    pub qos: Option<u8>,
    pub payload_len: Option<usize>,
    pub payload: Option<String>,
    // MQTT 5.0 properties
    pub user_properties: Option<Vec<(String, String)>>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<String>,
    pub message_expiry_interval: Option<u32>,
    pub payload_format_indicator: Option<u8>,
    pub reason_code: Option<u8>,
    pub reason_string: Option<String>,
}

impl MqttEvent {
    pub fn new(packet_type: String) -> Self {
        Self {
            packet_type,
            topic: None,
            qos: None,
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
        }
    }
    pub fn with_topic(mut self, topic: String) -> Self {
        self.topic = Some(topic);
        self
    }
    pub fn with_qos(mut self, qos: u8) -> Self {
        self.qos = Some(qos);
        self
    }
    pub fn with_payload_len(mut self, len: usize) -> Self {
        self.payload_len = Some(len);
        self
    }
    pub fn with_payload(mut self, payload: String) -> Self {
        self.payload = Some(payload);
        self
    }
    pub fn with_user_properties(mut self, props: Vec<(String, String)>) -> Self {
        if !props.is_empty() {
            self.user_properties = Some(props);
        }
        self
    }
    pub fn with_content_type(mut self, ct: String) -> Self {
        self.content_type = Some(ct);
        self
    }
    pub fn with_response_topic(mut self, rt: String) -> Self {
        self.response_topic = Some(rt);
        self
    }
    pub fn with_correlation_data(mut self, cd: String) -> Self {
        self.correlation_data = Some(cd);
        self
    }
    pub fn with_reason_code(mut self, rc: u8) -> Self {
        self.reason_code = Some(rc);
        self
    }
    pub fn with_reason_string(mut self, rs: String) -> Self {
        self.reason_string = Some(rs);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransportEvent {
    pub event: String,
    pub error: Option<String>,
}
impl TransportEvent {
    pub fn new(event: String) -> Self {
        Self { event, error: None }
    }
    pub fn with_error(mut self, error: String) -> Self {
        self.error = Some(error);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsEvent {
    pub event: String,
    pub version: Option<String>,
    pub cipher: Option<String>,
    pub error: Option<String>,
}
impl TlsEvent {
    pub fn new(event: String) -> Self {
        Self {
            event,
            version: None,
            cipher: None,
            error: None,
        }
    }
    #[allow(dead_code)]
    pub fn with_version(mut self, version: String) -> Self {
        self.version = Some(version);
        self
    }
    #[allow(dead_code)]
    pub fn with_cipher(mut self, cipher: String) -> Self {
        self.cipher = Some(cipher);
        self
    }
    pub fn with_error(mut self, error: String) -> Self {
        self.error = Some(error);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorEvent {
    pub message: String,
    pub error_type: String,
    pub context: Option<String>,
}
impl ErrorEvent {
    #[allow(dead_code)]
    pub fn new(message: String, error_type: String) -> Self {
        Self {
            message,
            error_type,
            context: None,
        }
    }
    #[allow(dead_code)]
    pub fn with_context(mut self, context: String) -> Self {
        self.context = Some(context);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionEvent {
    pub event: String,
    pub client_id: Option<String>,
    pub protocol_version: Option<u8>,
    pub reason: Option<String>,
}
impl ConnectionEvent {
    pub fn new(event: String) -> Self {
        Self {
            event,
            client_id: None,
            protocol_version: None,
            reason: None,
        }
    }
    #[allow(dead_code)]
    pub fn with_client_id(mut self, client_id: String) -> Self {
        self.client_id = Some(client_id);
        self
    }
    pub fn with_protocol_version(mut self, version: u8) -> Self {
        self.protocol_version = Some(version);
        self
    }
    #[allow(dead_code)]
    pub fn with_reason(mut self, reason: String) -> Self {
        self.reason = Some(reason);
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationEvent {
    pub status: String,
    pub topic: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub errors: Option<Vec<String>>,
}
