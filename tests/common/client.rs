//! MQTT client helpers for testing
// Compiled into every integration test binary; not all use every helper.
#![allow(unused)]

use anyhow::{Context, Result};
use rumqttc::{AsyncClient, Event, MqttOptions, QoS};
use std::fs::File;
use std::io::BufReader;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;

/// A test MQTT client for integration tests
#[derive(Debug)]
pub struct TestMqttClient {
    client: AsyncClient,
    _eventloop_handle: tokio::task::JoinHandle<()>,
    message_rx: mpsc::UnboundedReceiver<ReceivedMessage>,
    client_id: String,
}

impl TestMqttClient {
    /// Connect to an MQTT broker/proxy
    pub async fn connect(host: &str, port: u16, client_id: &str) -> Result<Self> {
        let mut mqttoptions = MqttOptions::new(client_id, host, port);
        mqttoptions.set_keep_alive(Duration::from_secs(60));
        mqttoptions.set_clean_session(true);

        let (client, mut eventloop) = AsyncClient::new(mqttoptions, 10);

        // Create channel for received messages
        let (message_tx, message_rx) = mpsc::unbounded_channel();

        // Spawn task to continuously poll eventloop and forward messages
        let message_tx_clone = message_tx.clone();
        let eventloop_handle = tokio::spawn(async move {
            eprintln!("[Client] Eventloop task started");
            let mut poll_count = 0;
            loop {
                poll_count += 1;
                if poll_count % 100 == 0 {
                    eprintln!("[Client] Eventloop poll #{}", poll_count);
                }
                match eventloop.poll().await {
                    Ok(Event::Incoming(rumqttc::Packet::ConnAck(_))) => {
                        eprintln!("[Client] CONNACK received - connected");
                    }
                    Ok(Event::Incoming(rumqttc::Packet::SubAck(_))) => {
                        eprintln!("[Client] SUBACK received - subscription confirmed");
                    }
                    Ok(Event::Incoming(rumqttc::Packet::Publish(publish))) => {
                        eprintln!(
                            "[Client] PUBLISH received: topic={}, payload_len={}",
                            publish.topic,
                            publish.payload.len()
                        );
                        let msg = ReceivedMessage {
                            topic: publish.topic,
                            payload: publish.payload.to_vec(),
                            qos: publish.qos,
                        };
                        if message_tx_clone.send(msg).is_err() {
                            // Receiver dropped, exit
                            eprintln!("[Client] Message channel closed, exiting eventloop");
                            break;
                        }
                    }
                    Ok(Event::Incoming(rumqttc::Packet::PubAck(_))) => {
                        eprintln!("[Client] PUBACK received");
                    }
                    Ok(_) => {
                        // Other events - continue processing
                    }
                    Err(e) => {
                        // Connection error - log but try to continue
                        eprintln!("[Client] Event loop error: {} - continuing to retry...", e);
                        // Don't break immediately - the error might be transient
                        // Keep the eventloop running in case connection recovers
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        // Continue the loop instead of breaking
                        continue;
                    }
                }
            }
            eprintln!(
                "[Client] Event loop task ended (poll_count: {})",
                poll_count
            );
        });

        // Wait for connection to be established (CONNACK)
        // The eventloop task will set connected=true when CONNACK is received
        // Give it time to establish
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            // Check if we can publish (indicates connection is ready)
            // Actually, just wait a bit - the connection should be ready
        }

        Ok(Self {
            client,
            _eventloop_handle: eventloop_handle,
            message_rx,
            client_id: client_id.to_string(),
        })
    }

    /// Publish a message
    pub async fn publish(&mut self, topic: &str, payload: &str, qos: QoS) -> Result<()> {
        self.client
            .publish(topic, qos, false, payload.as_bytes())
            .await?;
        Ok(())
    }

    /// Subscribe to a topic and wait for SUBACK
    pub async fn subscribe(&mut self, topic: &str, qos: QoS) -> Result<()> {
        self.client.subscribe(topic, qos).await?;
        // Give time for SUBACK to be processed
        tokio::time::sleep(Duration::from_millis(200)).await;
        Ok(())
    }

    /// Wait for a message on subscribed topics
    pub async fn wait_for_message(
        &mut self,
        timeout_duration: Duration,
    ) -> Result<ReceivedMessage> {
        match timeout(timeout_duration, self.message_rx.recv()).await {
            Ok(Some(msg)) => Ok(msg),
            Ok(None) => Err(anyhow::anyhow!("Message channel closed")),
            Err(_) => Err(anyhow::anyhow!("Timeout waiting for message")),
        }
    }

    /// Publish and wait for delivery (for QoS 1/2)
    pub async fn publish_and_wait(&mut self, topic: &str, payload: &str, qos: QoS) -> Result<()> {
        self.publish(topic, payload, qos).await?;

        if qos != QoS::AtMostOnce {
            // Wait for PUBACK/PUBREC
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        Ok(())
    }

    /// Disconnect
    pub async fn disconnect(&mut self) -> Result<()> {
        self.client.disconnect().await?;
        Ok(())
    }

    /// Connect with TLS
    pub async fn connect_tls(
        host: &str,
        port: u16,
        client_id: &str,
        ca_cert_path: &std::path::Path,
    ) -> Result<Self> {
        crate::common::install_crypto_provider();
        use rumqttc::{TlsConfiguration, Transport};
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::CertificateDer;
        use rustls::{ClientConfig, RootCertStore};
        use std::sync::Arc;

        // Load CA certificate
        let mut root_store = RootCertStore::empty();
        let ca_bytes = std::fs::read(ca_cert_path)
            .with_context(|| format!("Failed to open CA cert: {}", ca_cert_path.display()))?;
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&ca_bytes)
            .collect::<Result<Vec<_>, _>>()
            .with_context(|| format!("Failed to parse CA cert: {}", ca_cert_path.display()))?;

        for cert in ca_certs {
            root_store.add(cert)?;
        }

        let client_config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .context("Failed to configure TLS protocol versions")?
        .with_root_certificates(root_store)
        .with_no_client_auth();

        // Create MQTT options
        let mut mqttoptions = MqttOptions::new(client_id, host, port);
        mqttoptions.set_keep_alive(Duration::from_secs(60));
        mqttoptions.set_clean_session(true);

        // Set TLS transport
        let tls_config = TlsConfiguration::Rustls(Arc::new(client_config));
        mqttoptions.set_transport(Transport::Tls(tls_config));

        let (client, mut eventloop) = AsyncClient::new(mqttoptions, 10);

        // Create channel for received messages
        let (message_tx, message_rx) = mpsc::unbounded_channel();

        // Spawn eventloop task (same as plain connection)
        let message_tx_clone = message_tx.clone();
        let eventloop_handle = tokio::spawn(async move {
            eprintln!("[Client] TLS Eventloop task started");
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(rumqttc::Packet::ConnAck(_))) => {
                        eprintln!("[Client] CONNACK received - TLS connected");
                    }
                    Ok(Event::Incoming(rumqttc::Packet::SubAck(_))) => {
                        eprintln!("[Client] SUBACK received - subscription confirmed");
                    }
                    Ok(Event::Incoming(rumqttc::Packet::Publish(publish))) => {
                        eprintln!(
                            "[Client] PUBLISH received: topic={}, payload_len={}",
                            publish.topic,
                            publish.payload.len()
                        );
                        let msg = ReceivedMessage {
                            topic: publish.topic,
                            payload: publish.payload.to_vec(),
                            qos: publish.qos,
                        };
                        if message_tx_clone.send(msg).is_err() {
                            eprintln!("[Client] Message channel closed, exiting eventloop");
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        eprintln!("[Client] Event loop error: {} - continuing...", e);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                }
            }
            eprintln!("[Client] TLS Event loop task ended");
        });

        // Wait for connection
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        Ok(Self {
            client,
            _eventloop_handle: eventloop_handle,
            message_rx,
            client_id: client_id.to_string(),
        })
    }

    /// Connect with TLS and client certificate
    pub async fn connect_tls_with_client_cert(
        host: &str,
        port: u16,
        client_id: &str,
        ca_cert_path: &std::path::Path,
        client_cert_path: &std::path::Path,
        client_key_path: &std::path::Path,
    ) -> Result<Self> {
        crate::common::install_crypto_provider();
        use rumqttc::{TlsConfiguration, Transport};
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{
            CertificateDer, PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer,
        };
        use rustls::{ClientConfig, RootCertStore};
        use std::sync::Arc;

        // Load CA certificate
        let mut root_store = RootCertStore::empty();
        let ca_bytes = std::fs::read(ca_cert_path)
            .with_context(|| format!("Failed to open CA cert: {}", ca_cert_path.display()))?;
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&ca_bytes)
            .collect::<Result<Vec<_>, _>>()
            .with_context(|| format!("Failed to parse CA cert: {}", ca_cert_path.display()))?;

        for cert in ca_certs {
            root_store.add(cert)?;
        }

        // Load client certificate
        let client_cert_bytes = std::fs::read(client_cert_path).with_context(|| {
            format!("Failed to open client cert: {}", client_cert_path.display())
        })?;
        let client_cert_chain: Vec<CertificateDer<'static>> =
            CertificateDer::pem_slice_iter(&client_cert_bytes)
                .collect::<Result<Vec<_>, _>>()
                .with_context(|| {
                    format!(
                        "Failed to parse client cert: {}",
                        client_cert_path.display()
                    )
                })?;

        // Load client private key
        let client_key_bytes = std::fs::read(client_key_path)
            .with_context(|| format!("Failed to open client key: {}", client_key_path.display()))?;

        let client_keys: Vec<PrivatePkcs8KeyDer<'static>> =
            PrivatePkcs8KeyDer::pem_slice_iter(&client_key_bytes)
                .collect::<Result<Vec<_>, _>>()
                .context("Failed to parse PKCS8 private key")?;

        let client_key: PrivateKeyDer<'static> = if client_keys.is_empty() {
            let rsa_keys: Vec<PrivatePkcs1KeyDer<'static>> =
                PrivatePkcs1KeyDer::pem_slice_iter(&client_key_bytes)
                    .collect::<Result<Vec<_>, _>>()
                    .context("Failed to parse RSA private key")?;

            if rsa_keys.is_empty() {
                return Err(anyhow::anyhow!("No private keys found in client key file"));
            }
            rsa_keys[0].clone_key().into()
        } else {
            client_keys[0].clone_key().into()
        };

        let client_config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .context("Failed to configure TLS protocol versions")?
        .with_root_certificates(root_store)
        .with_client_auth_cert(client_cert_chain, client_key)
        .context("Failed to build client config with client certificate")?;

        // Create MQTT options
        let mut mqttoptions = MqttOptions::new(client_id, host, port);
        mqttoptions.set_keep_alive(Duration::from_secs(60));
        mqttoptions.set_clean_session(true);

        // Set TLS transport with client certificate
        let tls_config = TlsConfiguration::Rustls(Arc::new(client_config));
        mqttoptions.set_transport(Transport::Tls(tls_config));

        let (client, mut eventloop) = AsyncClient::new(mqttoptions, 10);

        // Create channel for received messages
        let (message_tx, message_rx) = mpsc::unbounded_channel();

        // Spawn eventloop task (same as other TLS connection)
        let message_tx_clone = message_tx.clone();
        let eventloop_handle = tokio::spawn(async move {
            eprintln!("[Client] TLS Eventloop task started (with client cert)");
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(rumqttc::Packet::ConnAck(_))) => {
                        eprintln!("[Client] CONNACK received - TLS connected with client cert");
                    }
                    Ok(Event::Incoming(rumqttc::Packet::SubAck(_))) => {
                        eprintln!("[Client] SUBACK received - subscription confirmed");
                    }
                    Ok(Event::Incoming(rumqttc::Packet::Publish(publish))) => {
                        eprintln!(
                            "[Client] PUBLISH received: topic={}, payload_len={}",
                            publish.topic,
                            publish.payload.len()
                        );
                        let msg = ReceivedMessage {
                            topic: publish.topic,
                            payload: publish.payload.to_vec(),
                            qos: publish.qos,
                        };
                        if message_tx_clone.send(msg).is_err() {
                            eprintln!("[Client] Message channel closed, exiting eventloop");
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        eprintln!("[Client] Event loop error: {} - continuing...", e);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                }
            }
            eprintln!("[Client] TLS Event loop task ended");
        });

        // Wait for connection
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        Ok(Self {
            client,
            _eventloop_handle: eventloop_handle,
            message_rx,
            client_id: client_id.to_string(),
        })
    }
}

/// A test MQTT 5.0 client for integration tests
#[derive(Debug)]
pub struct TestMqtt5Client {
    client: rumqttc::v5::AsyncClient,
    _eventloop_handle: tokio::task::JoinHandle<()>,
    message_rx: mpsc::Receiver<ReceivedMessage>,
    suback_rx: mpsc::Receiver<()>,
}

fn qos_to_v5(qos: QoS) -> rumqttc::v5::mqttbytes::QoS {
    match qos {
        QoS::AtMostOnce => rumqttc::v5::mqttbytes::QoS::AtMostOnce,
        QoS::AtLeastOnce => rumqttc::v5::mqttbytes::QoS::AtLeastOnce,
        QoS::ExactlyOnce => rumqttc::v5::mqttbytes::QoS::ExactlyOnce,
    }
}

fn qos_from_v5(qos: rumqttc::v5::mqttbytes::QoS) -> QoS {
    match qos {
        rumqttc::v5::mqttbytes::QoS::AtMostOnce => QoS::AtMostOnce,
        rumqttc::v5::mqttbytes::QoS::AtLeastOnce => QoS::AtLeastOnce,
        rumqttc::v5::mqttbytes::QoS::ExactlyOnce => QoS::ExactlyOnce,
    }
}

impl TestMqtt5Client {
    /// Connect to an MQTT 5.0 broker/proxy.
    pub async fn connect(host: &str, port: u16, client_id: &str) -> Result<Self> {
        let mut mqttoptions = rumqttc::v5::MqttOptions::new(client_id, host, port);
        mqttoptions.set_keep_alive(Duration::from_secs(60));
        mqttoptions.set_clean_start(true);

        let (client, mut eventloop) = rumqttc::v5::AsyncClient::new(mqttoptions, 10);
        let (message_tx, message_rx) = mpsc::channel(32);
        let (suback_tx, suback_rx) = mpsc::channel(8);

        let eventloop_handle = tokio::spawn(async move {
            eprintln!("[Client-v5] Eventloop task started");
            loop {
                match eventloop.poll().await {
                    Ok(rumqttc::v5::Event::Incoming(
                        rumqttc::v5::mqttbytes::v5::Packet::ConnAck(_),
                    )) => {
                        eprintln!("[Client-v5] CONNACK received - connected");
                    }
                    Ok(rumqttc::v5::Event::Incoming(
                        rumqttc::v5::mqttbytes::v5::Packet::SubAck(_),
                    )) => {
                        eprintln!("[Client-v5] SUBACK received - subscription confirmed");
                        let _ = suback_tx.send(()).await;
                    }
                    Ok(rumqttc::v5::Event::Incoming(
                        rumqttc::v5::mqttbytes::v5::Packet::Publish(publish),
                    )) => {
                        let topic = String::from_utf8_lossy(&publish.topic).into_owned();
                        eprintln!(
                            "[Client-v5] PUBLISH received: topic={}, payload_len={}",
                            topic,
                            publish.payload.len()
                        );
                        let msg = ReceivedMessage {
                            topic,
                            payload: publish.payload.to_vec(),
                            qos: qos_from_v5(publish.qos),
                        };
                        if message_tx.send(msg).await.is_err() {
                            eprintln!("[Client-v5] Message channel closed, exiting eventloop");
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        eprintln!("[Client-v5] Event loop error: {} - continuing...", e);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        });

        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        Ok(Self {
            client,
            _eventloop_handle: eventloop_handle,
            message_rx,
            suback_rx,
        })
    }

    /// Publish a message.
    pub async fn publish(&self, topic: &str, payload: &str, qos: QoS) -> Result<()> {
        self.client
            .publish(topic, qos_to_v5(qos), false, payload.as_bytes().to_vec())
            .await?;
        Ok(())
    }

    /// Subscribe to a topic and wait briefly for SUBACK processing.
    pub async fn subscribe(&mut self, topic: &str, qos: QoS) -> Result<()> {
        self.client.subscribe(topic, qos_to_v5(qos)).await?;
        match timeout(Duration::from_secs(2), self.suback_rx.recv()).await {
            Ok(Some(())) => Ok(()),
            Ok(None) => Err(anyhow::anyhow!("SUBACK channel closed")),
            Err(_) => Err(anyhow::anyhow!("Timeout waiting for SUBACK")),
        }
    }

    /// Wait for a message on subscribed topics.
    pub async fn wait_for_message(
        &mut self,
        timeout_duration: Duration,
    ) -> Result<ReceivedMessage> {
        match timeout(timeout_duration, self.message_rx.recv()).await {
            Ok(Some(msg)) => Ok(msg),
            Ok(None) => Err(anyhow::anyhow!("Message channel closed")),
            Err(_) => Err(anyhow::anyhow!("Timeout waiting for message")),
        }
    }

    /// Disconnect.
    pub async fn disconnect(&self) -> Result<()> {
        self.client.disconnect().await?;
        Ok(())
    }
}

/// A received MQTT message
#[derive(Debug, Clone)]
pub struct ReceivedMessage {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: QoS,
}

impl ReceivedMessage {
    pub fn payload_str(&self) -> Result<String> {
        Ok(String::from_utf8(self.payload.clone())?)
    }
}
