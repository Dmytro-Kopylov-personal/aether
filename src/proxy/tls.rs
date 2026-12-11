//! TLS support for proxy connections

use anyhow::{Context, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime,
};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::warn;

// Re-export for convenience
pub use tokio_rustls::{
    client::TlsStream as ClientTlsStream, server::TlsStream as ServerTlsStream,
};

/// Load TLS server configuration from certificate and key files
pub fn load_tls_server_config(
    cert_path: &Path,
    key_path: &Path,
    client_verification: bool,
    ca_path: Option<&Path>,
) -> Result<Arc<ServerConfig>> {
    // Load certificate chain
    let cert_bytes = std::fs::read(cert_path)
        .with_context(|| format!("Failed to open certificate file: {}", cert_path.display()))?;
    let cert_chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
        .collect::<Result<Vec<_>, _>>()
        .context("Failed to parse certificate chain")?;

    if cert_chain.is_empty() {
        return Err(anyhow::anyhow!("No certificates found in certificate file"));
    }

    // Load private key
    let key_bytes = std::fs::read(key_path)
        .with_context(|| format!("Failed to open key file: {}", key_path.display()))?;

    // Try PKCS8 first, then RSA
    let keys: Vec<PrivatePkcs8KeyDer<'static>> = PrivatePkcs8KeyDer::pem_slice_iter(&key_bytes)
        .collect::<Result<Vec<_>, _>>()
        .context("Failed to parse PKCS8 private key")?;

    let key: PrivateKeyDer<'static> = if keys.is_empty() {
        let rsa_keys: Vec<PrivatePkcs1KeyDer<'static>> =
            PrivatePkcs1KeyDer::pem_slice_iter(&key_bytes)
                .collect::<Result<Vec<_>, _>>()
                .context("Failed to parse RSA private key")?;

        if rsa_keys.is_empty() {
            return Err(anyhow::anyhow!("No private keys found in key file"));
        }
        rsa_keys[0].clone_key().into()
    } else {
        keys[0].clone_key().into()
    };

    // Build server config
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server_config = if client_verification {
        if let Some(ca_path) = ca_path {
            let ca_bytes = std::fs::read(ca_path)
                .with_context(|| format!("Failed to open CA file: {}", ca_path.display()))?;
            let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&ca_bytes)
                .collect::<Result<Vec<_>, _>>()
                .context("Failed to parse CA certificates")?;

            if ca_certs.is_empty() {
                return Err(anyhow::anyhow!("No CA certificates found"));
            }

            let mut root_store = RootCertStore::empty();
            for cert in ca_certs {
                root_store.add(cert)?;
            }

            let client_verifier = WebPkiClientVerifier::builder_with_provider(
                Arc::new(root_store),
                Arc::clone(&provider),
            )
            .build()?;

            ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .context("Failed to configure TLS protocol versions")?
                .with_client_cert_verifier(client_verifier)
                .with_single_cert(cert_chain, key)
                .context("Failed to build server config with client auth")?
        } else {
            warn!("Client verification enabled but no CA path provided, using no client auth");
            ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .context("Failed to configure TLS protocol versions")?
                .with_no_client_auth()
                .with_single_cert(cert_chain, key)
                .context("Failed to build server config")?
        }
    } else {
        ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .context("Failed to configure TLS protocol versions")?
            .with_no_client_auth()
            .with_single_cert(cert_chain, key)
            .context("Failed to build server config")?
    };

    Ok(Arc::new(server_config))
}

/// Load TLS client configuration for upstream connections
pub fn load_tls_client_config(ca_path: Option<&Path>, insecure: bool) -> Result<Arc<ClientConfig>> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    if insecure {
        warn!("TLS insecure mode enabled — server certificate verification is DISABLED");
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .context("Failed to configure TLS protocol versions")?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoServerVerification))
            .with_no_client_auth();
        return Ok(Arc::new(config));
    }

    let mut root_store = RootCertStore::empty();

    if let Some(ca_path) = ca_path {
        // Load CA certificates
        let ca_bytes = std::fs::read(ca_path)
            .with_context(|| format!("Failed to open CA file: {}", ca_path.display()))?;
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&ca_bytes)
            .collect::<Result<Vec<_>, _>>()
            .context("Failed to parse CA certificates")?;

        for cert in ca_certs {
            root_store.add(cert)?;
        }
    } else {
        // Use Mozilla root certificates via webpki-roots
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    let client_config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("Failed to configure TLS protocol versions")?
        .with_root_certificates(root_store)
        .with_no_client_auth();

    Ok(Arc::new(client_config))
}

/// TLS certificate verifier that accepts any server certificate (for --backend-tls-insecure).
#[derive(Debug)]
struct NoServerVerification;

impl ServerCertVerifier for NoServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ECDSA_NISTP521_SHA512,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}

/// Create TLS acceptor for server connections
pub fn create_tls_acceptor(server_config: Arc<ServerConfig>) -> TlsAcceptor {
    TlsAcceptor::from(server_config)
}

/// Accept TLS connection from client
pub async fn accept_tls(
    acceptor: &TlsAcceptor,
    stream: TcpStream,
) -> Result<ServerTlsStream<TcpStream>> {
    acceptor
        .accept(stream)
        .await
        .context("TLS handshake failed")
}

/// Create TLS connector for client connections
pub fn create_tls_connector(client_config: Arc<ClientConfig>) -> TlsConnector {
    TlsConnector::from(client_config)
}

/// Connect to backend with TLS
pub async fn connect_tls(
    connector: &TlsConnector,
    host: &str,
    port: u16,
) -> Result<ClientTlsStream<TcpStream>> {
    let addr = format!("{}:{}", host, port);
    let stream = TcpStream::connect(&addr)
        .await
        .with_context(|| format!("Failed to connect to {}:{}", host, port))?;

    let domain: ServerName<'static> = ServerName::try_from(host.to_owned())
        .map_err(|_| anyhow::anyhow!("Invalid hostname for TLS: {}", host))?;

    connector
        .connect(domain, stream)
        .await
        .with_context(|| format!("TLS handshake failed for {}:{}", host, port))
}
