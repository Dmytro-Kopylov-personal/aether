//! TLS test utilities and certificate generation

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// TLS test certificates and configuration
pub struct TlsTestCerts {
    pub temp_dir: TempDir,
    pub ca_cert: PathBuf,
    pub server_cert: PathBuf,
    pub server_key: PathBuf,
    pub client_cert: PathBuf,
    pub client_key: PathBuf,
}

impl TlsTestCerts {
    /// Generate test TLS certificates for testing
    ///
    /// Creates a CA and server/client certificates in a temporary directory.
    /// Uses openssl if available, otherwise returns an error.
    pub fn generate() -> Result<Self> {
        let temp_dir = TempDir::new().context("Failed to create temp directory")?;

        let ca_cert = temp_dir.path().join("ca.crt");
        let ca_key = temp_dir.path().join("ca.key");
        let server_cert = temp_dir.path().join("server.crt");
        let server_key = temp_dir.path().join("server.key");
        let server_csr = temp_dir.path().join("server.csr");
        let client_cert = temp_dir.path().join("client.crt");
        let client_key = temp_dir.path().join("client.key");
        let client_csr = temp_dir.path().join("client.csr");

        // Check if openssl is available
        if !Self::openssl_available() {
            return Err(anyhow::anyhow!(
                "openssl not available. Install openssl to run TLS tests."
            ));
        }

        // Generate CA private key
        std::process::Command::new("openssl")
            .args(["genrsa", "-out", ca_key.to_str().unwrap(), "2048"])
            .output()
            .context("Failed to generate CA key")?;

        // Generate CA certificate
        std::process::Command::new("openssl")
            .args([
                "req",
                "-new",
                "-x509",
                "-days",
                "365",
                "-key",
                ca_key.to_str().unwrap(),
                "-out",
                ca_cert.to_str().unwrap(),
                "-subj",
                "/CN=Test CA",
            ])
            .output()
            .context("Failed to generate CA cert")?;

        // Generate server private key
        std::process::Command::new("openssl")
            .args(["genrsa", "-out", server_key.to_str().unwrap(), "2048"])
            .output()
            .context("Failed to generate server key")?;

        // Generate server CSR with SAN extension
        let server_conf = temp_dir.path().join("server.conf");
        std::fs::write(
            &server_conf,
            "[req]\n\
            distinguished_name=req\n\
            [req]\n\
            [v3_req]\n\
            basicConstraints=CA:FALSE\n\
            keyUsage=nonRepudiation,digitalSignature,keyEncipherment\n\
            subjectAltName=@alt_names\n\
            [alt_names]\n\
            DNS.1=localhost\n\
            IP.1=127.0.0.1\n\
            IP.2=::1\n",
        )
        .context("Failed to write server config")?;

        std::process::Command::new("openssl")
            .args([
                "req",
                "-new",
                "-key",
                server_key.to_str().unwrap(),
                "-out",
                server_csr.to_str().unwrap(),
                "-subj",
                "/CN=localhost",
                "-config",
                server_conf.to_str().unwrap(),
                "-extensions",
                "v3_req",
            ])
            .output()
            .context("Failed to generate server CSR")?;

        // Sign server certificate with SAN
        std::process::Command::new("openssl")
            .args([
                "x509",
                "-req",
                "-days",
                "365",
                "-in",
                server_csr.to_str().unwrap(),
                "-CA",
                ca_cert.to_str().unwrap(),
                "-CAkey",
                ca_key.to_str().unwrap(),
                "-CAcreateserial",
                "-out",
                server_cert.to_str().unwrap(),
                "-extensions",
                "v3_req",
                "-extfile",
                server_conf.to_str().unwrap(),
            ])
            .output()
            .context("Failed to sign server cert")?;

        // Generate client private key
        std::process::Command::new("openssl")
            .args(["genrsa", "-out", client_key.to_str().unwrap(), "2048"])
            .output()
            .context("Failed to generate client key")?;

        // Generate client CSR
        std::process::Command::new("openssl")
            .args([
                "req",
                "-new",
                "-key",
                client_key.to_str().unwrap(),
                "-out",
                client_csr.to_str().unwrap(),
                "-subj",
                "/CN=test-client",
            ])
            .output()
            .context("Failed to generate client CSR")?;

        // Sign client certificate with clientAuth extension
        let client_conf = temp_dir.path().join("client.conf");
        std::fs::write(
            &client_conf,
            "[req]\n\
            distinguished_name=req\n\
            [v3_req]\n\
            basicConstraints=CA:FALSE\n\
            keyUsage=digitalSignature,keyEncipherment\n\
            extendedKeyUsage=clientAuth\n",
        )
        .context("Failed to write client config")?;

        std::process::Command::new("openssl")
            .args([
                "x509",
                "-req",
                "-days",
                "365",
                "-in",
                client_csr.to_str().unwrap(),
                "-CA",
                ca_cert.to_str().unwrap(),
                "-CAkey",
                ca_key.to_str().unwrap(),
                "-CAcreateserial",
                "-out",
                client_cert.to_str().unwrap(),
                "-extensions",
                "v3_req",
                "-extfile",
                client_conf.to_str().unwrap(),
            ])
            .output()
            .context("Failed to sign client cert")?;

        Ok(Self {
            temp_dir,
            ca_cert,
            server_cert,
            server_key,
            client_cert,
            client_key,
        })
    }

    /// Check if openssl is available
    fn openssl_available() -> bool {
        std::process::Command::new("openssl")
            .arg("version")
            .output()
            .is_ok()
    }

    /// Get CA certificate path
    pub fn ca_cert_path(&self) -> &Path {
        &self.ca_cert
    }

    /// Get server certificate path
    pub fn server_cert_path(&self) -> &Path {
        &self.server_cert
    }

    /// Get server key path
    pub fn server_key_path(&self) -> &Path {
        &self.server_key
    }

    /// Get client certificate path
    pub fn client_cert_path(&self) -> &Path {
        &self.client_cert
    }

    /// Get client key path
    pub fn client_key_path(&self) -> &Path {
        &self.client_key
    }

    /// Get certificate directory path
    pub fn cert_dir(&self) -> &Path {
        self.temp_dir.path()
    }
}

/// TLS test configuration
pub struct TlsTestConfig {
    pub certs: TlsTestCerts,
    pub verify_client: bool,
    pub verify_server: bool,
}

impl TlsTestConfig {
    /// Create TLS test configuration
    pub fn new(verify_client: bool, verify_server: bool) -> Result<Self> {
        let certs = TlsTestCerts::generate()?;
        Ok(Self {
            certs,
            verify_client,
            verify_server,
        })
    }

    /// Create TLS test config with client verification
    pub fn with_client_verification() -> Result<Self> {
        Self::new(true, true)
    }

    /// Create TLS test config without client verification
    pub fn without_client_verification() -> Result<Self> {
        Self::new(false, true)
    }
}
