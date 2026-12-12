//! Cloud storage backends for session exports (S3/MinIO + mock for testing).

use async_trait::async_trait;
#[cfg(test)]
use std::collections::HashMap;
#[cfg(test)]
use tokio::sync::Mutex;

// ── Trait ──────────────────────────────────────────────────────────────────────

#[allow(clippy::double_must_use)]
#[async_trait]
pub trait CloudStorage: Send + Sync {
    /// Upload an object to the bucket. The `key` is the object path.
    async fn upload(&self, key: &str, data: Vec<u8>, content_type: &str) -> Result<(), String>;
}

// ── Mock (in-memory) ───────────────────────────────────────────────────────────

/// In-memory mock for tests. Stores objects in a `HashMap`.
/// Supports inspection methods for test assertions.
#[cfg(test)]
pub struct MockCloudStorage {
    objects: Mutex<HashMap<String, StoredObject>>,
}

#[cfg(test)]
struct StoredObject;

#[cfg(test)]
impl MockCloudStorage {
    /// Return the number of stored objects (for test assertions).
    pub async fn object_count(&self) -> usize {
        self.objects.lock().await.len()
    }

    /// Check if a key exists (for test assertions).
    pub async fn contains_key(&self, key: &str) -> bool {
        self.objects.lock().await.contains_key(key)
    }
}

#[cfg(test)]
impl Default for MockCloudStorage {
    fn default() -> Self {
        Self {
            objects: Mutex::new(HashMap::new()),
        }
    }
}

#[cfg(test)]
#[async_trait]
impl CloudStorage for MockCloudStorage {
    async fn upload(&self, key: &str, _data: Vec<u8>, _content_type: &str) -> Result<(), String> {
        self.objects
            .lock()
            .await
            .insert(key.to_string(), StoredObject);
        Ok(())
    }
}

// ── S3 / MinIO backend ────────────────────────────────────────────────────────

/// Lightweight S3-compatible storage using SigV4 signing over reqwest.
pub struct S3Storage {
    client: reqwest::Client,
    endpoint: String,
    bucket: String,
    access_key: String,
    secret_key: String,
    region: String,
}

impl S3Storage {
    pub fn new(
        endpoint: String,
        bucket: String,
        access_key: String,
        secret_key: String,
        region: String,
    ) -> Result<Self, String> {
        if bucket.is_empty()
            || bucket.contains('/')
            || bucket.contains('\\')
            || bucket.contains("..")
            || bucket.chars().any(char::is_whitespace)
        {
            return Err(format!("Invalid S3 bucket name: '{}'", bucket));
        }
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(60))
            .build()
            .map_err(|e| format!("Failed to create HTTP client: {}", e))?;
        Ok(Self {
            client,
            endpoint: endpoint.trim_end_matches('/').to_string(),
            bucket,
            access_key,
            secret_key,
            region,
        })
    }

    /// Build the full URL for an object key.
    fn object_url(&self, key: &str) -> String {
        format!(
            "{}/{}/{}",
            self.endpoint,
            self.bucket,
            key.trim_start_matches('/')
        )
    }

    /// Compute AWS Signature V4 for a request.
    fn sign(
        &self,
        method: &str,
        url: &str,
        payload_hash: &str,
        amz_date: &str,
        date_stamp: &str,
        content_type: &str,
    ) -> String {
        use std::collections::BTreeMap;
        let uri_path = url.split('/').skip(3).collect::<Vec<_>>().join("/");
        let uri_path = format!("/{}", uri_path);

        let mut headers: BTreeMap<&str, &str> = BTreeMap::new();
        headers.insert(
            "host",
            self.endpoint.split("://").nth(1).unwrap_or(&self.endpoint),
        );
        headers.insert("x-amz-content-sha256", payload_hash);
        headers.insert("x-amz-date", amz_date);
        if content_type != "application/octet-stream" {
            headers.insert("content-type", content_type);
        }

        let mut signed_headers = headers.keys().cloned().collect::<Vec<_>>();
        signed_headers.sort();
        let signed_headers_str = signed_headers.join(";");

        let mut canonical_headers = String::new();
        for h in &signed_headers {
            canonical_headers.push_str(&format!("{}:{}\n", h, headers[h]));
        }

        let canonical_request = format!(
            "{}\n{}\n\n{}\n{}\n{}",
            method, uri_path, canonical_headers, signed_headers_str, payload_hash
        );

        let canonical_request_hash = sha256_hash(canonical_request.as_bytes());

        let credential_scope = format!("{}/{}/{}/aws4_request", date_stamp, self.region, "s3");

        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            amz_date, credential_scope, canonical_request_hash
        );

        let signing_key = derive_signing_key(&self.secret_key, date_stamp, &self.region, "s3");
        let signature = hmac_sha256_hex(&signing_key, string_to_sign.as_bytes());

        format!(
            "AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders={},Signature={}",
            self.access_key, credential_scope, signed_headers_str, signature
        )
    }
}

#[async_trait]
impl CloudStorage for S3Storage {
    async fn upload(&self, key: &str, data: Vec<u8>, content_type: &str) -> Result<(), String> {
        let url = self.object_url(key);
        let payload_hash = sha256_hash(&data);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let amz_date = format_amz_date(now.as_secs());
        let date_stamp = &amz_date[..8];

        let authorization = self.sign(
            "PUT",
            &url,
            &payload_hash,
            &amz_date,
            date_stamp,
            content_type,
        );

        let resp = self
            .client
            .put(&url)
            .header(
                "Host",
                url.split("://")
                    .nth(1)
                    .unwrap_or("")
                    .split('/')
                    .next()
                    .unwrap_or(""),
            )
            .header("Content-Type", content_type)
            .header("x-amz-content-sha256", &payload_hash)
            .header("x-amz-date", &amz_date)
            .header("Authorization", &authorization)
            .body(data)
            .send()
            .await
            .map_err(|e| format!("S3 upload failed: {}", e))?;

        if resp.status().is_success() {
            Ok(())
        } else {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            Err(format!("S3 upload returned {}: {}", status, body))
        }
    }
}

// ── SigV4 helpers ─────────────────────────────────────────────────────────────

fn sha256_hash(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn hmac_sha256_hex(key: &[u8], data: &[u8]) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC key");
    mac.update(data);
    hex::encode(mac.finalize().into_bytes())
}

fn derive_signing_key(secret_key: &str, date_stamp: &str, region: &str, service: &str) -> Vec<u8> {
    let k_date = hmac_sign(
        format!("AWS4{}", secret_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sign(&k_date, region.as_bytes());
    let k_service = hmac_sign(&k_region, service.as_bytes());
    hmac_sign(&k_service, b"aws4_request")
}

fn hmac_sign(key: &[u8], data: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn format_amz_date(secs: u64) -> String {
    use std::fmt::Write;
    // secs since epoch → YYYYMMDD'T'HHMMSS'Z'
    let total_days = secs / 86400;
    let remaining_secs = secs % 86400;
    let hours = remaining_secs / 3600;
    let minutes = (remaining_secs % 3600) / 60;
    let secs = remaining_secs % 60;

    // Days since epoch → date
    let (y, m, d) = days_to_date(total_days as i64);
    let mut s = String::with_capacity(16);
    write!(
        s,
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        y, m, d, hours, minutes, secs
    )
    .unwrap();
    s
}

fn days_to_date(days: i64) -> (i64, u32, u32) {
    // Algorithm from Howard Hinnant
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

// ── Tests ──────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_mock_upload() {
        let storage = MockCloudStorage::default();
        storage
            .upload(
                "sessions/1/export.jsonl",
                b"hello world".to_vec(),
                "application/x-ndjson",
            )
            .await
            .expect("upload");
        assert!(storage.contains_key("sessions/1/export.jsonl").await);
        assert_eq!(storage.object_count().await, 1);
    }

    #[tokio::test]
    async fn test_mock_contains_key() {
        let storage = MockCloudStorage::default();
        storage
            .upload("key1", vec![1, 2, 3], "application/octet-stream")
            .await
            .ok();
        assert!(storage.contains_key("key1").await);
        assert!(!storage.contains_key("key2").await);
    }

    #[test]
    fn test_sha256_empty() {
        let hash = sha256_hash(b"");
        assert_eq!(
            hash,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn test_days_to_date() {
        // 2020-01-01 = 18262 days since 1970-01-01
        let (y, m, d) = days_to_date(18262);
        assert_eq!((y, m, d), (2020, 1, 1));

        // 2025-06-15 = 20254 days since 1970-01-01
        let (y, m, d) = days_to_date(20254);
        assert_eq!((y, m, d), (2025, 6, 15));
    }

    #[test]
    fn test_s3_rejects_invalid_bucket_names() {
        for bad in ["", "../escape", "bucket/sub", "has space", "a\\b"] {
            let res = S3Storage::new(
                "https://s3.amazonaws.com".into(),
                bad.into(),
                "ak".into(),
                "sk".into(),
                "us-east-1".into(),
            );
            assert!(res.is_err(), "expected bucket '{}' to be rejected", bad);
        }
    }
}
