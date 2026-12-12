//! Minimal synchronous HTTP client for talking to the Aether REST API.
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

pub struct Client {
    addr: SocketAddr,
    host_header: String,
    api_key: Option<String>,
}

#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub body: String,
}

const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

fn contains_crlf(s: &str) -> bool {
    s.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0)
}

impl Client {
    /// Create a client targeting `host:port` with an optional API key.
    pub fn new(host: &str, port: u16, api_key: Option<String>) -> Result<Self, String> {
        if contains_crlf(host) {
            return Err("Invalid host: contains CR/LF".to_string());
        }
        if let Some(ref key) = api_key {
            if contains_crlf(key) {
                return Err("Invalid API key: contains CR/LF".to_string());
            }
        }
        let addr = resolve_host(host, port)?;
        let host_header = if host.contains(':') {
            format!("[{}]:{}", host, port)
        } else {
            format!("{}:{}", host, port)
        };
        Ok(Self {
            addr,
            host_header,
            api_key,
        })
    }

    pub fn get(&self, path: &str) -> Result<Response, String> {
        self.request("GET", path, None)
    }

    pub fn post(&self, path: &str, body: Option<&str>) -> Result<Response, String> {
        self.request("POST", path, body)
    }

    pub fn delete(&self, path: &str) -> Result<Response, String> {
        self.request("DELETE", path, None)
    }

    fn request(&self, method: &str, path: &str, body: Option<&str>) -> Result<Response, String> {
        if contains_crlf(path) {
            return Err("Invalid request path: contains CR/LF".to_string());
        }
        let mut stream = TcpStream::connect_timeout(&self.addr, Duration::from_secs(5))
            .map_err(|e| format!("Connection failed: {}", e))?;
        stream.set_read_timeout(Some(Duration::from_secs(10))).ok();

        let body_bytes = body.unwrap_or("");
        let auth_header = if let Some(ref key) = self.api_key {
            format!("Authorization: Bearer {}\r\n", key)
        } else {
            String::new()
        };
        let req = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            method, path, self.host_header, auth_header, body_bytes.len(), body_bytes
        );

        stream
            .write_all(req.as_bytes())
            .map_err(|e| format!("Write failed: {}", e))?;

        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader
            .read_line(&mut status_line)
            .map_err(|e| format!("Read failed: {}", e))?;

        let status = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        if status == 0 {
            return Err(format!("Bad HTTP response: {}", status_line.trim()));
        }

        // Read headers — skip 1xx informational responses
        let mut content_length = 0usize;
        loop {
            let mut line = String::new();
            reader
                .read_line(&mut line)
                .map_err(|e| format!("Read failed: {}", e))?;
            let line = line.trim().to_string();
            if line.is_empty() {
                break;
            }
            if let Some(val) = line.to_lowercase().strip_prefix("content-length:") {
                content_length = val.trim().parse().unwrap_or(0);
            }
        }

        let body: String = if content_length > 0 {
            if content_length > MAX_RESPONSE_BYTES {
                return Err(format!(
                    "Response too large: {} bytes (max {})",
                    content_length, MAX_RESPONSE_BYTES
                ));
            }
            let mut buf = Vec::new();
            reader
                .take(content_length as u64)
                .read_to_end(&mut buf)
                .map_err(|e| format!("Read body failed: {}", e))?;
            String::from_utf8_lossy(&buf).to_string()
        } else {
            let mut buf = Vec::new();
            reader
                .take(MAX_RESPONSE_BYTES as u64)
                .read_to_end(&mut buf)
                .map_err(|e| format!("Read body failed: {}", e))?;
            String::from_utf8_lossy(&buf).to_string()
        };

        Ok(Response { status, body })
    }
}

fn resolve_host(host: &str, port: u16) -> Result<SocketAddr, String> {
    // Try direct IP parse first
    if let Ok(addr) = format!("{}:{}", host, port).parse::<SocketAddr>() {
        return Ok(addr);
    }
    // Fall back to DNS resolution
    let addr_str = format!("{}:{}", host, port);
    let mut addrs = addr_str
        .to_socket_addrs()
        .map_err(|e| format!("Failed to resolve {}: {}", addr_str, e))?;
    addrs
        .next()
        .ok_or_else(|| format!("No addresses found for {}", addr_str))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rejects_crlf_in_host_and_api_key() {
        assert!(Client::new("127.0.0.1\r\nX-Bad: 1", 8080, None).is_err());
        assert!(Client::new("127.0.0.1", 8080, Some("key\r\nX-Injected: 1".into())).is_err());
    }
}
