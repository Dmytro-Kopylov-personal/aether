//! Test utility functions

use std::collections::HashSet;
use std::net::TcpListener;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

/// Global registry of ports already handed out within this test process.
///
/// `find_available_port` uses OS port-0 binding to obtain a free port, but the
/// OS recycles numbers quickly when many tests run in parallel.  Two concurrent
/// callers can therefore receive the same port — a classic TOCTOU race that
/// causes "Address already in use" errors when external processes (mosquitto)
/// try to bind.  Tracking handed-out ports inside the process eliminates that
/// within-binary collision without serialising the tests themselves.
static CLAIMED_PORTS: LazyLock<Mutex<HashSet<u16>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

/// Find an available port for testing, guaranteed unique within this process.
pub fn find_available_port() -> u16 {
    let mut claimed = CLAIMED_PORTS.lock().expect("port registry poisoned");
    loop {
        let listener =
            TcpListener::bind("127.0.0.1:0").expect("Failed to bind to OS-assigned port");
        let port = listener
            .local_addr()
            .expect("Failed to get local address")
            .port();
        // Drop the listener so the external process can bind to the port.
        drop(listener);
        if claimed.insert(port) {
            return port;
        }
        // Port was already handed out in this run — ask the OS for another one.
    }
}

/// Wait for a condition to become true
pub async fn wait_for<F>(mut condition: F, timeout_duration: Duration) -> bool
where
    F: FnMut() -> bool,
{
    let start = std::time::Instant::now();
    while start.elapsed() < timeout_duration {
        if condition() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// Wait for a condition with async check
pub async fn wait_for_async<F, Fut>(mut condition: F, timeout_duration: Duration) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = std::time::Instant::now();
    while start.elapsed() < timeout_duration {
        if condition().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// Assert that a condition becomes true within timeout
pub async fn assert_eventually<F>(condition: F, timeout_duration: Duration, message: &str)
where
    F: FnMut() -> bool,
{
    assert!(
        wait_for(condition, timeout_duration).await,
        "{} (timeout: {:?})",
        message,
        timeout_duration
    );
}

/// Assert that an async condition becomes true within timeout
pub async fn assert_eventually_async<F, Fut>(
    condition: F,
    timeout_duration: Duration,
    message: &str,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    assert!(
        wait_for_async(condition, timeout_duration).await,
        "{} (timeout: {:?})",
        message,
        timeout_duration
    );
}

/// Test timeout duration (5 seconds)
pub const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Short test timeout (1 second)
pub const SHORT_TIMEOUT: Duration = Duration::from_secs(1);
