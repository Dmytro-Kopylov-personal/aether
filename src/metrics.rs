use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;

/// Install the Prometheus exporter and start listening on `bind_addr:port`.
/// Should be called once at startup when `--metrics-port` is provided.
pub fn start_metrics_server(bind_addr: &str, port: u16) -> anyhow::Result<()> {
    let addr: SocketAddr = format!("{}:{}", bind_addr, port).parse()?;
    PrometheusBuilder::new()
        .with_http_listener(addr)
        .install()?;
    tracing::info!(addr = %addr, "Prometheus metrics server started");
    Ok(())
}
