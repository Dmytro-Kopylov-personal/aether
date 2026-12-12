use crate::cloud::CloudStorage;
use crate::hooks::HookRunner;
use crate::session::{SessionCreateRequest, SessionManager};
use crate::storage::SqliteStore;
use crate::util::sanitize_filename_component;
use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    middleware,
    response::{Html, IntoResponse, Json},
    routing::{get, post},
    Router,
};
use serde::Deserialize;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tower_http::services::ServeDir;

/// Maximum concurrent background cloud export uploads.
const MAX_CONCURRENT_CLOUD_UPLOADS: usize = 4;

// ── State ────────────────────────────────────────────────────────────────────

#[derive(Clone)]
struct AppState {
    store: Arc<SqliteStore>,
    session_manager: Option<Arc<SessionManager>>,
    api_key: Option<String>,
    cloud_storage: Option<Arc<dyn CloudStorage>>,
    cloud_upload_sem: Arc<Semaphore>,
    hook_runner: Option<Arc<HookRunner>>,
}

// ── Security headers middleware ──────────────────────────────────────────────

async fn security_headers_middleware(
    request: axum::http::Request<axum::body::Body>,
    next: middleware::Next,
) -> axum::response::Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::X_FRAME_OPTIONS,
        header::HeaderValue::from_static("DENY"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        header::HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        header::HeaderValue::from_static(
            "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self' ws: wss:; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
        ),
    );
    response
}

// ── Auth middleware ──────────────────────────────────────────────────────────

async fn auth_middleware(
    State(state): State<AppState>,
    request: axum::http::Request<axum::body::Body>,
    next: middleware::Next,
) -> Result<axum::response::Response, StatusCode> {
    // Skip auth for health endpoint
    if request.uri().path() == "/api/health" {
        return Ok(next.run(request).await);
    }

    let key = match &state.api_key {
        Some(k) => k,
        None => return Ok(next.run(request).await), // No auth configured
    };

    let authorized = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|token| crate::util::constant_time_eq(token.as_bytes(), key.as_bytes()))
        .unwrap_or(false);

    if authorized {
        Ok(next.run(request).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

// ── Query params ────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, Default)]
struct EventsParams {
    topic: Option<String>,
    kind: Option<String>,
    packet_type: Option<String>,
    from_ns: Option<u64>,
    to_ns: Option<u64>,
    limit: Option<u32>,
    offset: Option<u32>,
    direction: Option<String>,
    connection_id: Option<String>,
    sort: Option<String>,
    session_id: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
struct SearchParams {
    q: String,
    from_ns: Option<u64>,
    to_ns: Option<u64>,
    limit: Option<u32>,
    session_id: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
struct TimeRangeParams {
    from_ns: Option<u64>,
    to_ns: Option<u64>,
}

// ── Handlers ────────────────────────────────────────────────────────────────

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "ok",
    }))
}

async fn list_events(
    State(state): State<AppState>,
    Query(p): Query<EventsParams>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let limit = p.limit.unwrap_or(100).min(10000);
    let offset = p.offset.unwrap_or(0);
    let sort_desc = p.sort.as_deref() != Some("asc");

    let result = state
        .store
        .query_events(
            p.topic,
            p.kind,
            p.packet_type,
            p.from_ns,
            p.to_ns,
            limit,
            offset,
            p.direction,
            p.connection_id,
            sort_desc,
            p.session_id,
        )
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;

    Ok(Json(serde_json::json!({
        "events": result.events,
        "total": result.total,
        "limit": result.limit,
        "offset": result.offset,
    })))
}

async fn get_event(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let event = state
        .store
        .query_event_by_id(id)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;

    match event {
        Some(ev) => Ok(Json(serde_json::json!({ "event": ev }))),
        None => Err(ApiError::NotFound(format!("Event {} not found", id))),
    }
}

async fn list_topics(
    State(state): State<AppState>,
    Query(p): Query<TimeRangeParams>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let topics = state
        .store
        .query_topics(p.from_ns, p.to_ns)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;

    Ok(Json(serde_json::json!({ "topics": topics })))
}

async fn get_stats(
    State(state): State<AppState>,
    Query(p): Query<TimeRangeParams>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let stats = state
        .store
        .query_stats(p.from_ns, p.to_ns)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;

    Ok(Json(serde_json::json!({ "stats": stats })))
}

async fn search_events(
    State(state): State<AppState>,
    Query(p): Query<SearchParams>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let limit = p.limit.unwrap_or(50).min(1000);
    let result = state
        .store
        .search_events(p.q, p.from_ns, p.to_ns, limit, p.session_id)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;

    Ok(Json(serde_json::json!({
        "events": result.events,
        "total": result.total,
    })))
}

async fn list_connections(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let connections = state
        .store
        .query_connections()
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;

    Ok(Json(serde_json::json!({ "connections": connections })))
}

// ── Session handlers ───────────────────────────────────────────────────────

async fn create_session(
    State(state): State<AppState>,
    axum::Json(body): axum::Json<SessionCreateRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let sm = state
        .session_manager
        .ok_or_else(|| ApiError::NotFound("Session management requires SQLite".into()))?;
    let session = sm
        .create(body)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(Json(serde_json::json!(session)))
}

async fn list_sessions(State(state): State<AppState>) -> Result<Json<serde_json::Value>, ApiError> {
    let sm = state
        .session_manager
        .ok_or_else(|| ApiError::NotFound("Session management requires SQLite".into()))?;
    let sessions = sm
        .list()
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(Json(serde_json::json!({ "sessions": sessions })))
}

async fn get_session(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let sm = state
        .session_manager
        .ok_or_else(|| ApiError::NotFound("Session management requires SQLite".into()))?;
    let session = sm
        .get(id)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    match session {
        Some(s) => Ok(Json(serde_json::json!(s))),
        None => Err(ApiError::NotFound(format!("Session {} not found", id))),
    }
}

async fn start_session(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let sm = state
        .session_manager
        .ok_or_else(|| ApiError::NotFound("Session management requires SQLite".into()))?;
    sm.start_session(id)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    // Fire session_start hooks
    if let (Some(ref hr), Ok(Some(session))) = (&state.hook_runner, sm.get(id).await) {
        hr.fire_session_start(&session);
    }
    Ok(Json(
        serde_json::json!({ "status": "ok", "active_session_id": id }),
    ))
}

async fn stop_active_session(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let sm = state
        .session_manager
        .ok_or_else(|| ApiError::NotFound("Session management requires SQLite".into()))?;
    // Get the session before stopping (for hook context)
    let active_id = **sm.active_session_id.load();
    let session = match active_id {
        Some(id) => sm.get(id).await.unwrap_or(None),
        None => None,
    };
    sm.stop_active_session()
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    // Fire session_stop hooks
    if let (Some(ref hr), Some(ref s)) = (&state.hook_runner, &session) {
        hr.fire_session_stop(s);
    }
    Ok(Json(serde_json::json!({ "status": "ok" })))
}

async fn delete_session(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let sm = state
        .session_manager
        .ok_or_else(|| ApiError::NotFound("Session management requires SQLite".into()))?;
    sm.delete(id)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(Json(serde_json::json!({ "status": "ok" })))
}

#[derive(Deserialize, Default)]
struct ExportQuery {
    #[serde(default)]
    format: Option<String>,
}

async fn export_session(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    Query(query): Query<ExportQuery>,
) -> Result<axum::response::Response, ApiError> {
    let sm = state
        .session_manager
        .ok_or_else(|| ApiError::NotFound("Session management requires SQLite".into()))?;
    let session = sm
        .get(id)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?
        .ok_or_else(|| ApiError::NotFound(format!("Session {} not found", id)))?;
    let events = sm
        .export_events(id)
        .await
        .map_err(|e| ApiError::Internal(e.to_string()))?;

    let fmt = query.format.as_deref().unwrap_or("jsonl");
    if let Some(ref hr) = state.hook_runner {
        hr.fire_export(id, &session.name, fmt);
    }

    let as_csv = fmt == "csv";
    let as_pcap = fmt == "pcap";

    let safe_name = sanitize_filename_component(&session.name);
    let filename = format!(
        "session-{}-{}.{}",
        id,
        safe_name,
        if as_pcap {
            "pcap"
        } else if as_csv {
            "csv"
        } else {
            "jsonl"
        }
    );

    if as_pcap {
        let pcap_bytes = crate::storage::events_to_pcap(&events);
        // Bounded background upload to cloud storage
        if let Some(ref cs) = state.cloud_storage {
            match state.cloud_upload_sem.clone().try_acquire_owned() {
                Ok(permit) => {
                    let cs = cs.clone();
                    let key = format!("sessions/{}/export.pcap", id);
                    let data = pcap_bytes.clone();
                    let content_type = "application/vnd.tcpdump.pcap".to_string();
                    tokio::spawn(async move {
                        let _permit = permit;
                        if let Err(e) = cs.upload(&key, data, &content_type).await {
                            tracing::warn!(error = %e, key = %key, "Cloud upload failed");
                        } else {
                            tracing::info!(key = %key, "Exported to cloud storage");
                        }
                    });
                }
                Err(_) => {
                    tracing::warn!(
                        session_id = id,
                        "Cloud upload concurrency limit reached, skipping auto-upload"
                    );
                }
            }
        }
        return axum::response::Response::builder()
            .header("Content-Type", "application/vnd.tcpdump.pcap")
            .header(
                "Content-Disposition",
                format!("attachment; filename=\"{}\"", filename),
            )
            .body(axum::body::Body::from(pcap_bytes))
            .map_err(|e| ApiError::Internal(e.to_string()));
    }

    let (body, content_type) = if as_csv {
        (events_to_csv(&events), "text/csv")
    } else {
        let mut output = String::new();
        for ev in &events {
            let line = serde_json::to_string(ev).unwrap_or_default();
            output.push_str(&line);
            output.push('\n');
        }
        (output, "application/x-ndjson")
    };

    let ext = if as_csv { "csv" } else { "jsonl" };

    // Bounded background upload to cloud storage
    if let Some(ref cs) = state.cloud_storage {
        match state.cloud_upload_sem.clone().try_acquire_owned() {
            Ok(permit) => {
                let cs = cs.clone();
                let key = format!("sessions/{}/export.{}", id, ext);
                let data = body.clone().into_bytes();
                let ct = content_type.to_string();
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Err(e) = cs.upload(&key, data, &ct).await {
                        tracing::warn!(error = %e, key = %key, "Cloud upload failed");
                    } else {
                        tracing::info!(key = %key, "Exported to cloud storage");
                    }
                });
            }
            Err(_) => {
                tracing::warn!(
                    session_id = id,
                    "Cloud upload concurrency limit reached, skipping auto-upload"
                );
            }
        }
    }

    axum::response::Response::builder()
        .header("Content-Type", content_type)
        .header(
            "Content-Disposition",
            format!("attachment; filename=\"{}\"", filename),
        )
        .body(axum::body::Body::from(body))
        .map_err(|e| ApiError::Internal(e.to_string()))
}

fn events_to_csv(events: &[crate::storage::EventRow]) -> String {
    let mut out = String::with_capacity(events.len() * 128);

    // Header row
    out.push_str("id,timestamp_ns,connection_id,direction,kind_type,packet_type,topic,qos,payload_len,payload,session_id\n");

    for ev in events {
        push_csv_field(&mut out, &ev.id.to_string());
        out.push(',');
        push_csv_field(&mut out, &ev.timestamp_ns.to_string());
        out.push(',');
        push_csv_field(&mut out, &ev.connection_id);
        out.push(',');
        push_csv_field(&mut out, &ev.direction);
        out.push(',');
        push_csv_field(&mut out, &ev.kind_type);
        out.push(',');
        push_csv_field_opt(&mut out, &ev.packet_type);
        out.push(',');
        push_csv_field_opt(&mut out, &ev.topic);
        out.push(',');
        if let Some(q) = ev.qos {
            out.push_str(&q.to_string());
        }
        out.push(',');
        if let Some(pl) = ev.payload_len {
            out.push_str(&pl.to_string());
        }
        out.push(',');
        push_csv_field_opt(&mut out, &ev.payload);
        out.push(',');
        if let Some(sid) = ev.session_id {
            out.push_str(&sid.to_string());
        }
        out.push('\n');
    }

    out
}

fn push_csv_field(out: &mut String, val: &str) {
    // Prevent formula injection: cells starting with =, +, -, @, or tab
    // are prefixed with a single quote so Excel/Sheets treat them as text.
    let needs_prefix = val
        .chars()
        .next()
        .map(|c| matches!(c, '=' | '+' | '-' | '@' | '\t' | '\r'))
        .unwrap_or(false);

    let needs_quoting = needs_prefix
        || val.contains(',')
        || val.contains('"')
        || val.contains('\n')
        || val.contains('\r');

    if needs_quoting {
        out.push('"');
        if needs_prefix {
            out.push('\'');
        }
        for ch in val.chars() {
            if ch == '"' {
                out.push_str("\"\"");
            } else {
                out.push(ch);
            }
        }
        out.push('"');
    } else {
        out.push_str(val);
    }
}

fn push_csv_field_opt(out: &mut String, val: &Option<String>) {
    if let Some(v) = val {
        push_csv_field(out, v);
    }
}

// ── API error ────────────────────────────────────────────────────────────────

#[allow(dead_code)]
enum ApiError {
    BadRequest(String),
    NotFound(String),
    Internal(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let (status, message) = match self {
            ApiError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg),
            ApiError::NotFound(msg) => (StatusCode::NOT_FOUND, msg),
            ApiError::Internal(msg) => {
                tracing::error!(error = %msg, "Internal API error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal server error".to_string(),
                )
            }
        };
        (status, Json(serde_json::json!({ "error": message }))).into_response()
    }
}

// ── Embedded UI ──────────────────────────────────────────────────────────────

const EMBEDDED_UI_HTML: &str = include_str!("../ui/index.html");

async fn embedded_ui() -> Html<&'static str> {
    Html(EMBEDDED_UI_HTML)
}

// ── Server start ─────────────────────────────────────────────────────────────

fn build_router(state: AppState, ui_dir: Option<&str>) -> Router {
    let api_router = Router::new()
        .route("/api/health", get(health))
        .route("/api/events", get(list_events))
        .route("/api/events/:id", get(get_event))
        .route("/api/topics", get(list_topics))
        .route("/api/stats", get(get_stats))
        .route("/api/search", get(search_events))
        .route("/api/connections", get(list_connections))
        .route("/api/sessions", get(list_sessions).post(create_session))
        .route("/api/sessions/:id", get(get_session).delete(delete_session))
        .route("/api/sessions/:id/start", post(start_session))
        .route("/api/sessions/stop", post(stop_active_session))
        .route("/api/sessions/:id/export", get(export_session))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    let app = match ui_dir {
        Some(dir) => api_router
            .fallback_service(ServeDir::new(dir))
            .with_state(state),
        None => {
            let ui_router = Router::new()
                .route("/", get(embedded_ui))
                .route("/index.html", get(embedded_ui));
            api_router.merge(ui_router).with_state(state)
        }
    };

    app.layer(middleware::from_fn(security_headers_middleware))
}

#[allow(clippy::too_many_arguments)]
pub async fn start_http_server(
    bind_addr: &str,
    port: u16,
    ui_dir: Option<&str>,
    store: Arc<SqliteStore>,
    session_manager: Option<Arc<SessionManager>>,
    api_key: Option<&str>,
    cloud_storage: Option<Arc<dyn CloudStorage>>,
    hook_runner: Option<Arc<HookRunner>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let state = AppState {
        store,
        session_manager,
        api_key: api_key.map(|s| s.to_string()),
        cloud_storage,
        cloud_upload_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_CLOUD_UPLOADS)),
        hook_runner,
    };

    let app = build_router(state, ui_dir);

    let addr = format!("{}:{}", bind_addr, port);
    tracing::info!(
        addr = %addr,
        ui_source = ui_dir.unwrap_or("embedded"),
        "HTTP server starting"
    );

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    async fn spawn_test_server(
        ui_dir: Option<&str>,
        api_key: Option<&str>,
    ) -> (u16, tokio::task::JoinHandle<()>, tempfile::TempDir) {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("test.db");
        let store = Arc::new(SqliteStore {
            db_path: db_path.to_string_lossy().into_owned(),
        });
        let state = AppState {
            store,
            session_manager: None,
            api_key: api_key.map(|s| s.to_string()),
            cloud_storage: None,
            cloud_upload_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_CLOUD_UPLOADS)),
            hook_runner: None,
        };
        let app = build_router(state, ui_dir);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (port, handle, dir)
    }

    #[tokio::test]
    async fn test_embedded_ui_served_when_ui_dir_not_set() {
        let (port, handle, _dir) = spawn_test_server(None, Some("secret-key")).await;
        let client = reqwest::Client::new();

        for path in ["/", "/index.html"] {
            let resp = client
                .get(format!("http://127.0.0.1:{}{}", port, path))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let content_type = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap();
            assert!(content_type.starts_with("text/html"));
            assert_eq!(
                resp.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
                "nosniff"
            );
            assert_eq!(resp.headers().get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
            assert!(resp
                .headers()
                .get(header::CONTENT_SECURITY_POLICY)
                .is_some());
            let body = resp.text().await.unwrap();
            assert!(body.contains("<!DOCTYPE html>"));
        }

        // API routes remain protected by auth middleware
        let unauth = client
            .get(format!("http://127.0.0.1:{}/api/events", port))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        handle.abort();
    }

    #[tokio::test]
    async fn test_custom_ui_dir_overrides_embedded_ui() {
        let ui_tmp = tempdir().unwrap();
        std::fs::write(ui_tmp.path().join("index.html"), "<html>custom ui</html>").unwrap();

        let (port, handle, _dir) = spawn_test_server(ui_tmp.path().to_str(), None).await;
        let resp = reqwest::get(format!("http://127.0.0.1:{}/", port))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await.unwrap(), "<html>custom ui</html>");

        handle.abort();
    }
}
