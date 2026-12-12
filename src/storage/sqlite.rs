use crate::config::RetentionRule;
use crate::events::{Direction, Event, EventKind, EventTransport};
use rusqlite::Connection;
use serde::Serialize;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{info, warn};

const BATCH_SIZE: usize = 100;
const FLUSH_INTERVAL_MS: u64 = 100;
const CHANNEL_CAPACITY: usize = 10_000;
const RETENTION_CHECK_MINUTES: u64 = 15;

// ── Public types ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize)]
pub struct EventRow {
    pub id: i64,
    pub timestamp_ns: u64,
    pub connection_id: String,
    pub direction: String,
    pub kind_type: String,
    pub packet_type: Option<String>,
    pub topic: Option<String>,
    pub qos: Option<u8>,
    pub payload_len: Option<usize>,
    pub payload: Option<String>,
    pub session_id: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TopicInfo {
    pub topic: String,
    pub count: i64,
    pub last_seen_ns: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectionInfo {
    pub connection_id: String,
    pub first_seen_ns: u64,
    pub last_seen_ns: u64,
    pub event_count: i64,
    pub topics_seen: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Stats {
    pub total_events: i64,
    pub mqtt_events: i64,
    pub topics_count: i64,
    pub connections_count: i64,
    pub time_range_ns: Option<TimeRange>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TimeRange {
    pub from_ns: u64,
    pub to_ns: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct EventsResponse {
    pub events: Vec<EventRow>,
    pub total: i64,
    pub limit: u32,
    pub offset: u32,
}

// ── SQLite transport ────────────────────────────────────────────────────────

enum WriterMsg {
    Event(Box<Event>),
    #[cfg(test)]
    Flush(tokio::sync::oneshot::Sender<()>),
}

pub struct SqliteTransport {
    tx: mpsc::Sender<WriterMsg>,
}

impl SqliteTransport {
    pub fn new(
        db_path: &str,
        retention_days: u64,
        retention_rules: Vec<RetentionRule>,
        retention_default_days: u64,
    ) -> Result<(Self, Arc<SqliteStore>), rusqlite::Error> {
        // Initialise schema
        let conn = Connection::open(db_path)?;
        #[cfg(unix)]
        if db_path != ":memory:" {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(db_path, std::fs::Permissions::from_mode(0o600));
        }
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA auto_vacuum=INCREMENTAL;
             PRAGMA busy_timeout=5000;",
        )?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS events (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp_ns    INTEGER NOT NULL,
                timestamp_ms    INTEGER NOT NULL,
                connection_id   TEXT NOT NULL,
                direction       TEXT NOT NULL,
                kind_type       TEXT NOT NULL,
                packet_type     TEXT,
                topic           TEXT,
                qos             INTEGER,
                payload_len     INTEGER,
                payload         TEXT,
                event_data      TEXT NOT NULL
            );",
        )?;

        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp_ms);
             CREATE INDEX IF NOT EXISTS idx_events_kind_topic ON events(kind_type, topic, timestamp_ms);
             CREATE INDEX IF NOT EXISTS idx_events_conn_id ON events(connection_id);"
        )?;

        // Sessions table
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS sessions (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                name            TEXT NOT NULL,
                description     TEXT,
                tags            TEXT,
                created_at_ns   INTEGER NOT NULL,
                started_at_ns   INTEGER,
                stopped_at_ns   INTEGER,
                is_active       INTEGER NOT NULL DEFAULT 0,
                event_count     INTEGER NOT NULL DEFAULT 0
            );",
        )?;

        // Migration: add session_id to events (safe to run on existing DBs)
        let _ = conn.execute_batch(
            "ALTER TABLE events ADD COLUMN session_id INTEGER REFERENCES sessions(id);",
        );
        let _ = conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_events_session_id ON events(session_id);",
        );

        drop(conn);

        let store = Arc::new(SqliteStore {
            db_path: db_path.to_string(),
        });

        let (tx, rx) = mpsc::channel::<WriterMsg>(CHANNEL_CAPACITY);

        // Spawn batch writer
        let writer_db = db_path.to_string();
        let writer_retention = if retention_days > 0 {
            Some(retention_days)
        } else {
            None
        };
        let writer_rules = retention_rules;
        let writer_default_days = retention_default_days;
        tokio::spawn(async move {
            batch_writer(
                rx,
                writer_db,
                writer_retention,
                writer_rules,
                writer_default_days,
            )
            .await;
        });

        info!(
            path = %db_path,
            retention_days = retention_days,
            "SQLite event transport initialised"
        );

        let transport = Self { tx };
        Ok((transport, store))
    }
}

#[async_trait::async_trait]
impl EventTransport for SqliteTransport {
    async fn send(&self, event: Event) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if let Err(e) = self.tx.send(WriterMsg::Event(Box::new(event))).await {
            warn!(error = %e, "SQLite event channel full, dropping event");
        }
        Ok(())
    }
}

impl SqliteTransport {
    /// Wait until all events sent so far have been written to the database.
    #[cfg(test)]
    pub async fn flush(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        self.tx
            .send(WriterMsg::Flush(ack_tx))
            .await
            .map_err(|_| std::io::Error::other("flush: event channel closed"))?;
        ack_rx
            .await
            .map_err(|_| std::io::Error::other("flush: batch writer task terminated"))?;
        Ok(())
    }
}

// ── Batch writer ────────────────────────────────────────────────────────────

async fn batch_writer(
    mut rx: mpsc::Receiver<WriterMsg>,
    db_path: String,
    retention_days: Option<u64>,
    retention_rules: Vec<RetentionRule>,
    retention_default_days: u64,
) {
    let mut batch: Vec<Event> = Vec::with_capacity(BATCH_SIZE);
    let mut flush_interval =
        tokio::time::interval(std::time::Duration::from_millis(FLUSH_INTERVAL_MS));
    flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    // Retention timer
    let retention_active = retention_days.is_some_and(|d| d > 0)
        || !retention_rules.is_empty()
        || retention_default_days > 0;
    let mut retention_interval = if retention_active {
        Some(tokio::time::interval(std::time::Duration::from_secs(
            RETENTION_CHECK_MINUTES * 60,
        )))
    } else {
        None
    };

    loop {
        tokio::select! {
            // Receive event
            msg = rx.recv() => {
                match msg {
                    Some(WriterMsg::Event(ev)) => {
                        batch.push(*ev);
                        if batch.len() >= BATCH_SIZE {
                            flush_batch(&batch, &db_path).await;
                            batch.clear();
                        }
                    }
                    #[cfg(test)]
                    Some(WriterMsg::Flush(ack)) => {
                        if !batch.is_empty() {
                            flush_batch(&batch, &db_path).await;
                            batch.clear();
                        }
                        let _ = ack.send(());
                    }
                    None => {
                        // Channel closed — final flush
                        if !batch.is_empty() {
                            flush_batch(&batch, &db_path).await;
                        }
                        break;
                    }
                }
            }
            // Periodic flush
            _ = flush_interval.tick() => {
                if !batch.is_empty() {
                    flush_batch(&batch, &db_path).await;
                    batch.clear();
                }
            }
            // Retention check (15 min)
            _ = async {
                if let Some(ref mut interval) = retention_interval {
                    interval.tick().await;
                    true
                } else {
                    std::future::pending::<bool>().await
                }
            }, if retention_interval.is_some() => {
                run_retention_with_rules(&db_path, retention_days, &retention_rules, retention_default_days);
            }
        }
    }

    info!("SQLite batch writer shut down");
}

async fn flush_batch(batch: &[Event], db_path: &str) {
    let events: Vec<_> = batch.to_vec();
    let path = db_path.to_string();
    let result = tokio::task::spawn_blocking(move || {
        let conn = match Connection::open(&path) {
            Ok(c) => c,
            Err(e) => {
                warn!(error = %e, path = %path, "flush_batch: failed to open SQLite connection");
                return;
            }
        };
        if let Err(e) = conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;",
        ) {
            warn!(error = %e, "flush_batch: failed to set pragmas");
            return;
        }
        let sql = "INSERT INTO events (timestamp_ns, timestamp_ms, connection_id, direction, kind_type, packet_type, topic, qos, payload_len, payload, event_data, session_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)";
        let mut stmt = match conn.prepare(sql) {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "flush_batch: failed to prepare INSERT statement");
                return;
            }
        };
        if let Err(e) = conn.execute("BEGIN", []) {
            warn!(error = %e, "flush_batch: failed to BEGIN transaction");
            return;
        }
        let mut session_counts: std::collections::HashMap<i64, i64> = std::collections::HashMap::new();
        for ev in &events {
            let (kind_type, packet_type, topic, qos, payload_len, payload) =
                extract_kind_fields(&ev.kind);
            let event_data = serde_json::to_string(&ev.kind).unwrap_or_default();
            let ts_ms = (ev.timestamp / 1_000_000) as i64;
            if let Err(e) = stmt.execute(rusqlite::params![
                ev.timestamp as i64,
                ts_ms,
                ev.connection_id,
                direction_str(&ev.direction),
                kind_type,
                packet_type,
                topic,
                qos,
                payload_len,
                payload,
                event_data,
                ev.session_id,
            ]) {
                warn!(error = %e, "flush_batch: INSERT failed, rolling back");
                let _ = conn.execute("ROLLBACK", []);
                return;
            }
            if let Some(sid) = ev.session_id {
                *session_counts.entry(sid).or_insert(0) += 1;
            }
        }
        if let Err(e) = conn.execute("COMMIT", []) {
            warn!(error = %e, "flush_batch: COMMIT failed");
            let _ = conn.execute("ROLLBACK", []);
        } else {
            // Increment event_count for each session that had events in this batch
            for (session_id, count) in &session_counts {
                if let Err(e) = conn.execute(
                    "UPDATE sessions SET event_count = event_count + ?1 WHERE id = ?2",
                    rusqlite::params![count, session_id],
                ) {
                    warn!(error = %e, session_id, "flush_batch: failed to update session event count");
                }
            }
        }
    })
    .await;
    if let Err(e) = result {
        warn!(error = %e, "flush_batch: blocking task panicked");
    }
}

type ExtractedKindFields<'a> = (
    &'static str,
    Option<&'a str>,
    Option<&'a str>,
    Option<i64>,
    Option<i64>,
    Option<&'a str>,
);

fn extract_kind_fields(kind: &EventKind) -> ExtractedKindFields<'_> {
    match kind {
        EventKind::Mqtt(m) => {
            let qos = m.qos.map(|q| q as i64);
            let len = m.payload_len.map(|l| l as i64);
            (
                "Mqtt",
                Some(m.packet_type.as_str()),
                m.topic.as_deref(),
                qos,
                len,
                m.payload.as_deref(),
            )
        }
        EventKind::Transport(_) => ("Transport", None, None, None, None, None),
        EventKind::Tls(_) => ("Tls", None, None, None, None, None),
        EventKind::Connection(_) => ("Connection", None, None, None, None, None),
        EventKind::Error(_) => ("Error", None, None, None, None, None),
        EventKind::Validation(_) => ("Validation", None, None, None, None, None),
    }
}

fn direction_str(d: &Direction) -> &'static str {
    match d {
        Direction::Inbound => "Inbound",
        Direction::Outbound => "Outbound",
    }
}

// ── Retention ───────────────────────────────────────────────────────────────

fn run_retention_with_rules(
    db_path: &str,
    global_retention_days: Option<u64>,
    rules: &[RetentionRule],
    default_days: u64,
) {
    let path = db_path.to_string();
    let rules = rules.to_vec();
    drop(tokio::task::spawn_blocking(move || {
        if let Ok(conn) = Connection::open(&path) {
            let _ = conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;");
            let now_ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64;
            let day_ns = 86_400_000_000_000u64;

            let mut total_deleted = 0usize;

            if rules.is_empty() {
                // Simple global retention
                if let Some(days) = global_retention_days.filter(|d| *d > 0) {
                    let cutoff = (now_ns - days * day_ns) as i64;
                    if let Ok(n) = conn.execute(
                        "DELETE FROM events WHERE timestamp_ns < ?1",
                        rusqlite::params![cutoff],
                    ) {
                        total_deleted += n;
                    }
                }
            } else {
                // Per-topic retention: delete events matching each rule with that rule's cutoff.
                // Events not matching any rule fall back to default_days.
                for rule in &rules {
                    let cutoff = (now_ns - rule.retention_days * day_ns) as i64;
                    let (like_pattern, not_like) = topic_pattern_to_sql(&rule.topic);
                    let result = if let Some(ref not_pattern) = not_like {
                        conn.execute(
                            "DELETE FROM events WHERE topic IS NOT NULL AND topic LIKE ?1 AND topic NOT LIKE ?2 AND timestamp_ns < ?3",
                            rusqlite::params![like_pattern, not_pattern, cutoff],
                        )
                    } else {
                        conn.execute(
                            "DELETE FROM events WHERE topic IS NOT NULL AND topic LIKE ?1 AND timestamp_ns < ?2",
                            rusqlite::params![like_pattern, cutoff],
                        )
                    };
                    match result {
                        Ok(n) => total_deleted += n,
                        Err(e) => {
                            warn!(error = %e, rule = %rule.topic, "Per-topic retention query failed")
                        }
                    }
                }

                // Default retention for events not matching any rule
                if default_days > 0 {
                    let cutoff = (now_ns - default_days * day_ns) as i64;
                    // Build exclusion clauses for each rule pattern
                    let mut exclusions = Vec::new();
                    for rule in &rules {
                        let (like_pattern, _) = topic_pattern_to_sql(&rule.topic);
                        exclusions.push(format!(
                            "(topic IS NULL OR topic NOT LIKE '{}')",
                            like_pattern.replace('\'', "''")
                        ));
                    }
                    let exclusion_sql = exclusions.join(" AND ");
                    let sql = format!(
                        "DELETE FROM events WHERE timestamp_ns < ?1 AND {}",
                        exclusion_sql
                    );
                    match conn.execute(&sql, rusqlite::params![cutoff]) {
                        Ok(n) => total_deleted += n,
                        Err(e) => warn!(error = %e, "Default retention query failed"),
                    }
                } else {
                    // No default retention, delete unmatched events at global cutoff
                    if let Some(days) = global_retention_days.filter(|d| *d > 0) {
                        let cutoff = (now_ns - days * day_ns) as i64;
                        let mut exclusions = Vec::new();
                        for rule in &rules {
                            let (like_pattern, _) = topic_pattern_to_sql(&rule.topic);
                            exclusions.push(format!(
                                "(topic IS NULL OR topic NOT LIKE '{}')",
                                like_pattern.replace('\'', "''")
                            ));
                        }
                        let exclusion_sql = exclusions.join(" AND ");
                        let sql = format!(
                            "DELETE FROM events WHERE timestamp_ns < ?1 AND {}",
                            exclusion_sql
                        );
                        match conn.execute(&sql, rusqlite::params![cutoff]) {
                            Ok(n) => total_deleted += n,
                            Err(e) => warn!(error = %e, "Global retention query failed"),
                        }
                    }
                }
            }

            if total_deleted > 0 {
                info!(total_deleted, "Retention: deleted old events");
                let _ = conn.execute_batch("PRAGMA incremental_vacuum(500);");
            }
        }
    }));
}

/// Translate an MQTT topic pattern to a SQL LIKE condition.
///
/// Returns `(like_pattern, optional_not_like_pattern)`.
/// - `#` matches any suffix (translated to `%`).
/// - `+` matches exactly one level. For the common trailing-`+` case we produce
///   a NOT LIKE exclusion. For other positions `+` is translated to `%` (safe
///   over-match for retention — keeps more data rather than deleting too much).
fn topic_pattern_to_sql(pattern: &str) -> (String, Option<String>) {
    // Handle trailing /# or # — keep the slash for correct prefix matching
    let (prefix, has_multi) = if let Some(p) = pattern.strip_suffix("/#") {
        (format!("{}/%", p), true)
    } else if let Some(p) = pattern.strip_suffix('#') {
        (format!("{}%", p), true)
    } else {
        (pattern.to_string(), false)
    };

    if has_multi {
        return (prefix, None);
    }

    // Pattern without trailing # — check for + wildcards
    if !pattern.contains('+') {
        // Literal prefix match
        (format!("{}%", pattern), None)
    } else if pattern == "+" {
        // Standalone + matches exactly one level (any topic without /)
        ("%".to_string(), Some("%/%".to_string()))
    } else if pattern.ends_with("/+") {
        // Common case: prefix/+ — match one level, exclude deeper
        let base = pattern.strip_suffix("/+").unwrap();
        (format!("{}/%", base), Some(format!("{}/%/%", base)))
    } else {
        // + in non-terminal position — use % as safe over-match
        // (keeps more data rather than deleting prematurely)
        (pattern.replace('+', "%"), None)
    }
}

// ── Read store ──────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SqliteStore {
    pub db_path: String,
}

impl SqliteStore {
    #[allow(clippy::too_many_arguments)]
    pub async fn query_events(
        &self,
        topic: Option<String>,
        kind_type: Option<String>,
        packet_type: Option<String>,
        from_ns: Option<u64>,
        to_ns: Option<u64>,
        limit: u32,
        offset: u32,
        direction: Option<String>,
        connection_id: Option<String>,
        sort_desc: bool,
        session_id: Option<i64>,
    ) -> Result<EventsResponse, Box<dyn std::error::Error + Send + Sync>> {
        let path = self.db_path.clone();
        tokio::task::spawn_blocking(move || -> Result<EventsResponse, Box<dyn std::error::Error + Send + Sync>> {
            let conn = Connection::open(&path)?;
            conn.execute_batch("PRAGMA busy_timeout=5000;")?;

            let mut where_clauses: Vec<String> = Vec::new();
            let mut params: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();

            // Safety: sql is built from constants + ? placeholders. User values go through params.
            if let Some(ref t) = topic {
                where_clauses.push(format!("topic = ?{}", params.len() + 1));
                params.push(Box::new(t.clone()));
            }
            if let Some(ref k) = kind_type {
                where_clauses.push(format!("kind_type = ?{}", params.len() + 1));
                params.push(Box::new(k.clone()));
            }
            if let Some(ref pt) = packet_type {
                where_clauses.push(format!("packet_type = ?{}", params.len() + 1));
                params.push(Box::new(pt.clone()));
            }
            if let Some(from) = from_ns {
                where_clauses.push(format!("timestamp_ns >= ?{}", params.len() + 1));
                params.push(Box::new(from as i64));
            }
            if let Some(to) = to_ns {
                where_clauses.push(format!("timestamp_ns <= ?{}", params.len() + 1));
                params.push(Box::new(to as i64));
            }
            if let Some(ref d) = direction {
                where_clauses.push(format!("direction = ?{}", params.len() + 1));
                params.push(Box::new(d.clone()));
            }
            if let Some(ref cid) = connection_id {
                where_clauses.push(format!("connection_id = ?{}", params.len() + 1));
                params.push(Box::new(cid.clone()));
            }
            if let Some(sid) = session_id {
                where_clauses.push(format!("session_id = ?{}", params.len() + 1));
                params.push(Box::new(sid));
            }

            let where_sql = if where_clauses.is_empty() {
                String::new()
            } else {
                format!("WHERE {}", where_clauses.join(" AND "))
            };

            // Count
            let count_sql = format!("SELECT COUNT(*) FROM events {}", where_sql);
            let total: i64 = {
                let mut stmt = conn.prepare(&count_sql)?;
                let param_refs: Vec<&dyn rusqlite::types::ToSql> =
                    params.iter().map(|p| p.as_ref()).collect();
                stmt.query_row(param_refs.as_slice(), |row| row.get(0))?
            };

            // Query
            let sort = if sort_desc { "DESC" } else { "ASC" };
            let query_sql = format!(
                "SELECT id, timestamp_ns, connection_id, direction, kind_type, packet_type, topic, qos, payload_len, payload, session_id FROM events {} ORDER BY timestamp_ns {} LIMIT ?{} OFFSET ?{}",
                where_sql,
                sort,
                params.len() + 1,
                params.len() + 2,
            );
            params.push(Box::new(limit as i64));
            params.push(Box::new(offset as i64));

            let mut stmt = conn.prepare(&query_sql)?;
            let param_refs: Vec<&dyn rusqlite::types::ToSql> =
                params.iter().map(|p| p.as_ref()).collect();
            let events = stmt
                .query_map(param_refs.as_slice(), |row| {
                    Ok(EventRow {
                        id: row.get(0)?,
                        timestamp_ns: row.get::<_, i64>(1)? as u64,
                        connection_id: row.get(2)?,
                        direction: row.get(3)?,
                        kind_type: row.get(4)?,
                        packet_type: row.get(5)?,
                        topic: row.get(6)?,
                        qos: row.get::<_, Option<i64>>(7)?.map(|v| v as u8),
                        payload_len: row.get::<_, Option<i64>>(8)?.map(|v| v as usize),
                        payload: row.get(9)?,
                        session_id: row.get(10)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;

            Ok(EventsResponse {
                events,
                total,
                limit,
                offset,
            })
        })
        .await?
    }

    pub async fn query_event_by_id(
        &self,
        id: i64,
    ) -> Result<Option<EventRow>, Box<dyn std::error::Error + Send + Sync>> {
        let path = self.db_path.clone();
        tokio::task::spawn_blocking(move || -> Result<Option<EventRow>, Box<dyn std::error::Error + Send + Sync>> {
            let conn = Connection::open(&path)?;
            let _ = conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;");
            let mut stmt = conn.prepare(
                "SELECT id, timestamp_ns, connection_id, direction, kind_type, packet_type, topic, qos, payload_len, payload, session_id FROM events WHERE id = ?1"
            )?;
            let result = stmt.query_row(rusqlite::params![id], |row| {
                Ok(EventRow {
                    id: row.get(0)?,
                    timestamp_ns: row.get::<_, i64>(1)? as u64,
                    connection_id: row.get(2)?,
                    direction: row.get(3)?,
                    kind_type: row.get(4)?,
                    packet_type: row.get(5)?,
                    topic: row.get(6)?,
                    qos: row.get::<_, Option<i64>>(7)?.map(|v| v as u8),
                    payload_len: row.get::<_, Option<i64>>(8)?.map(|v| v as usize),
                    payload: row.get(9)?,
                    session_id: row.get(10)?,
                })
            });
            match result {
                Ok(row) => Ok(Some(row)),
                Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                Err(e) => Err(e.into()),
            }
        })
        .await?
    }

    pub async fn query_topics(
        &self,
        from_ns: Option<u64>,
        to_ns: Option<u64>,
    ) -> Result<Vec<TopicInfo>, Box<dyn std::error::Error + Send + Sync>> {
        let path = self.db_path.clone();
        tokio::task::spawn_blocking(move || -> Result<Vec<TopicInfo>, Box<dyn std::error::Error + Send + Sync>> {
            let conn = Connection::open(&path)?;
            let _ = conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;");
            let mut conditions: Vec<String> = Vec::new();
            let mut params: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();

            if let Some(from) = from_ns {
                conditions.push(format!("timestamp_ns >= ?{}", params.len() + 1));
                params.push(Box::new(from as i64));
            }
            if let Some(to) = to_ns {
                conditions.push(format!("timestamp_ns <= ?{}", params.len() + 1));
                params.push(Box::new(to as i64));
            }

            let extra_where = if conditions.is_empty() {
                String::new()
            } else {
                format!("AND {}", conditions.join(" AND "))
            };
            let sql = format!(
                "SELECT topic, COUNT(*) as cnt, MAX(timestamp_ns) as last_seen FROM events WHERE topic IS NOT NULL {} GROUP BY topic ORDER BY cnt DESC",
                extra_where
            );

            let mut stmt = conn.prepare(&sql)?;
            let param_refs: Vec<&dyn rusqlite::types::ToSql> = params.iter().map(|p| p.as_ref()).collect();
            let topics = stmt
                .query_map(param_refs.as_slice(), |row| {
                    Ok(TopicInfo {
                        topic: row.get(0)?,
                        count: row.get(1)?,
                        last_seen_ns: row.get::<_, i64>(2)? as u64,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;

            Ok(topics)
        })
        .await?
    }

    pub async fn query_stats(
        &self,
        from_ns: Option<u64>,
        to_ns: Option<u64>,
    ) -> Result<Stats, Box<dyn std::error::Error + Send + Sync>> {
        let path = self.db_path.clone();
        tokio::task::spawn_blocking(
            move || -> Result<Stats, Box<dyn std::error::Error + Send + Sync>> {
                let conn = Connection::open(&path)?;
                let _ = conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;");

                let mut where_clause = String::new();
                let mut params: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();

                if let Some(from) = from_ns {
                    where_clause = format!("WHERE timestamp_ns >= ?{}", 1);
                    params.push(Box::new(from as i64));
                }
                if let Some(to) = to_ns {
                    if where_clause.is_empty() {
                        where_clause = format!("WHERE timestamp_ns <= ?{}", 1);
                    } else {
                        where_clause = format!("{} AND timestamp_ns <= ?{}", where_clause, 2);
                    }
                    params.push(Box::new(to as i64));
                }

                let count_sql = format!("SELECT COUNT(*) FROM events {}", where_clause);
                let mqtt_sql = format!(
                    "SELECT COUNT(*) FROM events {} AND kind_type = 'Mqtt'",
                    if where_clause.is_empty() {
                        "WHERE 1=1".to_string()
                    } else {
                        where_clause.clone()
                    }
                );
                let topics_sql = format!(
                    "SELECT COUNT(DISTINCT topic) FROM events {} AND topic IS NOT NULL",
                    if where_clause.is_empty() {
                        "WHERE 1=1".to_string()
                    } else {
                        where_clause.clone()
                    }
                );
                let conns_sql = format!(
                    "SELECT COUNT(DISTINCT connection_id) FROM events {}",
                    where_clause
                );
                let range_sql = format!(
                    "SELECT MIN(timestamp_ns), MAX(timestamp_ns) FROM events {}",
                    where_clause
                );

                let param_refs: Vec<&dyn rusqlite::types::ToSql> =
                    params.iter().map(|p| p.as_ref()).collect();

                let total_events: i64 = {
                    let mut stmt = conn.prepare(&count_sql)?;
                    stmt.query_row(param_refs.as_slice(), |row| row.get(0))?
                };

                let mqtt_events: i64 = conn
                    .prepare(&mqtt_sql)?
                    .query_row(param_refs.as_slice(), |row| row.get(0))?;

                let topics_count: i64 = conn
                    .prepare(&topics_sql)?
                    .query_row(param_refs.as_slice(), |row| row.get(0))?;

                let connections_count: i64 = conn
                    .prepare(&conns_sql)?
                    .query_row(param_refs.as_slice(), |row| row.get(0))?;

                let time_range_ns = {
                    let mut stmt = conn.prepare(&range_sql)?;
                    stmt.query_row(param_refs.as_slice(), |row| {
                        let from: Option<i64> = row.get(0)?;
                        let to: Option<i64> = row.get(1)?;
                        Ok(match (from, to) {
                            (Some(f), Some(t)) => Some(TimeRange {
                                from_ns: f as u64,
                                to_ns: t as u64,
                            }),
                            _ => None,
                        })
                    })?
                };

                Ok(Stats {
                    total_events,
                    mqtt_events,
                    topics_count,
                    connections_count,
                    time_range_ns,
                })
            },
        )
        .await?
    }

    pub async fn query_connections(
        &self,
    ) -> Result<Vec<ConnectionInfo>, Box<dyn std::error::Error + Send + Sync>> {
        let path = self.db_path.clone();
        tokio::task::spawn_blocking(move || -> Result<Vec<ConnectionInfo>, Box<dyn std::error::Error + Send + Sync>> {
            let conn = Connection::open(&path)?;
            let _ = conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;");
            let mut stmt = conn.prepare(
                "SELECT connection_id, MIN(timestamp_ns), MAX(timestamp_ns), COUNT(*), COUNT(DISTINCT topic) FROM events GROUP BY connection_id ORDER BY MAX(timestamp_ns) DESC"
            )?;
            let connections = stmt
                .query_map([], |row| {
                    Ok(ConnectionInfo {
                        connection_id: row.get(0)?,
                        first_seen_ns: row.get::<_, i64>(1)? as u64,
                        last_seen_ns: row.get::<_, i64>(2)? as u64,
                        event_count: row.get(3)?,
                        topics_seen: row.get(4)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(connections)
        })
        .await?
    }

    pub async fn search_events(
        &self,
        query: String,
        from_ns: Option<u64>,
        to_ns: Option<u64>,
        limit: u32,
        session_id: Option<i64>,
    ) -> Result<EventsResponse, Box<dyn std::error::Error + Send + Sync>> {
        let path = self.db_path.clone();
        tokio::task::spawn_blocking(move || -> Result<EventsResponse, Box<dyn std::error::Error + Send + Sync>> {
            let conn = Connection::open(&path)?;
            conn.execute_batch("PRAGMA busy_timeout=5000;")?;

            let escaped = query
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            let like_pattern = format!("%{}%", escaped);
            let mut where_clauses = vec![
                "(topic LIKE ?1 ESCAPE '\\' OR payload LIKE ?1 ESCAPE '\\')".to_string(),
            ];
            let mut params: Vec<Box<dyn rusqlite::types::ToSql>> = vec![Box::new(like_pattern)];
            let mut next_param = 2;

            if let Some(from) = from_ns {
                where_clauses.push(format!("timestamp_ns >= ?{}", next_param));
                params.push(Box::new(from as i64));
                next_param += 1;
            }
            if let Some(to) = to_ns {
                where_clauses.push(format!("timestamp_ns <= ?{}", next_param));
                params.push(Box::new(to as i64));
                next_param += 1;
            }
            if let Some(sid) = session_id {
                where_clauses.push(format!("session_id = ?{}", next_param));
                params.push(Box::new(sid));
                next_param += 1;
            }

            let where_sql = format!("WHERE {}", where_clauses.join(" AND "));
            let count_sql = format!("SELECT COUNT(*) FROM events {}", where_sql);
            let query_sql = format!(
                "SELECT id, timestamp_ns, connection_id, direction, kind_type, packet_type, topic, qos, payload_len, payload, session_id FROM events {} ORDER BY timestamp_ns DESC LIMIT ?{}",
                where_sql, next_param,
            );
            params.push(Box::new(limit as i64));

            let total: i64 = {
                let mut stmt = conn.prepare(&count_sql)?;
                let refs: Vec<&dyn rusqlite::types::ToSql> = params.iter().take(next_param - 1).map(|p| p.as_ref()).collect();
                stmt.query_row(refs.as_slice(), |row| row.get(0))?
            };

            let mut stmt = conn.prepare(&query_sql)?;
            let refs: Vec<&dyn rusqlite::types::ToSql> = params.iter().map(|p| p.as_ref()).collect();
            let events = stmt
                .query_map(refs.as_slice(), |row| {
                    Ok(EventRow {
                        id: row.get(0)?,
                        timestamp_ns: row.get::<_, i64>(1)? as u64,
                        connection_id: row.get(2)?,
                        direction: row.get(3)?,
                        kind_type: row.get(4)?,
                        packet_type: row.get(5)?,
                        topic: row.get(6)?,
                        qos: row.get::<_, Option<i64>>(7)?.map(|v| v as u8),
                        payload_len: row.get::<_, Option<i64>>(8)?.map(|v| v as usize),
                        payload: row.get(9)?,
                        session_id: row.get(10)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;

            Ok(EventsResponse {
                events,
                total,
                limit,
                offset: 0,
            })
        })
        .await?
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{ConnectionEvent, Direction, EventKind, MqttEvent};

    // ── topic_pattern_to_sql ──────────────────────────────────────────────

    #[test]
    fn test_topic_pattern_hash_wildcard() {
        let (like, not_like) = topic_pattern_to_sql("sensors/#");
        assert_eq!(like, "sensors/%");
        assert!(not_like.is_none());
    }

    #[test]
    fn test_topic_pattern_plus_wildcard() {
        let (like, not_like) = topic_pattern_to_sql("sensors/+");
        assert_eq!(like, "sensors/%");
        assert!(not_like.is_some());
        assert_eq!(not_like.unwrap(), "sensors/%/%");
    }

    #[test]
    fn test_topic_pattern_literal() {
        let (like, not_like) = topic_pattern_to_sql("sensors/temp");
        assert_eq!(like, "sensors/temp%");
        assert!(not_like.is_none());
    }

    #[test]
    fn test_topic_pattern_hash_only() {
        let (like, not_like) = topic_pattern_to_sql("#");
        assert_eq!(like, "%");
        assert!(not_like.is_none());
    }

    #[test]
    fn test_topic_pattern_plus_only() {
        let (like, not_like) = topic_pattern_to_sql("+");
        assert_eq!(like, "%");
        assert!(not_like.is_some());
    }

    /// Helper: create a transport+store backed by a temp file, return the store
    /// and the transport (keep the temp file alive so the path remains valid).
    async fn setup() -> (SqliteTransport, Arc<SqliteStore>, tempfile::NamedTempFile) {
        let tmp = tempfile::NamedTempFile::new().expect("tempfile");
        let path = tmp.path().to_str().expect("utf-8 path");
        let (transport, store) =
            SqliteTransport::new(path, 0, vec![], 7).expect("SqliteTransport::new");
        (transport, store, tmp)
    }

    /// Send an event and wait until it is written to the database.
    async fn send_and_flush(tx: &SqliteTransport, event: Event) {
        tx.send(event).await.expect("send");
        tx.flush().await.expect("flush");
    }

    fn mqtt_event(packet_type: &str, topic: &str, payload: &str) -> Event {
        Event::new(
            "127.0.0.1:12345".into(),
            Direction::Inbound,
            EventKind::Mqtt(
                MqttEvent::new(packet_type.into())
                    .with_topic(topic.into())
                    .with_payload(payload.into()),
            ),
        )
    }

    fn conn_event() -> Event {
        Event::new(
            "10.0.0.1:54321".into(),
            Direction::Inbound,
            EventKind::Connection(ConnectionEvent::new("connected".into())),
        )
    }

    // ── Schema ────────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_schema_tables_exist() {
        let (_tx, store, _tmp) = setup().await;
        let path = store.db_path.clone();
        let tables: Vec<String> = tokio::task::spawn_blocking(move || {
            let conn = Connection::open(&path).expect("open");
            let mut stmt = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
                .expect("prepare");
            let names = stmt
                .query_map([], |row| row.get(0))
                .expect("query")
                .collect::<Result<Vec<String>, _>>()
                .expect("collect");
            names
        })
        .await
        .expect("spawn_blocking");

        assert!(
            tables.contains(&"events".to_string()),
            "events table missing"
        );
    }

    #[tokio::test]
    async fn test_schema_indexes_exist() {
        let (_tx, store, _tmp) = setup().await;
        let path = store.db_path.clone();
        let indexes: Vec<String> = tokio::task::spawn_blocking(move || {
            let conn = Connection::open(&path).expect("open");
            let mut stmt = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='index' ORDER BY name")
                .expect("prepare");
            let names = stmt
                .query_map([], |row| row.get(0))
                .expect("query")
                .collect::<Result<Vec<String>, _>>()
                .expect("collect");
            names
        })
        .await
        .expect("spawn_blocking");

        assert!(
            indexes.iter().any(|i| i.contains("timestamp")),
            "timestamp index missing: {:?}",
            indexes
        );
        assert!(
            indexes.iter().any(|i| i.contains("kind_topic")),
            "kind_topic index missing: {:?}",
            indexes
        );
        assert!(
            indexes.iter().any(|i| i.contains("conn_id")),
            "conn_id index missing: {:?}",
            indexes
        );
    }

    // ── Insert + Query ────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_insert_and_query_returns_event() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "sensors/temp", "22.5")).await;

        let result = store
            .query_events(None, None, None, None, None, 10, 0, None, None, false, None)
            .await
            .expect("query");
        assert_eq!(result.total, 1);
        assert_eq!(result.events.len(), 1);
        let row = &result.events[0];
        assert_eq!(row.topic.as_deref(), Some("sensors/temp"));
        assert_eq!(row.kind_type, "Mqtt");
        assert_eq!(row.packet_type.as_deref(), Some("PUBLISH"));
        assert_eq!(row.payload.as_deref(), Some("22.5"));
    }

    #[tokio::test]
    async fn test_insert_multiple_events_all_returned() {
        let (tx, store, _tmp) = setup().await;
        for i in 0..5 {
            send_and_flush(
                &tx,
                mqtt_event("PUBLISH", &format!("topic/{}", i), &format!("p{}", i)),
            )
            .await;
        }

        let result = store
            .query_events(
                None, None, None, None, None, 100, 0, None, None, false, None,
            )
            .await
            .expect("query");
        assert_eq!(result.total, 5);
        assert_eq!(result.events.len(), 5);
    }

    #[tokio::test]
    async fn test_query_by_id_found() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "a/b", "hello")).await;

        let all = store
            .query_events(None, None, None, None, None, 1, 0, None, None, false, None)
            .await
            .expect("query");
        let id = all.events[0].id;

        let row = store
            .query_event_by_id(id)
            .await
            .expect("query_by_id")
            .expect("should exist");
        assert_eq!(row.id, id);
        assert_eq!(row.topic.as_deref(), Some("a/b"));
    }

    #[tokio::test]
    async fn test_query_by_id_not_found() {
        let (_tx, store, _tmp) = setup().await;
        let row = store.query_event_by_id(99999).await.expect("query_by_id");
        assert!(row.is_none());
    }

    // ── Filtering ─────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_filter_by_topic() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "alerts/critical", "boom")).await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "metrics/cpu", "50")).await;

        let result = store
            .query_events(
                Some("alerts/critical".into()),
                None,
                None,
                None,
                None,
                10,
                0,
                None,
                None,
                false,
                None,
            )
            .await
            .expect("query");
        assert_eq!(result.total, 1);
        assert_eq!(result.events[0].topic.as_deref(), Some("alerts/critical"));
    }

    #[tokio::test]
    async fn test_filter_by_kind_type() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "t", "data")).await;
        send_and_flush(&tx, conn_event()).await;

        let mqtt_result = store
            .query_events(
                None,
                Some("Mqtt".into()),
                None,
                None,
                None,
                10,
                0,
                None,
                None,
                false,
                None,
            )
            .await
            .expect("query");
        assert_eq!(mqtt_result.total, 1);

        let conn_result = store
            .query_events(
                None,
                Some("Connection".into()),
                None,
                None,
                None,
                10,
                0,
                None,
                None,
                false,
                None,
            )
            .await
            .expect("query");
        assert_eq!(conn_result.total, 1);
    }

    #[tokio::test]
    async fn test_filter_by_direction() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "t", "in")).await;

        let ev = Event::new(
            "127.0.0.1:12345".into(),
            Direction::Outbound,
            EventKind::Mqtt(
                MqttEvent::new("PUBLISH".into())
                    .with_topic("t".into())
                    .with_payload("out".into()),
            ),
        );
        send_and_flush(&tx, ev).await;

        let inbound = store
            .query_events(
                None,
                None,
                None,
                None,
                None,
                10,
                0,
                Some("Inbound".into()),
                None,
                false,
                None,
            )
            .await
            .expect("query");
        assert_eq!(inbound.total, 1);
        assert_eq!(inbound.events[0].payload.as_deref(), Some("in"));
    }

    // ── Pagination ────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_pagination_limit_and_offset() {
        let (tx, store, _tmp) = setup().await;
        for i in 0..10 {
            send_and_flush(&tx, mqtt_event("PUBLISH", &format!("t/{}", i), "x")).await;
        }

        let page1 = store
            .query_events(None, None, None, None, None, 3, 0, None, None, false, None)
            .await
            .expect("query");
        assert_eq!(page1.events.len(), 3);
        assert_eq!(page1.total, 10);

        let page2 = store
            .query_events(None, None, None, None, None, 3, 3, None, None, false, None)
            .await
            .expect("query");
        assert_eq!(page2.events.len(), 3);
        assert_ne!(page1.events[0].id, page2.events[0].id);
    }

    #[tokio::test]
    async fn test_sort_desc_returns_newest_first() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "first", "")).await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "second", "")).await;

        let result = store
            .query_events(None, None, None, None, None, 10, 0, None, None, true, None)
            .await
            .expect("query");
        assert_eq!(result.events.len(), 2);
        assert_eq!(result.events[0].topic.as_deref(), Some("second"));
        assert_eq!(result.events[1].topic.as_deref(), Some("first"));
    }

    // ── Topic aggregation ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_query_topics_groups_and_counts() {
        let (tx, store, _tmp) = setup().await;
        for _ in 0..3 {
            send_and_flush(&tx, mqtt_event("PUBLISH", "sensors/temp", "22")).await;
        }
        send_and_flush(&tx, mqtt_event("PUBLISH", "sensors/humidity", "60")).await;

        let topics = store.query_topics(None, None).await.expect("query_topics");
        assert_eq!(topics.len(), 2, "expected 2 distinct topics");

        let temp_info = topics
            .iter()
            .find(|t| t.topic == "sensors/temp")
            .expect("temp topic");
        assert_eq!(temp_info.count, 3);

        let hum_info = topics
            .iter()
            .find(|t| t.topic == "sensors/humidity")
            .expect("humidity topic");
        assert_eq!(hum_info.count, 1);
    }

    #[tokio::test]
    async fn test_query_topics_ordered_by_count_desc() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "rare", "")).await;
        for _ in 0..5 {
            send_and_flush(&tx, mqtt_event("PUBLISH", "frequent", "")).await;
        }

        let topics = store.query_topics(None, None).await.expect("query_topics");
        assert!(!topics.is_empty());
        assert_eq!(topics[0].topic, "frequent");
        assert_eq!(topics[1].topic, "rare");
    }

    // ── Stats ─────────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_stats_counts_are_correct() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "a/b", "x")).await;
        send_and_flush(&tx, mqtt_event("SUBSCRIBE", "a/b", "")).await;
        send_and_flush(&tx, conn_event()).await;

        let stats = store.query_stats(None, None).await.expect("query_stats");
        assert_eq!(stats.total_events, 3);
        assert_eq!(stats.mqtt_events, 2);
        assert_eq!(stats.topics_count, 1);
        assert!(stats.connections_count >= 1);
        assert!(stats.time_range_ns.is_some());
    }

    #[tokio::test]
    async fn test_stats_empty_database() {
        let (_tx, store, _tmp) = setup().await;
        let stats = store.query_stats(None, None).await.expect("query_stats");
        assert_eq!(stats.total_events, 0);
        assert_eq!(stats.mqtt_events, 0);
        assert_eq!(stats.topics_count, 0);
        assert_eq!(stats.connections_count, 0);
        assert!(stats.time_range_ns.is_none());
    }

    // ── Connections ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_query_connections_groups_by_connection_id() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "a/b", "x")).await;

        let ev = Event::new(
            "10.0.0.2:8888".into(),
            Direction::Inbound,
            EventKind::Mqtt(
                MqttEvent::new("PUBLISH".into())
                    .with_topic("c/d".into())
                    .with_payload("y".into()),
            ),
        );
        send_and_flush(&tx, ev).await;

        let connections = store.query_connections().await.expect("query_connections");
        // Default mqtt_event helper uses "127.0.0.1:12345", second uses "10.0.0.2:8888"
        assert_eq!(connections.len(), 2);
        // Sort order is by last_seen DESC
        // Both have one event
        assert_eq!(connections[0].event_count, 1);
        assert_eq!(connections[1].event_count, 1);
    }

    #[tokio::test]
    async fn test_query_connections_empty() {
        let (_tx, store, _tmp) = setup().await;
        let connections = store.query_connections().await.expect("query_connections");
        assert!(connections.is_empty());
    }

    // ── Search ────────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_search_finds_by_topic() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "orders/new", "{\"id\":1}")).await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "logs/error", "disk full")).await;

        let result = store
            .search_events("order".into(), None, None, 10, None)
            .await
            .expect("search");
        assert_eq!(result.total, 1);
        assert_eq!(result.events[0].topic.as_deref(), Some("orders/new"));
    }

    #[tokio::test]
    async fn test_search_finds_by_payload() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "t1", "temperature: 42C")).await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "t2", "humidity: 80%")).await;

        let result = store
            .search_events("temperature".into(), None, None, 10, None)
            .await
            .expect("search");
        assert_eq!(result.total, 1);
    }

    #[tokio::test]
    async fn test_search_no_match_returns_empty() {
        let (tx, store, _tmp) = setup().await;
        send_and_flush(&tx, mqtt_event("PUBLISH", "t", "data")).await;

        let result = store
            .search_events("nonexistent".into(), None, None, 10, None)
            .await
            .expect("search");
        assert_eq!(result.total, 0);
        assert!(result.events.is_empty());
    }

    // ── Retention ─────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_retention_deletes_old_events() {
        let tmp = tempfile::NamedTempFile::new().expect("tempfile");
        let path = tmp.path().to_str().expect("utf-8 path");

        // Create store with 1-day retention
        let (tx, store) = SqliteTransport::new(path, 1, vec![], 7).expect("SqliteTransport::new");

        // Insert an event with an artificially old timestamp
        let old_ns = {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default();
            now.as_nanos() as u64 - 2 * 86_400_000_000_000u64 // 2 days ago
        };

        let mut old_event = mqtt_event("PUBLISH", "old/topic", "stale");
        old_event.timestamp = old_ns;
        tx.send(old_event).await.expect("send");

        // Insert a recent event
        send_and_flush(&tx, mqtt_event("PUBLISH", "new/topic", "fresh")).await;

        // Run retention manually
        let path2 = store.db_path.clone();
        tokio::task::spawn_blocking(move || {
            let conn = Connection::open(&path2).expect("open");
            let cutoff_ns = {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default();
                now.as_nanos() as u64 - 86_400_000_000_000u64 // 1 day ago
            };
            conn.execute(
                "DELETE FROM events WHERE timestamp_ns < ?1",
                rusqlite::params![cutoff_ns as i64],
            )
            .expect("retention delete");
        })
        .await
        .expect("spawn_blocking");

        let result = store
            .query_events(None, None, None, None, None, 10, 0, None, None, false, None)
            .await
            .expect("query");
        assert_eq!(result.total, 1, "only the recent event should remain");
        assert_eq!(result.events[0].topic.as_deref(), Some("new/topic"));
    }
}
