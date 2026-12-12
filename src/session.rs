use crate::storage::{EventRow, SqliteStore};
use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::info;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Session {
    pub id: i64,
    pub name: String,
    pub description: Option<String>,
    pub tags: Vec<String>,
    pub created_at_ns: u64,
    pub started_at_ns: Option<u64>,
    pub stopped_at_ns: Option<u64>,
    pub is_active: bool,
    pub event_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionCreateRequest {
    pub name: String,
    pub description: Option<String>,
    pub tags: Option<Vec<String>>,
}

pub struct SessionManager {
    store: SqliteStore,
    pub active_session_id: Arc<ArcSwap<Option<i64>>>,
    transition_lock: Mutex<()>,
}

impl SessionManager {
    pub fn new(store: SqliteStore) -> Self {
        Self {
            store,
            active_session_id: Arc::new(ArcSwap::from_pointee(None)),
            transition_lock: Mutex::new(()),
        }
    }

    pub fn active_session_id_arc(&self) -> Arc<ArcSwap<Option<i64>>> {
        self.active_session_id.clone()
    }

    pub async fn create(
        &self,
        req: SessionCreateRequest,
    ) -> Result<Session, Box<dyn std::error::Error + Send + Sync>> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || -> Result<Session, Box<dyn std::error::Error + Send + Sync>> {
            let conn = rusqlite::Connection::open(&store.db_path)?;
            conn.execute_batch("PRAGMA busy_timeout=5000;")?;

            let now_ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64;

            let tags_json = serde_json::to_string(&req.tags.unwrap_or_default()).unwrap_or_default();

            conn.execute(
                "INSERT INTO sessions (name, description, tags, created_at_ns, is_active) VALUES (?1, ?2, ?3, ?4, 0)",
                rusqlite::params![req.name, req.description, tags_json, now_ns as i64],
            )?;

            let id = conn.last_insert_rowid();
            let session = Self::row_to_session(&conn, id)?;
            info!(id = id, name = %session.name, "Session created");
            Ok(session)
        })
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?
    }

    pub async fn start_session(
        &self,
        id: i64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let _guard = self.transition_lock.lock().await;

        // Stop any currently active session first
        if let Some(current_id) = **self.active_session_id.load() {
            self.stop_internal(current_id).await?;
        }

        let store = self.store.clone();
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;

        tokio::task::spawn_blocking(move || -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let conn = rusqlite::Connection::open(&store.db_path)?;
            conn.execute_batch("PRAGMA busy_timeout=5000;")?;
            conn.execute(
                "UPDATE sessions SET is_active = 1, started_at_ns = COALESCE(started_at_ns, ?1) WHERE id = ?2",
                rusqlite::params![now_ns as i64, id],
            )?;
            Ok(())
        })
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })??;

        self.active_session_id.store(Arc::new(Some(id)));
        info!(session_id = id, "Session started");
        Ok(())
    }

    pub async fn stop_active_session(
        &self,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let _guard = self.transition_lock.lock().await;
        let current = **self.active_session_id.load();
        if let Some(id) = current {
            self.stop_internal(id).await?;
            self.active_session_id.store(Arc::new(None));
            info!(session_id = id, "Session stopped");
        }
        Ok(())
    }

    async fn stop_internal(&self, id: i64) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let store = self.store.clone();
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;

        tokio::task::spawn_blocking(
            move || -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                let conn = rusqlite::Connection::open(&store.db_path)?;
                conn.execute_batch("PRAGMA busy_timeout=5000;")?;
                conn.execute(
                    "UPDATE sessions SET is_active = 0, stopped_at_ns = ?1 WHERE id = ?2",
                    rusqlite::params![now_ns as i64, id],
                )?;
                Ok(())
            },
        )
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?
    }

    pub async fn list(&self) -> Result<Vec<Session>, Box<dyn std::error::Error + Send + Sync>> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || -> Result<Vec<Session>, Box<dyn std::error::Error + Send + Sync>> {
            let conn = rusqlite::Connection::open(&store.db_path)?;
            conn.execute_batch("PRAGMA busy_timeout=5000;")?;
            let mut stmt = conn.prepare(
                "SELECT id, name, description, tags, created_at_ns, started_at_ns, stopped_at_ns, is_active, event_count FROM sessions ORDER BY created_at_ns DESC",
            )?;
            let sessions = stmt
                .query_map([], |row| {
                    let tags_str: Option<String> = row.get(3)?;
                    let tags: Vec<String> = tags_str
                        .and_then(|s| serde_json::from_str(&s).ok())
                        .unwrap_or_default();
                    Ok(Session {
                        id: row.get(0)?,
                        name: row.get(1)?,
                        description: row.get(2)?,
                        tags,
                        created_at_ns: row.get::<_, i64>(4)? as u64,
                        started_at_ns: row.get::<_, Option<i64>>(5)?.map(|v| v as u64),
                        stopped_at_ns: row.get::<_, Option<i64>>(6)?.map(|v| v as u64),
                        is_active: row.get::<_, i64>(7)? != 0,
                        event_count: row.get::<_, i64>(8)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(sessions)
        })
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?
    }

    pub async fn get(
        &self,
        id: i64,
    ) -> Result<Option<Session>, Box<dyn std::error::Error + Send + Sync>> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(
            move || -> Result<Option<Session>, Box<dyn std::error::Error + Send + Sync>> {
                let conn = rusqlite::Connection::open(&store.db_path)?;
                conn.execute_batch("PRAGMA busy_timeout=5000;")?;
                match Self::row_to_session(&conn, id) {
                    Ok(s) => Ok(Some(s)),
                    Err(e) => {
                        if e.to_string().contains("not found") {
                            Ok(None)
                        } else {
                            Err(e)
                        }
                    }
                }
            },
        )
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?
    }

    pub async fn delete(&self, id: i64) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Don't allow deleting the active session
        if **self.active_session_id.load() == Some(id) {
            return Err("Cannot delete an active session. Stop it first.".into());
        }

        let store = self.store.clone();
        tokio::task::spawn_blocking(
            move || -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                let conn = rusqlite::Connection::open(&store.db_path)?;
                conn.execute_batch("PRAGMA busy_timeout=5000;")?;
                let deleted =
                    conn.execute("DELETE FROM sessions WHERE id = ?1", rusqlite::params![id])?;
                if deleted == 0 {
                    return Err(format!("Session {} not found", id).into());
                }
                info!(session_id = id, "Session deleted (events preserved)");
                Ok(())
            },
        )
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?
    }

    pub async fn export_events(
        &self,
        id: i64,
    ) -> Result<Vec<EventRow>, Box<dyn std::error::Error + Send + Sync>> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || -> Result<Vec<EventRow>, Box<dyn std::error::Error + Send + Sync>> {
            let conn = rusqlite::Connection::open(&store.db_path)?;
            conn.execute_batch("PRAGMA busy_timeout=5000;")?;
            let mut stmt = conn.prepare(
                "SELECT id, timestamp_ns, connection_id, direction, kind_type, packet_type, topic, qos, payload_len, payload FROM events WHERE session_id = ?1 ORDER BY timestamp_ns ASC LIMIT 500000",
            )?;
            let events = stmt
                .query_map(rusqlite::params![id], |row| {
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
                        session_id: Some(id),
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(events)
        })
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?
    }

    fn row_to_session(
        conn: &rusqlite::Connection,
        id: i64,
    ) -> Result<Session, Box<dyn std::error::Error + Send + Sync>> {
        let mut stmt = conn.prepare(
            "SELECT id, name, description, tags, created_at_ns, started_at_ns, stopped_at_ns, is_active, event_count FROM sessions WHERE id = ?1",
        )?;
        stmt.query_row(rusqlite::params![id], |row| {
            let tags_str: Option<String> = row.get(3)?;
            let tags: Vec<String> = tags_str
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_default();
            Ok(Session {
                id: row.get(0)?,
                name: row.get(1)?,
                description: row.get(2)?,
                tags,
                created_at_ns: row.get::<_, i64>(4)? as u64,
                started_at_ns: row.get::<_, Option<i64>>(5)?.map(|v| v as u64),
                stopped_at_ns: row.get::<_, Option<i64>>(6)?.map(|v| v as u64),
                is_active: row.get::<_, i64>(7)? != 0,
                event_count: row.get::<_, i64>(8)?,
            })
        })
        .map_err(|e| {
            if matches!(e, rusqlite::Error::QueryReturnedNoRows) {
                format!("Session {} not found", id).into()
            } else {
                Box::new(e) as Box<dyn std::error::Error + Send + Sync>
            }
        })
    }
}
