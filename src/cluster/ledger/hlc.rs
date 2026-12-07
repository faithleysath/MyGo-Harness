use std::collections::{BTreeMap, HashSet};

use rusqlite::{Connection, params};

use crate::{Error, Result, id::SessionId};

pub const CALLS_SCOPE: &str = "calls";

// Strict upper bound for HLC physical wall milliseconds (~36M years), preventing u64 saturation.
pub const MAX_HLC_WALL_MS: u64 = 1u64 << 60;

#[derive(Default)]
pub struct StagedSignals {
    pub gov: bool,
    pub catalog: bool,
    pub sessions: HashSet<SessionId>,
    pub peers_changed: bool,
    pub attachment_presence_changed: bool,
    pub hot_sessions_touched: bool,
}

impl StagedSignals {
    pub fn stage_gov(&mut self) {
        self.gov = true;
    }

    pub fn stage_catalog(&mut self) {
        self.catalog = true;
    }

    pub fn stage_session(&mut self, sid: SessionId) {
        self.sessions.insert(sid);
    }

    pub fn stage_peers_changed(&mut self) {
        self.peers_changed = true;
    }

    pub fn merge(&mut self, other: Self) {
        self.gov |= other.gov;
        self.catalog |= other.catalog;
        self.peers_changed |= other.peers_changed;
        self.attachment_presence_changed |= other.attachment_presence_changed;
        self.hot_sessions_touched |= other.hot_sessions_touched;
        self.sessions.extend(other.sessions);
    }

    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }

    pub fn clear(&mut self) {
        self.gov = false;
        self.catalog = false;
        self.sessions.clear();
        self.peers_changed = false;
        self.attachment_presence_changed = false;
        self.hot_sessions_touched = false;
    }
}

pub fn session_scope(sid: SessionId) -> String {
    format!("session:{sid}")
}

pub fn session_mut_scope(sid: SessionId) -> String {
    format!("session_mut:{sid}")
}

#[derive(Default)]
pub struct HlcClock {
    wall_ms: u64,
    logical: u32,
    high_water: String,
    persisted: bool,
}

fn valid_hlc_node_part(node: &str) -> bool {
    !node.is_empty() && node.len() <= 128 && node.bytes().all(|b| b.is_ascii_graphic())
}

#[inline]
fn hlc_in_bounds(wall_ms: u64, logical: u32) -> bool {
    wall_ms < MAX_HLC_WALL_MS && !(wall_ms == MAX_HLC_WALL_MS - 1 && logical == u32::MAX)
}

fn parse_hlc(ts: &str) -> Option<(u64, u32)> {
    let b = ts.as_bytes();
    if b.len() < 27 || b.len() > 154 || b[16] != b':' || b[25] != b':' {
        return None;
    }
    let valid_hex = |slice: &[u8]| slice.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
    if !valid_hex(&b[..16]) || !valid_hex(&b[17..25]) {
        return None;
    }
    if !valid_hlc_node_part(&ts[26..]) {
        return None;
    }
    let wall_ms = u64::from_str_radix(&ts[..16], 16).ok()?;
    let logical = u32::from_str_radix(&ts[17..25], 16).ok()?;
    // Reject wall_ms at/above MAX_HLC_WALL_MS and the final slot before MAX_HLC_WALL_MS so a
    // strictly monotonic successor is always representable.
    if !hlc_in_bounds(wall_ms, logical) {
        return None;
    }
    Some((wall_ms, logical))
}

fn hlc_parts(ts: &str) -> Result<(u64, u32)> {
    if ts.is_empty() {
        return Ok((0, 0));
    }
    parse_hlc(ts).ok_or_else(|| Error::bad("invalid HLC timestamp"))
}

pub fn hlc_wall_ms(ts: &str) -> Result<u64> {
    let (wall_ms, _) = hlc_parts(ts)?;
    Ok(wall_ms)
}

impl HlcClock {
    pub fn observe(&mut self, conn: &Connection, ts: &str) -> Result<()> {
        let parts = hlc_parts(ts)?;
        if ts > self.high_water.as_str() {
            (self.wall_ms, self.logical) = parts;
            ts.clone_into(&mut self.high_water);
            self.persisted = false;
        }
        self.persist(conn)
    }

    pub fn drift_ms(&self) -> i64 {
        if self.wall_ms == 0 {
            return 0;
        }
        let now = crate::utc::now_ms();
        (self.wall_ms as i64).saturating_sub(now)
    }

    pub fn tick(&mut self, conn: &Connection, node_id: &str) -> Result<String> {
        if !valid_hlc_node_part(node_id) {
            return Err(Error::bad("invalid local node_id for HLC"));
        }
        let raw_now = u64::try_from(crate::utc::now_ms().max(0)).unwrap_or(0);
        if raw_now >= MAX_HLC_WALL_MS {
            return Err(Error::internal("system clock exceeds HLC upper bound"));
        }
        let (next_wall, next_logical) = if raw_now > self.wall_ms {
            (raw_now, 0)
        } else if self.logical < u32::MAX {
            (self.wall_ms, self.logical + 1)
        } else {
            let next_wall = self
                .wall_ms
                .checked_add(1)
                .ok_or_else(|| Error::internal("HLC timestamp space exhausted"))?;
            (next_wall, 0)
        };
        if !hlc_in_bounds(next_wall, next_logical) {
            return Err(Error::internal("HLC timestamp space exhausted"));
        }
        self.wall_ms = next_wall;
        self.logical = next_logical;
        let ts = format!("{next_wall:016x}:{next_logical:08x}:{node_id}");
        ts.clone_into(&mut self.high_water);
        self.persisted = false;
        self.persist(conn)?;
        Ok(ts)
    }

    fn persist(&mut self, conn: &Connection) -> Result<()> {
        if !self.persisted {
            conn.prepare_cached(
                "UPDATE local_node SET hlc_high_water=?1 WHERE id=1 AND hlc_high_water < ?1",
            )?
            .execute([&self.high_water])?;
            self.persisted = true;
        }
        Ok(())
    }

    // Keep the clock monotonic, but retry its disk write after a rollback.
    pub fn invalidate_persisted(&mut self) {
        self.persisted = false;
    }

    pub fn seed_from_db(&mut self, conn: &Connection) -> Result<()> {
        let ts: String = conn.query_row(
            "SELECT hlc_high_water FROM local_node WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        (self.wall_ms, self.logical) = hlc_parts(&ts)?;
        self.high_water = ts;
        self.persisted = true;
        Ok(())
    }
}

pub fn current_catalog_rev(conn: &Connection) -> Result<i64> {
    Ok(conn
        .prepare_cached("SELECT catalog_rev FROM local_node WHERE id=1")?
        .query_row([], |r| r.get(0))?)
}

pub fn next_catalog_rev(conn: &Connection) -> Result<i64> {
    Ok(conn
        .prepare_cached("UPDATE local_node SET catalog_rev = catalog_rev + 1 WHERE id=1 RETURNING catalog_rev")?
        .query_row([], |r| r.get(0))?)
}

pub fn next_origin_seq(conn: &Connection, scope: &str, node_id: &str) -> Result<i64> {
    let seq: i64 = conn
        .prepare_cached(
            "INSERT INTO sync_vectors(scope, node_id, seq) VALUES(?1, ?2, 1)
             ON CONFLICT(scope, node_id) DO UPDATE SET seq = sync_vectors.seq + 1
             RETURNING seq",
        )?
        .query_row(params![scope, node_id], |r| r.get(0))?;
    Ok(seq)
}

pub fn advance_vector(conn: &Connection, scope: &str, node_id: &str, seq: i64) -> Result<()> {
    if seq <= 0 || node_id.is_empty() {
        return Ok(());
    }
    conn.prepare_cached(
        "INSERT INTO sync_vectors(scope, node_id, seq) VALUES(?1, ?2, ?3)
         ON CONFLICT(scope, node_id) DO UPDATE SET seq = max(sync_vectors.seq, excluded.seq)",
    )?
    .execute(params![scope, node_id, seq])?;
    Ok(())
}

pub fn read_vector(conn: &Connection, scope: &str) -> Result<BTreeMap<String, i64>> {
    let mut stmt = conn.prepare_cached(
        "SELECT node_id, seq FROM sync_vectors WHERE scope = ?1 ORDER BY node_id",
    )?;
    let rows = stmt
        .query_map([scope], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    Ok(rows)
}
