use super::*;

#[derive(Clone)]
pub struct Account {
    pub(super) db: Db,
    pub id: McpServerId,
    pub(super) revision: i64,
    pub generation: String,
    pub(super) auth_ref: String,
    pub(super) auth_fingerprint: String,
    pub(super) allow_disabled: bool,
}

// A refreshable grant can survive an expired or peer-rejected access token. A public
// client is allowed to receive just an access token, in which case login must reopen.
pub(crate) const AUTHORIZED_SQL: &str = "coalesce(credentials IS NOT NULL AND (
    refreshable OR
    (NOT rejected AND (json_extract(credentials,'$.token_response.expires_in') IS NULL OR
     json_extract(credentials,'$.token_received_at') + json_extract(credentials,'$.token_response.expires_in') > unixepoch()))),0)";

pub(super) fn verified_endpoint(
    transport: &str,
    config_json: &str,
    headers: &str,
    server_ref: &str,
    grant_ref: &str,
    fp: &str,
) -> Option<String> {
    if server_ref != grant_ref
        || crate::cluster::ledger::auth_config_fingerprint(transport, config_json, headers) != fp
    {
        return None;
    }
    serde_json::from_str::<Value>(config_json)
        .ok()?
        .get("url")?
        .as_str()
        .map(str::to_owned)
}

pub struct RefreshSnapshot {
    clock: String,
    credentials: String,
    pub refresh_token: String,
}

pub enum RefreshSave {
    Current,
    Retired,
    Superseded,
}

impl Account {
    // Persist the intent and obtain the private RT in one owner-checked CAS.
    pub async fn prepare_refresh(&self, access: &Access) -> Result<Option<RefreshSnapshot>> {
        let a = self.clone();
        let clock = access.clock.clone();
        let credentials = encode(&access.creds)?;
        let rejected = access.rejected;
        self.db.write(move |tx| {
            let refresh_token=tx.query_row(
                "UPDATE mcp_oauth SET pending_refresh=1 WHERE server_id=?1 AND generation=?2
                AND auth_ref=?3 AND auth_fingerprint=?4 AND hlc_ts=?5 AND credentials=?6 AND rejected=?7
                AND refresher_node_id=?8 AND refreshable AND refresh_token IS NOT NULL AND binding IS NOT NULL
                AND pending_refresh IS NULL AND NOT revoked AND EXISTS
                (SELECT 1 FROM mcp_servers WHERE id=?1 AND auth_ref=?3 AND NOT deleted AND (enabled OR ?9) AND revision=?10)
                RETURNING refresh_token", params![a.id,a.generation,a.auth_ref,a.auth_fingerprint,clock,credentials,rejected,tx.node_id,a.allow_disabled,a.revision],|r|r.get(0)).optional()?;
            Ok(refresh_token.map(|refresh_token|RefreshSnapshot{clock,credentials,refresh_token}))
        },|_,snapshot|Ok(snapshot)).await
    }

    pub async fn release_refresh(&self, previous: RefreshSnapshot) -> Result<()> {
        let id = self.id;
        let generation = self.generation.clone();
        self.db
            .write(
                move |tx| {
                    tx.execute(
                        "UPDATE mcp_oauth SET pending_refresh=NULL WHERE server_id=? AND generation=? AND hlc_ts=? AND pending_refresh=1 AND refresher_node_id=? AND refresh_token=? AND credentials=?",
                        params![id, generation, previous.clock, tx.node_id,previous.refresh_token,previous.credentials],
                    )?;
                    Ok(())
                },
                |_, ()| Ok(()),
            )
            .await
    }

    pub async fn save_refresh(
        &self,
        previous: RefreshSnapshot,
        credentials: StoredCredentials,
    ) -> Result<RefreshSave> {
        let a = self.clone();
        let (raw, refresh_token) = credentials.split()?;
        self.db
            .write(
                move |tx| {
                    let current: Option<bool> = tx
                        .query_row(
                            "SELECT m.revision=? FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                WHERE o.server_id=? AND o.generation=? AND o.auth_ref=? AND o.auth_fingerprint=? AND o.hlc_ts=?
                    AND o.credentials=? AND o.pending_refresh=1 AND o.refresher_node_id=? AND o.refresh_token=? AND NOT o.revoked AND m.auth_ref=o.auth_ref AND NOT m.deleted",
                            params![
                                a.revision,
                                a.id,
                                a.generation,
                                a.auth_ref,
                                a.auth_fingerprint,
                                previous.clock,
                                previous.credentials,
                                tx.node_id,previous.refresh_token
                            ],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let Some(current) = current else {
                        return Ok(RefreshSave::Superseded);
                    };
                    let ts = tx.tick_hlc()?;
                    tx.execute("UPDATE mcp_oauth SET credentials=?,refresh_token=coalesce(?,refresh_token),rejected=0,pending_refresh=NULL,hlc_ts=? WHERE server_id=?", (raw,refresh_token, ts, a.id))?;
                    stage(tx, a.id)?;
                    // A retired caller must not use the new token, even though it was saved.
                    Ok(if current {
                        RefreshSave::Current
                    } else {
                        RefreshSave::Retired
                    })
                },
                |_, current| Ok(current),
            )
            .await
    }

    pub async fn load_credentials(&self) -> Result<Option<Access>> {
        let a = self.clone();
        self.db
            .call(move |s| {
                let sql = format!("SELECT o.credentials,o.rejected,o.hlc_ts,o.refreshable,o.pending_refresh IS NOT NULL FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                WHERE o.server_id=? AND o.generation=? AND o.auth_ref=? AND o.auth_fingerprint=?
                    AND m.auth_ref=o.auth_ref AND NOT m.deleted AND (m.enabled OR ?) AND ({AUTHORIZED_SQL})");
                let row: Option<(String, bool,String,bool,bool)> = s
                    .conn
                    .query_row(
                        &sql,
                        params![
                            a.id,
                            a.generation,
                            a.auth_ref,
                            a.auth_fingerprint,
                            a.allow_disabled
                        ],
                        |r| Ok((r.get(0)?, r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
                    )
                    .optional()?;
                row.map(|(raw, rejected,clock,refreshable,pending)| Ok(Access{creds:decode(&raw)?, rejected,clock,refreshable,pending}))
                    .transpose()
            })
            .await
    }

    pub async fn reject(&self, token: String) -> Result<()> {
        let a = self.clone();
        self.db.write(move |tx| {
            tx.execute("UPDATE mcp_oauth SET rejected=1 WHERE server_id=? AND generation=? AND NOT revoked AND NOT rejected
                 AND json_extract(credentials,'$.token_response.access_token')=?",params![a.id,a.generation,token])?;
            Ok(())
        },|_,()|Ok(())).await
    }

    pub async fn on_refresh_token_rejected(&self, previous: RefreshSnapshot) -> Result<()> {
        let id = self.id;
        let generation = self.generation.clone();
        self.db.write(move |tx| {
            let current=tx.prepare_cached("SELECT 1 FROM mcp_oauth WHERE server_id=? AND generation=? AND hlc_ts=?
                AND credentials=? AND refresh_token=? AND pending_refresh=1 AND refresher_node_id=? AND NOT revoked")?
                .exists(params![id,generation,previous.clock,previous.credentials,previous.refresh_token,tx.node_id])?;
            if current { revoke(tx,id)?; }
            Ok(current)
        },move |s,current| {
            if current { s.runtime.mcp.forget(id); }
            Ok(())
        }).await
    }
}

pub struct Access {
    pub creds: StoredCredentials,
    pub rejected: bool,
    clock: String,
    refreshable: bool,
    pub pending: bool,
}

impl Access {
    pub fn needs_refresh(&self, early: bool) -> bool {
        let Some(token) = &self.creds.token_response else {
            return true;
        };
        if self.rejected {
            return true;
        }
        let Some(ttl) = token.expires_in else {
            return false;
        };
        let Some(start) = self.creds.token_received_at else {
            return true;
        };
        let remaining = start.saturating_add(ttl).saturating_sub(now_epoch_secs());
        remaining == 0 || (early && self.refreshable && remaining < (ttl / 2).clamp(1, 30))
    }
}

pub struct Authorization {
    pub account: Account,
    pub binding: Option<Binding>,
    pub refresher_node_id: String,
    pub refresher_name: String,
    pub is_refresher: bool,
    pub endpoint: String,
    pub gate: Arc<Mutex<()>>,
}
impl Db {
    pub async fn mcp_refresh_wire(
        &self,
        id: McpServerId,
    ) -> Result<Option<crate::cluster::ledger::McpServerWire>> {
        self.call(move |s| crate::cluster::ledger::load_mcp_wire(&s.conn, id))
            .await
    }
    pub async fn mcp_authorization(
        &self,
        id: McpServerId,
        revision: i64,
        allow_disabled: bool,
    ) -> Result<Authorization> {
        let db = self.clone();
        self.call(move |s| {
            let sql = format!(
                "SELECT o.generation, o.binding, m.transport, m.config_json,
                                m.auth_ref, o.auth_ref, o.auth_fingerprint,m.headers_json,o.refresher_node_id,
                                coalesce((SELECT name FROM cluster_peers WHERE node_id=o.refresher_node_id),o.refresher_node_id)
                         FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                         WHERE m.id=? AND m.deleted=0 AND m.revision=? AND (m.enabled OR ?) AND {}",
                AUTHORIZED_SQL
            );
            let (generation, raw, transport, config_json, server_ref, grant_ref, o_fp, headers,refresher_node_id,refresher_name): (
                String,Option<String>,String,String,String,String,String,String,String,String,
            ) = s
                .conn
                .query_row(&sql, params![id, revision, allow_disabled], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,row.get(8)?,row.get(9)?,
                    ))
                })
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => Error::bad("MCP OAuth login required"),
                    other => other.into(),
                })?;
            let endpoint = verified_endpoint(
                &transport,
                &config_json,
                &headers,
                &server_ref,
                &grant_ref,
                &o_fp,
            )
            .ok_or_else(|| Error::bad("MCP OAuth login required"))?;
            let gate = s.runtime.mcp.refresh_gate(&generation);
            Ok(Authorization {
                account: Account {
                    db,
                    id,
                    revision,
                    generation,
                    auth_ref: server_ref,
                    auth_fingerprint: o_fp,
                    allow_disabled,
                },
                binding: raw.as_deref().map(decode).transpose()?,
                is_refresher:refresher_node_id==s.local_node_id,refresher_node_id,refresher_name,
                endpoint,
                gate,
            })
        })
        .await
    }
}
