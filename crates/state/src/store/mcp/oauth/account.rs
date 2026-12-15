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
pub(super) const AUTHORIZED_SQL: &str = "coalesce(credentials IS NOT NULL AND (
    json_extract(credentials,'$.token_response.refresh_token') IS NOT NULL OR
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
    pending: String,
}

pub enum RefreshSave {
    Current,
    Retired,
    Superseded,
}

impl Account {
    // Hold the generation gate across issuer I/O, never the database. The row
    // clock guards the response even if a peer rotated to the same refresh token.
    pub async fn prepare_refresh(
        &self,
        creds: &StoredCredentials,
        rejected: bool,
    ) -> Result<Option<RefreshSnapshot>> {
        let a = self.clone();
        let raw = encode(creds)?;
        self.db
            .write(
                move |tx| {
                    // Commit the intent before sending. Cancellation or a lost reply cannot
                    // make a possibly consumed one-time token eligible for a second request.
                    let pending = encode(&PendingRefreshState {
                        coordinator: tx.node_id.to_owned(),
                        fp: credentials_fingerprint(&raw),
                    })?;
                    let clock = tx
                        .query_row(
                            "UPDATE mcp_oauth SET pending_refresh=?1
                 WHERE server_id=?2 AND generation=?3 AND auth_ref=?4 AND auth_fingerprint=?5
                    AND credentials=?6 AND rejected=?7 AND pending_refresh IS NULL AND NOT revoked
                    AND EXISTS(SELECT 1 FROM mcp_servers WHERE id=?2 AND auth_ref=?4 AND NOT deleted AND (enabled OR ?8))
                 RETURNING hlc_ts",
                            params![
                                pending,
                                a.id,
                                a.generation,
                                a.auth_ref,
                                a.auth_fingerprint,
                                raw,
                                rejected,
                                a.allow_disabled
                            ],
                            |r| r.get(0),
                        )
                        .optional()?;
                    Ok(clock.map(|clock| RefreshSnapshot {
                        clock,
                        credentials: raw,
                        pending,
                    }))
                },
                |_, snapshot| Ok(snapshot),
            )
            .await
    }

    pub async fn release_refresh(&self, previous: RefreshSnapshot) -> Result<()> {
        let id = self.id;
        let generation = self.generation.clone();
        self.db
            .write(
                move |tx| {
                    tx.execute(
                        "UPDATE mcp_oauth SET pending_refresh=NULL WHERE server_id=? AND generation=? AND hlc_ts=? AND pending_refresh=?",
                        params![id, generation, previous.clock, previous.pending],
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
        let raw = encode(&credentials)?;
        self.db
            .write(
                move |tx| {
                    let current: Option<bool> = tx
                        .query_row(
                            "SELECT m.revision=? FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                WHERE o.server_id=? AND o.generation=? AND o.auth_ref=? AND o.auth_fingerprint=? AND o.hlc_ts=?
                    AND o.credentials=? AND o.pending_refresh=? AND NOT o.revoked AND m.auth_ref=o.auth_ref AND NOT m.deleted",
                            params![
                                a.revision,
                                a.id,
                                a.generation,
                                a.auth_ref,
                                a.auth_fingerprint,
                                previous.clock,
                                previous.credentials,
                                previous.pending
                            ],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let Some(current) = current else {
                        return Ok(RefreshSave::Superseded);
                    };
                    let ts = tx.tick_hlc()?;
                    tx.execute("UPDATE mcp_oauth SET credentials=?,rejected=0,pending_refresh=NULL,hlc_ts=? WHERE server_id=?", (raw, ts, a.id))?;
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

    pub async fn load_credentials(&self) -> Result<Option<(StoredCredentials, bool)>> {
        let a = self.clone();
        self.db
            .call(move |s| {
                let sql = format!("SELECT o.credentials,o.rejected FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                WHERE o.server_id=? AND o.generation=? AND o.auth_ref=? AND o.auth_fingerprint=?
                    AND m.auth_ref=o.auth_ref AND NOT m.deleted AND (m.enabled OR ?) AND ({AUTHORIZED_SQL})");
                let row: Option<(String, bool)> = s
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
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                row.map(|(raw, rejected)| Ok((decode(&raw)?, rejected)))
                    .transpose()
            })
            .await
    }

    pub async fn reject(&self, token: String) {
        let _ = self.reject_token(token, None).await;
    }

    pub async fn on_refresh_token_rejected(
        &self,
        token: &str,
        previous: RefreshSnapshot,
    ) -> Result<()> {
        self.reject_token(token.to_owned(), Some(previous)).await
    }

    async fn reject_token(&self, token: String, previous: Option<RefreshSnapshot>) -> Result<()> {
        let a = self.clone();
        let id = a.id;
        self.db
            .write(
                move |tx| {
                    let field = if previous.is_some() {
                        "refresh_token"
                    } else {
                        "access_token"
                    };
                    let sql = format!("SELECT json_extract(credentials,'$.token_response.refresh_token') IS NULL
                FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id WHERE o.server_id=?1 AND o.generation=?2
                AND o.auth_ref=?3 AND o.auth_fingerprint=?4 AND m.auth_ref=o.auth_ref AND NOT m.deleted
                AND json_extract(credentials,'$.token_response.{field}')=?5
                AND ((?6 IS NULL AND NOT rejected) OR (o.hlc_ts=?6 AND o.credentials=?7))");
                    let missing: Option<bool> = tx
                        .query_row(
                            &sql,
                            params![
                                id,
                                a.generation,
                                a.auth_ref,
                                a.auth_fingerprint,
                                token,
                                previous.as_ref().map(|p| &p.clock),
                                previous.as_ref().map(|p| &p.credentials)
                            ],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let Some(missing) = missing else {
                        return Ok(false);
                    };
                    if previous.is_some() || missing {
                        clear_login(tx, id)?;
                        revoke(tx, id)?;
                        return Ok(true);
                    }
                    // Keep the credential clock. The rejection belongs only to that token.
                    tx.execute("UPDATE mcp_oauth SET rejected=1 WHERE server_id=?", [id])?;
                    stage(tx, id)?;
                    Ok(false)
                },
                move |s, revoked| {
                    if revoked {
                        s.runtime.mcp.invalidate_login(id);
                    }
                    Ok(())
                },
            )
            .await
    }
}

pub fn needs_refresh(creds: &StoredCredentials, rejected: bool) -> bool {
    let Some(response) = &creds.token_response else {
        return false;
    };
    if response.refresh_token.is_none() {
        return false;
    }
    if rejected {
        return true;
    }
    if let (Some(expires_in), Some(received_at)) = (response.expires_in, creds.token_received_at) {
        let elapsed = now_epoch_secs().saturating_sub(received_at);
        let remaining = expires_in.saturating_sub(elapsed);
        let buffer = 30u64.min(expires_in / 2).max(1);
        return remaining < buffer;
    }
    false
}

pub struct Authorization {
    pub account: Account,
    pub binding: Binding,
    pub endpoint: String,
    pub gate: Arc<Mutex<()>>,
}
impl Db {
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
                                m.auth_ref, o.auth_ref, o.auth_fingerprint,m.headers_json
                         FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                         WHERE m.id=? AND m.deleted=0 AND m.revision=? AND (m.enabled OR ?) AND {}",
                AUTHORIZED_SQL
            );
            let (generation, raw, transport, config_json, server_ref, grant_ref, o_fp, headers): (
                String,
                String,
                String,
                String,
                String,
                String,
                String,
                String,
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
                        row.get(7)?,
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
                binding: decode::<Binding>(&raw)?,
                endpoint,
                gate,
            })
        })
        .await
    }
}
