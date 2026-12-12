use super::*;

#[derive(Clone)]
pub(crate) struct Account {
    pub(super) db: Db,
    pub id: McpServerId,
    pub(super) revision: i64,
    pub generation: String,
    pub(super) auth_config_ts: String,
    pub(super) auth_fingerprint: String,
    pub(super) allow_disabled: bool,
}

// Every login/callback mutation is an UPDATE tied to the server revision & auth epoch. Only
// the login endpoint may create a row. A late callback or refresh cannot recreate it.
const CURRENT: &str =
    "server_id=?1 AND generation=?2 AND auth_config_ts=?4 AND auth_fingerprint=?5 AND EXISTS(SELECT 1 FROM mcp_servers
    WHERE id=?1 AND deleted=0 AND revision=?3 AND auth_config_ts=?4)";

// A refreshable grant can survive an expired or peer-rejected access token. A public
// client is allowed to receive just an access token, in which case login must reopen.
pub(super) const AUTHORIZED_SQL: &str = "coalesce(credentials IS NOT NULL AND (
    json_extract(credentials,'$.token_response.refresh_token') IS NOT NULL OR
    (NOT rejected AND (json_extract(credentials,'$.token_response.expires_in') IS NULL OR
     json_extract(credentials,'$.token_received_at') + json_extract(credentials,'$.token_response.expires_in') > unixepoch()))),0)";

pub(super) fn verified_endpoint(
    transport: &str,
    config_json: &str,
    m_auth_ts: &str,
    o_auth_ts: &str,
    o_fp: &str,
) -> Option<String> {
    if m_auth_ts != o_auth_ts
        || crate::cluster::ledger::auth_config_fingerprint(transport, config_json) != o_fp
    {
        return None;
    }
    serde_json::from_str::<serde_json::Value>(config_json)
        .ok()?
        .get("url")?
        .as_str()
        .map(str::to_owned)
}

pub(super) fn touch_shared_mcp_oauth(
    tx: &mut crate::store::DbTx<'_>,
    id: McpServerId,
) -> Result<()> {
    let active_shared: bool = tx
        .prepare_cached(
            "SELECT coalesce((SELECT shared=1 AND deleted=0 FROM mcp_servers WHERE id=?), 0)",
        )?
        .query_row([id], |r| r.get(0))?;
    if active_shared {
        let ts = tx.tick_hlc()?;

        tx.prepare_cached(
            "UPDATE mcp_servers SET oauth_epoch_ts=auth_config_ts, oauth_ts=?2 WHERE id=?1",
        )?
        .execute(params![id, ts])?;
        tx.stage_catalog();
    }
    Ok(())
}

impl Account {
    // Both issuer paths hold the generation gate through the network request and save.
    pub(crate) async fn can_refresh(&self, token: &str) -> Result<bool> {
        let id = self.id;
        let generation = self.generation.clone();
        let auth_config_ts = self.auth_config_ts.clone();
        let auth_fingerprint = self.auth_fingerprint.clone();
        let allow_disabled = self.allow_disabled;
        let token = token.to_owned();
        self.db
            .call(move |s| {
                let row: Option<(String, String)> = s
                    .conn
                    .prepare_cached(
                        "SELECT m.transport, m.config_json
                         FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                         WHERE o.server_id=?1 AND o.generation=?2
                           AND o.auth_config_ts=?3 AND o.auth_fingerprint=?4
                           AND o.pending_refresh IS NULL
                           AND json_extract(o.credentials,'$.token_response.refresh_token')=?5
                           AND m.deleted=0 AND (m.enabled OR ?6) AND m.auth_config_ts=?3",
                    )?
                    .query_row(
                        params![
                            id,
                            generation,
                            auth_config_ts,
                            auth_fingerprint,
                            token,
                            allow_disabled
                        ],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                Ok(row.is_some_and(|(t, cfg)| {
                    crate::cluster::ledger::auth_config_fingerprint(&t, &cfg) == auth_fingerprint
                }))
            })
            .await
    }

    pub(crate) async fn consume_pending(&self, state: &str) -> Result<()> {
        let account = self.clone();
        let state = state.to_owned();
        self.db.write(move |tx| {
            let sql = format!("UPDATE mcp_oauth SET pending=NULL WHERE {CURRENT}
                AND json_extract(pending,'$.csrf_token')=?6 AND json_extract(pending,'$.created_at')+{LOGIN_TTL}>unixepoch()");
            if tx.execute(&sql, params![account.id, account.generation, account.revision, account.auth_config_ts, account.auth_fingerprint, state])? != 1 {
                return Err(Error::conflict("OAuth login expired or configuration changed"));
            }
            Ok(())
        }, |_, ()| Ok(())).await
    }

    pub(crate) async fn save_credentials(&self, credentials: StoredCredentials) -> Result<bool> {
        let value = encode(&credentials)?;
        let account = self.clone();
        // A callback creates the grant and needs its original revision. A refresh
        // rotates an existing grant: an unrelated description/access edit retires
        // this caller, but the new connection still needs the issuer's rotated token.
        // Neither may ever write credentials across a different auth_config_ts/endpoint.
        self.db
            .write(
                move |conn| {
                    let sql = "UPDATE mcp_oauth SET credentials=?4,pending_refresh=NULL,rejected=0
                        WHERE server_id=?1 AND generation=?2 AND auth_config_ts=?5 AND auth_fingerprint=?6
                          AND pending IS NULL AND (
                            (credentials IS NOT NULL AND EXISTS(
                                SELECT 1 FROM mcp_servers WHERE id=?1 AND deleted=0 AND auth_config_ts=?5
                            ))
                            OR EXISTS(
                                SELECT 1 FROM mcp_servers WHERE id=?1 AND deleted=0 AND revision=?3 AND auth_config_ts=?5
                            )
                          )
                        RETURNING (SELECT deleted=0 AND revision=?3 AND auth_config_ts=?5 FROM mcp_servers WHERE id=?1)";
                    let current = conn.query_row(
                        sql,
                        params![account.id, account.generation, account.revision, value, account.auth_config_ts, account.auth_fingerprint],
                        |row| row.get::<_, bool>(0),
                    )?;
                    touch_shared_mcp_oauth(conn, account.id)?;
                    Ok(current)
                },
                |_, current| Ok(current),
            )
            .await
    }

    pub(crate) async fn load_credentials(&self) -> Result<Option<(StoredCredentials, bool)>> {
        let id = self.id;
        let generation = self.generation.clone();
        let auth_config_ts = self.auth_config_ts.clone();
        let auth_fingerprint = self.auth_fingerprint.clone();
        let allow_disabled = self.allow_disabled;
        self.db
            .call(move |s| {
                let sql = format!(
                    "SELECT o.credentials, o.rejected, m.transport, m.config_json
                     FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                     WHERE o.server_id=?1 AND o.generation=?2
                       AND o.auth_config_ts=?3 AND o.auth_fingerprint=?4
                       AND m.deleted=0 AND (m.enabled OR ?5) AND m.auth_config_ts=?3
                       AND ({AUTHORIZED_SQL})"
                );
                let row: Option<(Option<String>, bool, String, String)> = s
                    .conn
                    .query_row(
                        &sql,
                        params![
                            id,
                            generation,
                            auth_config_ts,
                            auth_fingerprint,
                            allow_disabled
                        ],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .optional()?;
                let Some((Some(raw), rejected, transport, config_json)) = row else {
                    return Ok(None);
                };
                if crate::cluster::ledger::auth_config_fingerprint(&transport, &config_json)
                    != auth_fingerprint
                {
                    return Ok(None);
                }
                Ok(Some((decode(&raw)?, rejected)))
            })
            .await
    }

    pub(crate) async fn reject(&self, token: String) {
        let _ = self.reject_token(token, false).await;
    }

    pub(crate) async fn on_refresh_token_rejected(&self, token: &str) -> Result<()> {
        self.reject_token(token.to_owned(), true).await
    }

    async fn reject_token(&self, token: String, refresh: bool) -> Result<()> {
        let account = self.clone();
        self.db.write(move |tx| {
            let (set, field) = if refresh {
                ("credentials=NULL,pending_refresh=NULL,rejected=0", "refresh_token")
            } else {
                ("rejected=1,credentials=CASE WHEN json_extract(credentials,'$.token_response.refresh_token') IS NULL THEN NULL ELSE credentials END", "access_token")
            };
            let sql = format!("UPDATE mcp_oauth SET {set}
                WHERE server_id=?1 AND generation=?2 AND auth_config_ts=?3 AND auth_fingerprint=?4
                  AND json_extract(credentials,'$.token_response.{field}')=?5
                  AND EXISTS(SELECT 1 FROM mcp_servers WHERE id=?1 AND deleted=0 AND auth_config_ts=?3)");
            if tx.execute(&sql, params![account.id, account.generation, account.auth_config_ts, account.auth_fingerprint, token])? == 1 {
                touch_shared_mcp_oauth(tx, account.id)?;
            }
            Ok(())
        }, |_, ()| Ok(())).await
    }

    pub(crate) async fn save_pending_and_binding(
        &self,
        binding: &Binding,
        pending: &PendingState,
        register_listener: Option<CancellationToken>,
    ) -> Result<()> {
        let binding = encode(binding)?;
        let pending = encode(pending)?;
        let id = self.id;
        let account = self.clone();
        let listener_generation = account.generation.clone();
        self.db
            .write(
                move |conn| {
                    if conn.execute(
                        &format!("UPDATE mcp_oauth SET binding=?6,pending=?7 WHERE {CURRENT}"),
                        params![
                            id,
                            account.generation,
                            account.revision,
                            account.auth_config_ts,
                            account.auth_fingerprint,
                            binding,
                            pending
                        ],
                    )? != 1
                    {
                        return Err(Error::conflict(
                            "OAuth login superseded or configuration changed",
                        ));
                    }
                    Ok(())
                },
                move |s, ()| {
                    if let Some(stop) = register_listener {
                        s.runtime
                            .mcp
                            .oauth
                            .listeners
                            .insert(id, (listener_generation, stop));
                    }
                    Ok(())
                },
            )
            .await
    }
}

pub(crate) fn needs_refresh(creds: &StoredCredentials, rejected: bool) -> bool {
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

pub(crate) struct Authorization {
    pub account: Account,
    pub binding: Binding,
    pub endpoint: String,
    pub gate: Arc<Mutex<()>>,
}
impl Db {
    pub(crate) async fn mcp_authorization(
        &self,
        id: McpServerId,
        revision: i64,
        allow_disabled: bool,
    ) -> Result<Authorization> {
        let db = self.clone();
        self.call(move |s| {
            let sql = format!(
                "SELECT o.generation, o.binding, m.transport, m.config_json,
                                m.auth_config_ts, o.auth_config_ts, o.auth_fingerprint
                         FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                         WHERE m.id=? AND m.deleted=0 AND m.revision=? AND (m.enabled OR ?) AND {}",
                AUTHORIZED_SQL
            );
            let (generation, raw, transport, config_json, m_auth_ts, o_auth_ts, o_fp): (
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
                    ))
                })
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => Error::bad("MCP OAuth login required"),
                    other => other.into(),
                })?;
            let endpoint =
                verified_endpoint(&transport, &config_json, &m_auth_ts, &o_auth_ts, &o_fp)
                    .ok_or_else(|| Error::bad("MCP OAuth login required"))?;
            let gate = s.runtime.mcp.refresh_gate(&generation);
            Ok(Authorization {
                account: Account {
                    db,
                    id,
                    revision,
                    generation,
                    auth_config_ts: m_auth_ts,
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
