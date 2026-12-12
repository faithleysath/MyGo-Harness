use super::*;
use crate::store::DbTx;
use std::collections::BTreeMap;
#[derive(Deserialize)]
pub(crate) struct Server {
    pub url: String,
    pub oauth: Config,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

pub(crate) struct LoginStart {
    pub account: Account,
    pub server: Server,
    pub timeout: Duration,
    pub local_node_id: String,
}
pub(crate) struct PendingLogin {
    pub account: Account,
    pub binding: Binding,
    pub endpoint: String,
    pub timeout: Duration,
    pub pending: PendingState,
}
pub(crate) struct Grant {
    pub endpoint: Option<String>,
    pub credentials: Option<String>,
    pub binding: Option<String>,
    pub timeout: Duration,
}

// Keep decoding and network errors outside the transaction so neither can undo logout.
fn take(
    tx: &mut DbTx<'_>,
    id: McpServerId,
    expected: Option<&str>,
    timeout: Duration,
) -> Result<Grant> {
    let (generation, grant) = tx.query_row(
        "SELECT generation,json_extract(config_json,'$.url'),credentials,binding FROM mcp_servers
         LEFT JOIN mcp_oauth ON server_id=id WHERE id=? AND deleted=0",
        [id],
        |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                Grant {
                    endpoint: r.get(1)?,
                    credentials: r.get(2)?,
                    binding: r.get(3)?,
                    timeout,
                },
            ))
        },
    )?;
    if generation.is_some() && generation.as_deref() != expected {
        return Err(Error::conflict(
            "OAuth login changed while signing out; check the current login",
        ));
    }
    tx.execute("DELETE FROM mcp_oauth WHERE server_id=?", [id])?;
    account::touch_shared_mcp_oauth(tx, id)?;
    Ok(grant)
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum OAuthStatus {
    Disabled,
    Required,
    Pending,
    Authorized,
}
#[derive(Serialize)]
pub(crate) struct Status {
    status: OAuthStatus,
}

impl Db {
    pub(crate) async fn mcp_oauth_status(&self, id: McpServerId) -> Result<Status> {
        self.call(move |s| {
            let sql = format!(
                "SELECT json_type(config_json,'$.oauth') IS 'object', {},
             json_extract(pending,'$.created_at')+?2>unixepoch()
             FROM mcp_servers LEFT JOIN mcp_oauth ON id=server_id WHERE id=?1 AND deleted=0",
                account::AUTHORIZED_SQL
            );
            let status = s.conn.query_row(&sql, params![id, LOGIN_TTL], |row| {
                Ok(if !row.get::<_, bool>(0)? {
                    OAuthStatus::Disabled
                } else if row.get::<_, bool>(1)? {
                    OAuthStatus::Authorized
                } else if row.get::<_, Option<bool>>(2)?.unwrap_or(false) {
                    OAuthStatus::Pending
                } else {
                    OAuthStatus::Required
                })
            })?;
            Ok(Status { status })
        })
        .await
    }

    pub(crate) async fn mcp_callback_peer(&self, target: String) -> Result<bool> {
        self.call(move |s| {
            Ok(crate::cluster::identity::list_peers(&s.conn)?
                .into_iter()
                .any(|p| p.node_id == target))
        })
        .await
    }
    pub(crate) async fn begin_mcp_login(
        &self,
        id: McpServerId,
        generation: String,
    ) -> Result<LoginStart> {
        let db = self.clone();
        self.write(
            move |conn| {
                let (transport, raw, revision, timeout, oauth, auth_config_ts): (
                    String,
                    String,
                    i64,
                    u32,
                    bool,
                    String,
                ) = conn.query_row(
                    "SELECT transport,config_json,revision,timeout_ms,json_type(config_json,'$.oauth') IS 'object',auth_config_ts
                     FROM mcp_servers WHERE id=? AND deleted=0",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
                )?;
                if !oauth {
                    return Err(Error::bad("MCP server has no OAuth configuration"));
                }
                let server: Server = decode(&raw)?;
                server.oauth.validate()?;
                let auth_fp = crate::cluster::ledger::auth_config_fingerprint(&transport, &raw);
                let sql = format!(
                    "INSERT INTO mcp_oauth(server_id,generation,auth_config_ts,auth_fingerprint) VALUES(?,?,?,?)
                     ON CONFLICT(server_id)
                     DO UPDATE SET generation=excluded.generation,auth_config_ts=excluded.auth_config_ts,
                                   auth_fingerprint=excluded.auth_fingerprint,binding=NULL,pending=NULL,
                                   credentials=NULL,pending_refresh=NULL,rejected=0
                     WHERE NOT {}",
                    account::AUTHORIZED_SQL
                );
                let updated = conn.execute(&sql, params![id, generation, auth_config_ts, auth_fp])?;
                if updated == 0 {
                    return Err(Error::conflict(
                        "MCP OAuth already authorized; sign out before replacing the account",
                    ));
                }
                let local_node_id = crate::cluster::identity::load_local_node(conn)?.node_id;
                Ok(LoginStart {
                    account: Account {
                        db,
                        id,
                        revision,
                        generation,
                        auth_config_ts,
                        auth_fingerprint: auth_fp,
                        allow_disabled: true,
                    },
                    server,
                    timeout: Duration::from_millis(timeout.into()),
                    local_node_id,
                })
            },
            move |s, values| {
                s.runtime.mcp.invalidate_login(id);
                Ok(values)
            },
        )
        .await
    }
    pub(crate) async fn finish_mcp_listener(
        &self,
        id: McpServerId,
        generation: String,
    ) -> Result<()> {
        self.call(move |s| {
            let runtime = &mut s.runtime.mcp.oauth;
            if runtime
                .listeners
                .get(&id)
                .is_some_and(|(current, _)| current == &generation)
            {
                runtime.cancel_login(id);
            }
            Ok(())
        })
        .await
    }
    pub(crate) async fn pending_mcp_login(
        &self,
        id: McpServerId,
        lookup_state: String,
        expected_generation: Option<String>,
    ) -> Result<PendingLogin> {
        let db = self.clone();
        self.call(move |s| {
            let sql = "SELECT o.binding, m.transport, m.config_json, m.revision, o.generation,
                              m.timeout_ms, o.pending, m.auth_config_ts, o.auth_config_ts, o.auth_fingerprint
                FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id WHERE m.id=?1 AND m.deleted=0
                AND json_extract(o.pending,'$.csrf_token')=?2 AND json_extract(o.pending,'$.created_at')+?3>unixepoch()";
            let row = s
                .conn
                .query_row(sql, params![id, lookup_state, LOGIN_TTL], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, u32>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, String>(8)?,
                        r.get::<_, String>(9)?,
                    ))
                })
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => Error::bad("unknown or expired OAuth login"),
                    other => other.into(),
                })?;
            let (raw, transport, cfg, revision, generation, ms, pending, m_auth_ts, o_auth_ts, o_fp) = row;
            if expected_generation
                .as_ref()
                .is_some_and(|expected| expected != &generation)
            {
                return Err(Error::bad("OAuth login superseded"));
            }
            let endpoint = account::verified_endpoint(&transport, &cfg, &m_auth_ts, &o_auth_ts, &o_fp)
                .ok_or_else(|| Error::bad("OAuth login superseded"))?;
            Ok(PendingLogin {
                account: Account {
                    db,
                    id,
                    revision,
                    generation,
                    auth_config_ts: m_auth_ts,
                    auth_fingerprint: o_fp,
                    allow_disabled: true,
                },
                binding: decode::<Binding>(&raw)?,
                endpoint,
                timeout: Duration::from_millis(ms.into()),
                pending: decode::<PendingState>(&pending)?,
            })
        })
        .await
    }
    pub(crate) async fn deny_mcp_login(
        &self,
        id: McpServerId,
        generation: String,
        state: String,
    ) -> Result<()> {
        self.write(
            move |conn| {
                let sql = "DELETE FROM mcp_oauth WHERE server_id=? AND generation=?
                           AND json_extract(pending,'$.csrf_token')=?";
                if conn.execute(sql, params![id, generation, state])? == 0 {
                    return Err(Error::bad("OAuth login superseded"));
                }
                Ok(())
            },
            move |s, ()| {
                s.runtime.mcp.invalidate_login(id);
                Ok(())
            },
        )
        .await
    }
    pub(crate) async fn confirm_mcp_login(
        &self,
        id: McpServerId,
        generation: String,
    ) -> Result<()> {
        self.call(move |s| {
            let sql = "SELECT EXISTS(SELECT 1 FROM mcp_oauth WHERE server_id=?
                   AND generation=? AND credentials IS NOT NULL)";
            let current: bool = s
                .conn
                .query_row(sql, params![id, generation], |r| r.get(0))?;
            if !current {
                return Err(Error::conflict("OAuth login superseded"));
            }
            s.runtime.mcp.invalidate_login(id);
            Ok(())
        })
        .await
    }

    pub(crate) async fn mcp_logout_gate(
        &self,
        id: McpServerId,
    ) -> Result<(Option<String>, Option<Arc<Mutex<()>>>, Duration)> {
        self.call(move |s| {
            let (generation, ms): (Option<String>, u32) = s.conn.query_row(
                "SELECT generation,timeout_ms FROM mcp_servers LEFT JOIN mcp_oauth ON server_id=id WHERE id=? AND deleted=0",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let gate = generation.as_ref().map(|g| s.runtime.mcp.refresh_gate(g));
            Ok((generation, gate, Duration::from_millis(ms.min(5_000).into())))
        })
        .await
    }
    pub(crate) async fn take_mcp_grant(
        &self,
        id: McpServerId,
        generation: Option<String>,
        timeout: Duration,
    ) -> Result<Grant> {
        self.write(
            move |conn| take(conn, id, generation.as_deref(), timeout),
            move |s, grant| {
                s.runtime.mcp.invalidate_login(id);
                Ok(grant)
            },
        )
        .await
    }
}
