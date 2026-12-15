use super::*;
use crate::store::DbTx;
use std::collections::BTreeMap;
#[derive(Deserialize)]
pub struct Server {
    pub url: String,
    pub oauth: Config,
    #[serde(skip)]
    pub headers: BTreeMap<String, String>,
}

pub struct LoginStart {
    pub account: LoginAttempt,
    pub server: Server,
    pub timeout: Duration,
    pub local_node_id: String,
}
pub struct PendingLogin {
    pub account: LoginAttempt,
    pub binding: Binding,
    pub endpoint: String,
    pub timeout: Duration,
    pub pending: PendingState,
}
pub struct Grant {
    pub refresh_pending: bool,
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
        "SELECT generation,json_extract(config_json,'$.url'),credentials,binding,pending_refresh IS NOT NULL FROM mcp_servers
         LEFT JOIN mcp_oauth ON server_id=id WHERE id=? AND deleted=0",
        [id],
        |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                Grant {
                    endpoint: r.get(1)?,
                    credentials: r.get(2)?,
                    binding: r.get(3)?,
                    refresh_pending: r.get(4)?,
                    timeout,
                },
            ))
        },
    )?;
    if generation.as_deref() != expected {
        return Err(Error::conflict(
            "OAuth login changed while signing out; check the current login",
        ));
    }
    clear_login(tx, id)?;
    if grant.credentials.is_some() {
        revoke(tx, id)?;
    }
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
pub struct Status {
    status: OAuthStatus,
}

impl Db {
    pub async fn mcp_oauth_status(&self, id: McpServerId) -> Result<Status> {
        self.call(move |s| {
            let sql = format!(
                "SELECT json_type(config_json,'$.oauth') IS 'object', ({}),
                    p.pending IS NOT NULL AND p.expires_at>unixepoch(),
                    CASE WHEN o.pending_refresh IS NOT NULL THEN o.generation END
                 FROM mcp_servers m LEFT JOIN mcp_oauth o ON m.id=o.server_id
                 LEFT JOIN mcp_pending_login p ON m.id=p.server_id WHERE m.id=? AND deleted=0",
                account::AUTHORIZED_SQL
            );
            let (enabled, authorized, login, refresh): (bool, bool, bool, Option<String>) =
                s.conn.query_row(&sql, [id], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })?;
            let in_flight = refresh.as_ref().is_some_and(|generation| {
                s.runtime
                    .mcp
                    .refresh_gate(generation)
                    .try_lock_owned()
                    .is_err()
            });
            let status = if !enabled {
                OAuthStatus::Disabled
            } else if authorized && (refresh.is_none() || in_flight) {
                OAuthStatus::Authorized
            } else if login {
                OAuthStatus::Pending
            } else {
                OAuthStatus::Required
            };
            Ok(Status { status })
        })
        .await
    }

    pub async fn mcp_callback_peer(&self, target: String) -> Result<bool> {
        self.call(move |s| {
            Ok(crate::cluster::identity::list_peers(&s.conn)?
                .into_iter()
                .any(|p| p.node_id == target))
        })
        .await
    }
    pub async fn begin_mcp_login(&self, id: McpServerId) -> Result<LoginStart> {
        let db = self.clone();
        // An unresolved request can be replaced by an explicit login, but not
        // while its issuer response is still being processed.
        let (generation, gate, _) = self.mcp_logout_gate(id).await?;
        let _guard = gate
            .map(|gate| gate.try_lock_owned())
            .transpose()
            .map_err(|_| Error::conflict("OAuth refresh in progress"))?;
        self.write(
            move |tx| {
                let sql = format!("SELECT transport,config_json,headers_json,timeout_ms,m.auth_ref,o.hlc_ts,
                json_type(config_json,'$.oauth') IS 'object',(pending_refresh IS NULL OR o.generation IS NOT ?2) AND ({}) FROM mcp_servers m
                LEFT JOIN mcp_oauth o ON m.id=o.server_id WHERE m.id=?1 AND NOT deleted", account::AUTHORIZED_SQL);
                let (transport, raw, headers, ms, auth_ref, previous, oauth, authorized): (
                    String,
                    String,
                    String,
                    u32,
                    String,
                    Option<String>,
                    bool,
                    bool,
                ) = tx.query_row(&sql, params![id, generation], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                    ))
                })?;
                if !oauth {
                    return Err(Error::bad("MCP server has no OAuth configuration"));
                }
                if authorized {
                    return Err(Error::conflict("MCP OAuth already authorized; sign out before replacing the account"));
                }
                let mut server: Server = decode(&raw)?;
                server.headers = decode(&headers)?;
                server.oauth.validate()?;
                let fp =
                    crate::cluster::ledger::auth_config_fingerprint(&transport, &raw, &headers);
                let login_id = crate::cluster::ledger::random_ref()?;
                tx.execute("INSERT OR REPLACE INTO mcp_pending_login(server_id,login_id,previous_hlc,auth_ref,auth_fingerprint)
                VALUES(?,?,?,?,?)", params![id, login_id, previous, auth_ref, fp])?;
                Ok(LoginStart {
                    account: LoginAttempt { db, id, login_id },
                    server,
                    timeout: Duration::from_millis(ms.into()),
                    local_node_id: crate::cluster::identity::load_local_node(tx)?.node_id,
                })
            },
            move |s, start| {
                s.runtime.mcp.oauth.cancel_login(id);
                Ok(start)
            },
        )
        .await
    }
    pub async fn finish_mcp_listener(&self, id: McpServerId, login_id: String) -> Result<()> {
        self.call(move |s| {
            let runtime = &mut s.runtime.mcp.oauth;
            if runtime
                .listeners
                .get(&id)
                .is_some_and(|(current, _)| current == &login_id)
            {
                runtime.cancel_login(id);
            }
            Ok(())
        })
        .await
    }
    pub async fn pending_mcp_login(
        &self,
        id: McpServerId,
        state: String,
        expected_login: Option<String>,
    ) -> Result<PendingLogin> {
        let db = self.clone();
        self.call(move |s| {
            let sql = "SELECT p.login_id,p.binding,p.pending,m.timeout_ms,json_extract(config_json,'$.url')
                FROM mcp_pending_login p JOIN mcp_servers m ON m.id=p.server_id WHERE m.id=?1 AND NOT deleted
                AND m.auth_ref=p.auth_ref AND json_extract(p.pending,'$.csrf_token')=?2
                AND p.expires_at>unixepoch() AND (?3 IS NULL OR p.login_id=?3)";
            let (login_id, raw, pending, ms, endpoint): (String, String, String, u32, String) = s
                .conn
                .query_row(sql, params![id, state, expected_login], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })
                .optional()?
                .ok_or_else(|| Error::bad("unknown or expired OAuth login"))?;
            Ok(PendingLogin {
                account: LoginAttempt { db, id, login_id },
                binding: decode(&raw)?,
                endpoint,
                timeout: Duration::from_millis(ms.into()),
                pending: decode(&pending)?,
            })
        })
        .await
    }

    pub async fn deny_mcp_login(
        &self,
        id: McpServerId,
        login_id: String,
        state: String,
    ) -> Result<()> {
        self.write(
            move |tx| {
                if tx.execute("DELETE FROM mcp_pending_login WHERE server_id=? AND login_id=? AND json_extract(pending,'$.csrf_token')=?", params![id, login_id, state])? == 0 {
                    return Err(Error::bad("OAuth login superseded"));
                }
                Ok(())
            },
            move |s, ()| {
                s.runtime.mcp.oauth.cancel_login(id);
                Ok(())
            },
        )
        .await
    }

    pub async fn mcp_logout_gate(
        &self,
        id: McpServerId,
    ) -> Result<(Option<String>, Option<Arc<Mutex<()>>>, Duration)> {
        self.call(move |s| {
            let (generation, ms): (Option<String>, u32) = s
                .conn
                .query_row("SELECT generation,timeout_ms FROM mcp_servers LEFT JOIN mcp_oauth ON server_id=id WHERE id=? AND deleted=0", [id], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let gate = generation.as_ref().map(|g| s.runtime.mcp.refresh_gate(g));
            Ok((
                generation,
                gate,
                Duration::from_millis(ms.min(5_000).into()),
            ))
        })
        .await
    }
    pub async fn take_mcp_grant(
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

pub struct LoginAttempt {
    db: Db,
    id: McpServerId,
    pub login_id: String,
}

impl LoginAttempt {
    pub async fn save_pending_and_binding(
        &self,
        binding: &Binding,
        pending: &PendingState,
        listener: Option<CancellationToken>,
    ) -> Result<()> {
        let id = self.id;
        let login_id = self.login_id.clone();
        let listener_id = login_id.clone();
        let binding = encode(binding)?;
        let expires_at = i64::try_from(pending.created_at)
            .ok()
            .and_then(|t| t.checked_add(i64::from(LOGIN_TTL)))
            .ok_or_else(|| Error::bad("invalid OAuth login expiration"))?;
        let pending = encode(pending)?;
        self.db
            .write(
                move |tx| {
                    if tx.execute("UPDATE mcp_pending_login SET binding=?,pending=?,expires_at=? WHERE server_id=? AND login_id=? AND binding IS NULL", params![binding, pending, expires_at, id, login_id])?
                        != 1
                    {
                        return Err(Error::conflict("OAuth login superseded or configuration changed"));
                    }
                    Ok(())
                },
                move |s, ()| {
                    if let Some(stop) = listener {
                        s.runtime
                            .mcp
                            .oauth
                            .listeners
                            .insert(id, (listener_id, stop));
                    }
                    Ok(())
                },
            )
            .await
    }

    pub async fn consume_pending(&self, state: &str) -> Result<()> {
        let id = self.id;
        let login_id = self.login_id.clone();
        let state = state.to_owned();
        self.db
            .write(
                move |tx| {
                    // Retain just the expiration through exchange, never the one-time verifier.
                    if tx.execute(
                        "UPDATE mcp_pending_login SET pending=NULL WHERE server_id=? AND login_id=?
                AND json_extract(pending,'$.csrf_token')=? AND expires_at>unixepoch()",
                        params![id, login_id, state],
                    )? != 1
                    {
                        return Err(Error::conflict(
                            "OAuth login expired or configuration changed",
                        ));
                    }
                    Ok(())
                },
                |_, ()| Ok(()),
            )
            .await
    }

    pub async fn confirm(self, credentials: StoredCredentials) -> Result<()> {
        let Self { db, id, login_id } = self;
        let credentials = encode(&credentials)?;
        db.write(
            move |tx| {
                // The consumed attempt and the pre-login grant must both still be current.
                let row = tx
                    .query_row("SELECT p.auth_ref,p.auth_fingerprint,p.binding,m.transport,m.config_json,m.headers_json
                FROM mcp_pending_login p JOIN mcp_servers m ON p.server_id=m.id LEFT JOIN mcp_oauth o ON m.id=o.server_id
                WHERE m.id=? AND NOT m.deleted AND p.login_id=? AND p.pending IS NULL AND p.expires_at>unixepoch() AND p.binding IS NOT NULL
                    AND p.auth_ref=m.auth_ref AND o.hlc_ts IS p.previous_hlc", params![id, login_id], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, String>(4)?,
                            r.get::<_, String>(5)?,
                        ))
                    })
                    .optional()?;
                let Some((auth_ref, auth_fingerprint, binding, transport, cfg, headers)) = row
                else {
                    return Err(Error::conflict("OAuth login superseded"));
                };
                if crate::cluster::ledger::auth_config_fingerprint(&transport, &cfg, &headers)
                    != auth_fingerprint
                {
                    return Err(Error::conflict("OAuth configuration changed"));
                }
                let ts = tx.tick_hlc()?;
                crate::cluster::ledger::McpOAuthGrantWire {
                    generation: ts.clone(),
                    hlc_ts: ts,
                    auth_ref,
                    auth_fingerprint,
                    binding: Some(binding),
                    credentials: Some(credentials),
                    rejected: false,
                    revoked: false,
                }
                .write(tx, id)?;
                clear_login(tx, id)?;
                stage(tx, id)
            },
            move |s, ()| {
                s.runtime.mcp.invalidate_login(id);
                Ok(())
            },
        )
        .await
    }
}
