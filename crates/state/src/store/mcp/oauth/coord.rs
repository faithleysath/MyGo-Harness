use super::*;
use crate::cluster::{
    identity::assert_membership_gen,
    ledger::{McpServerWire, load_mcp_wire},
};
pub enum RefreshCoordination {
    Local,
    Delegated { reauth_required: bool },
    PendingConfirmation,
}

pub enum ReconciledOAuth {
    GoneOrReauth,
    Rotated,
    Unchanged,
}

pub enum RefreshPlan {
    Local,
    ReauthRequired,
    Shared {
        current_fp: String,
    },
    Pending {
        request: PendingRefreshState,
        shared: bool,
    },
}
fn evaluate_oauth_after_sync(
    conn: &rusqlite::Connection,
    mgen: i64,
    server_id: McpServerId,
    generation: &str,
    pending: &PendingRefreshState,
    clear_if_same_and_valid: bool,
) -> Result<ReconciledOAuth> {
    assert_membership_gen(conn, mgen)?;
    let row: Option<(Option<String>, bool)> = conn
        .prepare_cached(
            "SELECT o.credentials, o.rejected
             FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
             WHERE o.server_id=?1 AND o.generation=?2 AND m.deleted=0",
        )?
        .query_row(params![server_id, generation], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    let Some((raw_creds, rejected)) = row else {
        return Ok(ReconciledOAuth::GoneOrReauth);
    };
    let Some(new_fp) = raw_creds.as_deref().map(credentials_fingerprint) else {
        pending.clear_if_current(conn, server_id, generation)?;
        return Ok(ReconciledOAuth::GoneOrReauth);
    };
    if new_fp != pending.fp
        || (clear_if_same_and_valid && !credentials_need_refresh(raw_creds.as_deref(), rejected))
    {
        pending.clear_if_current(conn, server_id, generation)?;
        return Ok(ReconciledOAuth::Rotated);
    }
    Ok(ReconciledOAuth::Unchanged)
}

pub enum Precheck {
    Uncertain(Option<McpServerWire>),
    Early {
        server: Option<McpServerWire>,
        error: &'static str,
    },
    Proceed {
        account: Account,
        binding: Binding,
        endpoint: String,
        reject_token: Option<String>,
        needs_refresh: bool,
    },
}

impl Db {
    pub async fn mcp_refresh_precheck(
        &self,
        id: McpServerId,
        generation: &str,
        rejected_token_hash: Option<[u8; 32]>,
    ) -> Result<Precheck> {
        let db = self.clone();
        let gen_owned = generation.to_owned();
        self.call(move |s| {
            struct PreRow {
                revision: i64,
                transport: String,
                config_json: String,
                headers: String,
                server_ref: String,
                grant_ref: String,
                o_fp: String,
                binding: String,
                credentials: Option<String>,
                rejected: bool,
                authorized: bool,
                pending_refresh: bool,
            }
            let row = s
                .conn
                .query_row(
                    &format!("SELECT m.revision, m.transport, m.config_json, m.auth_ref,
                                o.auth_ref, o.auth_fingerprint, o.binding,
                                o.credentials, o.rejected, ({}), o.pending_refresh IS NOT NULL,m.headers_json
                         FROM mcp_servers m JOIN mcp_oauth o ON o.server_id=m.id
                         WHERE m.id=?1 AND m.shared=1 AND m.deleted=0 AND o.generation=?2 AND NOT o.revoked", account::AUTHORIZED_SQL),
                    params![id, gen_owned],
                    |r| {
                        Ok(PreRow {
                            revision: r.get(0)?,
                            transport: r.get(1)?,
                            config_json: r.get(2)?,
                            server_ref: r.get(3)?,
                            grant_ref: r.get(4)?,
                            o_fp: r.get(5)?,
                            binding: r.get(6)?,
                            credentials: r.get(7)?,
                            rejected: r.get(8)?,
                            authorized: r.get(9)?,
                            pending_refresh: r.get(10)?,
                            headers: r.get(11)?,
                        })
                    },
                )
                .optional()?
                .and_then(|r| {
                    let endpoint = account::verified_endpoint(
                        &r.transport,
                        &r.config_json,
                        &r.headers,
                        &r.server_ref,
                        &r.grant_ref,
                        &r.o_fp,
                    )?;
                    Some((r, endpoint))
                });

            let Some((row, endpoint)) = row else {
                return Ok(Precheck::Early {
                    server: load_mcp_wire(&s.conn, id)?,
                    error: "MCP OAuth login changed or missing",
                });
            };
            let PreRow {
                revision,
                server_ref: auth_ref,
                o_fp: auth_fingerprint,
                binding: raw_binding,
                credentials: raw_creds,
                rejected,
                authorized,
                pending_refresh,
                ..
            } = row;
            if pending_refresh {
                return Ok(Precheck::Uncertain(load_mcp_wire(&s.conn, id)?));
            }
            let Some(raw_creds) = raw_creds else {
                return Ok(Precheck::Early {
                    server: load_mcp_wire(&s.conn, id)?,
                    error: "MCP OAuth credentials missing",
                });
            };
            let binding = decode::<Binding>(&raw_binding)?;
            let creds = decode::<StoredCredentials>(&raw_creds)?;
            let matching_rejected = rejected_token_hash.is_some_and(|rh| {
                creds
                    .token_response
                    .as_ref()
                    .is_some_and(|t| *blake3::hash(t.access_token.as_bytes()).as_bytes() == rh)
            });
            let reject_token = (matching_rejected && !rejected)
                .then(|| {
                    creds
                        .token_response
                        .as_ref()
                        .map(|t| t.access_token.clone())
                })
                .flatten();
            if !authorized && !matching_rejected {
                return Ok(Precheck::Early {
                    server: load_mcp_wire(&s.conn, id)?,
                    error: "MCP OAuth re-authentication required",
                });
            }
            let needs_refresh = account::needs_refresh(&creds, rejected || matching_rejected);
            Ok(Precheck::Proceed {
                account: Account {
                    db,
                    id,
                    revision,
                    generation: gen_owned,
                    auth_ref,
                    auth_fingerprint,
                    allow_disabled: true,
                },
                binding,
                endpoint,
                reject_token,
                needs_refresh,
            })
        })
        .await
    }
    pub async fn mcp_refresh_gate(&self, generation: &str) -> Result<Arc<Mutex<()>>> {
        let generation = generation.to_owned();
        self.call(move |s| Ok(s.runtime.mcp.refresh_gate(&generation)))
            .await
    }
    pub async fn mcp_refresh_wire(
        &self,
        id: McpServerId,
        mgen: Option<i64>,
    ) -> Result<Option<McpServerWire>> {
        self.call(move |s| {
            if let Some(mgen) = mgen {
                assert_membership_gen(&s.conn, mgen)?;
            }
            load_mcp_wire(&s.conn, id)
        })
        .await
    }
    pub async fn reconcile_mcp_refresh(
        &self,
        mgen: i64,
        server_id: McpServerId,
        generation: String,
        pending: PendingRefreshState,
        clear_if_same_and_valid: bool,
    ) -> Result<ReconciledOAuth> {
        self.call(move |s| {
            evaluate_oauth_after_sync(
                &s.conn,
                mgen,
                server_id,
                &generation,
                &pending,
                clear_if_same_and_valid,
            )
        })
        .await
    }

    pub async fn mcp_refresh_plan(
        &self,
        mgen: i64,
        server_id: McpServerId,
        generation: &str,
    ) -> Result<RefreshPlan> {
        let gen_q = generation.to_owned();
        self.call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            let shared: Option<(bool, bool)> = s
                .conn
                .prepare_cached("SELECT shared, deleted FROM mcp_servers WHERE id=?")?
                .query_row([server_id], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            let shared_active = matches!(shared, Some((true, false)));
            let oauth_row: Option<(Option<String>, Option<String>)> = s
                .conn
                .prepare_cached(
                    "SELECT credentials, pending_refresh
                         FROM mcp_oauth WHERE server_id=?1 AND generation=?2",
                )?
                .query_row(params![server_id, gen_q], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            let (raw_creds, pending_raw) = oauth_row.unwrap_or((None, None));

            let Some(raw) = raw_creds else {
                return Ok(RefreshPlan::ReauthRequired);
            };
            if let Some(pending) = pending_raw {
                let request: PendingRefreshState = decode(&pending)?;
                if request.fp != credentials_fingerprint(&raw) {
                    return Err(Error::conflict(
                        "OAuth refresh state changed; sign in again",
                    ));
                }
                return Ok(RefreshPlan::Pending {
                    request,
                    shared: shared_active,
                });
            }
            if !shared_active {
                return Ok(RefreshPlan::Local);
            }
            Ok(RefreshPlan::Shared {
                current_fp: credentials_fingerprint(&raw),
            })
        })
        .await
    }
    pub async fn claim_mcp_refresh(
        &self,
        mgen: i64,
        server_id: McpServerId,
        generation: &str,
        pending: &PendingRefreshState,
    ) -> Result<std::result::Result<(), RefreshCoordination>> {
        let gen_q = generation.to_owned();
        let pending_json =
            serde_json::to_string(pending).map_err(|e| Error::internal(e.to_string()))?;
        let fp = pending.fp.clone();
        self.write(
            move |conn| {
                assert_membership_gen(conn, mgen)?;
                let cur: Option<Option<String>> = conn
                    .prepare_cached(
                        "SELECT credentials FROM mcp_oauth WHERE server_id=?1 AND generation=?2",
                    )?
                    .query_row(params![server_id, gen_q], |r| r.get(0))
                    .optional()?;
                let Some(raw) = cur else {
                    return Ok(Err(RefreshCoordination::Delegated {
                        reauth_required: true,
                    }));
                };
                let latest_fp = raw.as_deref().map(credentials_fingerprint);
                if latest_fp.as_deref() != Some(fp.as_str()) {
                    return Ok(Err(RefreshCoordination::Delegated {
                        reauth_required: latest_fp.is_none(),
                    }));
                }
                let changed = conn.execute(
                    "UPDATE mcp_oauth SET pending_refresh=?1
                             WHERE server_id=?2 AND generation=?3 AND pending_refresh IS NULL",
                    params![pending_json, server_id, gen_q],
                )?;
                if changed == 0 {
                    return Ok(Err(RefreshCoordination::PendingConfirmation));
                }
                Ok(Ok(()))
            },
            |_, res| Ok(res),
        )
        .await
    }
    pub async fn clear_mcp_refresh(
        &self,
        mgen: i64,
        server_id: McpServerId,
        generation: String,
        delegation: PendingRefreshState,
    ) -> Result<()> {
        self.write(
            move |conn| {
                assert_membership_gen(conn, mgen)?;
                delegation.clear_if_current(conn, server_id, &generation)
            },
            |_, ()| Ok(()),
        )
        .await
    }
}
