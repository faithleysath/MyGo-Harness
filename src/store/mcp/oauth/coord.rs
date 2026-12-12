use super::*;
use crate::cluster::{
    identity::assert_membership_gen,
    ledger::{McpServerWire, load_mcp_wire},
};
pub(crate) enum RefreshCoordination {
    Local,
    Delegated { reauth_required: bool },
    PendingConfirmation,
}

pub(crate) enum ReconciledOAuth {
    GoneOrReauth,
    Rotated,
    Unchanged,
}

pub(crate) enum RefreshPlan {
    Local,
    ReauthRequired,
    Shared {
        current_fp: String,
        active_pending: Option<PendingRefreshState>,
        pending_raw: Option<String>,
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
    let Some(new_fp) = credentials_fingerprint(raw_creds.as_deref()) else {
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

pub(crate) enum Precheck {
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
    pub(crate) async fn mcp_refresh_precheck(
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
                m_auth_ts: String,
                o_auth_ts: String,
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
                    &format!(
                        "SELECT m.revision, m.transport, m.config_json, m.auth_config_ts,
                                o.auth_config_ts, o.auth_fingerprint, o.binding,
                                o.credentials, o.rejected, ({}), o.pending_refresh IS NOT NULL
                         FROM mcp_servers m JOIN mcp_oauth o ON o.server_id=m.id
                         WHERE m.id=?1 AND m.shared=1 AND m.deleted=0 AND o.generation=?2",
                        account::AUTHORIZED_SQL
                    ),
                    params![id, gen_owned],
                    |r| {
                        Ok(PreRow {
                            revision: r.get(0)?,
                            transport: r.get(1)?,
                            config_json: r.get(2)?,
                            m_auth_ts: r.get(3)?,
                            o_auth_ts: r.get(4)?,
                            o_fp: r.get(5)?,
                            binding: r.get(6)?,
                            credentials: r.get(7)?,
                            rejected: r.get(8)?,
                            authorized: r.get(9)?,
                            pending_refresh: r.get(10)?,
                        })
                    },
                )
                .optional()?
                .and_then(|r| {
                    let endpoint = account::verified_endpoint(
                        &r.transport,
                        &r.config_json,
                        &r.m_auth_ts,
                        &r.o_auth_ts,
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
                m_auth_ts: auth_config_ts,
                o_fp: auth_fingerprint,
                binding: raw_binding,
                credentials: raw_creds,
                rejected,
                authorized,
                pending_refresh,
                ..
            } = row;
            if pending_refresh {
                return Err(Error::conflict("OAuth refresh is awaiting confirmation"));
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
                    auth_config_ts,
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
    pub(crate) async fn mcp_refresh_gate(&self, generation: &str) -> Result<Arc<Mutex<()>>> {
        let generation = generation.to_owned();
        self.call(move |s| Ok(s.runtime.mcp.refresh_gate(&generation)))
            .await
    }
    pub(crate) async fn mcp_refresh_wire(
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
    pub(crate) async fn reconcile_mcp_refresh(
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

    pub(crate) async fn mcp_refresh_plan(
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

            if !shared_active {
                return Ok(RefreshPlan::Local);
            }
            let Some(current_fp) = credentials_fingerprint(raw_creds.as_deref()) else {
                return Ok(RefreshPlan::ReauthRequired);
            };
            let active_pending = pending_raw
                .as_deref()
                .and_then(|raw| serde_json::from_str::<PendingRefreshState>(raw).ok())
                .filter(|pr| pr.fp == current_fp);

            Ok(RefreshPlan::Shared {
                current_fp,
                active_pending,
                pending_raw,
            })
        })
        .await
    }
    pub(crate) async fn clear_stale_mcp_refresh(
        &self,
        mgen: i64,
        server_id: McpServerId,
        generation: &str,
        pr: PendingRefreshState,
    ) -> Result<bool> {
        let gen_q = generation.to_owned();
        self.write(
            move |conn| {
                assert_membership_gen(conn, mgen)?;
                let now_secs = crate::utc::now_secs();
                if pr.is_stale_or_orphaned(conn, now_secs)? {
                    pr.clear_if_current(conn, server_id, &gen_q)?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            },
            |_, cleared| Ok(cleared),
        )
        .await
    }
    pub(crate) async fn claim_mcp_refresh(
        &self,
        mgen: i64,
        server_id: McpServerId,
        generation: &str,
        pending: &PendingRefreshState,
        pending_raw_for_cas: Option<String>,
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
                let latest_fp = credentials_fingerprint(raw.as_deref());
                if latest_fp.as_deref() != Some(fp.as_str()) {
                    return Ok(Err(RefreshCoordination::Delegated {
                        reauth_required: latest_fp.is_none(),
                    }));
                }
                let changed = conn.execute(
                    "UPDATE mcp_oauth SET pending_refresh=?1
                             WHERE server_id=?2 AND generation=?3 AND pending_refresh IS ?4",
                    params![pending_json, server_id, gen_q, pending_raw_for_cas],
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
    pub(crate) async fn clear_mcp_refresh(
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
