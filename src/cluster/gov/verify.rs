use super::queries::next_gov_rev;
use super::replay::replay_governance;
use super::{ReplayOutcome, SignedGovEvent};
use crate::cluster::EndpointId;
use crate::{
    Error, Result,
    cluster::{
        crypto::{TaggedPubKey, derive_cluster_id, is_valid_cluster_id},
        ledger::hlc_wall_ms,
    },
    store::{Db, DbTx},
};
use mygo_trust::gov::{ParsedEvent, verify_signatures};
use rusqlite::{OptionalExtension, params};
use std::collections::HashMap;

// The writer accepts only batches constructed by the verifier.
pub struct VerifiedEvents {
    cluster_id: String,
    known: Vec<String>,
    rows: Vec<ParsedEvent>,
}

// The root and parsed events travel together. Only verify() can release the
// batch to a writer. The caller schedules parsing and signature work off-thread.
pub(crate) struct Verification {
    batch: VerifiedEvents,
    root: TaggedPubKey,
    admin_keys: HashMap<String, TaggedPubKey>,
}

impl Verification {
    pub(crate) fn new(cluster_id: &str, root: &TaggedPubKey) -> Result<Self> {
        if !is_valid_cluster_id(cluster_id) || derive_cluster_id(root)? != cluster_id {
            return Err(Error::bad("cluster_id does not match root_pubkey"));
        }
        Ok(Self {
            batch: VerifiedEvents {
                cluster_id: cluster_id.to_owned(),
                known: Vec::new(),
                rows: Vec::new(),
            },
            root: root.clone(),
            admin_keys: HashMap::new(),
        })
    }

    pub(crate) fn parse(mut self, events: Vec<SignedGovEvent>) -> Result<Self> {
        self.batch.rows.reserve(events.len());
        for event in events {
            self.batch.rows.push(ParsedEvent::parse::<EndpointId, _>(
                event,
                &self.batch.cluster_id,
                hlc_wall_ms,
            )?);
        }
        Ok(self)
    }

    pub(crate) fn has_new_events(&self) -> bool {
        !self.batch.rows.is_empty()
    }

    pub(crate) fn verify(mut self) -> Result<VerifiedEvents> {
        if self.has_new_events() {
            verify_signatures(
                &self.batch.cluster_id,
                &self.root,
                &mut self.batch.rows,
                self.admin_keys,
            )?;
        }
        Ok(self.batch)
    }
}

impl Db {
    pub(crate) async fn lookup_gov_signers(
        &self,
        mut verification: Verification,
    ) -> Result<Verification> {
        self.call(move |s| {
            let batch = &mut verification.batch;
            let parsed = std::mem::take(&mut batch.rows);
            let keys = &mut verification.admin_keys;
            let mut existing = s
                .conn
                .prepare_cached("SELECT 1 FROM gov_events WHERE event_id=? AND cluster_id=?")?;
            let mut admin = s.conn.prepare_cached(
                "SELECT alg,public_key FROM gov_admins WHERE admin_key_id=?
             AND (SELECT cluster_id FROM local_node WHERE id=1)=?",
            )?;
            for row in parsed {
                if existing.exists((row.event_id(), &batch.cluster_id))? {
                    let (event, _, _) = row.into_parts();
                    batch.known.push(event.event_id);
                    continue;
                }
                let (kind, id, _) = row.signer();
                if *kind != "root" && !keys.contains_key(id) {
                    let key = admin
                        .query_row((id, &batch.cluster_id), |r| {
                            Ok(TaggedPubKey {
                                alg: r.get(0)?,
                                bytes: r.get(1)?,
                            })
                        })
                        .optional()?;
                    if let Some(key) = key {
                        keys.insert(id.clone(), key);
                    }
                }
                batch.rows.push(row);
            }
            Ok(verification)
        })
        .await
    }
}

pub fn insert_verified(tx: &mut DbTx<'_>, batch: VerifiedEvents) -> Result<(usize, ReplayOutcome)> {
    if !tx
        .prepare_cached("SELECT 1 FROM local_node WHERE id=1 AND cluster_id=?")?
        .exists([&batch.cluster_id])?
    {
        return Err(Error::conflict("membership changed during verification"));
    }
    let mut existing = tx
        .conn
        .prepare_cached("SELECT 1 FROM gov_events WHERE event_id=? AND cluster_id=?")?;
    for id in batch.known {
        if !existing.exists((&id, &batch.cluster_id))? {
            return Err(Error::conflict(
                "governance history changed during verification",
            ));
        }
    }
    let mut inserted = 0;
    for row in batch.rows {
        let (ev, body, (kind, signer_id, signer_seq)) = row.into_parts();
        if existing.exists((&ev.event_id, &batch.cluster_id))? {
            continue;
        }
        tx.observe_hlc(&body.hlc_ts)?;
        let rev = next_gov_rev(tx.conn)?;
        let changed = tx.conn.execute(
            "INSERT INTO gov_events(
                event_id, cluster_id, signer_kind, signer_id, signer_seq,
                hlc_ts, body_bytes, sig_alg, sig_bytes, sync_rev
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
             ON CONFLICT(event_id) DO NOTHING",
            params![
                ev.event_id,
                body.cluster_id,
                kind,
                signer_id,
                signer_seq,
                body.hlc_ts,
                ev.body_bytes,
                ev.signature.alg as i64,
                ev.signature.bytes,
                rev,
            ],
        )?;
        inserted += changed;
    }

    if inserted == 0 {
        return Ok((0, ReplayOutcome::default()));
    }
    let outcome = replay_governance(tx)?;
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok((inserted, outcome))
}
