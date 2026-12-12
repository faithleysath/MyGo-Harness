use super::queries::next_gov_rev;
use super::replay::replay_governance;
use super::{ReplayOutcome, SignedGovEvent};
use crate::{
    Error, Result,
    cluster::{
        crypto::{TaggedPubKey, derive_cluster_id, is_valid_cluster_id},
        ledger::hlc_wall_ms,
        run_crypto,
    },
    store::DbTx,
};
use iroh::EndpointId;
use mygo_trust::gov::{ParsedEvent, verify_signatures};
use rusqlite::{OptionalExtension, params};
use std::collections::HashMap;

// The writer accepts only batches constructed by the verifier.
pub struct VerifiedEvents {
    cluster_id: String,
    known: Vec<String>,
    rows: Vec<ParsedEvent>,
}

pub async fn verify_events(
    db: &crate::store::Db,
    cluster_id: &str,
    root: &TaggedPubKey,
    events: Vec<SignedGovEvent>,
) -> Result<VerifiedEvents> {
    let cid = cluster_id.to_owned();
    if !is_valid_cluster_id(&cid) || derive_cluster_id(root)? != cid {
        return Err(Error::bad("cluster_id does not match root_pubkey"));
    }
    if events.is_empty() {
        return Ok(VerifiedEvents {
            cluster_id: cid,
            known: Vec::new(),
            rows: Vec::new(),
        });
    }
    let root = root.clone();
    let (cid, parsed) = run_crypto(move || -> Result<_> {
        let mut parsed = Vec::with_capacity(events.len());
        for event in events {
            parsed.push(ParsedEvent::parse::<EndpointId, _>(
                event,
                &cid,
                hlc_wall_ms,
            )?);
        }
        Ok((cid, parsed))
    })
    .await?;

    let (mut batch, admin_keys) = db
        .call(move |s| {
            let mut batch = VerifiedEvents {
                cluster_id: cid,
                known: Vec::new(),
                rows: Vec::new(),
            };
            let mut keys = HashMap::new();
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
            Ok((batch, keys))
        })
        .await?;
    if batch.rows.is_empty() {
        return Ok(batch);
    }
    run_crypto(move || {
        verify_signatures(&batch.cluster_id, &root, &mut batch.rows, admin_keys)?;
        Ok(batch)
    })
    .await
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
