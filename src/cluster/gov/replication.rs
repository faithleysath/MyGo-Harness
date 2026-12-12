use super::{self as gov, GovDelta, ReplayOutcome, VerifiedEvents, active_peer};
use crate::{
    Error, Result,
    cluster::identity::{assert_membership_gen, load_local_node, purge_peer_local_records},
    store::Db,
};
use rusqlite::{OptionalExtension, params};

impl Db {
    pub(crate) async fn governance_delta(
        &self,
        peer: String,
        conn_gen: i64,
        peer_db_epoch: String,
        since_gov_rev: i64,
    ) -> Result<GovDelta> {
        self.call(move |s| {
            let local = load_local_node(&s.conn)?;
            if local.membership_gen != conn_gen {
                return Err(Error::conflict("membership changed"));
            }
            active_peer(&s.conn, &peer)?;
            let rev = if peer_db_epoch == local.db_epoch {
                since_gov_rev.max(0)
            } else {
                0
            };
            gov::read_gov_delta(&s.conn, rev)
        })
        .await
    }

    pub(crate) async fn governance_cursor(
        &self,
        pid: String,
        expected_mgen: i64,
    ) -> Result<(String, i64)> {
        self.call(move |s| {
            assert_membership_gen(&s.conn, expected_mgen)?;
            active_peer(&s.conn, &pid)?;
            let row: Option<(String, i64)> = s
                .conn
                .prepare_cached(
                    "SELECT remote_db_epoch, last_remote_gov_rev
                     FROM peer_gov_cursors WHERE peer_node_id=?1",
                )?
                .query_row([&pid], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            Ok(row.unwrap_or_else(|| (String::new(), 0)))
        })
        .await
    }

    // Inbound governance and its cursor advance atomically. The sync loop owns fanout.
    pub(crate) async fn merge_governance(
        &self,
        peer: String,
        expected_mgen: i64,
        verified: VerifiedEvents,
        db_epoch: String,
        next_gov_rev: i64,
    ) -> Result<(usize, ReplayOutcome)> {
        self.call(move |s| {
            s.transaction_silent(|tx| {
                assert_membership_gen(tx, expected_mgen)?;
                active_peer(tx, &peer)?;
                let (inserted, outcome) = gov::insert_verified(tx, verified)?;
                for revoked in &outcome.newly_revoked_peers {
                    let _ = purge_peer_local_records(tx, revoked);
                }
                if !db_epoch.is_empty() {
                    tx.prepare_cached(
                        "INSERT INTO peer_gov_cursors(peer_node_id, remote_db_epoch, last_remote_gov_rev)
                         VALUES(?1, ?2, ?3)
                         ON CONFLICT(peer_node_id) DO UPDATE SET
                           remote_db_epoch=excluded.remote_db_epoch,
                           last_remote_gov_rev=excluded.last_remote_gov_rev",
                    )?
                    .execute(params![peer, db_epoch, next_gov_rev])?;
                }
                Ok((inserted, outcome))
            })
        })
        .await
    }
}
