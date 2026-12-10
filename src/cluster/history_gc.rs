use crate::{Result, store::DbTx};
use rusqlite::Connection;

/// Frozen plans and snapshots can refer to historical identities inside their manifests.
/// Keep such history whenever its reference cannot be disproved from indexed metadata.
#[derive(Clone, Copy, Default)]
pub(super) struct Retention {
    revisions: bool,
    messages: bool,
}
impl Retention {
    pub fn inspect(conn: &Connection) -> Result<Self> {
        let opaque_roots:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM snapshots) OR EXISTS(SELECT 1 FROM input_plans WHERE state='committed' OR (state='staged' AND expires_at>?))",[crate::utc::now_ms()],|r|r.get(0))?;
        let live_branches: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM branches WHERE deleted=0)",
            [],
            |r| r.get(0),
        )?;
        Ok(Self{revisions:!opaque_roots && !live_branches,messages:!opaque_roots && !live_branches && !conn.query_row("SELECT EXISTS(SELECT 1 FROM comments WHERE deleted=0 AND resolved_by_message_id IS NOT NULL)",[],|r|r.get::<_,bool>(0))?})
    }
    fn retained_revisions() -> &'static str {
        "SELECT r.id FROM entry_revisions r JOIN entries e ON e.id=r.entry_id WHERE e.deleted=0
        OR EXISTS(SELECT 1 FROM comments c WHERE c.entry_id=e.id AND c.deleted=0)
        OR EXISTS(SELECT 1 FROM placements p WHERE p.deleted=0 AND ((p.target_kind='entry' AND p.target_id=e.id) OR (p.target_kind='revision' AND p.target_id IN (SELECT id FROM entry_revisions x WHERE x.entry_id=e.id))))"
    }
    pub fn filter(self, table: &str) -> String {
        match table {
            "entry_revisions" if self.revisions => {
                format!(" AND id IN ({})", Self::retained_revisions())
            }
            "entry_heads" if self.revisions => {
                format!(" AND revision_id IN ({})", Self::retained_revisions())
            }
            "messages" | "branch_heads" | "turn_settled" | "inbox" | "branch_subscriptions"
                if self.messages =>
            {
                " AND 0".into()
            }
            "blob_refs" => {
                let mut s = String::new();
                if self.revisions {
                    s.push_str(&format!(
                        " AND (owner_kind<>'revision' OR owner_id IN ({}))",
                        Self::retained_revisions()
                    ));
                }
                if self.messages {
                    s.push_str(" AND owner_kind<>'message_part'");
                }
                s
            }
            _ => String::new(),
        }
    }
    pub fn prune(self, tx: &mut DbTx<'_>) -> Result<()> {
        if self.revisions {
            tx.execute_batch("CREATE TEMP TABLE IF NOT EXISTS retained_revisions(id TEXT PRIMARY KEY) WITHOUT ROWID;DELETE FROM retained_revisions;")?;
            tx.execute(
                &format!(
                    "INSERT INTO retained_revisions {}",
                    Self::retained_revisions()
                ),
                [],
            )?;
            tx.execute(
                "DELETE FROM entry_heads WHERE revision_id NOT IN retained_revisions",
                [],
            )?;
            tx.execute("DELETE FROM blob_refs WHERE owner_kind='revision' AND owner_id NOT IN retained_revisions",[])?;
            tx.execute(
                "DELETE FROM pending_revision_bytes WHERE revision_id NOT IN retained_revisions",
                [],
            )?;
            tx.execute(
                "DELETE FROM entry_revisions WHERE id NOT IN retained_revisions",
                [],
            )?;
            tx.execute("DROP TABLE retained_revisions", [])?;
        }
        if self.messages {
            tx.execute(
                "DELETE FROM blob_refs WHERE owner_kind IN ('message_part','in_flight')",
                [],
            )?;
            for table in [
                "branch_heads",
                "branch_context",
                "branch_observations",
                "branch_subscriptions",
                "turn_settled",
                "messages",
                "inbox",
            ] {
                tx.execute(&format!("DELETE FROM {table}"), [])?;
            }
        }
        Ok(())
    }
}
