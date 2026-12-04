CREATE TABLE IF NOT EXISTS cluster_peer_states (
    node_id TEXT PRIMARY KEY,
    revoked_ts TEXT NOT NULL DEFAULT '',
    admitted_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX IF NOT EXISTS cluster_peer_states_by_rev ON cluster_peer_states(sync_rev, node_id);
PRAGMA user_version = 3;
