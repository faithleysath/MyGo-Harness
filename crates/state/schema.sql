PRAGMA user_version = 32;

CREATE TABLE mcp_grants (
 server_entry_id TEXT PRIMARY KEY NOT NULL,
 generation INTEGER NOT NULL,
 auth_ref TEXT NOT NULL,
 auth_fingerprint TEXT NOT NULL,
 refresher_node TEXT NOT NULL,
 access_credentials TEXT,
 refreshable INTEGER NOT NULL,
 revoked INTEGER NOT NULL,
 hlc INTEGER NOT NULL
);
CREATE TABLE cluster_membership (
 cluster_id TEXT PRIMARY KEY NOT NULL,
 algorithm INTEGER NOT NULL,
 owner_public_key TEXT NOT NULL,
 signed_roster TEXT NOT NULL,
 owner_key_vault TEXT
);
CREATE TABLE cluster_peers (
 node_id TEXT PRIMARY KEY NOT NULL,
 name TEXT NOT NULL,
 description TEXT NOT NULL,
 os TEXT NOT NULL,
 arch TEXT NOT NULL,
 meta_seq INTEGER NOT NULL,
 last_seen_at INTEGER NOT NULL
);
CREATE TABLE local_mcp_oauth (
 server_entry_id TEXT PRIMARY KEY NOT NULL,
 generation INTEGER NOT NULL,
 auth_ref TEXT NOT NULL,
 auth_fingerprint TEXT NOT NULL,
 binding TEXT NOT NULL,
 refresh_token TEXT,
 pending_refresh INTEGER NOT NULL,
 rejected INTEGER NOT NULL,
 local_access_credentials TEXT
);
CREATE TABLE mcp_pending_login (
 server_entry_id TEXT PRIMARY KEY NOT NULL,
 login_id TEXT NOT NULL,
 previous_generation INTEGER NOT NULL,
 auth_ref TEXT NOT NULL,
 auth_fingerprint TEXT NOT NULL,
 binding TEXT NOT NULL,
 pending TEXT NOT NULL,
 expires_at INTEGER NOT NULL
);
CREATE TABLE driver_sessions (
 branch_id TEXT PRIMARY KEY NOT NULL,
 driver_id TEXT NOT NULL,
 binding_key TEXT NOT NULL,
 native_session_ref TEXT,
 confirmed_head TEXT,
 delivery_ref TEXT,
 updated_at INTEGER NOT NULL
);


CREATE TABLE local_installations (
 kind TEXT NOT NULL CHECK(kind IN ('extension','mcp')), subject_id TEXT NOT NULL,
 enabled INTEGER NOT NULL CHECK(enabled IN (0,1)), config TEXT NOT NULL CHECK(json_valid(config))
);
CREATE UNIQUE INDEX installed_subject ON local_installations(kind,subject_id);

CREATE TABLE runs (
 id TEXT PRIMARY KEY NOT NULL, branch_id TEXT NOT NULL, origin_node TEXT NOT NULL, driver TEXT NOT NULL,
 model_id TEXT NOT NULL, input_head TEXT NOT NULL, attempt_no INTEGER NOT NULL,
 outcome TEXT NOT NULL CHECK(outcome IN ('running','ok','error','cancelled','unknown')),
 usage TEXT, metrics TEXT, error TEXT, times TEXT NOT NULL
);
CREATE INDEX branch_runs ON runs(branch_id);
CREATE INDEX run_input ON runs(input_head);
CREATE INDEX active_run ON runs(branch_id) WHERE outcome='running';
CREATE TABLE providers (
 id TEXT PRIMARY KEY NOT NULL, name TEXT NOT NULL, base_url TEXT NOT NULL, protocol TEXT NOT NULL,
 endpoint_ref TEXT NOT NULL, archived INTEGER NOT NULL DEFAULT 0, hlc INTEGER NOT NULL
);
CREATE TABLE models (
 id TEXT PRIMARY KEY NOT NULL, provider_id TEXT NOT NULL, model_key TEXT NOT NULL, context_window INTEGER NOT NULL,
 max_output INTEGER NOT NULL, modalities TEXT NOT NULL, reasoning_options TEXT, cache_options TEXT,
 archived INTEGER NOT NULL DEFAULT 0, hlc INTEGER NOT NULL
);
CREATE TABLE shared_secrets (
 id TEXT PRIMARY KEY NOT NULL, owner_kind TEXT NOT NULL, owner_id TEXT UNIQUE NOT NULL,
 endpoint_binding TEXT NOT NULL, protected_value TEXT NOT NULL, revoked INTEGER NOT NULL DEFAULT 0, hlc INTEGER NOT NULL
);
CREATE TABLE local_secrets (
 id TEXT PRIMARY KEY NOT NULL, owner_kind TEXT NOT NULL, owner_id TEXT UNIQUE NOT NULL,
 endpoint_binding TEXT NOT NULL, protected_value TEXT NOT NULL
);

CREATE TABLE entries (
 id TEXT PRIMARY KEY NOT NULL, parent_id TEXT, name TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('dir','file','stream')), ext_type TEXT,
 meta TEXT NOT NULL, field_clocks TEXT NOT NULL, deleted INTEGER NOT NULL DEFAULT 0, deleted_ts INTEGER
);
CREATE INDEX children ON entries(parent_id,name) WHERE deleted=0;
CREATE TABLE file_revisions (
 id TEXT PRIMARY KEY NOT NULL, entry_id TEXT NOT NULL, parents TEXT NOT NULL,
 blob_hash TEXT NOT NULL, byte_len INTEGER NOT NULL, mime TEXT NOT NULL, author TEXT NOT NULL, ts INTEGER NOT NULL
);
CREATE INDEX history ON file_revisions(entry_id);
CREATE INDEX revision_bytes ON file_revisions(blob_hash);
CREATE TABLE snapshots (
 id TEXT PRIMARY KEY NOT NULL, root_entry_id TEXT NOT NULL, label TEXT NOT NULL,
 manifest_hash TEXT NOT NULL, manifest_len INTEGER NOT NULL, retained_refs TEXT NOT NULL
);
CREATE TABLE records (
 id TEXT PRIMARY KEY NOT NULL, parent TEXT, kind TEXT NOT NULL, body TEXT NOT NULL, ts INTEGER NOT NULL
);
CREATE INDEX descendants ON records(parent);
CREATE TABLE stream_heads (
 stream_id TEXT NOT NULL, record_id TEXT NOT NULL, tag TEXT PRIMARY KEY NOT NULL, removed INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX live_heads ON stream_heads(stream_id,record_id) WHERE removed=0;
CREATE INDEX pinned ON stream_heads(record_id) WHERE removed=0;
CREATE TABLE turn_settled (record_id TEXT PRIMARY KEY NOT NULL);
CREATE TABLE inbox (
 id TEXT PRIMARY KEY NOT NULL, branch_id TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('user','external_event','task_event')),
 idempotency_key TEXT NOT NULL, request_hash TEXT NOT NULL, payload TEXT NOT NULL,
 source TEXT NOT NULL, target_node TEXT, origin_node TEXT NOT NULL, notify INTEGER NOT NULL,
 withdrawn INTEGER NOT NULL DEFAULT 0, ts INTEGER NOT NULL
);
CREATE UNIQUE INDEX dedup ON inbox(branch_id,idempotency_key);
CREATE INDEX pending ON inbox(branch_id,ts) WHERE withdrawn=0;

CREATE TABLE local_node (
 node_id TEXT PRIMARY KEY NOT NULL, iroh_secret_key BLOB, cluster_id TEXT,
 name TEXT NOT NULL DEFAULT '', description TEXT, meta_seq INTEGER NOT NULL DEFAULT 0,
 membership_gen INTEGER NOT NULL DEFAULT 0, hlc_high_water INTEGER NOT NULL DEFAULT 0,
 db_epoch TEXT NOT NULL, wal_mark INTEGER NOT NULL DEFAULT 0, local_commit_seq INTEGER NOT NULL DEFAULT 0,
 eager_seed INTEGER NOT NULL DEFAULT 0, release_settings TEXT
);
CREATE TABLE blobs (
 content_hash TEXT PRIMARY KEY NOT NULL, byte_len INTEGER NOT NULL, ready INTEGER NOT NULL,
 ref_count INTEGER NOT NULL DEFAULT 0 CHECK(ref_count>=0), created_at INTEGER NOT NULL, data BLOB NOT NULL
);
CREATE INDEX orphan ON blobs(created_at) WHERE ref_count=0;
CREATE TABLE blob_staging (
 kind TEXT NOT NULL, id TEXT PRIMARY KEY NOT NULL, slot INTEGER NOT NULL, blob_hash TEXT NOT NULL,
 byte_len INTEGER NOT NULL, mime TEXT, filename TEXT, principal TEXT NOT NULL, expires_at INTEGER NOT NULL
);
CREATE INDEX staging_expiry ON blob_staging(expires_at);
CREATE INDEX leases ON blob_staging(blob_hash,expires_at);
CREATE TABLE command_receipts (
 principal TEXT NOT NULL, command_id TEXT NOT NULL, request_hash TEXT NOT NULL, entry_id TEXT,
 result TEXT NOT NULL, commit_cursor INTEGER NOT NULL, received_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX receipt ON command_receipts(principal,command_id);
CREATE INDEX expiry ON command_receipts(received_at);
CREATE TABLE local_jobs (
 id TEXT PRIMARY KEY NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('loop','detached')), branch_id TEXT NOT NULL,
 origin_record_id TEXT, call_id TEXT, attempt_id TEXT, detach_receipt TEXT, completion_reserved INTEGER NOT NULL, started_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX branch_loop ON local_jobs(branch_id) WHERE kind='loop';
CREATE TABLE file_heads (entry_id TEXT NOT NULL, revision_id TEXT PRIMARY KEY NOT NULL);
CREATE INDEX current_files ON file_heads(entry_id);
CREATE TABLE sync_digests (path TEXT NOT NULL, item_key TEXT PRIMARY KEY NOT NULL, state_hash TEXT NOT NULL);
CREATE INDEX digest_path ON sync_digests(path);
CREATE TABLE sync_prefixes (prefix TEXT PRIMARY KEY NOT NULL, item_count INTEGER NOT NULL, split INTEGER NOT NULL, fingerprint BLOB NOT NULL);
