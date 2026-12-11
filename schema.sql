CREATE TABLE llm_providers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    name_ts TEXT NOT NULL DEFAULT '',
    base_url TEXT NOT NULL,
    api_key TEXT,
    key_known INTEGER NOT NULL DEFAULT 1 CHECK(key_known IN (0,1)),
    endpoint_ts TEXT NOT NULL DEFAULT '',
    protocol TEXT NOT NULL DEFAULT 'openai-responses' CHECK (protocol IN ('openai-responses','openai-chat','anthropic-messages')),
    protocol_ts TEXT NOT NULL DEFAULT '',
    archived_at INTEGER,
    archived_ts TEXT NOT NULL DEFAULT ''
);
CREATE INDEX llm_providers_active_name ON llm_providers(name) WHERE archived_at IS NULL;

CREATE TABLE llm_models (
    id TEXT PRIMARY KEY,
    provider_id TEXT NOT NULL,
    model_key TEXT NOT NULL,
    identity_ts TEXT NOT NULL DEFAULT '',
    context_window_tokens INTEGER CHECK(context_window_tokens IS NULL OR context_window_tokens > 0),
    context_window_ts TEXT NOT NULL DEFAULT '',
    max_output_tokens INTEGER CHECK(max_output_tokens IS NULL OR max_output_tokens > 0),
    max_output_ts TEXT NOT NULL DEFAULT '',
    input_modalities TEXT NOT NULL CHECK(json_type(input_modalities)='array'),
    input_modalities_ts TEXT NOT NULL DEFAULT '',
    reasoning_efforts TEXT NOT NULL CHECK(json_type(reasoning_efforts)='array'),
    reasoning_efforts_ts TEXT NOT NULL DEFAULT '',
    cache_ttls TEXT NOT NULL DEFAULT '[]' CHECK(json_type(cache_ttls)='array'),
    cache_ttls_ts TEXT NOT NULL DEFAULT '',
    pricing TEXT CHECK(pricing IS NULL OR json_type(pricing)='object'),
    pricing_ts TEXT NOT NULL DEFAULT '',
    archived_at INTEGER,
    archived_ts TEXT NOT NULL DEFAULT ''
);
CREATE INDEX llm_models_active_key ON llm_models(provider_id, model_key) WHERE archived_at IS NULL;

CREATE VIEW model_catalog AS
SELECT m.id,
       m.provider_id,
       m.model_key,
       m.context_window_tokens,
       m.max_output_tokens,
       m.input_modalities,
       m.reasoning_efforts,
       m.cache_ttls,
       m.pricing,
       m.archived_at,
       p.archived_at AS provider_archived_at,
       p.protocol,
       (m.archived_at IS NULL AND p.archived_at IS NULL) AS available
FROM llm_models m
JOIN llm_providers p ON p.id = m.provider_id;

CREATE TABLE mcp_servers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    name_ts TEXT NOT NULL DEFAULT '',
    description TEXT NOT NULL,
    description_ts TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL CHECK (enabled IN (0,1)),
    enabled_ts TEXT NOT NULL DEFAULT '',
    shared INTEGER NOT NULL DEFAULT 0 CHECK (shared IN (0,1)),
    transport TEXT NOT NULL CHECK (transport IN ('streamable-http','stdio')),
    allowed_tools TEXT CHECK (allowed_tools IS NULL OR json_type(allowed_tools)='array'),
    allowed_tools_ts TEXT NOT NULL DEFAULT '',
    config_json TEXT NOT NULL CHECK (json_type(config_json)='object'),
    headers_json TEXT NOT NULL DEFAULT '{}' CHECK (json_type(headers_json)='object'),
    timeout_ms INTEGER NOT NULL CHECK (timeout_ms BETWEEN 1 AND 86400000),
    timeout_ts TEXT NOT NULL DEFAULT '',
    revision INTEGER NOT NULL CHECK (revision > 0),
    headers_epoch_ts TEXT NOT NULL DEFAULT '',
    headers_ts TEXT NOT NULL DEFAULT '',
    auth_config_ts TEXT NOT NULL DEFAULT '',
    oauth_epoch_ts TEXT NOT NULL DEFAULT '',
    oauth_ts TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1)),
    CHECK (deleted = 1 OR name != '')
);
CREATE INDEX mcp_servers_active_name ON mcp_servers(name) WHERE deleted = 0;

CREATE TABLE mcp_oauth (
    server_id TEXT PRIMARY KEY,
    generation TEXT NOT NULL,
    auth_config_ts TEXT NOT NULL DEFAULT '',
    auth_fingerprint TEXT NOT NULL DEFAULT '',
    binding TEXT,
    pending TEXT,
    credentials TEXT,
    pending_refresh TEXT CHECK (pending_refresh IS NULL OR json_valid(pending_refresh)),
    rejected INTEGER NOT NULL DEFAULT 0 CHECK (rejected IN (0,1))
);

-- Physical content keeps its rowid for incremental SQLite blob I/O.
CREATE TABLE blobs (
    content_hash BLOB PRIMARY KEY NOT NULL CHECK (typeof(content_hash)='blob' AND length(content_hash)=32),
    byte_len INTEGER NOT NULL CHECK (byte_len >= 0),
    data BLOB NOT NULL CHECK (length(data)=byte_len),
    created_at INTEGER NOT NULL
);
CREATE INDEX blobs_by_created_at ON blobs(created_at);

CREATE TABLE blob_refs (
    owner_kind TEXT NOT NULL CHECK (owner_kind IN ('revision','message_part','inbox_part','plan','snapshot','ext_file','temp_upload','in_flight')),
    owner_id TEXT NOT NULL,
    slot TEXT NOT NULL,
    blob_hash BLOB NOT NULL CHECK (typeof(blob_hash)='blob' AND length(blob_hash)=32),
    byte_len INTEGER NOT NULL CHECK (byte_len >= 0),
    mime_type TEXT NOT NULL DEFAULT 'application/octet-stream',
    filename TEXT NOT NULL DEFAULT '',
    scope TEXT NOT NULL CHECK (scope IN ('workspace','catalog','local')),
    expires_at INTEGER,
    created_by TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (owner_kind,owner_id,slot)
) WITHOUT ROWID;
-- Per-domain canonical state. Paths are BLAKE3 hashes of the typed object key.
CREATE TABLE sync_digests (
    scope TEXT NOT NULL,
    path BLOB NOT NULL CHECK(length(path)=32),
    item_key TEXT NOT NULL,
    state_hash BLOB NOT NULL CHECK(length(state_hash)=32),
    PRIMARY KEY(scope,path),
    UNIQUE(scope,item_key)
) WITHOUT ROWID;
CREATE TABLE sync_excluded (
    scope TEXT NOT NULL,
    item_key TEXT NOT NULL,
    PRIMARY KEY(scope,item_key)
) WITHOUT ROWID;
CREATE TABLE sync_prefixes (
    scope TEXT NOT NULL,
    prefix TEXT NOT NULL,
    item_count INTEGER NOT NULL CHECK(item_count>0),
    split INTEGER NOT NULL CHECK(split IN (0,1)),
    fingerprint BLOB NOT NULL CHECK(length(fingerprint)=32),
    PRIMARY KEY(scope,prefix)
) WITHOUT ROWID;

CREATE TABLE pending_revision_bytes (
    revision_id TEXT PRIMARY KEY NOT NULL,
    source_node_id TEXT NOT NULL,
    blob_hash BLOB NOT NULL CHECK(typeof(blob_hash)='blob' AND length(blob_hash)=32),
    byte_len INTEGER NOT NULL CHECK(byte_len>=0),
    mime_type TEXT NOT NULL,
    filename TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX blob_refs_by_hash ON blob_refs(blob_hash,owner_kind);
CREATE INDEX blob_refs_by_expires ON blob_refs(expires_at) WHERE expires_at IS NOT NULL;

-- Local missing references. Ref ownership is immutable. GC only deletes unreferenced blobs.
CREATE TABLE missing_blob_refs (
    owner_kind TEXT NOT NULL, owner_id TEXT NOT NULL, slot TEXT NOT NULL,
    blob_hash BLOB NOT NULL, byte_len INTEGER NOT NULL, expires_at INTEGER,
    PRIMARY KEY(owner_kind,owner_id,slot)
) WITHOUT ROWID;
CREATE INDEX missing_by_hash ON missing_blob_refs(blob_hash,byte_len);
CREATE INDEX missing_by_expiry ON missing_blob_refs(expires_at);
CREATE TRIGGER ref_missing AFTER INSERT ON blob_refs
WHEN NOT EXISTS(SELECT 1 FROM blobs WHERE content_hash=NEW.blob_hash AND byte_len=NEW.byte_len)
BEGIN
    INSERT INTO missing_blob_refs VALUES(NEW.owner_kind,NEW.owner_id,NEW.slot,NEW.blob_hash,NEW.byte_len,NEW.expires_at);
END;
CREATE TRIGGER ref_removed AFTER DELETE ON blob_refs BEGIN
    DELETE FROM missing_blob_refs WHERE owner_kind=OLD.owner_kind AND owner_id=OLD.owner_id AND slot=OLD.slot;
END;
CREATE TRIGGER blob_arrived AFTER INSERT ON blobs BEGIN
    DELETE FROM missing_blob_refs WHERE blob_hash=NEW.content_hash AND byte_len=NEW.byte_len;
END;

CREATE TABLE file_command_receipts (
    principal TEXT NOT NULL, command_id TEXT NOT NULL, request_hash BLOB NOT NULL,
    entry_id TEXT NOT NULL, parent_id TEXT, path TEXT NOT NULL, revision_id TEXT NOT NULL,
    place_ts TEXT NOT NULL, updated_at INTEGER NOT NULL, meta_json TEXT, commit_cursor INTEGER NOT NULL, unresolved_json TEXT,
    received_at INTEGER NOT NULL,
    PRIMARY KEY(principal,command_id)
) WITHOUT ROWID;
CREATE INDEX receipts_by_age ON file_command_receipts(received_at,commit_cursor);

CREATE TABLE entries (
    id TEXT PRIMARY KEY NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('dir','file','ext')),
    parent_id TEXT,
    name TEXT NOT NULL CHECK (length(CAST(name AS BLOB)) BETWEEN 1 AND 255 AND name NOT IN ('.','..') AND instr(name,'/')=0 AND instr(name,char(92))=0 AND instr(name,char(0))=0),
    place_ts TEXT NOT NULL,
    mime_type TEXT NOT NULL DEFAULT '',
    meta_json TEXT NOT NULL DEFAULT '{}' CHECK (json_type(meta_json)='object'),
    meta_ts TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1)),
    deleted_ts TEXT NOT NULL DEFAULT ''
);
CREATE INDEX entries_by_parent ON entries(parent_id,name,place_ts,id) WHERE deleted=0;
CREATE INDEX entries_by_parent_id ON entries(parent_id,id) WHERE deleted=0;
CREATE INDEX entries_by_kind ON entries(kind) WHERE deleted=0;
CREATE TABLE entry_revisions (
    id TEXT PRIMARY KEY NOT NULL,
    entry_id TEXT NOT NULL,
    parent_ids_json TEXT NOT NULL DEFAULT '[]' CHECK (json_type(parent_ids_json)='array'),
    blob_hash BLOB CHECK (blob_hash IS NULL OR (typeof(blob_hash)='blob' AND length(blob_hash)=32)),
    byte_len INTEGER NOT NULL DEFAULT 0 CHECK (byte_len >= 0),
    mime_type TEXT NOT NULL DEFAULT '',
    payload_json TEXT NOT NULL DEFAULT '{}' CHECK (json_type(payload_json)='object'),
    author_principal TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);
CREATE INDEX entry_revisions_by_entry ON entry_revisions(entry_id,created_at DESC,id DESC);
CREATE TABLE entry_heads (
    entry_id TEXT NOT NULL,
    revision_id TEXT NOT NULL,
    PRIMARY KEY (entry_id,revision_id)
) WITHOUT ROWID;
CREATE TABLE snapshots (
    id TEXT PRIMARY KEY NOT NULL,
    root_entry_id TEXT,
    root_path_hint TEXT NOT NULL,
    root_kind TEXT NOT NULL CHECK (root_kind IN ('file','dir')),
    branch_id TEXT,
    label TEXT NOT NULL DEFAULT '',
    manifest_blob_hash BLOB NOT NULL CHECK (typeof(manifest_blob_hash)='blob' AND length(manifest_blob_hash)=32),
    file_count INTEGER NOT NULL DEFAULT 0 CHECK (file_count>=0),
    created_at INTEGER NOT NULL
);
CREATE INDEX snapshots_by_root ON snapshots(root_entry_id,created_at DESC,id);
CREATE INDEX snapshots_by_path ON snapshots(root_path_hint,created_at DESC,id);

CREATE TABLE placements (
    id TEXT PRIMARY KEY NOT NULL,
    directory_id TEXT NOT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('entry','branch','revision','run')),
    target_id TEXT NOT NULL,
    x REAL NOT NULL, y REAL NOT NULL, w REAL NOT NULL, h REAL NOT NULL,
    collapsed INTEGER NOT NULL DEFAULT 0 CHECK (collapsed IN (0,1)),
    color TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1)),
    hlc_ts TEXT NOT NULL
);
CREATE INDEX placements_by_dir ON placements(directory_id,id) WHERE deleted=0;
CREATE INDEX placements_by_target ON placements(target_kind,target_id) WHERE deleted=0;
CREATE TABLE canvas_links (
    id TEXT PRIMARY KEY NOT NULL,
    directory_id TEXT NOT NULL,
    from_placement_id TEXT NOT NULL,
    to_placement_id TEXT NOT NULL,
    label TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1)),
    hlc_ts TEXT NOT NULL
);
CREATE INDEX canvas_links_by_dir ON canvas_links(directory_id,id) WHERE deleted=0;
CREATE TABLE comments (
    id TEXT PRIMARY KEY NOT NULL,
    entry_id TEXT NOT NULL,
    revision_id TEXT NOT NULL,
    anchor_json TEXT NOT NULL DEFAULT '{}' CHECK (json_type(anchor_json)='object'),
    author TEXT NOT NULL DEFAULT 'user',
    body TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','resolved')),
    reply TEXT NOT NULL DEFAULT '',
    resolved_by_message_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1)),
    hlc_ts TEXT NOT NULL
);
CREATE INDEX comments_by_entry ON comments(entry_id,id) WHERE deleted=0;
CREATE INDEX comments_by_status ON comments(entry_id,status,id) WHERE deleted=0;

CREATE TABLE branches (
    id TEXT PRIMARY KEY NOT NULL,
    directory_id TEXT NOT NULL DEFAULT '',
    directory_ts TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    title_ts TEXT NOT NULL DEFAULT '',
    model_id TEXT NOT NULL,
    reasoning_effort TEXT,
    cache_ttl TEXT CHECK (cache_ttl IS NULL OR cache_ttl IN ('5m','1h')),
    selection_ts TEXT NOT NULL DEFAULT '',
    attached_extensions_json TEXT NOT NULL DEFAULT '[]' CHECK (json_type(attached_extensions_json)='array'),
    attached_extensions_ts TEXT NOT NULL DEFAULT '',
    extension_configs_json TEXT NOT NULL DEFAULT '{}' CHECK (json_type(extension_configs_json)='object'),
    extension_configs_ts TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'idle' CHECK (status IN ('idle','paused')),
    last_error TEXT NOT NULL DEFAULT '',
    status_ts TEXT NOT NULL DEFAULT '',
    local_status TEXT CHECK (local_status IS NULL OR local_status IN ('running','pausing','paused')),
    local_error TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1)),
    deleted_ts TEXT NOT NULL DEFAULT ''
);
CREATE INDEX branches_by_dir ON branches(directory_id,id) WHERE deleted=0;
CREATE INDEX branches_local_active ON branches(id) WHERE local_status IS NOT NULL;
CREATE TABLE branch_head_adds (
    branch_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    tag TEXT NOT NULL,
    PRIMARY KEY (branch_id,message_id,tag)
) WITHOUT ROWID;
CREATE TABLE branch_head_removals (
    branch_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    tag TEXT NOT NULL,
    PRIMARY KEY (branch_id,message_id,tag)
) WITHOUT ROWID;
-- One visible row per message, counted so removing a tag needs no history scan.
CREATE TABLE branch_heads (
    branch_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    live_tags INTEGER NOT NULL CHECK (live_tags>0),
    PRIMARY KEY (branch_id,message_id)
) WITHOUT ROWID;
CREATE INDEX branch_heads_by_message ON branch_heads(message_id,branch_id);
CREATE TABLE turn_settled (
    message_id TEXT PRIMARY KEY NOT NULL
) WITHOUT ROWID;
CREATE TABLE messages (
    id TEXT PRIMARY KEY NOT NULL,
    parent_id TEXT,
    depth INTEGER NOT NULL CHECK (depth>=0),
    branch_origin_id TEXT NOT NULL,
    inbox_id TEXT,
    origin_node_id TEXT NOT NULL,
    origin_sig TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL CHECK (kind IN ('user','assistant','reasoning','tool_call','tool_result','external_event','context_delta','merge_import','checkpoint')),
    turn_id TEXT,
    run_id TEXT,
    payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
    observations_json TEXT NOT NULL DEFAULT '[]' CHECK (json_type(observations_json)='array'),
    source_origin_ids_json TEXT NOT NULL DEFAULT '[]' CHECK (json_type(source_origin_ids_json)='array'),
    send_to_llm INTEGER NOT NULL DEFAULT 1 CHECK (send_to_llm IN (0,1)),
    created_at INTEGER NOT NULL
);
CREATE INDEX messages_by_parent ON messages(parent_id);
CREATE INDEX messages_by_branch ON messages(branch_origin_id,created_at DESC,id DESC);
CREATE INDEX messages_by_run ON messages(run_id,id) WHERE run_id IS NOT NULL;
CREATE INDEX messages_by_inbox ON messages(inbox_id,id) WHERE inbox_id IS NOT NULL;
CREATE INDEX messages_by_turn ON messages(turn_id,id) WHERE turn_id IS NOT NULL;
CREATE INDEX messages_by_tool_call ON messages(branch_origin_id,json_extract(payload_json,'$.call_message_id')) WHERE kind='tool_result';
CREATE INDEX messages_by_completed_task ON messages(branch_origin_id,json_extract(payload_json,'$.task_id'))
    WHERE kind='external_event' AND json_extract(payload_json,'$.event')='completed';
CREATE TABLE inbox (
    id TEXT PRIMARY KEY NOT NULL,
    branch_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('user','codemode_event','external_event')),
    idempotency_key TEXT,
    payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
    observations_json TEXT NOT NULL DEFAULT '[]' CHECK (json_type(observations_json)='array'),
    delegation_json TEXT NOT NULL CHECK (json_type(delegation_json)='object'),
    created_at INTEGER NOT NULL,
    origin_node_id TEXT NOT NULL,
    origin_sig TEXT NOT NULL DEFAULT '',
    withdrawn INTEGER NOT NULL DEFAULT 0 CHECK (withdrawn IN (0,1)),
    withdrawn_by TEXT,
    withdrawal_sig TEXT,
    terminal_reserved INTEGER NOT NULL DEFAULT 0 CHECK (terminal_reserved IN (0,1)),
    consumed_by_message_id TEXT
);
-- A queued attachment is bound to an exact slot in the signed input. Once delivered,
-- each resulting message has its own durable media reference.
CREATE VIEW queued_media AS
SELECT i.id AS inbox_id, i.branch_id, CAST(p.key AS TEXT) AS slot,
       p.value->>'$.blob_hash' AS digest,p.value->>'$.byte_len' AS byte_len,
       p.value->>'$.mime_type' AS mime_type,p.value->>'$.filename' AS filename
FROM inbox i JOIN branches b ON b.id=i.branch_id,
     json_each(i.payload_json, CASE WHEN i.kind='codemode_event' AND i.payload_json->>'$.type'='function_call_output' THEN '$.output' ELSE '$.content' END) p
WHERE i.withdrawn=0 AND i.consumed_by_message_id IS NULL AND p.type='object'
  AND p.value->>'$.type' IN ('image','audio','video','file')
  AND p.value->>'$.source.owner_kind'='inbox_part' AND p.value->>'$.source.owner_id'=i.id
  AND p.value->>'$.source.slot'=CAST(p.key AS TEXT);
CREATE UNIQUE INDEX inbox_idempotency ON inbox(branch_id,idempotency_key,origin_node_id) WHERE idempotency_key IS NOT NULL;
CREATE INDEX inbox_by_branch ON inbox(branch_id,created_at,id);
CREATE INDEX inbox_pending ON inbox(branch_id,created_at,id) WHERE withdrawn=0 AND consumed_by_message_id IS NULL;
CREATE INDEX inbox_terminal_reservations ON inbox(branch_id) WHERE terminal_reserved=1;
CREATE INDEX inbox_by_task_sequence ON inbox(branch_id,json_extract(payload_json,'$.task_id'),json_extract(payload_json,'$.sequence')) WHERE kind='codemode_event';
CREATE INDEX inbox_background_by_origin ON inbox(json_extract(payload_json,'$.origin_node_id'),branch_id)
    WHERE kind='codemode_event' AND json_extract(payload_json,'$.background')=1;
CREATE TABLE input_plans (
    id TEXT PRIMARY KEY NOT NULL,
    branch_id TEXT NOT NULL,
    head_message_id TEXT,
    inbox_ids_json TEXT NOT NULL DEFAULT '[]' CHECK (json_type(inbox_ids_json)='array'),
    model_id TEXT NOT NULL,
    protocol TEXT NOT NULL,
    renderer_version INTEGER NOT NULL,
    segments_blob_hash BLOB NOT NULL CHECK (typeof(segments_blob_hash)='blob' AND length(segments_blob_hash)=32),
    deps_fingerprint TEXT NOT NULL,
    est_input_tokens INTEGER NOT NULL DEFAULT 0 CHECK (est_input_tokens>=0),
    state TEXT NOT NULL CHECK (state IN ('staged','committed','expired')),
    expires_at INTEGER,
    created_at INTEGER NOT NULL
);
CREATE INDEX input_plans_by_branch ON input_plans(branch_id,created_at DESC,id);
CREATE INDEX input_plans_expiry ON input_plans(expires_at) WHERE state='staged';
CREATE TABLE runs (
    id TEXT PRIMARY KEY NOT NULL,
    branch_id TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    delegation_json TEXT NOT NULL CHECK (json_type(delegation_json)='object'),
    attempt_no INTEGER NOT NULL DEFAULT 1 CHECK (attempt_no>0),
    input_end_position INTEGER,
    input_head_message_id TEXT,
    origin_node_id TEXT NOT NULL,
    origin_sig TEXT NOT NULL DEFAULT '',
    replica_writer TEXT NOT NULL DEFAULT '',
    outcome TEXT NOT NULL CHECK (outcome IN ('running','ok','error','cancelled','unknown')),
    model_id TEXT NOT NULL,
    reasoning_effort TEXT,
    cache_ttl TEXT CHECK (cache_ttl IS NULL OR cache_ttl IN ('5m','1h')),
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    upstream_response_id TEXT,
    http_status INTEGER,
    error_summary TEXT,
    raw_usage TEXT CHECK (raw_usage IS NULL OR json_type(raw_usage)='object'),
    input_uncached_tokens INTEGER CHECK (input_uncached_tokens>=0),
    cache_read_tokens INTEGER CHECK (cache_read_tokens>=0),
    cache_write_tokens INTEGER CHECK (cache_write_tokens>=0),
    cache_write_1h_tokens INTEGER CHECK (cache_write_1h_tokens>=0),
    output_tokens INTEGER CHECK (output_tokens>=0),
    reasoning_tokens INTEGER CHECK (reasoning_tokens>=0),
    pricing_snapshot TEXT CHECK (pricing_snapshot IS NULL OR json_valid(pricing_snapshot)),
    cache_saved_nano_usd INTEGER NOT NULL DEFAULT 0 CHECK(cache_saved_nano_usd>=0),
    cost_nano_usd INTEGER CHECK (cost_nano_usd>=0),
    request_bytes INTEGER CHECK (request_bytes>=0),
    response_bytes INTEGER CHECK (response_bytes>=0),
    ttfb_ms INTEGER CHECK (ttfb_ms>=0),
    ttft_ms INTEGER CHECK (ttft_ms>=0),
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count>=0),
    metrics TEXT CHECK (metrics IS NULL OR json_type(metrics)='object')
);
CREATE INDEX runs_by_branch ON runs(branch_id,id);
CREATE INDEX runs_by_model ON runs(model_id,id);
CREATE INDEX runs_by_started ON runs(started_at,id);
CREATE UNIQUE INDEX runs_by_plan ON runs(plan_id,attempt_no,origin_node_id);
CREATE INDEX runs_in_flight ON runs(id) WHERE outcome='running';
CREATE TABLE branch_context (
    branch_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position>0),
    message_id TEXT NOT NULL,
    PRIMARY KEY (branch_id,position)
) WITHOUT ROWID;
CREATE UNIQUE INDEX branch_context_by_message ON branch_context(message_id,branch_id);
CREATE TABLE branch_observations (
    branch_id TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    seen_revision_id TEXT NOT NULL,
    deps_json TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(deps_json)),
    comments_hash TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (branch_id,target_kind,target_id)
) WITHOUT ROWID;
CREATE TABLE branch_subscriptions (
    branch_id TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    muted INTEGER NOT NULL DEFAULT 0 CHECK (muted IN (0,1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (branch_id,target_kind,target_id)
) WITHOUT ROWID;

-- =============================================================================
-- L4: Zero-Trust QuickJS Extension Registry (bytes stored in unified `blobs`)
-- System-level `enabled` (routes/UI/block kinds/crons/services) decoupled from branch `auto_attach`
-- =============================================================================
CREATE TABLE extensions (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL DEFAULT 'local' CHECK (scope IN ('local','cluster')),
    content_hash TEXT NOT NULL,
    manifest_json TEXT NOT NULL CHECK (json_type(manifest_json) = 'object'),
    enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0, 1)),
    auto_attach INTEGER NOT NULL DEFAULT 0 CHECK (auto_attach IN (0, 1)),
    pin_node_id TEXT NOT NULL DEFAULT '',
    config_json TEXT NOT NULL DEFAULT '{}' CHECK (json_type(config_json) = 'object'),
    config_ts TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT ''
);

CREATE TABLE extension_files (
    ext_id TEXT NOT NULL,
    path TEXT NOT NULL,
    content_hash BLOB NOT NULL CHECK (length(content_hash) = 32),
    byte_len INTEGER NOT NULL DEFAULT 0 CHECK (byte_len >= 0),
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (ext_id, path)
) WITHOUT ROWID;
CREATE INDEX extension_files_live ON extension_files(ext_id,path) WHERE deleted=0;

-- Local-only per-node extension trust approvals (never synced across cluster)
CREATE TABLE local_ext_trust (
    ext_id TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL,
    approved_perms_json TEXT NOT NULL CHECK (json_type(approved_perms_json) = 'array'),
    approved_at INTEGER NOT NULL DEFAULT 0,
    approved_by TEXT NOT NULL DEFAULT 'local_user'
);

-- Cluster-wide Admin-signed extension approvals materialized from gov_events
CREATE TABLE gov_ext_approvals (
    ext_id TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL,
    permissions_json TEXT NOT NULL CHECK (json_type(permissions_json) = 'array'),
    revoked INTEGER NOT NULL DEFAULT 0 CHECK (revoked IN (0, 1)),
    last_hlc_ts TEXT NOT NULL DEFAULT '',
    last_event_id TEXT NOT NULL DEFAULT ''
);

-- Cluster-synced LWW CRDT KV store for extensions (isolated from host schema)
CREATE TABLE ext_kv (
    ext_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value_json TEXT NOT NULL CHECK (json_valid(value_json)),
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (ext_id, key)
) WITHOUT ROWID;
CREATE INDEX ext_kv_live_sizes ON ext_kv(ext_id,key,length(CAST(value_json AS BLOB))) WHERE deleted=0;

-- =============================================================================
-- Cluster Identity, Governance, Peers & Sync Cursors
-- =============================================================================
CREATE TABLE local_node (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    iroh_secret_key BLOB NOT NULL CHECK (length(iroh_secret_key) = 32),
    iroh_endpoint_id TEXT NOT NULL,
    node_pq_alg INTEGER NOT NULL DEFAULT 2,
    node_pq_seed BLOB NOT NULL CHECK (length(node_pq_seed) = 32),
    node_pq_pubkey BLOB NOT NULL,
    node_id TEXT NOT NULL,
    cluster_id TEXT NOT NULL DEFAULT '',
    root_pubkey_alg INTEGER NOT NULL DEFAULT 0,
    root_pubkey BLOB NOT NULL DEFAULT X'',
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL DEFAULT '',
    last_public_addrs TEXT NOT NULL DEFAULT '[]' CHECK (json_type(last_public_addrs) = 'array'),
    db_epoch TEXT NOT NULL CHECK (db_epoch != ''),
    meta_seq INTEGER NOT NULL DEFAULT 1 CHECK (meta_seq > 0),
    membership_gen INTEGER NOT NULL DEFAULT 1 CHECK (membership_gen > 0),
    gov_rev INTEGER NOT NULL DEFAULT 0 CHECK (gov_rev >= 0),
    effective_read_mask INTEGER NOT NULL DEFAULT 0 CHECK (effective_read_mask >= 0),
    eager_seed INTEGER NOT NULL DEFAULT 0 CHECK (eager_seed IN (0,1)),
    hlc_high_water TEXT NOT NULL DEFAULT '',
    release_channel TEXT NOT NULL DEFAULT 'stable' CHECK (release_channel IN ('stable','prerelease')),
    release_source TEXT NOT NULL DEFAULT '',
    local_commit_seq INTEGER NOT NULL DEFAULT 0 CHECK (local_commit_seq >= 0),
    wal_mark INTEGER NOT NULL DEFAULT 0 CHECK (wal_mark >= 0)
);

CREATE TABLE local_admin_vault (
    admin_key_id TEXT PRIMARY KEY,
    cluster_id TEXT NOT NULL,
    alg INTEGER NOT NULL,
    public_key BLOB NOT NULL,
    vault_envelope BLOB NOT NULL,
    next_admin_seq INTEGER NOT NULL DEFAULT 1 CHECK (next_admin_seq > 0),
    created_at INTEGER NOT NULL
);

CREATE TABLE gov_events (
    event_id TEXT PRIMARY KEY,
    cluster_id TEXT NOT NULL,
    signer_kind TEXT NOT NULL CHECK (signer_kind IN ('root','admin','ticket')),
    signer_id TEXT NOT NULL,
    signer_seq INTEGER NOT NULL CHECK (signer_seq > 0),
    hlc_ts TEXT NOT NULL,
    body_bytes BLOB NOT NULL,
    sig_alg INTEGER NOT NULL,
    sig_bytes BLOB NOT NULL,
    sync_rev INTEGER NOT NULL CHECK (sync_rev > 0)
);
CREATE INDEX gov_events_by_rev ON gov_events(sync_rev, event_id);
CREATE INDEX gov_events_by_signer ON gov_events(signer_kind, signer_id, signer_seq, event_id);
CREATE INDEX gov_events_by_hlc ON gov_events(hlc_ts, event_id) WHERE signer_kind<>'root';

CREATE TABLE gov_admins (
    admin_key_id TEXT PRIMARY KEY,
    bound_node_id TEXT NOT NULL,
    alg INTEGER NOT NULL,
    public_key BLOB NOT NULL,
    label TEXT NOT NULL DEFAULT '',
    expires_at INTEGER,
    revoked INTEGER NOT NULL DEFAULT 0 CHECK (revoked IN (0, 1)),
    valid_through_seq INTEGER,
    revoked_root_seq INTEGER,
    granted_root_seq INTEGER NOT NULL
);

CREATE TABLE gov_nodes (
    node_id TEXT PRIMARY KEY,
    node_pq_alg INTEGER NOT NULL,
    node_pq_pubkey BLOB NOT NULL,
    iroh_endpoint_id TEXT NOT NULL,
    preset TEXT NOT NULL DEFAULT 'custom',
    acl_json TEXT NOT NULL CHECK (json_type(acl_json) = 'object'),
    expires_at INTEGER,
    revoked INTEGER NOT NULL DEFAULT 0 CHECK (revoked IN (0, 1)),
    root_epoch INTEGER NOT NULL DEFAULT 0,
    last_hlc_ts TEXT NOT NULL DEFAULT '',
    last_event_id TEXT NOT NULL DEFAULT '',
    admit_event_id TEXT NOT NULL,
    acl_event_id TEXT NOT NULL,
    transport_event_id TEXT NOT NULL,
    root_admit_event_id TEXT
);
CREATE INDEX gov_nodes_by_iroh ON gov_nodes(iroh_endpoint_id);

CREATE TABLE gov_consumed_tickets (
    ticket_id TEXT PRIMARY KEY,
    admitted_node_id TEXT NOT NULL,
    event_id TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE cluster_peers (
    node_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL DEFAULT '',
    os TEXT NOT NULL DEFAULT '',
    arch TEXT NOT NULL DEFAULT '',
    meta_seq INTEGER NOT NULL DEFAULT 0,
    addrs_json TEXT NOT NULL DEFAULT '[]' CHECK (json_type(addrs_json) = 'array'),
    addrs_ts INTEGER NOT NULL DEFAULT 0,
    last_seen_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE peer_gov_cursors (
    peer_node_id TEXT PRIMARY KEY,
    remote_db_epoch TEXT NOT NULL,
    last_remote_gov_rev INTEGER NOT NULL CHECK (last_remote_gov_rev >= 0)
) WITHOUT ROWID;

PRAGMA user_version = 14;
