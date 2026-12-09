CREATE TABLE llm_providers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    name_ts TEXT NOT NULL DEFAULT '',
    base_url TEXT NOT NULL,
    api_key TEXT,
    endpoint_ts TEXT NOT NULL DEFAULT '',
    protocol TEXT NOT NULL DEFAULT 'openai-responses' CHECK (protocol IN ('openai-responses','openai-chat','anthropic-messages')),
    protocol_ts TEXT NOT NULL DEFAULT '',
    archived_at INTEGER,
    archived_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX llm_providers_active_name ON llm_providers(name) WHERE archived_at IS NULL;
CREATE INDEX llm_providers_by_rev ON llm_providers(sync_rev, id);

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
    archived_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX llm_models_active_key ON llm_models(provider_id, model_key) WHERE archived_at IS NULL;
CREATE INDEX llm_models_by_rev ON llm_models(sync_rev, id);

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
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0),
    CHECK (deleted = 1 OR name != '')
);
CREATE INDEX mcp_servers_active_name ON mcp_servers(name) WHERE deleted = 0;
CREATE INDEX mcp_servers_by_rev ON mcp_servers(sync_rev, id) WHERE shared = 1;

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

-- =============================================================================
-- L0: Unified Content-Addressed Binary Pool (NO WITHOUT ROWID -> supports sqlite3_blob_open)
-- Shared across attachments, VFS files, VFS snapshots, live blocks, pointers, and extensions.
-- =============================================================================
CREATE TABLE blobs (
    content_hash BLOB PRIMARY KEY CHECK (length(content_hash) = 32),
    byte_len INTEGER NOT NULL CHECK (byte_len >= 0),
    data BLOB NOT NULL CHECK (length(data) = byte_len),
    created_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE attachments (
    id TEXT PRIMARY KEY,
    mime_type TEXT NOT NULL,
    filename TEXT NOT NULL DEFAULT '',
    content_hash BLOB NOT NULL CHECK (length(content_hash) = 32),
    byte_len INTEGER NOT NULL CHECK (byte_len > 0),
    vfs_path TEXT,
    created_at INTEGER NOT NULL DEFAULT 0,
    local_present INTEGER NOT NULL DEFAULT 0 CHECK (local_present IN (0, 1))
);
CREATE INDEX attachments_by_hash ON attachments(content_hash);
CREATE INDEX attachments_missing ON attachments(id) WHERE local_present = 0;
CREATE INDEX attachments_by_created ON attachments(created_at, id);

CREATE TABLE item_attachments (
    item_id TEXT NOT NULL,
    attachment_id TEXT NOT NULL,
    PRIMARY KEY (attachment_id, item_id)
) WITHOUT ROWID;
CREATE INDEX item_attachments_by_item ON item_attachments(item_id, attachment_id);

-- =============================================================================
-- L1: Distributed Virtual Filesystem (HLC LWW + BLAKE3 content_hash, zero local rev)
-- Houses /tmp/..., /files/..., /artifacts/<blk_id>/..., and /skills/<name>/...
-- =============================================================================
CREATE TABLE vfs_entries (
    path TEXT PRIMARY KEY CHECK (substr(path, 1, 1) = '/'),
    entry_type TEXT NOT NULL CHECK (entry_type IN ('file','dir')),
    mime_type TEXT NOT NULL DEFAULT 'application/octet-stream',
    content_hash BLOB CHECK (content_hash IS NULL OR length(content_hash) = 32),
    byte_len INTEGER NOT NULL DEFAULT 0 CHECK (byte_len >= 0),
    local_present INTEGER NOT NULL DEFAULT 1 CHECK (local_present IN (0, 1)),
    updated_at INTEGER NOT NULL DEFAULT 0,
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX vfs_entries_by_rev ON vfs_entries(sync_rev, path);
CREATE INDEX vfs_entries_active ON vfs_entries(path) WHERE deleted = 0;
CREATE INDEX vfs_entries_missing ON vfs_entries(path) WHERE deleted = 0 AND entry_type = 'file' AND local_present = 0;

-- Native manual snapshots for any VFS file or directory (manifest_json references blobs.content_hash)
CREATE TABLE vfs_snapshots (
    id TEXT PRIMARY KEY,
    root_path TEXT NOT NULL CHECK (substr(root_path, 1, 1) = '/'),
    commit_id TEXT,
    branch_id TEXT,
    label TEXT NOT NULL DEFAULT '',
    manifest_json TEXT NOT NULL CHECK (json_type(manifest_json) = 'array'),
    created_at INTEGER NOT NULL DEFAULT 0,
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX vfs_snapshots_by_root ON vfs_snapshots(root_path, created_at DESC, id);
CREATE INDEX vfs_snapshots_by_commit ON vfs_snapshots(commit_id) WHERE commit_id IS NOT NULL;
CREATE INDEX vfs_snapshots_by_rev ON vfs_snapshots(sync_rev, id);

-- =============================================================================
-- L2: Live Workspace — Notion Block Tree + Infinite Canvas Placements + Comments
-- Built-in top kinds: canvas, doc, artifact, file (including CSV) + doc sub-blocks + ext:*
-- =============================================================================
CREATE TABLE blocks (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    parent_id TEXT,
    parent_ts TEXT NOT NULL DEFAULT '',
    order_key TEXT NOT NULL DEFAULT '',
    order_ts TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    title_ts TEXT NOT NULL DEFAULT '',
    props_json TEXT NOT NULL DEFAULT '{}' CHECK (json_type(props_json) = 'object'),
    props_ts TEXT NOT NULL DEFAULT '',
    blob_hash BLOB CHECK (blob_hash IS NULL OR length(blob_hash) = 32),
    vfs_path TEXT,
    content_hash TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    deleted_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX blocks_by_parent ON blocks(parent_id, order_key, id) WHERE deleted = 0;
CREATE INDEX blocks_by_kind ON blocks(kind, id) WHERE deleted = 0;
CREATE INDEX blocks_by_vfs ON blocks(vfs_path) WHERE deleted = 0 AND vfs_path IS NOT NULL;
CREATE INDEX blocks_by_rev ON blocks(sync_rev, id);

-- Single spatial layout table for all visual objects on any canvas (live blocks, turns, checkpoints)
CREATE TABLE canvas_placements (
    canvas_id TEXT NOT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('block','turn','commit')),
    target_id TEXT NOT NULL,
    x REAL NOT NULL DEFAULT 0,
    y REAL NOT NULL DEFAULT 0,
    w REAL NOT NULL DEFAULT 320,
    h REAL NOT NULL DEFAULT 220,
    collapsed INTEGER NOT NULL DEFAULT 0 CHECK (collapsed IN (0, 1)),
    color TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0),
    PRIMARY KEY (canvas_id, target_kind, target_id)
) WITHOUT ROWID;
CREATE INDEX canvas_placements_by_rev ON canvas_placements(sync_rev, canvas_id, target_kind, target_id);
CREATE INDEX canvas_placements_by_target ON canvas_placements(target_kind, target_id) WHERE deleted = 0;

-- Anchored comments on any live block (Notion block/quote comments + Figma artifact pins)
CREATE TABLE block_comments (
    id TEXT PRIMARY KEY,
    block_id TEXT NOT NULL,
    author TEXT NOT NULL DEFAULT 'user',
    anchor_json TEXT NOT NULL DEFAULT '{}' CHECK (json_type(anchor_json) = 'object'),
    body TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','resolved')),
    reply TEXT NOT NULL DEFAULT '',
    resolved_by_commit_id TEXT,
    created_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX block_comments_by_block ON block_comments(block_id, status, id) WHERE deleted = 0;
CREATE INDEX block_comments_by_rev ON block_comments(sync_rev, id);

-- Freeform visual links on a canvas (independent of LLM causal context)
CREATE TABLE canvas_links (
    canvas_id TEXT NOT NULL,
    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    label TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0),
    PRIMARY KEY (canvas_id, from_id, to_id)
) WITHOUT ROWID;
CREATE INDEX canvas_links_by_rev ON canvas_links(sync_rev, canvas_id, from_id, to_id);

-- =============================================================================
-- L3: Immutable Agent Context — Branches, Items, Commit DAG, One-Shot Pointers
-- =============================================================================
CREATE TABLE branches (
    id TEXT PRIMARY KEY,
    canvas_id TEXT NOT NULL DEFAULT '',
    canvas_ts TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    title_ts TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'idle' CHECK (status IN ('idle','paused')),
    last_error TEXT NOT NULL DEFAULT '',
    status_ts TEXT NOT NULL DEFAULT '',
    local_status TEXT CHECK (local_status IS NULL OR local_status IN ('running','pausing','paused')),
    local_error TEXT NOT NULL DEFAULT '',
    model_id TEXT NOT NULL DEFAULT '',
    reasoning_effort TEXT,
    cache_ttl TEXT CHECK (cache_ttl IS NULL OR cache_ttl IN ('5m','1h')),
    selection_ts TEXT NOT NULL DEFAULT '',
    attached_extensions_json TEXT NOT NULL DEFAULT '[]' CHECK (json_type(attached_extensions_json) = 'array'),
    attached_extensions_ts TEXT NOT NULL DEFAULT '',
    head_commit_id TEXT,
    head_ts TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1)),
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX branches_active ON branches(id) WHERE deleted = 0;
CREATE INDEX branches_by_canvas ON branches(canvas_id, id) WHERE deleted = 0;
CREATE INDEX branches_by_rev ON branches(sync_rev, id);
CREATE INDEX branches_local_active ON branches(id) WHERE local_status IS NOT NULL;
CREATE INDEX branches_by_head ON branches(head_commit_id) WHERE head_commit_id IS NOT NULL AND deleted = 0;

CREATE TABLE llm_calls (
    id TEXT PRIMARY KEY,
    branch_id TEXT,
    model_id TEXT NOT NULL,
    reasoning_effort TEXT,
    cache_ttl TEXT CHECK (cache_ttl IS NULL OR cache_ttl IN ('5m','1h')),
    input_end_position INTEGER,
    input_head TEXT,
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    status TEXT NOT NULL CHECK(status IN ('in_flight','succeeded','failed','cancelled','interrupted')),
    upstream_response_id TEXT,
    http_status INTEGER,
    error_summary TEXT,
    raw_usage TEXT CHECK(raw_usage IS NULL OR json_type(raw_usage)='object'),
    input_uncached_tokens INTEGER CHECK(input_uncached_tokens IS NULL OR input_uncached_tokens>=0),
    cache_read_tokens INTEGER CHECK(cache_read_tokens IS NULL OR cache_read_tokens>=0),
    cache_write_tokens INTEGER CHECK(cache_write_tokens IS NULL OR cache_write_tokens>=0),
    cache_write_1h_tokens INTEGER CHECK(cache_write_1h_tokens IS NULL OR cache_write_1h_tokens>=0),
    output_tokens INTEGER CHECK(output_tokens IS NULL OR output_tokens>=0),
    pricing_snapshot TEXT CHECK(pricing_snapshot IS NULL OR json_valid(pricing_snapshot)),
    cost_nano_usd INTEGER CHECK(cost_nano_usd IS NULL OR cost_nano_usd>=0),
    request_bytes INTEGER CHECK(request_bytes IS NULL OR request_bytes>=0),
    response_bytes INTEGER CHECK(response_bytes IS NULL OR response_bytes>=0),
    ttfb_ms INTEGER CHECK(ttfb_ms IS NULL OR ttfb_ms>=0),
    ttft_ms INTEGER CHECK(ttft_ms IS NULL OR ttft_ms>=0),
    reasoning_tokens INTEGER CHECK(reasoning_tokens IS NULL OR reasoning_tokens>=0),
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK(retry_count>=0),
    metrics TEXT CHECK(metrics IS NULL OR json_type(metrics)='object'),
    origin_node_id TEXT NOT NULL DEFAULT '',
    origin_seq INTEGER NOT NULL DEFAULT 1 CHECK (origin_seq > 0)
);
CREATE INDEX calls_by_branch ON llm_calls(branch_id, id);
CREATE INDEX calls_by_model ON llm_calls(model_id, id);
CREATE INDEX calls_by_origin ON llm_calls(origin_node_id, origin_seq, id);
CREATE INDEX calls_by_started ON llm_calls(started_at, id);
CREATE INDEX calls_in_flight ON llm_calls(id) WHERE status = 'in_flight';
CREATE INDEX calls_by_input_head ON llm_calls(input_head) WHERE input_head IS NOT NULL;

-- Global append-only ledger items
CREATE TABLE items (
    id TEXT PRIMARY KEY,
    branch_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL CHECK (json_valid(payload)),
    target_id TEXT,
    llm_call_id TEXT,
    idempotency_key TEXT,
    codemode_call_item_id TEXT,
    origin_node_id TEXT NOT NULL DEFAULT '',
    origin_seq INTEGER NOT NULL DEFAULT 1 CHECK (origin_seq > 0),
    CHECK (codemode_call_item_id IS NULL OR kind='codemode_event'
           OR (kind='function_call_output' AND target_id IS codemode_call_item_id)),
    CHECK (kind!='codemode_event' OR (codemode_call_item_id IS NOT NULL AND target_id IS NULL
           AND json_type(payload,'$.task_id') IS 'text'
           AND json_type(payload,'$.sequence') IS 'integer'
           AND coalesce(json_extract(payload,'$.event'),'') IN ('message','lease_warning','completed')
           AND coalesce(json_type(payload,'$.notify'),'') IN ('true','false')
           AND (json_extract(payload,'$.event')='completed' OR json_extract(payload,'$.notify')=1)
           AND json_type(payload,'$.content') IS 'array')),
    CHECK (kind!='external_event' OR (codemode_call_item_id IS NULL AND target_id IS NULL
           AND json_type(payload,'$.source') IS 'text'
           AND length(json_extract(payload,'$.source')) > 0
           AND json_type(payload,'$.event_type') IS 'text'
           AND length(json_extract(payload,'$.event_type')) > 0
           AND coalesce(json_type(payload,'$.group_key'), 'null') IN ('null', 'text')
           AND coalesce(json_type(payload,'$.metadata'), 'null') IN ('null', 'object')
           AND coalesce(json_type(payload,'$.notify'),'') IN ('true','false')
           AND json_type(payload,'$.content') IS 'array'))
);
CREATE INDEX items_by_branch_id ON items(branch_id, id);
CREATE INDEX items_by_origin ON items(origin_node_id, origin_seq, id);
CREATE INDEX items_by_target ON items(kind, target_id, id) WHERE target_id IS NOT NULL;
CREATE INDEX items_by_llm_call ON items(llm_call_id) WHERE llm_call_id IS NOT NULL;
CREATE INDEX items_by_kind ON items(branch_id, kind, id);
CREATE INDEX tools_by_call ON items(branch_id, json_extract(payload,'$.call_id')) WHERE kind='function_call';
CREATE INDEX items_by_idempotency ON items(branch_id, idempotency_key, id) WHERE idempotency_key IS NOT NULL;
CREATE INDEX codemode_receipts ON items(codemode_call_item_id)
    WHERE kind='function_call_output' AND codemode_call_item_id IS NOT NULL;
CREATE INDEX codemode_event_sequence ON items(codemode_call_item_id, json_extract(payload,'$.sequence'))
    WHERE kind='codemode_event';
CREATE INDEX codemode_completed ON items(codemode_call_item_id)
    WHERE kind='codemode_event' AND json_extract(payload,'$.event')='completed';
CREATE INDEX codemode_messages ON items(id)
    WHERE kind='codemode_event' AND json_extract(payload,'$.event')='message';
CREATE INDEX codemode_warnings ON items(codemode_call_item_id, id)
    WHERE kind='codemode_event' AND json_extract(payload,'$.event')='lease_warning';

-- Global immutable Commit DAG (no revert, no mutable custom blocks)
CREATE TABLE commits (
    id TEXT PRIMARY KEY,
    depth INTEGER NOT NULL CHECK (depth > 0),
    kind TEXT NOT NULL DEFAULT 'message_item'
        CHECK (kind IN ('message_item','context_snapshot','checkpoint','meta_marker')),
    item_id TEXT,
    turn_id TEXT,
    payload TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(payload)),
    send_to_llm INTEGER NOT NULL DEFAULT 1 CHECK (send_to_llm IN (0, 1)),
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    CHECK ((kind = 'message_item' AND item_id IS NOT NULL) OR (kind != 'message_item' AND item_id IS NULL))
);
CREATE INDEX commits_by_item ON commits(item_id) WHERE item_id IS NOT NULL;
CREATE INDEX commits_by_kind ON commits(kind, id);
CREATE INDEX commits_by_turn ON commits(turn_id, id) WHERE turn_id IS NOT NULL;
CREATE INDEX commits_by_origin ON commits(origin_node_id, origin_seq, id);

-- Global ordered multi-parent DAG edges (ord=0 is primary parent preserving Prompt Cache prefix)
CREATE TABLE commit_edges (
    child_id TEXT NOT NULL,
    parent_id TEXT NOT NULL,
    ord INTEGER NOT NULL DEFAULT 0 CHECK (ord >= 0),
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    PRIMARY KEY (child_id, parent_id)
) WITHOUT ROWID;
CREATE INDEX commit_edges_by_child ON commit_edges(child_id, ord, parent_id) WHERE deleted = 0;
CREATE INDEX commit_edges_by_parent ON commit_edges(parent_id) WHERE deleted = 0;
CREATE INDEX commit_edges_by_origin ON commit_edges(origin_node_id, origin_seq, child_id, parent_id);

-- One-shot immutable pointers bridging live blocks <-> immutable commits (bidirectional: in | out)
CREATE TABLE context_pointers (
    id TEXT PRIMARY KEY,
    commit_id TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('in','out')),
    target_block_id TEXT NOT NULL,
    target_kind TEXT NOT NULL DEFAULT '',
    target_title TEXT NOT NULL DEFAULT '',
    snapshot_payload TEXT NOT NULL CHECK (json_valid(snapshot_payload)),
    snapshot_hash TEXT NOT NULL DEFAULT '',
    comments_hash TEXT NOT NULL DEFAULT '',
    watch_muted INTEGER NOT NULL DEFAULT 0 CHECK (watch_muted IN (0, 1)),
    watch_ts TEXT NOT NULL DEFAULT '',
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    mut_node_id TEXT NOT NULL DEFAULT '',
    mut_seq INTEGER NOT NULL DEFAULT 0 CHECK (mut_seq >= 0)
);
CREATE INDEX context_pointers_by_commit ON context_pointers(commit_id, id);
CREATE INDEX context_pointers_by_target ON context_pointers(target_block_id, id);
CREATE INDEX context_pointers_by_origin ON context_pointers(origin_node_id, origin_seq, id);
CREATE INDEX context_pointers_by_mut ON context_pointers(mut_node_id, mut_seq, id) WHERE mut_seq > 0;

-- Immutable causal observation log attached to commits (synced in Graph; deterministically derives branch_observations)
CREATE TABLE commit_observations (
    commit_id TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('skills_catalog','skill_file','block')),
    target_key TEXT NOT NULL DEFAULT '',
    seen_hash TEXT NOT NULL DEFAULT '',
    comments_hash TEXT NOT NULL DEFAULT '',
    meta_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(meta_json)),
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    PRIMARY KEY (commit_id, scope, target_key)
) WITHOUT ROWID;
CREATE INDEX commit_observations_by_origin ON commit_observations(origin_node_id, origin_seq, commit_id);

-- Global monotonic set of settled turn endpoint commits
CREATE TABLE turn_settled (
    commit_id TEXT NOT NULL,
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    PRIMARY KEY (commit_id, origin_node_id)
) WITHOUT ROWID;
CREATE INDEX turn_settled_by_origin ON turn_settled(origin_node_id, origin_seq);

CREATE TABLE invalidated_warnings (
    item_id TEXT NOT NULL,
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    PRIMARY KEY (item_id, origin_node_id)
) WITHOUT ROWID;
CREATE INDEX invalidated_warnings_by_origin ON invalidated_warnings(origin_node_id, origin_seq);

-- Per-branch deterministic materialized linear projection for LLM replay (local derived cache)
CREATE TABLE branch_context (
    branch_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position > 0),
    commit_id TEXT NOT NULL,
    item_id TEXT,
    kind TEXT NOT NULL DEFAULT 'message_item' CHECK (kind IN ('message_item','context_snapshot','checkpoint')),
    PRIMARY KEY (branch_id, position)
) WITHOUT ROWID;
CREATE INDEX branch_context_by_item ON branch_context(branch_id, item_id) WHERE item_id IS NOT NULL;
CREATE INDEX branch_context_by_commit ON branch_context(branch_id, commit_id);

-- Per-branch deterministic materialized observation watermarks (local derived cache rebuilt from DAG)
CREATE TABLE branch_observations (
    branch_id TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('skills_catalog','skill_file','block')),
    target_key TEXT NOT NULL DEFAULT '',
    seen_hash TEXT NOT NULL DEFAULT '',
    comments_hash TEXT NOT NULL DEFAULT '',
    meta_json TEXT NOT NULL DEFAULT '{}' CHECK (json_valid(meta_json)),
    muted INTEGER NOT NULL DEFAULT 0 CHECK (muted IN (0, 1)),
    PRIMARY KEY (branch_id, scope, target_key)
) WITHOUT ROWID;

-- Per-branch mailbox tracking (uncommitted/withdrawn inputs & pending queue)
CREATE TABLE unattached_items (
    branch_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    PRIMARY KEY (branch_id, item_id)
) WITHOUT ROWID;

CREATE TABLE pending_inputs (
    branch_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('user_message','codemode_event','external_event')),
    PRIMARY KEY (branch_id, item_id)
) WITHOUT ROWID;
CREATE INDEX pending_inputs_by_kind ON pending_inputs(branch_id, kind, item_id);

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
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0)
);
CREATE INDEX extensions_by_rev ON extensions(sync_rev, id) WHERE scope = 'cluster';

CREATE TABLE extension_files (
    ext_id TEXT NOT NULL,
    path TEXT NOT NULL,
    content_hash BLOB NOT NULL CHECK (length(content_hash) = 32),
    byte_len INTEGER NOT NULL DEFAULT 0 CHECK (byte_len >= 0),
    local_present INTEGER NOT NULL DEFAULT 1 CHECK (local_present IN (0, 1)),
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    hlc_ts TEXT NOT NULL DEFAULT '',
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0),
    PRIMARY KEY (ext_id, path)
) WITHOUT ROWID;
CREATE INDEX extension_files_by_rev ON extension_files(sync_rev, ext_id, path);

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
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0),
    PRIMARY KEY (ext_id, key)
) WITHOUT ROWID;
CREATE INDEX ext_kv_by_rev ON ext_kv(sync_rev, ext_id, key);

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
    catalog_rev INTEGER NOT NULL DEFAULT 0 CHECK (catalog_rev >= 0),
    gov_rev INTEGER NOT NULL DEFAULT 0 CHECK (gov_rev >= 0),
    effective_read_mask INTEGER NOT NULL DEFAULT 0 CHECK (effective_read_mask >= 0),
    hlc_high_water TEXT NOT NULL DEFAULT '',
    release_channel TEXT NOT NULL DEFAULT 'stable' CHECK (release_channel IN ('stable','prerelease')),
    release_source TEXT NOT NULL DEFAULT '',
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
CREATE INDEX gov_events_by_signer ON gov_events(signer_kind, signer_id, signer_seq);

CREATE TABLE gov_admins (
    admin_key_id TEXT PRIMARY KEY,
    bound_node_id TEXT NOT NULL,
    alg INTEGER NOT NULL,
    public_key BLOB NOT NULL,
    label TEXT NOT NULL DEFAULT '',
    expires_at INTEGER,
    revoked INTEGER NOT NULL DEFAULT 0 CHECK (revoked IN (0, 1)),
    valid_through_seq INTEGER,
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
    last_event_id TEXT NOT NULL DEFAULT ''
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

CREATE TABLE sync_vectors (
    scope TEXT NOT NULL,
    node_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq >= 0),
    PRIMARY KEY (scope, node_id)
) WITHOUT ROWID;

CREATE TABLE peer_catalog_cursors (
    peer_node_id TEXT PRIMARY KEY,
    remote_db_epoch TEXT NOT NULL,
    last_remote_rev INTEGER NOT NULL CHECK (last_remote_rev >= 0)
) WITHOUT ROWID;

CREATE TABLE peer_gov_cursors (
    peer_node_id TEXT PRIMARY KEY,
    remote_db_epoch TEXT NOT NULL,
    last_remote_gov_rev INTEGER NOT NULL CHECK (last_remote_gov_rev >= 0)
) WITHOUT ROWID;

PRAGMA user_version = 8;
