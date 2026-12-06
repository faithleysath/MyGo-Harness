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

CREATE TABLE sessions (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL DEFAULT '',
    title_ts TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'idle' CHECK (status IN ('idle','paused')),
    last_error TEXT NOT NULL DEFAULT '',
    status_ts TEXT NOT NULL DEFAULT '',
    local_status TEXT CHECK (local_status IS NULL OR local_status IN ('running','pausing','paused')),
    local_error TEXT NOT NULL DEFAULT '',
    model_id TEXT NOT NULL,
    reasoning_effort TEXT,
    cache_ttl TEXT CHECK (cache_ttl IS NULL OR cache_ttl IN ('5m','1h')),
    selection_ts TEXT NOT NULL DEFAULT '',
    active_head TEXT,
    active_head_ts TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0,1)),
    sync_rev INTEGER NOT NULL DEFAULT 0 CHECK (sync_rev >= 0),
    CHECK (deleted = 1 OR model_id != '')
);
CREATE INDEX sessions_active ON sessions(id) WHERE deleted = 0;
CREATE INDEX sessions_by_rev ON sessions(sync_rev, id);
CREATE INDEX sessions_local_active ON sessions(id) WHERE local_status IS NOT NULL;

CREATE TABLE llm_calls (
    id TEXT PRIMARY KEY,
    session_id TEXT,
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
CREATE INDEX calls_by_session ON llm_calls(session_id, id);
CREATE INDEX calls_by_model ON llm_calls(model_id, id);
CREATE INDEX calls_by_origin ON llm_calls(origin_node_id, origin_seq, id);
CREATE INDEX calls_by_started ON llm_calls(started_at, id);
CREATE INDEX calls_in_flight ON llm_calls(id) WHERE status = 'in_flight';
CREATE INDEX calls_by_input_head ON llm_calls(input_head) WHERE input_head IS NOT NULL;

CREATE TABLE attachment_blobs (
    content_hash BLOB PRIMARY KEY CHECK (length(content_hash) = 32),
    byte_len INTEGER NOT NULL CHECK (byte_len > 0),
    data BLOB NOT NULL CHECK (length(data) = byte_len)
);

CREATE TABLE attachments (
    id TEXT PRIMARY KEY,
    mime_type TEXT NOT NULL,
    content_hash BLOB NOT NULL CHECK (length(content_hash) = 32),
    byte_len INTEGER NOT NULL CHECK (byte_len > 0),
    created_at INTEGER NOT NULL DEFAULT 0,
    local_present INTEGER NOT NULL DEFAULT 0 CHECK (local_present IN (0, 1))
);
CREATE INDEX attachments_by_hash ON attachments(content_hash);
CREATE INDEX attachments_missing ON attachments(id) WHERE local_present = 0;
CREATE INDEX attachments_by_created ON attachments(created_at, id);
CREATE TRIGGER attachments_delete_blob AFTER DELETE ON attachments BEGIN
    DELETE FROM attachment_blobs WHERE content_hash=OLD.content_hash
        AND NOT EXISTS (SELECT 1 FROM attachments WHERE content_hash=OLD.content_hash);
END;

CREATE TABLE item_attachments (
    session_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    attachment_id TEXT NOT NULL,
    PRIMARY KEY (attachment_id, session_id, item_id)
) WITHOUT ROWID;
CREATE INDEX item_attachments_by_session_item ON item_attachments(session_id, item_id, attachment_id);

CREATE TABLE items (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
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
CREATE INDEX items_by_session_id ON items(session_id, id);
CREATE INDEX items_by_origin ON items(session_id, origin_node_id, origin_seq, id);
CREATE INDEX items_by_target ON items(kind, target_id, id) WHERE target_id IS NOT NULL;
CREATE INDEX items_by_llm_call ON items(llm_call_id) WHERE llm_call_id IS NOT NULL;
CREATE INDEX items_by_kind ON items(session_id, kind, id);
CREATE INDEX tools_by_call ON items(session_id, json_extract(payload,'$.call_id')) WHERE kind='function_call';
CREATE INDEX items_by_idempotency ON items(session_id, idempotency_key, id) WHERE idempotency_key IS NOT NULL;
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

CREATE TABLE context_nodes (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    parent_id TEXT,
    depth INTEGER NOT NULL CHECK (depth > 0),
    item_id TEXT NOT NULL,
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0)
);
CREATE INDEX context_nodes_by_parent ON context_nodes(session_id, parent_id);
CREATE INDEX context_nodes_by_item ON context_nodes(session_id, item_id);
CREATE INDEX context_nodes_by_origin ON context_nodes(session_id, origin_node_id, origin_seq, id);

CREATE TABLE turn_settled (
    context_node_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    PRIMARY KEY (context_node_id, origin_node_id)
) WITHOUT ROWID;
CREATE INDEX turn_settled_by_origin ON turn_settled(session_id, origin_node_id, origin_seq);

CREATE TABLE invalidated_warnings (
    item_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    PRIMARY KEY (item_id, origin_node_id)
) WITHOUT ROWID;
CREATE INDEX invalidated_warnings_by_origin ON invalidated_warnings(session_id, origin_node_id, origin_seq);

CREATE TABLE pruned_context_nodes (
    context_node_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    origin_node_id TEXT NOT NULL,
    origin_seq INTEGER NOT NULL CHECK (origin_seq > 0),
    PRIMARY KEY (context_node_id, origin_node_id)
) WITHOUT ROWID;
CREATE INDEX pruned_context_nodes_by_origin ON pruned_context_nodes(session_id, origin_node_id, origin_seq);
CREATE INDEX pruned_context_nodes_by_session ON pruned_context_nodes(session_id, context_node_id);

CREATE TABLE active_context (
    session_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position > 0),
    node_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    PRIMARY KEY (session_id, position)
) WITHOUT ROWID;
CREATE INDEX active_context_by_item ON active_context(session_id, item_id);
CREATE INDEX active_context_by_node ON active_context(session_id, node_id);

CREATE TABLE unattached_items (
    session_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    PRIMARY KEY (session_id, item_id)
) WITHOUT ROWID;

CREATE TABLE pending_inputs (
    session_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('user_message','codemode_event','external_event')),
    PRIMARY KEY (session_id, item_id)
) WITHOUT ROWID;
CREATE INDEX pending_inputs_by_kind ON pending_inputs(session_id, kind, item_id);

CREATE TABLE session_leaves (
    session_id TEXT NOT NULL,
    head_id TEXT NOT NULL,
    depth INTEGER NOT NULL CHECK (depth > 0),
    last_item_id TEXT NOT NULL,
    origin_node_id TEXT NOT NULL,
    PRIMARY KEY (session_id, head_id)
) WITHOUT ROWID;
CREATE INDEX session_leaves_by_depth ON session_leaves(session_id, depth DESC, head_id DESC);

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

CREATE TABLE sync_hot_sessions (
    session_id TEXT PRIMARY KEY,
    last_active_at INTEGER NOT NULL DEFAULT 0,
    dirty INTEGER NOT NULL DEFAULT 0 CHECK (dirty IN (0, 1))
) WITHOUT ROWID;
CREATE INDEX sync_hot_by_active ON sync_hot_sessions(last_active_at, session_id);
CREATE INDEX sync_hot_dirty ON sync_hot_sessions(session_id) WHERE dirty = 1;

PRAGMA user_version = 4;
