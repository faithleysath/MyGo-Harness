export interface PriceRates {
  input?: string | null;
  output?: string | null;
  cache_read?: string | null;
  cache_write?: string | null;
  cache_write_1h?: string | null;
}

export interface PriceTier {
  up_to_input_tokens?: number | null;
  rates: PriceRates;
}

export interface PricePeriod {
  weekdays: number[];
  start_minute: number;
  end_minute: number;
  exclude_holidays?: boolean;
  tiers: PriceTier[];
}

export interface PriceCalendar {
  covered_years?: number[] | null;
  holiday_dates?: string[] | null;
}

export interface PriceVersion extends PriceCalendar {
  effective_from: number | string;
  default_tiers: PriceTier[];
  periods?: PricePeriod[];
}

export interface PriceBook extends PriceCalendar {
  timezone: string;
  versions: PriceVersion[];
}

export type Theme = "light" | "dark";
export type ThemePref = "system" | "light" | "dark";

declare module "preact" {
  interface PartialInputHTMLAttributes<T extends EventTarget> {
    switch?: boolean;
  }
}
export type WorkspaceRoute = "branch" | "canvas" | "doc" | "library" | "usage";
export type SseStatus = "open" | "reconnecting";
export type BranchStatus = "idle" | "running" | "pausing" | "paused";

export interface CardLayoutView {
  x: number;
  y: number;
  collapsed: boolean;
  color: string;
  pinned: boolean;
}

export interface TurnSteerView {
  kind: "event" | "user" | string;
  text: string;
  source?: string;
}

export interface GraphCardView {
  card_id: string;
  kind: "turn" | "checkpoint" | "context_snapshot" | "meta_marker" | string;
  root_commit_id: string;
  head_commit_id: string;
  commit_ids: string[];
  depth: number;
  created_at: number;
  attached: boolean;
  title?: string;
  user_preview?: string;
  assistant_preview?: string;
  text_preview?: string;
  source?: string;
  steers?: TurnSteerView[];
  is_external_event: boolean;
  char_len?: number;
  step_count: number;
  tool_call_count: number;
  attachment_count: number;
  model_id?: string;
  total_cost_nano_usd: number;
  status: string;
  payload?: Record<string, unknown>;
  layout: CardLayoutView;
}

export interface GraphEdgeView {
  from_card_id: string;
  to_card_id: string;
  parent_commit_id: string;
  child_commit_id: string;
  ord: number;
  edge_kind: "primary" | "secondary" | "checkpoint" | string;
}

export interface GraphBranchPointer {
  id: string;
  canvas_id: string;
  title: string;
  head_commit_id: string | null;
  head_card_id: string | null;
  status: BranchStatus;
  model_id: string;
  runner_node_id?: string | null;
}

export interface PlacementView {
  canvas_id: string;
  target_kind: "block" | "turn" | "commit" | string;
  target_id: string;
  x: number;
  y: number;
  w: number;
  h: number;
  collapsed: boolean;
  color: string;
}

export interface BlockView {
  id: string;
  kind:
    | "canvas"
    | "doc"
    | "artifact"
    | "file"
    | "paragraph"
    | "heading"
    | "code"
    | "quote"
    | "callout"
    | "list_item"
    | "todo"
    | "divider"
    | "embed"
    | string;
  parent_id: string | null;
  order_key: string;
  title: string;
  props: Record<string, unknown>;
  blob_hash: string | null;
  vfs_path: string | null;
  content_hash: string;
  open_comment_count: number;
  total_comment_count: number;
  child_count: number;
  created_at: number;
  updated_at: number;
}

export interface CanvasTreeItem {
  id: string;
  parent_id: string | null;
  order_key: string;
  title: string;
  branch_count: number;
  child_canvas_count: number;
  created_at: number;
  updated_at: number;
}

export interface BlockCommentAnchor {
  type?: "element" | "text" | "pin" | "slide" | "cell" | "line" | "block" | string;
  selector?: string;
  quote?: string;
  xPct?: number;
  yPct?: number;
  slide?: number;
  row?: number;
  col?: number;
  line?: number;
  sub_block_id?: string;
  [k: string]: unknown;
}

export interface BlockCommentView {
  id: string;
  block_id: string;
  author: string;
  anchor: BlockCommentAnchor;
  body: string;
  status: "open" | "resolved" | string;
  reply: string;
  resolved_by_commit_id?: string | null;
  created_at: number;
  updated_at: number;
}

export interface VfsSnapshotEntry {
  path: string;
  mime_type: string;
  content_hash: string;
  byte_len: number;
}

export interface VfsSnapshotView {
  id: string;
  root_path: string;
  commit_id?: string | null;
  branch_id?: string | null;
  label: string;
  files: VfsSnapshotEntry[];
  created_at: number;
}

export interface VfsSnapshotDetailResp {
  snapshot: VfsSnapshotView;
  contents: Record<string, string>;
}

export interface CanvasLinkView {
  canvas_id: string;
  from_id: string;
  to_id: string;
  label: string;
}

export interface BlockKindDescriptor {
  kind: string;
  label: string;
  icon: string;
  color: string;
  builtin: boolean;
  ext_id?: string | null;
  card_ui?: string | null;
  default_w: number;
  default_h: number;
  schema: Record<string, unknown>;
}

export interface GraphPointerEdgeView {
  pointer_id: string;
  direction: "in" | "out" | string;
  from_block_id: string;
  to_card_id: string;
  commit_id: string;
  target_kind: string;
  target_title: string;
  snapshot_hash: string;
  stale: boolean;
  target_deleted: boolean;
  watch_muted: boolean;
}

export interface PointerView {
  id: string;
  commit_id: string;
  direction: "in" | "out" | string;
  target_block_id: string;
  target_kind: string;
  target_title: string;
  snapshot_hash: string;
  comments_hash: string;
  watch_muted: boolean;
  live_hash?: string | null;
  live_comments_hash?: string | null;
  stale: boolean;
  target_deleted: boolean;
  snapshot_payload?: Record<string, unknown> | null;
}

export interface VfsEntryInfo {
  path: string;
  parent_dir: string;
  name: string;
  entry_type: "file" | "dir" | string;
  mime_type: string;
  byte_len: number;
  content_hash?: string | null;
  local_present: boolean;
  updated_at: number;
}

export interface VfsReadResp {
  entry: VfsEntryInfo;
  is_binary: boolean;
  content: string | null;
  content_base64: string | null;
}

export interface SkillSummary {
  name: string;
  description: string;
  path: string;
  content_hash: string;
  updated_at: number;
  files: string[];
}

export interface SkillFileDetail {
  path: string;
  content: string;
  byte_len: number;
  mime_type: string;
}

export interface SkillDetailResp {
  skill: SkillSummary;
  files: Record<string, SkillFileDetail>;
}

export interface BlockDetailResp {
  block: BlockView;
  children: BlockView[];
  markdown?: string | null;
  comments: BlockCommentView[];
  placement?: PlacementView | null;
  files: VfsEntryInfo[];
  snapshots: VfsSnapshotView[];
}

export interface GlobalGraphView {
  canvas_id: string | null;
  canvases: CanvasTreeItem[];
  active_branch_id: string | null;
  branches: GraphBranchPointer[];
  active_order: string[];
  active_ancestor_card_ids: string[];
  covered_card_ids: string[];
  cards: GraphCardView[];
  edges: GraphEdgeView[];
  blocks: BlockView[];
  placements: PlacementView[];
  canvas_links: CanvasLinkView[];
  pointers: GraphPointerEdgeView[];
  block_kinds: BlockKindDescriptor[];
}

export interface GraphSearchResult {
  type: "branch" | "commit" | "block" | "skill";
  id: string;
  card_id?: string;
  commit_id?: string | null;
  block_id?: string;
  canvas_id?: string;
  path?: string;
  kind?: string;
  label: string;
  sub: string;
}

export interface GraphSearchResp {
  results: GraphSearchResult[];
}

export interface ContextPreviewMedia {
  kind: string;
  filename?: string;
  mime_type: string;
  degraded: boolean;
  vfs_path?: string;
  blob_hash?: string;
  attachment_id?: string;
  note?: string;
}

export interface ContextPreviewSegment {
  index: number;
  role: string;
  category: string;
  source_label: string;
  commit_id?: string;
  item_id?: string;
  block_id?: string;
  pointer_id?: string;
  turn_id?: string;
  est_tokens: number;
  cached: boolean;
  content_preview: string;
  media_items?: ContextPreviewMedia[];
}

export interface ContextPreviewBudget {
  system_tokens: number;
  tools_tokens: number;
  history_tokens: number;
  pointers_and_deltas_tokens: number;
  ephemeral_tokens: number;
  total_tokens: number;
  cached_prefix_tokens: number;
  cache_breakpoint_index: number | null;
}

export interface ContextPreviewSystemSegment {
  source: string;
  label: string;
  text: string;
  est_tokens: number;
}

export interface ContextPreviewToolSummary {
  name: string;
  est_tokens: number;
  description: string;
}

export interface ContextPreviewResp {
  branch_id: string;
  model_id: string;
  model_key: string;
  protocol: string;
  context_window_tokens: number | null;
  modalities: Record<string, unknown>;
  budget: ContextPreviewBudget;
  system_segments: ContextPreviewSystemSegment[];
  tools_summary: ContextPreviewToolSummary[];
  segments: ContextPreviewSegment[];
}

export interface ExtensionUiMount {
  slot: "sidebar" | "branch_action" | "item_card" | string;
  label: string;
  path: string;
  icon?: string | null;
}

export interface ExtensionSummary {
  id: string;
  version: string;
  name: string;
  description: string;
  scope: "local" | "cluster" | string;
  content_hash: string;
  enabled: boolean;
  auto_attach: boolean;
  pin_node_id: string;
  config: Record<string, unknown>;
  is_builtin: boolean;
  has_builtin: boolean;
  trust_status: "builtin" | "trusted_gov" | "trusted_local" | "pending_approval" | "hash_mismatch" | "revoked" | string;
  requested_permissions: string[];
  effective_permissions: string[];
  entry: {
    tools?: string | null;
    hooks?: string | null;
    routes?: string | null;
    ui?: string | null;
    nodes?: string | null;
  };
  node_kinds?: Array<{
    kind: string;
    label: string;
    icon?: string | null;
    color?: string | null;
    card_ui?: string | null;
  }>;
  services: Array<{ name: string; description: string; default_pin_node?: string | null }>;
  crons: Array<{ name: string; interval_secs: number }>;
  ui_mounts: ExtensionUiMount[];
  files: string[];
}

export interface ExtensionFilesResp {
  ext_id: string;
  scope: string;
  content_hash: string;
  enabled: boolean;
  is_builtin: boolean;
  has_builtin: boolean;
  manifest: Record<string, unknown>;
  manifest_json: string;
  files: Record<string, string | { base64: string }>;
}

export interface TurnDetailCommitRow {
  commit_id: string;
  depth: number;
  commit_kind: string;
  item_id: string | null;
  kind: string | null;
  payload: HistoryPayload | null;
  llm_call_id: string | null;
}

export interface TurnDetailResp {
  turn_id: string;
  commits: TurnDetailCommitRow[];
}

export type BranchExtensionEntry =
  | string
  | { id: string; enabled?: boolean; config?: Record<string, unknown> };

export interface BranchInfo {
  id: string;
  canvas_id: string;
  title: string;
  created_at: number;
  updated_at: number;
  status: BranchStatus;
  reasoning_effort: string | null;
  cache_ttl?: string | null;
  last_error: string;
  model_id: string;
  extensions?: BranchExtensionEntry[];
  head_commit_id: string | null;
  runner_node_id: string | null;
}

export interface BranchStatusEvent {
  id?: string;
  status: BranchStatus;
  reason?: string;
  updated_at?: number;
  runner_node_id?: string | null;
}

export interface BranchDeletedEvent {
  id: string;
}

export interface RelayLatencyView {
  url: string;
  rtt_ms: number;
}

export interface PortMapView {
  protocol: "pcp" | "natpmp" | "upnp" | string;
  external_v4: string | null;
  v4_is_global: boolean;
  ipv6_pinhole: boolean;
  witness_ports_mapped: boolean;
}

export interface SelfNetReport {
  udp_v4: boolean;
  udp_v6: boolean;
  nat_v4: "cone" | "symmetric" | "unknown" | string;
  nat_v6: "cone" | "symmetric" | "unknown" | string;
  mapping_varies_by_dest_ipv4: boolean | null;
  mapping_varies_by_dest_ipv6: boolean | null;
  global_v4: string | null;
  global_v6: string | null;
  preferred_relay: string | null;
  relay_latencies: RelayLatencyView[];
  captive_portal: boolean | null;
  nat4_profile?: string | null;
  nat_filter?: "nat1_full_cone" | "nat2_addr_restricted" | "nat3_port_restricted" | string | null;
  witness_capable?: boolean;
  port_map?: PortMapView | null;
}

export interface IrohMetricsSnapshot {
  holepunch_attempts: number;
  num_conns_opened: number;
  num_conns_closed: number;
  num_conns_direct: number;
  send_ipv4: number;
  send_ipv6: number;
  send_relay: number;
  recv_data_ipv4: number;
  recv_data_ipv6: number;
  recv_data_relay: number;
  recv_datagrams: number;
  recv_gro_datagrams: number;
  relay_home_change: number;
  relay_conns_success: number;
  relay_conns_failed: number;
  relay_conns_ratelimited: number;
  actor_link_change: number;
  actor_tick_portmap_changed: number;
}

export interface PeerNetSummary {
  udp_v4: boolean;
  udp_v6: boolean;
  nat_v4: "cone" | "symmetric" | "unknown" | string;
  nat_v6: "cone" | "symmetric" | "unknown" | string;
  preferred_relay?: string | null;
  captive_portal?: boolean | null;
}

export interface PeerPathView {
  kind: "direct" | "direct_nat4" | "relay" | "peer_relay" | "custom" | string;
  addr: string;
  local_addr: string | null;
  selected: boolean;
  rtt_ms: number;
  cwnd_bytes: number;
  mtu: number;
  bandwidth_bps: number | null;
  sent_packets: number;
  lost_packets: number;
  tx_bytes: number;
  rx_bytes: number;
}

export interface PeerConnectionInfo {
  path_type: "direct" | "direct_nat4" | "relay" | "peer_relay" | "mixed" | "none" | string;
  selected_addr: string | null;
  selected_local_addr: string | null;
  rtt_ms: number | null;
  bandwidth_bps: number | null;
  cwnd_bytes: number | null;
  mtu: number | null;
  tx_bytes: number;
  rx_bytes: number;
  sent_packets: number;
  lost_packets: number;
  loss_rate: number;
  congestion_events: number;
  spurious_congestion_events: number;
  connected_since: number;
  nat4_strategy?: string | null;
  paths: PeerPathView[];
}

export interface PeerWorkload {
  active_branches: number;
  active_tasks: number;
}

export interface PeerSyncView {
  last_sync_at: number | null;
  last_sync_duration_ms: number | null;
  last_sync_error: string | null;
  watermarks: Partial<Record<"workspace" | "catalog" | "secrets" | "calls", { epoch: number; applied_seq: number }>>;
}

export type AclPreset = "admin" | "member" | "worker" | "observer" | "custom";

export interface DataScopes {
  catalog_read: boolean;
  catalog_write: boolean;
  secrets_read: boolean;
  secrets_write: boolean;
  sessions_read: boolean;
  sessions_write: boolean;
}

export interface ExecScopes {
  control: boolean;
  run: boolean;
}

export interface CapPrimitives {
  fs: boolean;
  http: boolean;
  proc: boolean;
  mcp: boolean;
  mygo_api: boolean;
  ext: boolean;
}

export type NodeSelector =
  | { mode: "none" }
  | { mode: "any" }
  | { mode: "nodes"; nodes: string[] };

export interface CapScopes {
  invoke_targets: NodeSelector;
  invoke_primitives: CapPrimitives;
  provide_callers: NodeSelector;
  provide_primitives: CapPrimitives;
}

export interface NodeAcl {
  data: DataScopes;
  exec: ExecScopes;
  cap: CapScopes;
  allow_relay: boolean;
}

export interface LocalCapCeiling {
  worker_mode: boolean;
  allowed_provide: CapPrimitives;
}

export interface GovAdminRecord {
  admin_key_id: string;
  bound_node_id: string;
  alg: number;
  label: string;
  expires_at: number | null;
  revoked: boolean;
  valid_through_seq: number | null;
  granted_root_seq: number;
}

export interface SelfNodeStatus {
  node_id: string;
  iroh_endpoint_id: string;
  name: string;
  description: string;
  domain: string;
  os: string;
  arch: string;
  meta_seq: number;
  addrs: string[];
  p2p_port: number | null;
  default_p2p_port: number;
  bound_addrs: string[];
  public_addrs: string[];
  local_only: boolean;
  hlc_drift_ms?: number;
  preset: AclPreset;
  acl: NodeAcl;
  expires_at: number | null;
  revoked: boolean;
  has_admin_vault: boolean;
  local_admin_key_id: string | null;
  is_active_admin: boolean;
  cap_ceiling: LocalCapCeiling;
  net?: SelfNetReport | null;
  iroh_metrics?: IrohMetricsSnapshot | null;
}

export interface ClusterPeerView {
  node_id: string;
  iroh_endpoint_id: string;
  name: string;
  description: string;
  domain: string;
  os: string;
  arch: string;
  meta_seq: number;
  addrs: string[];
  last_seen_at: number;
  online: boolean;
  preset: AclPreset;
  acl: NodeAcl;
  expires_at: number | null;
  revoked: boolean;
  expired: boolean;
  is_admin: boolean;
  can_proxy_api?: boolean;
  net?: PeerNetSummary | null;
  connection?: PeerConnectionInfo | null;
  workload?: PeerWorkload;
  sync?: PeerSyncView;
}

export interface ClusterStatus {
  mode: "standalone" | "cluster";
  cluster_id: string;
  gov_rev: number;
  active_ticket_count: number;
  self: SelfNodeStatus;
  peers: ClusterPeerView[];
  admins: GovAdminRecord[];
}

export interface ClusterSyncSummary {
  peers_queried: number;
  catalog_rows_updated: number;
  graph_updated: boolean;
}

export type ProviderProtocol = "openai-responses" | "openai-chat" | "anthropic-messages";

export interface ProviderInfo {
  id: string;
  name: string;
  protocol: ProviderProtocol;
  base_url: string;
  has_api_key: boolean;
  archived_at: number | null;
}

export interface ModelInfo {
  id: string;
  provider_id: string;
  model_key: string;
  context_window_tokens: number | null;
  max_output_tokens: number | null;
  input_modalities: string[];
  reasoning_efforts: string[];
  cache_ttls?: string[];
  pricing: PriceBook | null;
  archived_at: number | null;
  provider_archived_at: number | null;
}

export interface CatalogModel {
  model_key: string;
  name: string;
  context_window_tokens: number | null;
  max_output_tokens: number | null;
  input_modalities: string[];
  reasoning_efforts: string[];
  cache_ttls?: string[];
  pricing: PriceBook | null;
}

export interface PresetProvider {
  id: string;
  name: string;
  protocol: ProviderProtocol;
  base_url: string;
  models: CatalogModel[];
}

export interface PresetCatalog {
  providers: PresetProvider[];
  warning: string | null;
}

export interface RemoteModel extends CatalogModel {
  exists: boolean;
  matched: boolean;
}

export interface RemoteModels {
  models: RemoteModel[];
  warning: string | null;
}

export type McpTransport = "streamable-http" | "stdio";
export type McpToolPolicy = "all" | "none" | "allowlist";
export type McpSecretAction = "keep" | "replace" | "clear";
export type McpOAuthAction = "keep" | "replace" | "disable";

export interface McpServerInfo {
  id: string;
  name: string;
  description: string;
  enabled: boolean;
  shared: boolean;
  transport: McpTransport;
  url: string | null;
  has_url_query: boolean;
  has_headers: boolean;
  has_oauth: boolean;
  command: string | null;
  arg_count: number;
  has_env: boolean;
  cwd: string | null;
  allowed_tools: string[] | null;
  timeout_ms: number;
  revision: number;
}

export interface McpFormState {
  id: string | null;
  orig: McpServerInfo | null;
  name: string;
  description: string;
  enabled: boolean;
  shared: boolean;
  transport: McpTransport;
  url: string;
  replaceUrl: boolean;
  headersAction: McpSecretAction;
  headersJson: string;
  oauthAction: McpOAuthAction;
  oauthJson: string;
  command: string;
  argsAction: McpSecretAction;
  argsText: string;
  envAction: McpSecretAction;
  envJson: string;
  cwd: string;
  toolPolicy: McpToolPolicy;
  allowedTools: string[];
  newAllowedTool: string;
  timeout_ms: number | string;
}

export interface McpProbeListSummary {
  operation: string;
  count: number;
  has_more: boolean;
}

export interface McpProbeResult {
  id: string;
  revision: number;
  ok: boolean;
  stage: string;
  elapsed_ms: number;
  protocol_version: string | null;
  lists: McpProbeListSummary[];
  error: string | null;
}

export interface McpOAuthStatusResponse {
  status: string;
}

export interface McpOAuthLoginInfo {
  authorization_url: string;
}

export interface CallsSummary {
  call_count: number;
  succeeded_count: number;
  failed_count: number;
  input_uncached_tokens: number;
  cache_read_tokens: number;
  cache_write_tokens: number;
  cache_write_1h_tokens?: number;
  output_tokens: number;
  reasoning_tokens?: number;
  cost_nano_usd: number;
  cache_saved_nano_usd?: number;
  unpriced_succeeded_count: number;
  last_input_tokens: number | null;
  total_request_bytes?: number;
  total_response_bytes?: number;
  avg_ttfb_ms?: number | null;
  avg_ttft_ms?: number | null;
  avg_duration_ms?: number | null;
  avg_net_tps?: number | null;
  retry_total?: number;
}

export interface CallRetryRecord {
  attempt: number;
  http_status?: number | null;
  reason: string;
  wait_ms: number;
}

export interface CallUpstreamInfo {
  request_id?: string | null;
  processing_ms?: number | null;
  cf_ray?: string | null;
  ratelimit?: Record<string, string>;
}

export interface CallMetrics {
  protocol?: string;
  http_version?: string;
  remote_addr?: string;
  streamed?: boolean;
  request_media_bytes?: number;
  sse_events?: number;
  output_items?: number;
  reasoning_chars?: number;
  answer_chars?: number;
  tool_args_chars?: number;
  build_ms?: number;
  upload_ms?: number;
  server_wait_ms?: number;
  first_sse_ms?: number;
  prefill_wait_ms?: number;
  first_answer_ms?: number;
  reasoning_ms?: number;
  answer_ms?: number;
  tool_gen_ms?: number;
  commit_ms?: number;
  max_chunk_gap_ms?: number;
  avg_chunk_gap_ms?: number;
  retry_total_ms?: number;
  retries?: CallRetryRecord[];
  upstream?: CallUpstreamInfo;
}

export interface LlmCallInfo {
  id: string;
  branch_id: string | null;
  model_id: string;
  origin_node_id?: string;
  reasoning_effort: string | null;
  cache_ttl?: string | null;
  input_end_position: number | null;
  started_at: number;
  finished_at: number | null;
  duration_ms?: number | null;
  status: string;
  upstream_response_id: string | null;
  http_status: number | null;
  error_summary: string | null;
  input_uncached_tokens: number | null;
  cache_read_tokens: number | null;
  cache_write_tokens: number | null;
  cache_write_1h_tokens?: number | null;
  output_tokens: number | null;
  reasoning_tokens?: number | null;
  cost_nano_usd: number | null;
  request_bytes?: number | null;
  response_bytes?: number | null;
  ttfb_ms?: number | null;
  ttft_ms?: number | null;
  retry_count?: number;
  net_tps?: number | null;
  effective_tps?: number | null;
  tx_bytes_per_sec?: number | null;
  rx_bytes_per_sec?: number | null;
  cache_hit_ratio?: number | null;
  cache_saved_nano_usd?: number | null;
  metrics?: CallMetrics | null;
  raw_usage?: unknown;
  pricing_snapshot?: unknown;
}

export interface ContentBlock {
  type?: string;
  text?: string;
  refusal?: string;
  attachment_id?: string;
  blob_hash?: string;
  filename?: string;
  mime_type?: string;
  vfs_path?: string;
  [k: string]: unknown;
}

export type HistoryPayload = {
  type?: string;
  role?: string;
  content?: string | ContentBlock[];
  name?: string;
  call_id?: string;
  arguments?: string;
  output?: string | ContentBlock[];
  summary?: Array<{ text?: string }>;
  task_id?: string;
  event?: string;
  sequence?: number;
  notify?: boolean;
  [k: string]: unknown;
};

export interface HistoryItem {
  id: string;
  kind: string;
  payload: HistoryPayload;
  target_id: string | null;
  llm_call_id: string | null;
  created_at?: number;
  origin_node_id?: string;
}

export interface ContextItem {
  position: number;
  commit_id?: string;
  kind?: string;
  item_id: string | null;
  llm_call_id: string | null;
  payload: HistoryPayload;
  created_at?: number;
  origin_node_id?: string;
}

export interface DraftItem {
  output_index: number;
  kind: string;
  name: string | null;
  call_id: string | null;
  text: string;
  reasoning: string;
  arguments: string;
}

export interface ActiveDraft {
  llm_call_id: string;
  items: DraftItem[];
}

export interface DraftStartedEvent {
  llm_call_id: string;
  output_index: number;
  kind?: string;
  name?: string | null;
  call_id?: string | null;
}

export interface DraftDeltaEvent {
  llm_call_id: string;
  output_index: number;
  field: "text" | "reasoning" | "arguments" | string;
  delta?: string;
}

export interface RetryNotice {
  attempt: number;
  reason: string;
}

export interface RunningCommand {
  id: number;
  node?: string;
  program: string;
  cwd?: string | null;
  stdout?: string;
  stderr?: string;
}

export interface TaskJsMemory {
  malloc_size: number;
  malloc_limit: number;
  memory_used_size: number;
  obj_count: number;
  str_size: number;
  atom_count: number;
}

export interface TaskHostCalls {
  fs: number;
  http: number;
  proc: number;
  mcp: number;
  mygo: number;
  io_bytes: number;
}

export interface TaskRunningMcpCall {
  id: number;
  node: string;
  server?: string | null;
  operation: string;
  tool?: string | null;
  phase: string;
  elapsed_ms: number;
}

export interface ActiveTask {
  id: string;
  label?: string;
  delivery: string;
  remaining_seconds?: number | null;
  started_at?: string;
  expires_at?: string;
  state?: string;
  completed_commands?: number;
  running_commands?: RunningCommand[];
  running_mcp_calls?: TaskRunningMcpCall[];
  io_slots_used?: number;
  io_slots_limit?: number;
  host_calls?: TaskHostCalls;
  js_memory?: TaskJsMemory;
  console?: {
    total_bytes?: number;
    truncated?: boolean;
    output?: string;
  };
}

export interface WriterStatsSnapshot {
  write_batches_total: number;
  write_ops_total: number;
  avg_batch_size: number;
  last_commit_ms: number;
  max_commit_ms: number;
  queue_depth: number;
}

export interface ActiveMcpClientView {
  branch_id: string;
  server_id: string;
  name: string;
  transport: string;
  connected: boolean;
  pid: number | null;
  idle_ms: number;
  inflight_calls: number;
  oauth_status: "disabled" | "authorized" | "pending" | "required" | string;
  oauth_expires_at: number | null;
}

export interface RuntimeSnapshot {
  node_id: string;
  version: string;
  os: string;
  arch: string;
  mode: string;
  process: {
    pid: number;
    started_at: number;
    uptime_ms: number;
    rss_bytes: number | null;
    footprint_bytes?: number | null;
    open_fds: number | null;
  };
  tokio: {
    workers: number;
    alive_tasks: number;
    global_queue_depth: number;
  };
  hlc: {
    drift_ms: number;
  };
  storage: {
    db_bytes: number;
    wal_bytes: number;
    shm_bytes: number;
    wal_ratio: number;
    page_size: number;
    page_count: number;
    freelist_count: number;
    user_version: number;
    journal_mode: string;
    rows: {
      branches: number;
      commits: number;
      items: number;
      llm_calls: number;
      attachments: number;
    };
    attachment_bytes: number;
    missing_attachments: number;
    writer: WriterStatsSnapshot;
  };
  pools: {
    active_branches: number;
    js_threads: number;
    codemode_tasks: { active: number; foreground: number; background: number; limit: number };
    io_slots: { used: number; limit: number };
    uploads: { inflight: number; limit: number; bytes_used: number; bytes_limit: number };
    sse: {
      global_subscribers: number;
      branch_subscribers: number;
      active_drafts: number;
      active_draft_bytes: number;
      remote_relays: number;
      remote_relays_limit: number;
      lagged_resyncs: number;
      relayed_dedups: number;
    };
    cluster_rpc: {
      outbound_used: number;
      outbound_limit: number;
      inbound_cap_used: number;
      inbound_cap_limit: number;
      inbound_exec_used: number;
      inbound_exec_limit: number;
    };
  };
  mcp: {
    configured: number;
    enabled: number;
    active_clients: ActiveMcpClientView[];
  };
  proxy: {
    http_proxy: string | null;
    https_proxy: string | null;
    all_proxy: string | null;
    no_proxy: string | null;
  };
}

export interface PendingCodemodeEventView {
  id: string;
  created_at: number;
  task_id: string;
  event: string;
  sequence: number;
  notify: boolean;
}

export interface KindBreakdown {
  count: number;
  payload_bytes: number;
}

export interface TopContextItemDiag {
  position: number;
  item_id: string;
  kind: string;
  payload_bytes: number;
  attachment_bytes: number;
  created_at: number;
  origin_node_id: string;
  preview: string;
}

export interface CacheBreakDiag {
  call_id: string;
  started_at: number;
  input_end_position: number | null;
  prev_input_end_position: number | null;
  prev_cache_read_tokens: number;
  input_uncached_tokens: number;
  attribution?: string;
  first_diff_position?: number;
  idle_ms?: number;
}

export interface SyncVectorEntry {
  node_id: string;
  seq: number;
}

export interface BranchDiagnostics {
  branch_id: string;
  model_id: string;
  protocol: string;
  head_commit_id: string | null;
  state_machine: {
    needs_model: boolean;
    view_token: string;
    active_subscribers: number;
    active_draft_bytes: number;
    pending_user_messages: number;
    pending_codemode_events: PendingCodemodeEventView[];
  };
  context_breakdown: {
    total_items: number;
    total_payload_bytes: number;
    total_attachment_bytes: number;
    missing_attachment_ids: string[];
    by_kind: Record<string, KindBreakdown>;
    skipped_reasoning: { count: number; payload_bytes: number };
    top_items: TopContextItemDiag[];
    cache_breaks: CacheBreakDiag[];
  };
  dag: {
    live_blocks_count: number;
    skills_count: number;
  };
  sync_vectors: SyncVectorEntry[];
}

export type MediaKind = "image" | "audio" | "video";

export interface ComposerAttachment {
  id: string;
  kind: MediaKind | "file";
  name: string;
  mime_type?: string;
  vfs_path?: string | null;
  blob_hash?: string | null;
  preview: string | null;
}

export interface ComposerPending {
  key: string;
  contentJson: string;
}

export interface ComposerNodeRef {
  id: string;
  title: string;
  kind: string;
}

export interface ComposerDraft {
  text: string;
  attachments: ComposerAttachment[];
  nodeRefs?: ComposerNodeRef[];
  version: number;
  textVersion: number;
  pending: ComposerPending | null;
  error: string;
}

export interface SubmittedComposerSnapshot {
  key: string;
  version: number;
  textVersion: number;
  attachmentIds: Set<string>;
  nodeRefIds?: Set<string>;
}

export type SystemMode = "service_user" | "service_system" | "standalone";
export type UpdatePhase =
  | "idle"
  | "checking"
  | "downloading"
  | "installing"
  | "restarting"
  | "updated"
  | "up_to_date"
  | "error";

export interface UpdateJobStatus {
  phase: UpdatePhase;
  target_version: string | null;
  message: string | null;
  error: string | null;
  updated_at: number;
}

export interface SystemInfo {
  version: string;
  release_version: string;
  target: string;
  os: string;
  arch: string;
  mode: SystemMode;
  can_update: boolean;
  can_restart: boolean;
  active_branches: number;
  update_status: UpdateJobStatus;
}

export interface ReleaseSummary {
  tag_name: string;
  version: string;
  name: string | null;
  prerelease: boolean;
  published_at: string | null;
  html_url: string | null;
  body: string;
  has_asset: boolean;
}

export interface UpdateCheck {
  current_version: string;
  channel: string;
  checked_at: number;
  update_available: boolean;
  latest: ReleaseSummary | null;
  releases: ReleaseSummary[];
}

export interface ChangelogEntry {
  version: string;
  date: string | null;
  body: string;
}

export interface ChangelogResponse {
  current_version: string;
  release_version: string;
  entries: ChangelogEntry[];
}

export interface MacBundleInfo {
  installed_as_app: boolean;
  bundle_path: string | null;
  expected_bundle_path: string | null;
  bundle_id: string;
  executable_path: string;
}

export interface MacSigningInfo {
  mode: "self_signed" | "developer_id" | "adhoc" | "unsigned";
  authority: string | null;
  persists_across_updates: boolean;
  designated_requirement: string | null;
  identity_present: boolean;
  identity_trusted: boolean;
}

export interface MacAutomationTarget {
  bundle_id: string;
  name: string;
  status: "granted" | "denied" | "not_determined" | "not_running" | "unknown";
}

export interface MacPermissionEntry {
  id: string;
  group: "core" | "optional";
  status: "granted" | "denied" | "partial" | "not_determined" | "manual" | "unknown";
  trigger_mode: "direct_dialog" | "prompt_and_settings" | "settings_only";
  needs_restart: boolean;
  settings_url: string;
  targets?: MacAutomationTarget[];
}

export interface MacPermissionsSnapshot {
  bundle: MacBundleInfo;
  signing: MacSigningInfo;
  running_mode: SystemMode;
  can_prompt_gui: boolean;
  permissions: MacPermissionEntry[];
}

export interface MacRequestPermissionsResult {
  requested: string[];
  opened_settings: string[];
  revealed_app: boolean;
  notes: string[];
  snapshot: MacPermissionsSnapshot;
}

export interface MacSetupSigningResult {
  signing: MacSigningInfo;
  restarting: boolean;
  message: string;
}
