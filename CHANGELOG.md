# Changelog

All notable changes to MyGo Harness are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [v0.1.0-rc.12] - 2026-12-04

### Added
- Collapsible process groups in WebUI Timeline for consecutive reasoning, tool calls, and background `codemode` task events (auto-expanding while live and collapsing once the assistant answer starts, with counts, tool-label previews, total duration, and failure/warning badges).

### Changed
- Moved user message hover action buttons (copy, fork), timestamp, node origin, and queued/withdrawn controls outside and below the message bubble so short bubbles stay compact and withdrawn strikethrough only affects message text.

### Fixed
- Fixed wide Markdown code blocks and tables stretching Flex containers and causing horizontal scrolling across the entire chat timeline; wide blocks now stay within the timeline width and scroll horizontally inside their own containers.

## [v0.1.0-rc.11] - 2026-12-04

### Added
- Cluster-wide HLC peer revocation and re-admission (Schema v3 idempotent migration `cluster_peer_states`): `DELETE /cluster/peers/{node_id}` replicates `revoked_ts` via `CatalogSync` to disconnect the peer cluster-wide, reject reconnects, and block PEX resurrection, while `POST /cluster/join` advances `admitted_ts` to re-admit peers cleanly.
- Explicit session watch management (`GET/PUT/DELETE /sessions/{sid}/watch`, `GET /sessions?watched=true|false`) and manual unreferenced/pruned attachment deletion (`DELETE /attachments/{id}`).
- `await task.detach(value?)` inside `codemode` scripts to detach foreground tasks on demand with an immediate payload, replacing the outer `background` tool parameter.
- Bounded 8 KiB non-blocking `stderr` ring-buffer capture (with configured `env` secret redaction) on stdio MCP servers for startup and crash diagnostics.
- Sliding ephemeral prompt-cache breakpoint on Anthropic Messages history and `prompt_cache_key` on OpenAI Responses.

### Changed
- Opened all HTTP API routes (including `/system/*`) to `node.mygo.request` so the `codemode` sandbox shares the exact same route surface as external APIs and `/openapi.json`.
- Slimmed system instructions to concise global invariants with single-source-of-truth tool schemas, and improved `codemode` JS ergonomics: `res.ok`, case-insensitive non-enumerable `res.headers.get(name)`, string/`URL` shorthands on `http.request`/`mygo.request`, `URLSearchParams` form encoding, `'utf8'`/`'utf-8'` shorthand on `fs.read`, default `'.'` on `fs.readDir`, strict option validation (`TypeError` instead of silent destructuring), and `~`/`~/` path expansion to target node `HOME`.
- Changed oversized (> 256 KiB) foreground `codemode` and `trigger_code` outputs to return `status: "output_too_large"` with a 4 KiB head+tail preview instead of discarding output, with matching WebUI badge styling.
- Replaced the fixed 30s model `request.send()` timeout with progress-aware upload idle (30s) + post-upload response-header (120s) timeouts, widened retry backoff to jittered 1s/2s/4s honoring `Retry-After` (capped at 60s), and stored redacted upstream error bodies in `llm_calls.error_summary`.
- Synced `src/openapi.json` (48 paths / 68 operations / 107 schemas) and `how-it-work/` documentation.

### Fixed
- Fixed OpenAI Responses stateless (`store: false`) replay by requesting `include: ["reasoning.encrypted_content"]`, stripping unstored server item IDs/status on replay, and unifying transient SSE error classification across all protocols.
- Fixed Anthropic `adaptive_thinking` detection for gateway/router prefixes and dot-separated versions (e.g. `anthropic/claude-opus-4.6`), and aligned attachment MIME validation with the target model protocol before committing pending inputs so unsupported formats cannot poison branches.
- Fixed `codemode` runtime liveness and edge cases: exempted `task.*` and `cluster.nodes` from global `IO_SLOTS = 32`, added a 30s continuous synchronous JS watchdog, immediate deadlocked-promise detection, and unhandled promise rejection tracking; enforced 256 KiB output preview when `task.stop_error` is set; stopped local background tasks on `PATCH /sessions/{sid} { active_head }`; fixed buffered `fs.read` on `st_size == 0` virtual files (`/proc/*`, `/sys/*`); deferred parallel `codemode_wait` until all sibling `function_call` items persist.
- Fixed remote branch switches deafening online SSE clients and resetting `view_revs`, wrapped inbound/outbound PEX and catalog cursor updates in single SQLite transactions, switched `GetItemPayloadChunk` to `sqlite3_blob`, replaced full-context JSON parsing in `missing_session_context_attachments` with an indexed `item_attachments` join, and batched `session_leaves` rebuilds on pruned sessions.
- Hardened cluster coordination: checked `presence.remote` in 1-hop `CheckOccupancy`, moved best-effort sync before acquiring the 10s `RunClaim` while protecting `committing` claims, and stopped evicting healthy pooled QUIC `exec` connections on application-level RPC timeouts.

## [v0.1.0-rc.10] - 2026-12-03

### Changed
- Added the MyGo Harness repository URL and explicit permission to quote or reproduce the public system instructions verbatim in the model system prompt.

## [v0.1.0-rc.9] - 2026-12-03

### Added
- Full-stack LLM call observability (Schema v2 idempotent migration): 9-stage latency breakdown, upload/download volume & throughput, streaming jitter (ITL), prompt cache hit ratio & savings, whitelisted upstream headers (`cf-ray`, `openai-processing-ms`, `x-request-id`, rate limits), retry history, `since`/`until` time-range filters on `/calls` and `/calls/summary`, and UUIDv7-decoded `created_at` + `origin_node_id` on history and context items.
- Cluster transport & dual-NAT telemetry on `GET /cluster`: local `iroh` `NetReport` (NATv4/v6, UDP, relay latencies, captive portal), `Endpoint::metrics()`, presence-gossiped peer NAT summaries, live QUIC path stats (`direct`/`relay`, remote/local addresses, RTT, bandwidth estimate, cwnd, MTU, packet loss, congestion), peer workload & sync stats, and HLC clock drift.
- Read-only `GET /runtime` (process RSS/FDs/uptime, Tokio metrics, SQLite WAL & single-writer batching stats, concurrency pool watermarks, SSE backpressure/dedup counters, active MCP clients, redacted proxy env) and `GET /sessions/{sid}/diagnostics` (state machine, context breakdown by kind, skipped cross-protocol reasoning, prompt cache breaks, top-10 heavy items, DAG branch LCA/ahead/behind, sync vectors).
- Live QuickJS heap memory (250ms sampling), I/O slot usage, and per-primitive host call counters on active `codemode` task snapshots.
- Progressive L1/L2/L3 observability views in WebUI across Timeline, Context Diagnostics popover, Branches divergence, Task Inspect, Usage & Cost, Cluster, and General Runtime panels.

### Changed
- Expanded `src/openapi.json` to document item payloads, task snapshots, enums, SSE events, and all new observability endpoints and schemas.

### Fixed
- Query the running service over its Unix socket for release settings before opening the exclusively locked SQLite database during `mygo update`.

## [v0.1.0-rc.8] - 2026-12-03

### Added
- Resizable desktop sidebar with persisted width, keyboard resizing, double-click reset, and Escape cancel.
- In-app software update checks, update banner, one-click update & restart controls, and release changelog viewer in WebUI.
- Host system management HTTP endpoints (`/system/info`, `/system/updates`, `/system/update`, `/system/restart`, `/system/changelog`), isolated from the `codemode` sandbox.
- Release changelog extraction in GitHub Release workflow and `releases.json` mirror metadata.

### Changed
- Merged the separate provider preset search input and select dropdown into a single searchable combobox.
- Redesigned the model advanced pricing editor with version tabs, date/time pickers, compact tier tables, weekday pills, and holiday calendar chips.
- Upgraded Settings, Lightbox, and Changelog modals to native `<dialog>` with smooth enter and exit animations and accidental-dismiss guards.
- Hid scrollbars on sidebar, composer, popovers, main timeline, and settings panes while retaining subtle scrollbars on code blocks and tables.
- Applied desktop, B-end, and mobile UI polish: CJK IME submit guard, 12px minimum font floor, dark-mode surface elevation, concentric radii, tactile button states, and iOS input zoom prevention.

### Fixed
- Fixed sidebar collapse text wrapping ("No sessions yet." wrapping line-by-line during collapse transition).
- Fixed English text overflow across settings navigation, KPI cards, provider/MCP/cluster rows, top bar metadata, and inspector headers.

## [v0.1.0-rc.7] - 2026-12-02

### Fixed
- Set SQLite busy timeout using a `PRAGMA busy_timeout` batch compatible with older system SQLite builds on macOS during `mygo update`.

## [v0.1.0-rc.6] - 2026-12-01

### Added
- `mygo webui` CLI command to open the local WebUI with automatic sign-in and stale daemon socket recovery.
- Batch `GET /calls?ids=...` endpoint to eliminate N+1 usage queries in WebUI.

### Changed
- Unified session SSE channels in `events::Hub` with cancel-safe lag recovery (`resync`).
- Simplified cluster execution plane to 1-hop direct mesh and refactored storage transactions with explicit `DbTx`.
- Consolidated WebUI application state into `appStore.ts`.

### Fixed
- Fixed WebUI OAuth status handling, stream draft cleanup, and media cache lifecycle.
- Fixed Windows uninstall, tray launcher, and service IPC lifecycle.
- Fixed MCP capabilities cache, Bearer token parsing, OAuth revocation SSRF checks, and `llm_calls` billing preservation.
- Fixed cluster conflict-branch HLC convergence and attachment cleanup on forked sessions.

## [v0.1.0-rc.5] - 2026-12-01

### Changed
- Polished WebUI design system, controls, layout, and feedback toasts.

## [v0.1.0-rc.4] - 2026-12-01

### Added
- Multi-source release fallback and static mirror publishing to `mygo.isok.dev`.

### Changed
- Unified release source configuration via `MYGO_RELEASE_SOURCE` and updated quick-start installer URL.
- Streamlined Windows system tray menu and launcher/service bootstrapping.

## [v0.1.0-rc.3] - 2026-11-30

### Fixed
- Woke the Windows tray message loop promptly after mouse callbacks.

### Changed
- Shared prebuilt WebUI and codemode assets across CI/release jobs and dropped UPX on macOS.

## [v0.1.0-rc.2] - 2026-11-30

### Added
- Windows ARM64 release target and macOS `.dmg` self-update extraction.

### Changed
- Streamlined release artifacts to 6 platform targets with `BLAKE3SUMS` and `SHA256SUMS`.

## [v0.1.0-rc.1] - 2026-11-30

### Added
- Initial public release candidate of MyGo Harness with single-binary daemon, built-in Preact WebUI, multi-protocol model providers (OpenAI Responses/Chat, Anthropic Messages), `models.dev` catalog import, visual pricing editor, QuickJS `codemode` sandbox, MCP + OAuth 2.1, P2P `iroh` clustering, native service management, and verified self-updates.
