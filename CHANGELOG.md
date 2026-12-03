# Changelog

All notable changes to MyGo Harness are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
