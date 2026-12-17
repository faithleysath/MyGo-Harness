# Changelog

All notable changes to MyGo Harness are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [v0.3.0-rc.1] - 2026-12-17

### Breaking Changes
- **Rebuild local data before upgrading**: SQLite schema **3 → 28** is incompatible with v0.2.1. Stop the daemon and back up the entire data directory on each device, including the database and blobs. Start with a fresh data directory and recreate the data you need. There is no in-place migration.
- **Upgrade all cluster nodes together**: cluster wire protocol **5 → 35** does not support mixed versions. Recreate the cluster and admit devices with offline grants. Existing identities, tickets and governance records cannot be reused.
- **Update API clients**: conversations now use `/branches` and `/messages` instead of `/sessions`. Use `/runs` for execution records and `/uploads` for staged files in place of `/calls` and `/attachments`.

### Added
- **Versioned workspace**: browse files by path or stable entry ID, import files from a node, compare revision heads and merge conflicting text edits. Create snapshots, restore them or fork them into a new destination.
- **Directory canvases**: arrange files and conversation branches side by side, connect placements with links and comment on entries.
- **Workspace skills**: discover skills and manage their directories and files through the WebUI and `/skills` API.
- **Branch history and recovery**: inspect the ordered messages in a branch, import a prefix from another branch and review individual run attempts and diagnostics.

### Changed
- **Conversation inputs** are compiled from the live branch at run time. Messages are immutable, and each branch has its own inbox, tasks and event stream.
- **Cluster trust and sync** now use Ed25519 device identities, an encrypted Owner vault and independently signed membership entries. Devices reconcile offline changes when they reconnect. Shared MCP OAuth refresh credentials stay on the device where you signed in.
- **Storage and networking**: peers transfer blobs by content hash and track references locally. Cluster connectivity uses native iroh discovery, local mDNS and configurable trusted relays.
- **Build layout**: split the Rust application into a Cargo workspace while retaining a single `mygo` executable.

### Fixed
- Protect unsaved edits during file and branch navigation, reject stale file identities and recover branch input after synchronization.
- Recheck branch occupancy on resume and discard stale presence information after a peer reconnects.
- Ignore late task timers and duplicate completions. Count reported model usage even when an HTTP or streaming request ends in an error.

### Removed
- Removed online join tickets, Root/Admin governance commands, standalone Workers and per-node custom ACLs. Offline grants are now the only admission method.
- Removed built-in pricing, the models.dev catalog and provider presets. Usage reports track tokens without estimating cost.
- Removed the embedded changelog and `/system/changelog`. Release notes are available on GitHub.

## [v0.2.1] - 2026-12-05

### Changed
- **Up to 8× lower local send & session start latency in multi-node clusters**:
  - Removed redundant unconditional `CatalogSync` + `SessionSync` + `CheckOccupancy` round trips on `POST /sessions/{sid}/messages` and `PATCH /sessions/{sid}` (metadata updates) by trusting the live `PresenceSync` whiteboard and using 0-RTT on-demand checks for clean hot sessions (`resolve_session_writer`), while retaining strict occupancy probes + vector freshness checks on `withdraw` and branch switches.
  - Replaced unconditional pre-claim `sync_session_best_effort` in `acquire_connected_gate` (`PUT /sessions/{sid}/run` and delete gates) with `sync_session_on_demand` (with automatic catalog-sync retry on missing model/provider), relying on `CheckOccupancy`'s built-in `peer_ahead_of_local` verification.
  - Moved post-start ordered `PresenceSync -> ReleaseClaim` notifications off the `PUT /sessions/{sid}/run` HTTP response critical path (while releasing local claims synchronously) and parallelized `pull_catalog_peers` + `pull_session_peers` via `tokio::join!` when catch-up sync is needed.

## [v0.2.0] - 2026-12-05

This stable minor release consolidates all changes from `v0.1.1-rc.1` through `v0.1.1-rc.5` together with the redesigned Cluster WebUI, headless `mygo cluster` CLI, and single-hop remote node WebUI & API perspective proxy.

### Added
- **Single-hop remote node WebUI & API perspective proxy (`/nodes/{node_id}/` & `/nodes/{node_id}/api/{*rest}`)**:
  - Browse and manage any online cluster peer whose dual-sided ACL permits `mygo_api` directly from the local host node's WebUI—serving the target node's own embedded `app.js` / `app.css` (gzip + ETag `304` passthrough) so frontend and backend versions always stay in exact lockstep with zero wire/ALPN protocol bump.
  - Streams REST, 50 MiB attachments, and live SSE (`/events`, `/sessions/{sid}/events`) over the authenticated post-quantum QUIC `cap` plane; mounts `/nodes/{node_id}/api/*` strictly on the outer authenticated router (never on `internal_router`) to structurally forbid `A -> B -> C` multi-hop chaining, blocks `/cluster/root/*`, `/_runtime`, and self-proxying, strips `Authorization`/`Cookie`, and remaps upstream `401` to `502`.
  - Added `can_proxy_api` to `GET /cluster` (`ClusterPeerView`), sidebar top node-perspective switcher (with new-tab support), "Open WebUI ↗" shortcut on Cluster peer cards, persistent top remote-view banner with offline/denied detection and one-click return, per-node `localStorage` isolation, and Composer host/view node disambiguation.
- **Headless `mygo cluster` CLI subcommand suite**:
  - Added full terminal cluster management for SSH/headless servers (`status`, `self`, `identity`, `init`, `join`, `leave`, `sync`, `ticket`, `grant`, `acl`, `revoke`, `admin list`, `admin prepare`, `root grant-admin`, `root revoke-admin`, `root override`) reusing local Unix Socket / Windows Named Pipe / `--system` / `--url`+`--token` discovery and `--json`.
  - Zero new crates: hidden no-echo TTY prompts (`rustix::termios` on Unix, Console API on Windows) with `Zeroizing`, stdin automation (`--passphrase-stdin` / `--mnemonic-stdin`), pure bare-token `stdout` for piping, human duration parsing (`10m`, `24h`, `7d`, `never`), and device-name / label / unique-prefix resolution.
- **Redesigned Cluster WebUI (`Settings -> Cluster`)**:
  - Simplified cluster onboarding and daily management with plain-language copy, hover `?` tooltips, 3 directional custom ACL groups (inbound tools, synced data, outbound cluster capabilities), targeted API-bypass and runner-dependency warnings, and role-baseline preservation when switching to custom permissions.
- **Full-stack post-quantum cluster governance & non-equal 4-plane ACL (from `v0.1.1-rc.5`)**:
  - Unified `aws-lc-rs` with `X25519MLKEM768` TLS 1.3 + decoupled `ML-DSA-65` node identities (`nod_...`) + 24-word BIP-39 Root key (`SLH-DSA-SHA2-128s`, never stored on disk) + password-locked `ML-DSA-65` Admin vaults (`Argon2id + ChaCha20-Poly1305`).
  - Deterministic two-pass signed governance log (`gov_events`), single-use tickets (`mygo-ticket-v1:...`), offline grants (`mygo-grant-v1:...`), `Admin`/`Member`/`Worker`/`Observer`/`Custom` ACL presets with optional expiry leases, zero-data-leak `Worker` isolation, and local daemon `--cap-deny` / `--worker-mode` hard ceilings.
- **Cluster networking resilience & NAT traversal (from `v0.1.1-rc.4`)**:
  - Dual-stack fixed default P2P port (`UDP 26947`), repeatable `--cluster-public-addr`, zero-new-crate 1-hop `peer_relay` transport fallback, 4-tier public IP self-healing (Peer-STUN + lazy RFC 5389 STUN), per-node DDNS `domain` (RFC 2782 SRV + dual-stack A/AAAA), automatic newcomer name disambiguation on join, and Linux `ufw`/`firewalld` `26947/udp` setup in `scripts/install.sh`.
- **macOS `MyGo Harness.app` bundle, local self-signing & permissions wizard (from `v0.1.1-rc.1..rc.3`)**:
  - Headless `~/Applications/MyGo Harness.app` packaging with native squircle icon, persistent `MyGo Local Signing` across updates, `mygo permissions` CLI & WebUI TCC wizard, macOS `phys_footprint` memory telemetry, structured `http.request` error codes with sanitized cause chains, and stream-indexed `models.dev` cache with idle eviction.

### Changed
- **Breaking from `v0.1.0` — Schema v3 & Wire v5 (`PRAGMA user_version = 3`, `CLUSTER_WIRE_VERSION = 5`)**: Replaced shared `cluster_secret` and `cluster_peer_states` with standalone-by-default startup and post-quantum Root/Admin governance tables. Existing `v0.1.0` databases must start fresh; `v0.1.1-rc.5` databases upgrade in place with zero migration required.
- Updated `src/openapi.json` to `0.2.0` (including `ClusterPeerView.can_proxy_api` and `/nodes/{node_id}/api/{path}`).

## [v0.1.1-rc.5] - 2026-12-05

### Added
- **Full-stack post-quantum cluster security (`X25519MLKEM768` + `SLH-DSA-SHA2-128s` + `ML-DSA-65`)**:
  - Switched `iroh`, `rustls`, and `reqwest` from `ring` to a unified `aws-lc-rs` provider with `prefer-post-quantum` (`X25519MLKEM768` TLS 1.3 key exchange) and native assembly `ML-DSA-65` (`src/cluster/crypto.rs`).
  - Decoupled cluster identity from `iroh` Ed25519 transport IDs: each node persists an independent `ML-DSA-65` keypair whose 256-bit BLAKE3 digest forms its PQ `node_id` (`nod_...`), cryptographically bound to `iroh_endpoint_id` in governance events and mutual PQ handshakes.
  - Added a wallet-style two-tier sovereignty model: `POST /cluster/init` generates a 24-word BIP-39 Root recovery mnemonic deterministically deriving `SLH-DSA-SHA2-128s` (never stored on disk, returned once with `Cache-Control: no-store`); unlimited Admin nodes each generate an independent local `ML-DSA-65` sub-key sealed in `local_admin_vault` with `Argon2id (64 MiB, t=3, p=1) + ChaCha20-Poly1305` (zero plaintext in daemon RAM, unlocked per operation in `spawn_blocking` and immediately `zeroize`d).
- **Signed governance log (`gov_events`), single-use enrollment tickets & offline grants**:
  - Added deterministic two-pass governance replay (`src/cluster/gov.rs`) with `root_epoch` dominance (immune to tampered future HLC timestamps), `RevokeAdmin { valid_through_seq }` history truncation, Admin mutual-non-revocation protection, automatic read-scope expansion backfill (`peer_catalog_cursors` reset), and top-priority `GovSync` gossip on `mygo/cluster/1`.
  - Added single-use online enrollment tickets (`POST /cluster/tickets` → `mygo-ticket-v1:...`, RAM-only ephemeral enrollment key bound by `EnrollmentAuth` to one `ticket_id`, exact ACL, and expiry) and offline grants (`GET /cluster/identity` + `POST /cluster/grants` → `mygo-grant-v1:...`), plus `PATCH /cluster/nodes/{node_id}/acl`, `DELETE /cluster/nodes/{node_id}`, `POST /cluster/admin/prepare`, and `POST /cluster/root/{grant-admin,revoke-admin,override-node}`.
- **Non-equal four-plane primitive ACL & local daemon ceilings (`--cap-deny`, `--worker-mode`)**:
  - Introduced `Admin`, `Member`, `Worker`, `Observer`, and `Custom` ACL presets with optional `expires_at` leases across `data` (`catalog`/`secrets`/`sessions` read/write), `exec` (`control`/`run`), `cap` (bidirectional selectors + `fs`/`http`/`proc`/`mcp`/`mygo_api`), and `allow_relay`.
  - `Worker` nodes receive zero synced sessions, zero LLM providers/API keys, and zero shared MCP secrets, cannot invoke remote capabilities or control primary sessions (`EACCES` / `403`), cannot poison CRDT tables (bidirectional sender + `origin_node_id` write checks), and never block `Admin`/`Member` session runs or deletes when offline (`online_exec_run_peers`).
  - Added `mygo daemon --cap-deny <LIST>` and `--worker-mode` hard local ceilings intersected with governance ACLs, updated WebUI (`Settings -> Cluster` governance/ACL/Root recovery panels, `exec.run` runner picker filtering, live `cluster.updated` SSE refresh) and `src/openapi.json` (59 paths / 78 operations).
- Added [ADR-0018](docs/adr/0018-pq-root-admin-governance-and-acl-cluster.md) and updated [ADR-0014](docs/adr/0014-on-demand-quic-four-alpn-planes-and-split-wire-encoding.md), [ADR-0016](docs/adr/0016-slim-release-toolchain-and-compiler-optimization-boundaries.md), `README.md`, `README.zh-CN.md`, and `how-it-work/`.

### Changed
- **Breaking Schema v3 & Wire v5 (`PRAGMA user_version = 3`, `CLUSTER_WIRE_VERSION = 5`)**: Replaced shared `cluster_secret` and `cluster_peer_states` with standalone-by-default startup, PQ identity/governance tables, and leading-version `postcard` `AuthMsg` handshakes with mutual `ML-DSA-65` challenge-response signatures and cold-start `admission_proof` (existing pre-v3 databases must start fresh; Linux CI/Release now installs `cmake` for `aws-lc-sys`).
- **Removed legacy cluster endpoints**: Replaced `POST /cluster/invite` and `DELETE /cluster/peers/{node_id}` with `POST /cluster/tickets`, `POST /cluster/grants`, and `DELETE /cluster/nodes/{node_id}`.

## [v0.1.1-rc.4] - 2026-12-05

### Added
- **Dual-stack fixed default P2P port (`UDP 26947`) & explicit public address override**: Cluster endpoints now bind `0.0.0.0:26947` alongside optional `[::]:26947` (auto-incrementing across `26947..26996` on port collision before falling back to an OS ephemeral dual-stack port) while preserving standalone lazy-standby (`0` UDP sockets until joining or inviting); added the repeatable `--cluster-public-addr <IP:PORT>` CLI flag for static EIP/port-forwarded deployments.
- **Zero-new-crate 1-hop peer-relay & holepunching fallback**: Implemented `PeerRelayTransport` (`src/cluster/relay.rs`) over `iroh` `CustomTransport` to multiplex strictly 1-hop encrypted QUIC datagrams across existing authenticated `CLUSTER_ALPN` connections (`direct_peers` PEX advertisements), paired with a 3-tier `ClusterPathSelector` (Direct IPv6/IPv4 > `iroh` official relay > 1-hop `peer_relay`) so NATted peers sharing a reachable cluster peer stay connected even if public `iroh` relays are unreachable.
- **4-tier public IP self-healing & Schema v2 migration**: Added idempotent forward migration `migrations/0002_cluster_domain_and_public_addrs.sql` (`PRAGMA user_version = 2`, adding `local_node.domain`, `local_node.last_public_addrs`, and `cluster_peers.domain`); combines explicit `--cluster-public-addr`, mutually-authenticated Peer-STUN `observed_addr` exchange, a lazy zero-dependency RFC 5389 STUN fallback (`src/cluster/stun.rs`), synchronous boot restoration of matching-port `last_public_addrs`, and cached global-IP preservation for 1:1 NAT cloud VPS nodes.
- **Per-node DDNS `domain` with RFC 2782 SRV + dual-stack A/AAAA resolution**: Nodes can configure an optional domain (editable in WebUI `Settings -> Cluster`, replicated via `meta_seq`, and embedded in invites, including domain-only invites); `src/cluster/dns.rs` resolves `_mygo._udp.<domain>` SRV records (priority/weight sorted) plus dual-stack A/AAAA records, falling back to previously known peer ports and default `26947` with 60 s bounded caching invalidated immediately on dial failure.
- **P2P port visibility & Linux firewall setup**: Surfaced live `p2p_port`, `default_p2p_port`, `domain`, `bound_addrs`, `public_addrs`, and `peer_relay` paths across `mygo service status`, `GET /cluster`, `src/openapi.json`, and WebUI (`Settings -> Cluster`); `scripts/install.sh` now automatically opens `26947/udp` in active Linux `ufw`/`firewalld` firewalls when run as root (opt-out via `MYGO_NO_FIREWALL=1`) and prints exact non-root `sudo` and cloud security group hints.

### Changed
- **Automatic newcomer name disambiguation on cluster join (`CLUSTER_WIRE_VERSION = 4`, breaking wire bump)**: `mygo/join/1` `AuthMsg::Admission` now transmits occupied cluster names (nodes, active providers, and shared MCP servers) so joining newcomers automatically suffix colliding node names (`-2`, `-3`, …) and colliding provider/MCP names (` (<node_name>)`, including local-only MCPs while skipping self-IDs on rejoin) without mutating existing cluster members; bumped `CLUSTER_WIRE_VERSION` from `3` to `4` (existing cluster nodes should upgrade together).
- Updated [ADR-0014](docs/adr/0014-on-demand-quic-four-alpn-planes-and-split-wire-encoding.md), `README.md`, `README.zh-CN.md`, and `how-it-work/08-cluster-sync-and-execution.md` to document wire v4 join disambiguation, fixed dual-stack `UDP 26947`, DDNS SRV/AAAA, public IP self-healing, and 1-hop peer-relay fallback.

## [v0.1.1-rc.3] - 2026-12-05

### Added
- **macOS physical footprint telemetry (`process.footprint_bytes`)**: Switched macOS process telemetry to a single `TASK_VM_INFO` (rev1) Mach call to report `phys_footprint` (matching macOS Activity Monitor) alongside `resident_size` in `GET /runtime` (omitted on Linux/Windows) and updated `src/openapi.json` and the WebUI Runtime Panel (`Settings -> General`) to display `Mem <footprint> (RSS <rss>)` on macOS.

### Changed
- **Stream-indexed `models.dev` cache & idle auto-eviction**: Eliminated duplicate in-memory storage of parsed `PresetModel` structs in `catalog::Directory` by streaming providers into a single compact `Bytes` buffer with a lightweight provider offset index (~80 entries) and decoding a single provider slice on demand during `GET /providers/{id}/remote-models`, cutting live retained heap objects by >90%; added a background `catalog::reap_idle` task (60 s sweep, 10 min idle / 6 h TTL) that drops the buffer and runs `heap::trim()` so the ~2.8 MiB `mmap` allocation returns directly to the OS when idle.

## [v0.1.1-rc.2] - 2026-12-05

### Changed
- **macOS `MyGo Harness.app` naming, native icon & double-click launcher**: Renamed the macOS app bundle from `MyGo.app` to `~/Applications/MyGo Harness.app` (`CFBundleName = MyGo Harness`), embedded an optimized 30 KiB native macOS squircle icon (`Contents/Resources/AppIcon.icns`, macOS-only) with `lsregister -f` cache refresh, and updated LaunchServices launches so double-clicking `MyGo Harness.app` in Finder/Spotlight (or clicking "Quit & Reopen" in System Settings) ensures the user background service is running and opens the signed-in WebUI automatically.

## [v0.1.1-rc.1] - 2026-12-05

### Added
- **macOS minimal `MyGo.app` bundle & local self-signing**: On macOS, `mygo install` (including `install.sh`) now packages the binary into a headless `~/Applications/MyGo.app` (`LSUIElement=true`, `CFBundleIdentifier=io.mygo.daemon`, privacy usage descriptions), symlinks `~/.local/bin/mygo` for seamless CLI usage, binds `AssociatedBundleIdentifiers` in the `launchd` plist, and automatically initializes/reuses a local `MyGo Local Signing` Code Signing certificate in the login keychain so granted macOS permissions survive `mygo update` upgrades (using APFS `RENAME_SWAP` atomic bundle replacement and strict signature preservation).
- **One-click macOS permissions wizard (CLI & WebUI)**: Added `mygo permissions` (`status`, `request`, `sign`, or no-arg interactive wizard) and the macOS Permissions panel in WebUI (`Settings -> General`), backed by daemon-side `dlopen` TCC APIs (`/system/permissions`, `/system/permissions/request`, `/system/permissions/open-settings`, `/system/permissions/setup-signing`) with bounded/deduplicated Automation probing, Finder `MyGo.app` reveal, and automatic recovery when clicking "Quit & Reopen" in macOS System Settings.
- Added [ADR-0017](docs/adr/0017-macos-app-bundle-local-signing-and-permissions.md) documenting the macOS `.app` bundle, local self-signing, and daemon-proxied TCC architecture.

## [v0.1.0] - 2026-12-05

### Added
- `GET /attachments` paginated listing endpoint with `unreferenced=true` filtering and `local_present` / `referenced` metadata, backed by content-addressed `attachment_blobs` deduplication.
- Windows process telemetry (`rss_bytes` via `K32GetProcessMemoryInfo` and `open_fds` via `GetProcessHandleCount`) in `GET /runtime`, completing three-platform runtime observability parity.
- Static MSVC CRT linking (`+crt-static`) for Windows release targets with an automated PE32/PE32+ import-table gate in `scripts/release.py` to ensure zero `VCRUNTIME140.dll` dependency.
- Curated 16 Architecture Decision Records (`docs/adr/`) and an isolated, zero-dependency end-to-end black-box benchmark suite (`scripts/bench/`).

### Changed
- **Final Schema v1 reset (breaking from `rc.*`)**: Consolidated SQLite schema to `PRAGMA user_version = 1` with `WAL + synchronous=NORMAL`, content-addressed `attachment_blobs`, persistent HLC monotonic floor, `unattached_items`, and targeted hot-path indexes (existing `rc.*` databases must start fresh).
- **Change-driven cluster sync & binary wire v3 (breaking from `rc.*`)**: Replaced manual session watching with a bounded persisted hot set (`sync_hot_sessions`, max 64) and incremental `CatalogSync` cursors; switched `mygo/cluster/1` RPC framing to `postcard` (`CLUSTER_WIRE_VERSION = 3`) with raw inline UTF-8 payloads, unified 2 MiB chunking, handshake `wire_version` enforcement, and shared per-session remote SSE relays.
- **Full-stack performance & slim Nightly builds**: Optimized SQLite query plans and prepared-statement caching, segmented `WireMemo`, pre-framed SSE fan-out, lazy QuickJS bytecode precompilation, native `encodeInto`, unified `rustls` (ring) TLS while dropping `portmapper`, hot-codec `opt-level=3`, and Nightly `-Z build-std` with `immediate-abort` and stripped panic locations.
- **Deterministic native archive distribution (breaking from `rc.13` self-update)**: Removed UPX across all platforms; releases now ship native binaries in `.tar.gz` (Linux), `.dmg` (macOS), and `.zip` (Windows) with `BLAKE3SUMS` and `SHA256SUMS` (upgrade from `rc.*` via `install.sh` or the new platform archive).

### Removed
- Removed `GET/PUT/DELETE /sessions/{sid}/watch` and the `watched` query filter on `GET /sessions` (superseded by change-driven sync and on-demand fetch).

## [v0.1.0-rc.13] - 2026-12-04

### Added
- `mygo exec` thin CLI client for running prompts or attaching to existing sessions from the terminal (`-s/--session`, `-m/--model`, `--reasoning`, `--cache-ttl`, `--title`, `--node`, `--timeout`, `--json` NDJSON streaming, piped `stdin`, auto-discovery of local user/system daemons or `--url`/`--token`, standard exit codes `0`/`1`/`2`/`124`/`130`/`143`, and graceful soft-pause on timeout or signals).
- Schema v4 idempotent migration (`migrations/0004_anthropic_cache_ttl.sql`) with Anthropic `5m`/`1h` prompt cache TTL selection (`cache_ttls` on models, `cache_ttl` on sessions and calls), a 3rd sliding cache breakpoint at the previous call's `input_end_position`, and separate `cache_write_1h` billing and telemetry across API and WebUI.
- Prompt cache break attribution (`cache_diff` via per-position FNV-1a hashes) recorded in `llm_calls.metrics` and surfaced in `GET /sessions/{sid}/diagnostics` and the WebUI Context Diagnostics popover to distinguish config/branch changes from upstream TTL expiration.
- History-derived anti-loop guard (`recent_tool_streak`) that injects a `harness_notice` on the 3rd and 5th consecutive identical-tool or all-error steps without mutating history, and automatically pauses the session on the 8th consecutive step.
- Cross-platform crash lifeline for `proc.exec` and stdio MCP subprocesses (shared `O_CLOEXEC` POSIX pipe + watcher process group on Unix; `JobObject` on Windows) along with non-interactive process env hygiene (`GIT_TERMINAL_PROMPT=0`, `GCM_INTERACTIVE=Never`, `SSH_ASKPASS_REQUIRE=never`, stripping internal `MYGO_*` markers).
- Incremental `WireMemo` LRU prefix encoder (bounded at 64 sessions / 16 MiB total / 2 MiB per session) and per-step `CachedBody` reuse across transient retries to avoid redundant SQLite reads and JSON serialization on long text loops.
- Daemon RSS memory hygiene: macOS zero-dependency `Direct` global allocator (`mmap`/`munmap` for `>= 32 KiB` allocations) and a short-lived dedicated parsing thread + `malloc_trim(0)` on Linux glibc for `models.dev` catalog imports.

### Changed
- Enabled `strict: true` tool schemas on OpenAI Responses (keeping `strict: false` on OpenAI Chat for gateway compatibility) and tagged stored reasoning blocks with `provider_id` and `model_key` so cross-model/cross-provider reasoning signatures are safely skipped on replay.
- Hardened upstream retry and error handling: honor `x-should-retry`, stop immediately on zero-quota `429` responses, parse `Retry-After` numeric/epoch/RFC 2822/Go-duration and `x-ratelimit-reset-*` headers, capture sanitized 8 KiB bodies on non-SSE 2xx responses, and distinguish Anthropic `model_context_window_exceeded`.
- Updated `README.md`, `README.zh-CN.md`, and `how-it-work/` documentation for Schema v4, 1h cache TTL & `cache_diff`, protocol/anti-loop guards, `WireMemo`, process lifelines, RSS hygiene, `mygo exec`, and WebUI token persistence.

### Fixed
- Fixed WebUI losing authentication on page reload after opening via `mygo webui`: `#token=...` is now persisted to `localStorage` once `GET /cluster` succeeds (falling back to memory when storage is unavailable), without letting invalid hash tokens overwrite existing stored tokens, and clearing rejected stale tokens on `401`.
- Fixed output-limit truncation mid-tool-call (Chat `length`, Anthropic `max_tokens`, Responses `response.incomplete`) by wrapping partial arguments into a valid `function_call` paired with a synthetic error `function_call_output` so the model can recover instead of pausing the session, and added upfront batch `call_id` validation before dispatching tool calls.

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
