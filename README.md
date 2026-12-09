<p align="center">
  <img src="assets/logo.svg" width="52" alt="MyGo Harness" />
</p>

<h1 align="center">MyGo Harness</h1>

<p align="center">
  Minimal, single-binary Rust AI agent harness with P2P clustering.
</p>

<p align="center">
  <a href="https://github.com/faithleysath/MyGo-Harness/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/faithleysath/MyGo-Harness/ci.yml?branch=main&label=CI" alt="CI" /></a>
  <a href="https://github.com/faithleysath/MyGo-Harness/releases"><img src="https://img.shields.io/github/v/release/faithleysath/MyGo-Harness?include_prereleases" alt="Release" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/faithleysath/MyGo-Harness" alt="MIT License" /></a>
</p>

<p align="center">
  <strong>English</strong> · <a href="README.zh-CN.md">简体中文</a> · <a href="https://github.com/faithleysath/MyGo-Harness/releases">Releases</a> · <a href="docs/adr/README.md">ADRs</a>
</p>

---

**MyGo Harness** is a self-contained Rust daemon—no Node, Python, or Docker required—shipping with an embedded Preact WebUI, interactive OpenAPI docs (`/docs`), a single-writer SQLite ledger, a QuickJS `codemode` sandbox, and a post-quantum `iroh` QUIC private cluster. Link your Mac, NAS, and cloud VPS under a 24-word Root recovery mnemonic with per-device Admin sub-keys and fine-grained ACLs (including zero-data-leakage Worker nodes), run multi-node tasks from the browser, and let background agents keep working after you close the tab.

### Quick Start

Install the prebuilt binary and start the background service on **macOS** (Apple Silicon / Intel) or **Linux** (`x86_64` / `arm64`):

```sh
curl -fsSL https://mygo.isok.dev/install.sh | sh
```

Once installed, manage everything directly with `mygo` (no need to re-run the install script):

```sh
mygo exec "summarize ./README.md"  # run a prompt from your terminal (--json, -s <sid>, --timeout)
mygo cluster status                # manage cluster join/tickets/ACL/admins over SSH (--json)
mygo webui                         # open WebUI and sign in automatically
mygo permissions                   # (macOS) one-click local signing & permissions wizard
mygo service status                # view WebUI address, Bearer token and P2P UDP port
mygo update                        # verify BLAKE3SUMS and self-update in place
mygo uninstall                     # remove the service and executable
```

On **Windows**, download `mygo-x86_64-pc-windows-msvc.zip` (or `aarch64`) from [GitHub Releases](https://github.com/faithleysath/MyGo-Harness/releases), extract it, and double-click `mygo.exe`—the built-in tray launcher installs `mygo.exe` to your user directory, adds `PATH`, starts the background service, and opens the WebUI signed in automatically.

Or try it locally without installing a service (default `127.0.0.1:26946`, OpenAPI at `/docs`):

```sh
mygo daemon               # background daemon (writes ./mygo.sqlite3 and ./mygo.log)
mygo daemon --foreground  # foreground mode, logs to stderr
```

### Highlights

- **Single Binary & Tiny Footprint**: Pure Rust (`1.100.0`, edition 2024) with an embedded ~220 KB gzipped Preact 11 WebUI (including the built-in Spatial Canvas, modern VFS file manager, and offline zero-build extension Preact SDK), interactive Scalar OpenAPI docs (`85` paths / `124` operations), and an append-only SQLite ledger with batched single-writer commits and native multi-parent context DAGs.
- **Native Multi-Parent Context Graph, Built-in Spatial Canvas & Agent Profiles**: Branch in place from any turn, merge multiple branches with primary-parent prefix preservation (zero prompt-cache busting) and common-ancestor deduplication, attach `system_block` / `content_block` / `checkpoint` nodes, and inspect or wire sessions visually in the top-level zero-3P-library **Spatial Canvas** alongside first-class **Skills & Files** (featuring a modern folder-tree file manager with drag-and-drop upload/move, multi-select, and rich media/code/Markdown preview) / **Usage & Cost** workspaces, a companion split drawer, a global `⌘K` Command Palette, and Copy-on-Create **Agent Profiles**.
- **Minimal 2-Tool `codemode` Sandbox & Progressive QuickJS Extensions (L1–L4)**: Exposes only `codemode` and `codemode_wait` to the model—even with extensions installed. Progressive QuickJS extensions expose `cluster.node(target).ext.*` modules (governed by the cluster `ext` capability ACL), zero-idle-RSS lifecycle hooks (`before_step` / `transform_context` / `on_context_overflow` / `before_settle` / `after_turn` / `on_event` / `on_cron`) with fail-open circuit breaking, dual-track storage (local FTS5 SQLite `ext.db` + CRDT `ext.kv`), `pin_node`-anchored managed child processes, full-stack `/ext/{id}/api|ui` with offline Preact 11 SDK + sandboxed `<iframe>` RPC + `?safe=1` safe mode, PQ `gov_events` (`ExtApprove`/`ExtRevoke`) + BLAKE3 tamper fail-closed trust, and anti-privilege-escalation **Creator Mode** (`403` hard block against sandbox self-approval). Ships with 4 built-in forkable JS dogfood extensions (`compaction`, `node-awareness`, `graceful-migration`, `creator-mode`).
- **Post-Quantum Private P2P Cluster, Remote WebUI Proxy & Fine-Grained ACL**: Runs standalone by default (`UDP 26947` bound lazily on cluster init/join) over dual-stack `iroh` QUIC with `aws-lc-rs` (`X25519MLKEM768` TLS 1.3), pure PQ `ML-DSA-65` node identities (`nod_...`), a 24-word BIP-39 Root key (`SLH-DSA-SHA2-128s`, never stored on disk), unlimited independent passphrase-sealed Admin sub-keys (`Argon2id + ChaCha20-Poly1305`), single-use enrollment tickets & offline grants, an append-only signed governance log (`gov_events`), and primitive-level ACL presets (`Admin` / `Member` / `Worker` / `Observer` + local `--cap-deny` / `--worker-mode` ceilings) so temporary `Worker` nodes expose remote `fs`/`proc`/`http`/`mcp` capabilities while receiving zero sessions or API keys and never blocking primary nodes. Supports DDNS `_mygo._udp.<domain>` SRV + `A/AAAA`, peer-assisted STUN, 1-hop peer-relay holepunching, conflict-free semilattice CRDT sync, 0-RTT local sends, and single-hop remote node WebUI perspective switching (`/nodes/{node_id}/`, serving each target node's own matching WebUI & APIs over QUIC without SSH port forwarding).
- **Multi-Protocol Models & Visual Pricing**: Native **OpenAI Responses** (with `strict: true` tool schemas), **OpenAI Chat Completions**, and **Anthropic Messages** (with 5m/1h prompt cache TTLs, 3-breakpoint sliding cache, and `cache_write_1h` billing); online provider presets and pricing via [`models.dev`](https://models.dev/), one-click remote `/models` discovery, visual PriceBook editing, and exact integer nano-USD billing.
- **MCP & OAuth 2.1**: Supports both `stdio` (guarded by a POSIX pipe crash lifeline / Windows `JobObject`) and `streamable-http` MCP servers with OAuth 2.1, scoped per-node or shared across the cluster.
- **Unified Cross-Platform CLI**: Consistent `exec`, `cluster`, `webui`, `daemon`, `install`, `uninstall`, `service`, and `update` commands across macOS, Linux, and Windows (`--system` on Linux/macOS, `--channel stable|prerelease`, `--source`), including full headless SSH cluster management (`mygo cluster init|ticket|join|acl|admin|root` with hidden TTY secret prompts and pure bare-token stdout piping), plus macOS `MyGo Harness.app` bundling, local self-signing, and one-click `mygo permissions` (and matching WebUI Settings panel) for unattended runs.

### Architecture Decisions

Core low-level architecture decisions live in [**docs/adr/README.md**](docs/adr/README.md).

### License

[MIT](LICENSE)
