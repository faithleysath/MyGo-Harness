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
  <a href="how-it-work/README.md"><img src="https://img.shields.io/badge/architecture-9%20chapters-4d6bfe" alt="Architecture" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/faithleysath/MyGo-Harness" alt="MIT License" /></a>
</p>

<p align="center">
  <strong>English</strong> · <a href="README.zh-CN.md">简体中文</a> · <a href="https://github.com/faithleysath/MyGo-Harness/releases">Releases</a> · <a href="how-it-work/README.md">Architecture</a>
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

- **Single Binary & Tiny Footprint**: Pure Rust (`1.100.0`, edition 2024) with an embedded ~112 KB gzipped Preact WebUI, interactive Scalar OpenAPI docs, and an append-only SQLite ledger with batched single-writer commits and branching context DAGs.
- **Minimal 2-Tool `codemode` Sandbox**: Exposes only `codemode` and `codemode_wait` to the model. Inside QuickJS (`rquickjs`), scripts compose `fs`, `http`, `proc.exec`, `mcp`, and `mygo.request` across nodes—including direct cross-node streaming—and return only distilled results.
- **Post-Quantum Private P2P Cluster, Remote WebUI Proxy & Fine-Grained ACL**: Runs standalone by default (`UDP 26947` bound lazily on cluster init/join) over dual-stack `iroh` QUIC with `aws-lc-rs` (`X25519MLKEM768` TLS 1.3), pure PQ `ML-DSA-65` node identities (`nod_...`), a 24-word BIP-39 Root key (`SLH-DSA-SHA2-128s`, never stored on disk), unlimited independent passphrase-sealed Admin sub-keys (`Argon2id + ChaCha20-Poly1305`), single-use enrollment tickets & offline grants, an append-only signed governance log (`gov_events`), and primitive-level ACL presets (`Admin` / `Member` / `Worker` / `Observer` + local `--cap-deny` / `--worker-mode` ceilings) so temporary `Worker` nodes expose remote `fs`/`proc`/`http`/`mcp` capabilities while receiving zero sessions or API keys and never blocking primary nodes. Supports DDNS `_mygo._udp.<domain>` SRV + `A/AAAA`, peer-assisted STUN, 1-hop peer-relay holepunching, conflict-free semilattice CRDT sync, 0-RTT local sends, and single-hop remote node WebUI perspective switching (`/nodes/{node_id}/`, serving each target node's own matching WebUI & APIs over QUIC without SSH port forwarding).
- **Multi-Protocol Models & Visual Pricing**: Native **OpenAI Responses** (with `strict: true` tool schemas), **OpenAI Chat Completions**, and **Anthropic Messages** (with 5m/1h prompt cache TTLs, 3-breakpoint sliding cache, and `cache_write_1h` billing); online provider presets and pricing via [`models.dev`](https://models.dev/), one-click remote `/models` discovery, visual PriceBook editing, and exact integer nano-USD billing.
- **MCP & OAuth 2.1**: Supports both `stdio` (guarded by a POSIX pipe crash lifeline / Windows `JobObject`) and `streamable-http` MCP servers with OAuth 2.1, scoped per-node or shared across the cluster.
- **Unified Cross-Platform CLI**: Consistent `exec`, `cluster`, `webui`, `daemon`, `install`, `uninstall`, `service`, and `update` commands across macOS, Linux, and Windows (`--system` on Linux/macOS, `--channel stable|prerelease`, `--source`), including full headless SSH cluster management (`mygo cluster init|ticket|join|acl|admin|root` with hidden TTY secret prompts and pure bare-token stdout piping), plus macOS `MyGo Harness.app` bundling, local self-signing, and one-click `mygo permissions` (and matching WebUI Settings panel) for unattended runs.

### Architecture & Documentation

Read the 9-chapter deep dive in [**How MyGo Harness Works**](how-it-work/README.md) (Chinese):

1. [Core Abstractions & Agent Loop](how-it-work/01-agent-loop.md) · [Storage, Batching & Streaming](how-it-work/02-storage-and-concurrency.md) · [Catalog, Media & Billing](how-it-work/03-catalog-media-and-billing.md)
2. [Codemode Sandbox](how-it-work/04-codemode-sandbox.md) · [Codemode Lifecycle & Wait](how-it-work/05-codemode-lifecycle.md) · [MCP & OAuth 2.1](how-it-work/06-mcp-and-oauth.md)
3. [Realtime Streams, API & WebUI](how-it-work/07-realtime-api-and-webui.md) · [P2P Cluster Sync & Execution](how-it-work/08-cluster-sync-and-execution.md) · [Deployment & Slim Releases](how-it-work/09-deployment-testing-and-tooling.md)

### License

[MIT](LICENSE)
