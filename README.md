<div align="center">
  <img src="assets/logo.svg" alt="MyGO Harness Logo" width="84" height="84" />
  <h1>MyGO Harness</h1>
  <p>
    <strong>A minimal, single-binary Rust AI agent harness with an embedded WebUI, QuickJS codemode sandbox, and zero-config P2P multi-node clustering.</strong>
  </p>
  <p>
    <a href="https://github.com/faithleysath/mygo-harness/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/faithleysath/mygo-harness/ci.yml?branch=main&style=flat&label=CI" alt="CI" /></a>
    <a href="https://github.com/faithleysath/mygo-harness/releases"><img src="https://img.shields.io/github/v/release/faithleysath/mygo-harness?include_prereleases&style=flat&color=4d6bfe" alt="Release" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue?style=flat" alt="License" /></a>
    <img src="https://img.shields.io/badge/rust-1.100.0-orange?style=flat&logo=rust&logoColor=white" alt="Rust 1.100.0" />
    <img src="https://img.shields.io/badge/platform-macOS%20%7C%20Linux%20%7C%20Windows-lightgrey?style=flat" alt="Platforms" />
  </p>
  <p>
    <strong>English</strong> · <a href="README.zh-CN.md">简体中文</a>
    &nbsp;&nbsp;|&nbsp;&nbsp;
    <a href="#quick-start">Quick Start</a> · <a href="#highlights">Highlights</a> · <a href="#cli-reference">CLI</a> · <a href="#architecture">Architecture</a>
  </p>
</div>

---

**MyGO Harness** ships as a single, self-contained Rust executable—no Node, Python, or Docker required. Run it on one machine or link your Mac, NAS, and cloud VPS into a private peer-to-peer cluster with an invite code. Ask a question in the embedded WebUI and the agent writes async JavaScript inside a QuickJS sandbox to orchestrate files, processes, HTTP, and MCP tools across nodes—and keeps working in the background even after you close the browser.

## Highlights

- **Single Binary, Low Footprint**: Pure Rust daemon with an embedded Preact WebUI (~60 KB gzipped), interactive OpenAPI docs (`/docs`), and a single-writer append-only SQLite ledger.
- **Minimal 2-Tool `codemode` Harness**: Exposes only `codemode` and `codemode_wait` to the model. Multi-step file, process, HTTP, and MCP workflows—including direct cross-node streaming—run in one script without wasting round-trip tokens.
- **Zero-Config Private P2P Cluster**: Peer nodes connect over `iroh` QUIC with invite codes, converge conflict-free via semilattice CRDTs and a context DAG, and separate control from execution without a master node or quorum.
- **Multi-Protocol Models & Visual Pricing**: Native support for **OpenAI Responses**, **OpenAI Chat Completions**, and **Anthropic Messages**; online provider presets and pricing via [`models.dev`](https://models.dev/), one-click remote `/models` discovery, a visual PriceBook editor, and exact integer nano-USD billing.
- **First-Class MCP Support**: Both `stdio` and `streamable-http` transports with OAuth 2.1, scoped per-node or shared across the cluster.

---

## Quick Start

### macOS & Linux

Install the binary and start the background service in one line:

```sh
curl -fsSL https://raw.githubusercontent.com/faithleysath/mygo-harness/main/install.sh | sh
```

Once installed, manage everything directly with `mygo` (no need to re-run the install script):

```sh
mygo service status   # show WebUI URL and one-time Bearer token
mygo update           # verify BLAKE3 checksum and self-update in place
mygo uninstall        # remove the service and executable
```

### Windows

Download `mygo-x86_64-pc-windows-msvc.exe` from [GitHub Releases](https://github.com/faithleysath/mygo-harness/releases) and **double-click it**:

- On first launch, the built-in tray launcher installs `mygo.exe` to your user directory, adds it to `PATH`, creates shortcuts, starts the background service, and **automatically opens the WebUI signed in**.
- Afterward, control the service, check for updates, or open the WebUI anytime from the system tray menu—or use the exact same `mygo` CLI in PowerShell / Terminal.

### Quick Trial (No Service Install)

```sh
mygo daemon               # run in background (writes ./mygo.sqlite3 and ./mygo.log)
mygo daemon --foreground  # run attached to terminal and log to stderr
```

Default listen address is `127.0.0.1:26946` (auto-increments if busy). Open the WebUI, pick a provider preset in **Settings → Models**, paste your API key, fetch models, and start chatting. Interactive API docs are available at `http://127.0.0.1:26946/docs`.

---

## CLI Reference

| Command | Description |
| --- | --- |
| `mygo daemon [OPTIONS]` | Run the HTTP/SSE server (`--foreground`, `--listen <IP:PORT>`, `--token <TOKEN>`, `--js-threads <N>`, `--cluster-local`, `--cluster-bind <IP:PORT>`, Unix `--unix-socket` / `--no-unix-socket`) |
| `mygo install [--system]` | Install the `mygo` executable (user scope by default) |
| `mygo uninstall [--system]` | Unregister the service and remove the executable |
| `mygo service [--system] <ACTION>` | Manage the background service: `install`, `start`, `stop`, `status`, `restart`, `logs [-n N] [-f]`, `uninstall` |
| `mygo update [--system]` | Check for updates, verify `BLAKE3SUMS`, atomically replace `mygo`, and restart the running service (`--channel stable\|prerelease`, `--source <REPO_OR_URL>`) |

---

## Architecture

Deep-dive documentation covering the state machine, batched SQLite ledger, QuickJS primitives, MCP OAuth, and conflict-free P2P clustering (currently in Chinese, 9 chapters):

> [How MyGO Harness Works — Table of Contents](how-it-work/README.md)

1. [01 · Core Abstractions & Agent Loop](how-it-work/01-agent-loop.md)
2. [02 · Storage, Batching, Streaming & Deduplication](how-it-work/02-storage-and-concurrency.md)
3. [03 · Model Catalog, Media & Exact Billing](how-it-work/03-catalog-media-and-billing.md)
4. [04 · Codemode (Part 1): Minimal Primitives & Host Capabilities](how-it-work/04-codemode-sandbox.md)
5. [05 · Codemode (Part 2): Foreground/Background, Wait & Leases](how-it-work/05-codemode-lifecycle.md)
6. [06 · External Tools: MCP Dual Transports & OAuth 2.1](how-it-work/06-mcp-and-oauth.md)
7. [07 · Realtime Streams, HTTP API, OpenAPI & WebUI](how-it-work/07-realtime-api-and-webui.md)
8. [08 · Private Cluster: CRDT Sync & Gossip Execution](how-it-work/08-cluster-sync-and-execution.md)
9. [09 · Deployment, Cross-Platform Services & Slim Releases](how-it-work/09-deployment-testing-and-tooling.md)

## Tech Stack & License

- **Core**: Rust 1.100.0 (`axum`, `reqwest`, `rquickjs`, `rusqlite`)
- **P2P Cluster**: `iroh` QUIC (`mygo/{cluster,exec,cap,join}/1`), semilattice CRDTs, context DAG, BLAKE3
- **WebUI**: Zero-bloat Preact + TypeScript embedded in the binary
- **License**: [MIT](LICENSE)
