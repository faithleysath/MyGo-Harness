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
  <a href="https://github.com/faithleysath/MyGo-Harness/releases">Releases</a> · <a href="docs/adr/README.md">Architecture Decisions</a>
</p>

---

**MyGo Harness** is a self-contained Rust daemon—no Node, Python, or Docker required—shipping with an embedded Preact WebUI, interactive OpenAPI docs (`/docs`), a single-writer SQLite ledger, a QuickJS `codemode` sandbox, and a post-quantum `iroh` QUIC private cluster. Link your Mac, NAS, cloud VPS, and isolated Worker nodes under offline Root recovery and fine-grained ACLs, run multi-node tasks from the browser or terminal, and let background agents keep working after you close the tab.

### Quick Start

Install the prebuilt binary and start the background service on **macOS** (Apple Silicon / Intel) or **Linux** (`x86_64` / `arm64`):

```sh
curl -fsSL https://mygo.isok.dev/install.sh | sh
```

Manage everything directly with `mygo` (run `mygo <command> --help` for full options):

```sh
mygo exec "summarize ./README.md"  # run a prompt from your terminal (-b <bid>, --json, --timeout)
mygo cluster status                # manage cluster join, tickets, ACLs, and admins over SSH (--json)
mygo webui                         # open the local WebUI and sign in automatically
mygo permissions                   # (macOS) local self-signing & unattended permissions wizard
mygo service status                # view WebUI address, Bearer token, and P2P UDP port
mygo update                        # verify BLAKE3SUMS and self-update in place
mygo uninstall                     # remove the background service and executable
```

On **Windows**, download the `.zip` archive (`x86_64` or `aarch64`) from [GitHub Releases](https://github.com/faithleysath/MyGo-Harness/releases), extract it, and double-click `mygo.exe`—the built-in tray launcher installs to your user directory, updates `PATH`, starts the service, and opens the WebUI signed in automatically.

Or run locally without installing a service (default `127.0.0.1:26946`, OpenAPI at `/docs`):

```sh
mygo daemon               # background daemon (writes ./mygo.sqlite3 and ./mygo.log)
mygo daemon --foreground  # foreground mode, logs to stderr
```

### Highlights

- **Single Binary & Zero External Runtime**: Pure Rust daemon with an embedded Preact WebUI, interactive Scalar OpenAPI docs (`/docs`), and an append-only SQLite ledger with batched single-writer commits.
- **Versioned Workspace, Directory Canvases & Branching Conversations**: Edit Markdown source natively, arrange any directory on its spatial canvas, and anchor comments to exact file revisions. Conversations share prefixes when forked, explicitly import merged messages with provenance, and freeze immutable input plans so you can inspect exactly what a model received for each run.
- **Minimal 2-Tool `codemode` & QuickJS Extensions**: Exposes only `codemode` and `codemode_wait` to models even with extensions installed; progressive QuickJS extensions add sandbox tools, lifecycle hooks, local/CRDT storage, managed services, custom canvas nodes, and embedded UIs under explicit human and governance trust.
- **Post-Quantum P2P Cluster & Fine-Grained ACL**: Standalone by default, binding QUIC lazily on cluster init/join with post-quantum TLS and node identities, offline 24-word Root recovery, passphrase-sealed Admin keys, signed governance logs, role/primitive ACLs (including zero-data-leak Worker nodes), zero-infra NAT traversal, CRDT sync, and single-hop remote node WebUI switching.
- **Multi-Protocol Models, MCP & Cross-Platform CLI**: Native OpenAI Responses, OpenAI Chat Completions, and Anthropic Messages with prompt-cache optimization and exact integer nano-USD billing; `stdio` and `streamable-http` MCP with OAuth 2.1; unified CLI across macOS, Linux, and Windows (plus macOS `.app` bundling and local self-signing).

### Architecture Decisions

Core low-level architecture decisions live in [**docs/adr/README.md**](docs/adr/README.md).

### License

[MIT](LICENSE)
