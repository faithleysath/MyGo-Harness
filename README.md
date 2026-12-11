<p align="center">
  <img src="assets/logo.svg" width="52" alt="MyGo Harness" />
</p>

<h1 align="center">MyGo Harness</h1>

<p align="center">
  Single-binary Rust AI agent workbench with a versioned workspace, QuickJS extensions, and a post-quantum P2P cluster.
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

**MyGo Harness** is a self-contained Rust daemon—no Node, Python, or Docker required. It ships with an embedded Preact WebUI, interactive OpenAPI docs (`/docs`), a single-writer SQLite store with content-addressed blobs, a versioned workspace with spatial directory canvases, a QuickJS `codemode` sandbox and zero-trust extension runtime, and a post-quantum `iroh` QUIC private cluster. Link your Mac, NAS, cloud VPS, and isolated Worker nodes under offline Root recovery and fine-grained ACLs, collaborate with agents across browser and terminal, and let background work continue after you close the tab.

### Quick Start

Install the prebuilt binary and start the background service on **macOS** (Apple Silicon / Intel) or **Linux** (`x86_64` / `arm64`):

```sh
curl -fsSL https://mygo.isok.dev/install.sh | sh
```

Manage everything directly with `mygo` (run `mygo <command> --help` for full options):

```sh
mygo exec "summarize ./README.md"  # run a prompt from your terminal (-b <bid>, --json, --timeout)
mygo cluster status                # manage cluster join, tickets, ACLs, seeding, and admins (--json)
mygo webui                         # open the local WebUI and sign in automatically
mygo permissions                   # (macOS) local self-signing & unattended permissions wizard
mygo service status                # view WebUI address, Bearer token, and P2P UDP port
mygo update                        # verify BLAKE3SUMS and self-update in place
mygo uninstall                     # stop the service and remove the executable (keeps data and logs)
```

On **Windows**, download the `.zip` archive (`x86_64` or `aarch64`) from [GitHub Releases](https://github.com/faithleysath/MyGo-Harness/releases), extract it, and double-click `mygo.exe`—the built-in tray launcher installs to your user directory, updates `PATH`, starts the service, and opens the WebUI signed in automatically.

Or run locally without installing a service (default `127.0.0.1:26946`, OpenAPI at `/docs`):

```sh
mygo daemon               # background daemon (writes ./mygo.sqlite3 and ./mygo.log)
mygo daemon --foreground  # foreground mode, logs to stderr
```

### Highlights

- **Single Binary & Zero External Runtime**: Pure Rust daemon bundling a Preact WebUI, interactive Scalar OpenAPI docs (`/docs`), batched single-writer SQLite persistence, and BLAKE3 content-addressed blob storage.
- **Versioned Workspace, Directory Canvases & Auditable Branches**: Store files, Markdown documents, skills, and custom extension entries with immutable revisions, three-way text merges, snapshots, spatial directory canvases, and revision-anchored comments. Branching conversations share single-parent prefixes, explicitly import merged messages with provenance, and freeze immutable input plans for exact Context X-Ray inspection.
- **Minimal 2-Tool `codemode` & Zero-Trust QuickJS Extensions**: Expose only `codemode` and `codemode_wait` to models while keeping workspace operations (`vfs`, including `proc.exec` checkout and revision-checked sync-back), branch/task controls, and multi-node host primitives inside disposable QuickJS sandboxes. Progressive QuickJS extensions—installable directly or published from VFS—add tools, hooks, local/synced storage, managed services, scheduled jobs, HTTP routes, custom canvas nodes, and isolated UI panels under digest-bound trust and attenuated delegation.
- **Post-Quantum P2P Cluster & Scoped Reconciliation**: Run standalone by default and bind QUIC lazily on cluster init or join with post-quantum TLS and node identities, offline 24-word Root recovery, passphrase-sealed Admin vaults, signed governance logs, and four-plane ACLs (including zero-data-leak Worker nodes). Built-in zero-infra NAT/NAT4 traversal, scoped prefix-hash reconciliation with optional eager seeding, and single-hop remote node WebUI switching keep your machines connected without a central server.
- **Multi-Protocol Models, MCP & Cross-Platform Integration**: Stateless replay across OpenAI Responses, OpenAI Chat Completions, and Anthropic Messages with prompt-cache optimization and exact integer nano-USD billing; `stdio` and `streamable-http` MCP with OAuth 2.1; unified CLI across macOS, Linux, and Windows, plus macOS `.app` bundling, local self-signing, and unattended TCC permissions management.

### Architecture Decisions

Core low-level architecture decisions live in [**docs/adr/README.md**](docs/adr/README.md).

### License

[MIT](LICENSE)
