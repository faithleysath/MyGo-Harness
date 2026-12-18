<p align="center">
  <img src="assets/logo.svg" width="52" alt="MyGo Harness" />
</p>

<h1 align="center">MyGo Harness</h1>

<p align="center">
  Single-binary Rust AI agent workbench with a versioned workspace, a QuickJS codemode sandbox, and a post-quantum P2P cluster.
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

**MyGo Harness** is a self-contained Rust daemon—no Node, Python, or Docker required. It ships with an embedded Preact WebUI, interactive OpenAPI docs (`/docs`), a single-writer SQLite store with content-addressed blobs, a versioned workspace with spatial directory canvases, a QuickJS `codemode` sandbox, and an `iroh` QUIC private cluster with hybrid post-quantum TLS. Link your Mac, NAS, and cloud VPS in an Owner-signed personal repository, run tools and conversations across trusted devices, collaborate across browser and terminal, and let background work continue after you close the tab.

### Quick Start

Install the prebuilt binary and start the background service on **macOS** (Apple Silicon / Intel) or **Linux** (`x86_64` / `arm64`):

```sh
curl -fsSL https://mygo.isok.dev/install.sh | sh
```

Manage everything directly with `mygo` (run `mygo <command> --help` for full options):

```sh
mygo exec "summarize ./README.md"  # run a prompt from your terminal (-b <bid>, --json, --timeout)
mygo cluster status  # view node status, device membership, and sync (--json)
mygo cluster grant   # authorize a device and issue an offline grant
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
- **Versioned Workspace, Directory Canvases & Auditable Branches**: Store files, Markdown documents, and skills with immutable revisions, three-way text merges, snapshots, spatial directory canvases, and revision-anchored comments. Branching conversations share single-parent prefixes, explicitly import merged messages with provenance, and provide live read-only Context X-Ray inspection.
- **Minimal 2-Tool `codemode` & Disposable QuickJS Sandboxes**: Expose only `codemode` and `codemode_wait` to models while keeping workspace operations (`vfs`, including `proc.exec` checkout and revision-checked sync-back), branch/task controls, and multi-node host primitives (`fs`, `http`, `proc`, `mcp`, `mygo`) inside fresh, budget-bounded QuickJS sandboxes with 90s background handoff, nested sandbox execution, and cross-node delegation among trusted cluster members.
- **Hybrid Post-Quantum P2P Cluster**: Connect trusted devices over QUIC with hybrid post-quantum TLS and Ed25519 device identities. Admit devices through offline grants bound to an Owner-signed membership list. Automatically reconcile independent membership changes and repository data when connectivity returns. Run tools and conversations across members, and switch between remote WebUI consoles through a single-hop proxy.
- **Multi-Protocol Models, MCP & Cross-Platform Integration**: Stateless replay across OpenAI Responses, OpenAI Chat Completions, and Anthropic Messages with prompt-cache optimization, token usage tracking, and call diagnostics; `stdio` and `streamable-http` MCP with OAuth 2.1; unified CLI across macOS, Linux, and Windows, plus macOS `.app` bundling, local self-signing, and unattended TCC permissions management.

### Release mirror

[mygo.isok.dev](https://mygo.isok.dev) is served from `hk-vps:/srv/www/mygo.isok.dev/`.
For deployment and verification, see `remote-hosts/hk-vps/sites/mygo.isok.dev/README.md` in
`git@git.isok.dev:faithleysath/personal-ops.git` (local checkout: `/Users/laysath/Documents/ChatGPT/个人运维`).

### Architecture Decisions

Core low-level architecture decisions live in [**docs/adr/README.md**](docs/adr/README.md).

### License

[MIT](LICENSE)
