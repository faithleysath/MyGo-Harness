function parseRef(raw) {
  const s = String(raw || "").trim();
  if (!s) return null;
  const urlMatch = s.match(/github\.com\/([^/\s]+)\/([^/\s]+)\/(?:pull|issues)\/(\d+)/i);
  if (urlMatch) {
    return { owner: urlMatch[1], repo: urlMatch[2], number: Number(urlMatch[3]) };
  }
  const shortMatch = s.match(/^([^/\s]+)\/([^#\s]+)#(\d+)$/);
  if (shortMatch) {
    return { owner: shortMatch[1], repo: shortMatch[2], number: Number(shortMatch[3]) };
  }
  return null;
}

function resolveTarget(data) {
  const d = data && typeof data === "object" ? data : {};
  let owner = String(d.owner || "").trim();
  let repo = String(d.repo || "").trim();
  let number = Number(d.number || 0);
  if ((!owner || !repo || !number) && d.ref) {
    const parsed = parseRef(d.ref);
    if (parsed) {
      owner = parsed.owner;
      repo = parsed.repo;
      number = parsed.number;
    }
  }
  const cfgBase = ext.config && typeof ext.config.api_base === "string" ? ext.config.api_base.trim() : "";
  const nodeBase = typeof d.api_base === "string" ? d.api_base.trim() : "";
  const apiBase = (nodeBase || cfgBase || "https://api.github.com").replace(/\/+$/, "");
  return { owner, repo, number, apiBase };
}

function buildHeaders(apiBase) {
  const headers = {
    Accept: "application/vnd.github+json",
    "User-Agent": "MyGo-Harness-GitHub-Nodes/1.0",
  };
  const tok = ext.config && typeof ext.config.token === "string" ? ext.config.token.trim() : "";
  const approvedBase = String(ext.config?.api_base || "https://api.github.com").trim().replace(/\/+$/, "");
  if (tok && apiBase === approvedBase) headers.Authorization = `Bearer ${tok}`;
  return headers;
}

async function fetchFromGitHub(subKind, data) {
  const { owner, repo, number, apiBase } = resolveTarget(data);
  if (!owner || !repo || !Number.isFinite(number) || number <= 0) {
    throw new Error("Set owner, repo, and number (e.g. owner/repo#123) before refreshing");
  }
  const seg = subKind === "pr" ? "pulls" : "issues";
  const url = `${apiBase}/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/${seg}/${number}`;
  const resp = await ext.http.request(url, { method: "GET", headers: buildHeaders(apiBase), timeout_ms: 15000 });
  if (!resp || !resp.ok || !resp.json) {
    const msg =
      (resp && resp.json && resp.json.message) ||
      `GitHub API HTTP ${resp ? resp.status : "error"}`;
    throw new Error(msg);
  }
  const j = resp.json;
  const labels = Array.isArray(j.labels)
    ? j.labels.map((l) => (typeof l === "string" ? l : l && l.name ? String(l.name) : "")).filter(Boolean)
    : [];
  const merged = Boolean(j.merged || j.merged_at);
  const state = merged ? "merged" : String(j.state || "open").toLowerCase();
  const nextData = Object.assign({}, data || {}, {
    owner,
    repo,
    number,
    ref: `${owner}/${repo}#${number}`,
    state,
    draft: Boolean(j.draft),
    merged,
    author: (j.user && j.user.login) || "",
    labels,
    body: String(j.body || "").slice(0, 8000),
    html_url: String(j.html_url || ""),
    head_ref: j.head && j.head.ref ? String(j.head.ref) : undefined,
    base_ref: j.base && j.base.ref ? String(j.base.ref) : undefined,
    additions: typeof j.additions === "number" ? j.additions : undefined,
    deletions: typeof j.deletions === "number" ? j.deletions : undefined,
    changed_files: typeof j.changed_files === "number" ? j.changed_files : undefined,
    comments_count: typeof j.comments === "number" ? j.comments : 0,
    synced_at: Date.now(),
    sync_error: null,
  });
  const prefix = subKind === "pr" ? "PR" : "Issue";
  const title = j.title ? `#${number} ${String(j.title)}` : `${prefix} ${owner}/${repo}#${number}`;
  return { title, props: nextData };
}

async function refresh_node(ctx) {
  const node = ctx?.node || {};
  const subKind = (ctx && ctx.kind) || "pr";
  return await fetchFromGitHub(subKind, node.props || {});
}

async function handle_action(ctx) {
  const node = ctx?.node || {};
  const subKind = (ctx && ctx.kind) || "pr";
  const action = String((ctx && ctx.action) || "");
  const args = (ctx && ctx.args) || {};

  if (action === "set_ref") {
    let nextData = Object.assign({}, node.props || {});
    if (args.ref) {
      const parsed = parseRef(args.ref);
      if (!parsed) throw new Error("Expected owner/repo#123 or GitHub PR/Issue URL");
      nextData.owner = parsed.owner;
      nextData.repo = parsed.repo;
      nextData.number = parsed.number;
      nextData.ref = `${parsed.owner}/${parsed.repo}#${parsed.number}`;
    } else {
      if (args.owner !== undefined) nextData.owner = String(args.owner).trim();
      if (args.repo !== undefined) nextData.repo = String(args.repo).trim();
      if (args.number !== undefined) nextData.number = Number(args.number);
    }
    if (args.api_base !== undefined) nextData.api_base = String(args.api_base).trim();

    if (args.refresh !== false && nextData.owner && nextData.repo && nextData.number > 0) {
      try {
        const refreshed = await fetchFromGitHub(subKind, nextData);
        return { ok: true, refreshed: true, patch: refreshed };
      } catch (e) {
        nextData.sync_error = String(e && e.message ? e.message : e);
        return {
          ok: true,
          refreshed: false,
          warning: nextData.sync_error,
          patch: {
            title: `${nextData.owner}/${nextData.repo}#${nextData.number}`,
            props: nextData,
          },
        };
      }
    }
    return {
      ok: true,
      refreshed: false,
      patch: {
        title: `${nextData.owner}/${nextData.repo}#${nextData.number}`,
        props: nextData,
      },
    };
  }

  if (action === "post_comment") {
    const body = String(args.body || "").trim();
    if (!body) throw new Error("Comment body cannot be empty");
    const { owner, repo, number, apiBase } = resolveTarget(node.props || {});
    if (!owner || !repo || !number) throw new Error("Missing owner/repo/number");
    const url = `${apiBase}/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/issues/${number}/comments`;
    const resp = await ext.http.request(url, {
      method: "POST",
      headers: buildHeaders(apiBase),
      body: { body },
      timeout_ms: 15000,
    });
    if (!resp || !resp.ok) {
      throw new Error(`Failed to post comment: HTTP ${resp ? resp.status : "error"}`);
    }
    return { ok: true, comment: resp.json };
  }

  throw new Error(`Unsupported github-nodes action: ${action}`);
}

function format_context(ctx) {
  const node = ctx?.node || {};
  const subKind = (ctx && ctx.kind) || "pr";
  const d = node.props || {};
  const label = subKind === "pr" ? "GitHub Pull Request" : "GitHub Issue";
  const repoRef = d.owner && d.repo && d.number ? `${d.owner}/${d.repo}#${d.number}` : d.ref || "(unconfigured)";
  const lines = [`# ${label}: ${node.title || repoRef}`];
  lines.push(`- Reference: ${repoRef}`);
  if (d.state) lines.push(`- State: ${String(d.state).toUpperCase()}${d.draft ? " (DRAFT)" : ""}`);
  if (d.author) lines.push(`- Author: @${d.author}`);
  if (Array.isArray(d.labels) && d.labels.length > 0) lines.push(`- Labels: ${d.labels.join(", ")}`);
  if (subKind === "pr" && d.head_ref && d.base_ref) {
    lines.push(`- Branches: ${d.head_ref} -> ${d.base_ref}`);
  }
  if (subKind === "pr" && (typeof d.additions === "number" || typeof d.changed_files === "number")) {
    lines.push(`- Diff stats: +${d.additions || 0} / -${d.deletions || 0} across ${d.changed_files || 0} file(s)`);
  }
  if (d.html_url) lines.push(`- URL: ${d.html_url}`);
  if (d.body) {
    lines.push("", "## Description", String(d.body).slice(0, 6000));
  }
  return { text: lines.join("\n") };
}

module.exports = { refresh_node, handle_action, format_context };
