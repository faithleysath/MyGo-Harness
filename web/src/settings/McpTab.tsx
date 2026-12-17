import type { TargetedSubmitEvent } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { useI18n } from "../shared/i18n.ts";
import type {
  McpFormState,
  McpOAuthAction,
  McpOAuthLoginInfo,
  McpOAuthStatusResponse,
  ClusterStatus,
  McpProbeResult,
  McpSecretAction,
  McpServerInfo,
  McpToolPolicy,
  McpTransport,
} from "../shared/types.ts";
import { ActionMenu, InlineConfirm, useImeGuard } from "../ui/ui.tsx";
import type { ToastItem } from "../ui/ui.tsx";
import { clusterStatus } from "../api/cluster.ts";
import * as mcpApi from "../api/mcp.ts";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

function createMcpForm(s: McpServerInfo | null = null): McpFormState {
  if (!s) {
    return {
      id: null,
      orig: null,
      name: "",
      description: "",
      enabled: true,
      shared: false,
      transport: "streamable-http",
      url: "",
      replaceUrl: true,
      headersAction: "keep",
      headersJson: "",
      oauthAction: "keep",
      oauthJson: "",
      command: "",
      argsAction: "replace",
      argsText: "",
      envAction: "keep",
      envJson: "",
      cwd: "",
      toolPolicy: "all",
      allowedTools: [],
      newAllowedTool: "",
      timeout_ms: 60000,
    };
  }
  return {
    id: s.id,
    orig: s,
    name: s.name,
    description: s.description,
    enabled: s.enabled,
    shared: s.shared,
    transport: s.transport,
    url: s.url || "",
    replaceUrl: false,
    headersAction: "keep",
    headersJson: "",
    oauthAction: "keep",
    oauthJson: "",
    command: s.command || "",
    argsAction: "keep",
    argsText: "",
    envAction: "keep",
    envJson: "",
    cwd: s.cwd || "",
    toolPolicy:
      s.allowed_tools === null
        ? "all"
        : s.allowed_tools.length === 0
          ? "none"
          : "allowlist",
    allowedTools: [...(s.allowed_tools || [])],
    newAllowedTool: "",
    timeout_ms: s.timeout_ms,
  };
}

function sameAllowedTools(a: string[] | null, b: string[] | null): boolean {
  if (a === null || b === null) return a === b;
  if (a.length !== b.length) return false;
  const setB = new Set(b);
  return a.every((x) => setB.has(x));
}

function buildMcpPayload(f: McpFormState): Partial<mcpApi.CreateServerInput> {
  let nextAllowed: string[] | null = null;
  if (f.toolPolicy === "none") {
    nextAllowed = [];
  } else if (f.toolPolicy === "allowlist") {
    const raw = Array.isArray(f.allowedTools) ? [...f.allowedTools] : [];
    if (typeof f.newAllowedTool === "string" && f.newAllowedTool.trim()) {
      raw.push(f.newAllowedTool.trim());
    }
    nextAllowed = Array.from(new Set(raw.map((x) => String(x).trim()).filter(Boolean)));
    if (nextAllowed.length === 0) {
      throw new Error("Allowlist mode requires at least one tool name (or select Deny all tools).");
    }
  }

  const timeoutNum = Number(f.timeout_ms);
  if (!Number.isInteger(timeoutNum) || timeoutNum < 1) {
    throw new Error("Timeout must be a positive integer.");
  }

  if (!f.id || !f.orig) {
    const body: Partial<mcpApi.CreateServerInput> = {
      name: f.name,
      description: f.description,
      enabled: f.enabled,
      shared: f.shared,
      transport: f.transport,
      timeout_ms: timeoutNum,
      allowed_tools: nextAllowed,
    };
    if (f.transport === "streamable-http") {
      body.url = f.url;
      if (f.headersJson.trim()) body.headers = JSON.parse(f.headersJson);
      if (f.oauthAction === "replace") {
        body.oauth = f.oauthJson.trim() ? JSON.parse(f.oauthJson) : {};
      }
    } else {
      body.command = f.command;
      body.args = f.argsText.trim() ? f.argsText.split("\n").filter(Boolean) : [];
      if (f.envJson.trim()) body.env = JSON.parse(f.envJson);
      if (f.cwd.trim()) body.cwd = f.cwd.trim();
    }
    return body;
  }

  const orig = f.orig;
  const body: Partial<mcpApi.CreateServerInput> = {};
  if (f.description !== orig.description) body.description = f.description;
  if (f.enabled !== orig.enabled) body.enabled = f.enabled;
  if (f.shared !== orig.shared) body.shared = f.shared;
  if (timeoutNum !== orig.timeout_ms) body.timeout_ms = timeoutNum;
  if (!sameAllowedTools(nextAllowed, orig.allowed_tools)) {
    body.allowed_tools = nextAllowed;
  }

  const switched = f.transport !== orig.transport;
  if (switched) body.transport = f.transport;

  if (f.transport === "streamable-http") {
    if (
      switched ||
      (!orig.has_url_query && f.url !== (orig.url || "")) ||
      (orig.has_url_query && f.replaceUrl)
    ) {
      body.url = f.url;
    }
    if (f.headersAction === "replace") {
      body.headers = f.headersJson.trim() ? JSON.parse(f.headersJson) : {};
    } else if (f.headersAction === "clear") {
      body.headers = {};
    }
    if (f.oauthAction === "replace") {
      body.oauth = f.oauthJson.trim() ? JSON.parse(f.oauthJson) : {};
    } else if (f.oauthAction === "disable") {
      body.oauth = null;
    }
  } else {
    if (switched || f.command !== (orig.command || "")) body.command = f.command;
    const nextCwd = f.cwd.trim() || null;
    if (switched || nextCwd !== (orig.cwd || null)) body.cwd = nextCwd;
    if (f.argsAction === "replace") {
      body.args = f.argsText.trim() ? f.argsText.split("\n").filter(Boolean) : [];
    } else if (f.argsAction === "clear") {
      body.args = [];
    }
    if (f.envAction === "replace") {
      body.env = f.envJson.trim() ? JSON.parse(f.envJson) : {};
    } else if (f.envAction === "clear") {
      body.env = {};
    }
  }
  return body;
}

export function McpTab({
  hostClusterStatus: host,
  refreshNonce,
  onToast,
  onEditingChange,
}: {
  hostClusterStatus?: ClusterStatus | null;
  refreshNonce: number;
  onToast?: ToastFn;
  onEditingChange?: (editing: boolean) => void;
}) {
  const { t } = useI18n();
  const [servers, setServers] = useState<McpServerInfo[]>([]);
  const [oauth, setOauth] = useState<Record<string, McpOAuthStatusResponse>>({});
  const [probe, setProbe] = useState<Record<string, McpProbeResult>>({});
  const [busyTestId, setBusyTestId] = useState<string | null>(null);
  const [confirmDelId, setConfirmDelId] = useState<string | null>(null);
  const [loginInfo, setLoginInfo] = useState<Record<string, McpOAuthLoginInfo | null>>({});
  const [callbackUrl, setCallbackUrl] = useState<Record<string, string>>({});
  const [form, setForm] = useState<McpFormState | null>(null);
  const [saving, setSaving] = useState(false);
  const [err, setErr] = useState("");
  const ime = useImeGuard();

  useEffect(() => {
    onEditingChange?.(Boolean(form));
    return () => onEditingChange?.(false);
  }, [form, onEditingChange]);

  const request = useRef(0);
  const load = async () => {
    const id = ++request.current;
    const list = await mcpApi.listServers().catch(e => {
      if (id === request.current) setErr(errorMessage(e));
      return null;
    });
    if (!list || id !== request.current) return;
    const settled = await Promise.allSettled(
      list
        .filter((s) => s.has_oauth)
        .map(async (s) => {
          const info = await mcpApi.status(s.id);
          return [s.id, info] as const;
        })
    );
    const nextOauth: Record<string, McpOAuthStatusResponse> = {};
    for (const res of settled) {
      if (res.status === "fulfilled") {
        nextOauth[res.value[0]] = res.value[1];
      }
    }
    if (id !== request.current) return;
    setServers(list);
    setOauth(nextOauth);
  };

  useEffect(() => {
    void load();
    return () => { request.current++; };
  }, [refreshNonce]);

  const run = async (fn: () => Promise<void>) => {
    setErr("");
    try {
      await fn();
      await load();
    } catch (e) {
      setErr(errorMessage(e));
    }
  };

  const logout = async (id: string, grant: McpOAuthStatusResponse) => {
    const { generation, refresher_node_id: owner } = grant;
    if (!generation || !owner) throw new Error(t("Cannot confirm the refresh node. Logout cancelled."));
    let target: string | null | undefined;
    if (!grant.is_local_refresher) {
      const current = await clusterStatus({ scope: "host" });
      if (current.self.node_id === owner) {
        target = null;
      } else {
        const peer = current.peers.find(p => p.node_id === owner);
        if (peer?.online === true && peer.can_proxy_api) target = owner;
        else if (peer?.online !== false) throw new Error(t("Cannot confirm the refresh node. Logout cancelled."));
      }
    }
    try {
      await mcpApi.logout(id, generation, target);
    } catch (error) {
      await load();
      throw error;
    }
  };

  const save = (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!form || saving) return;
    let body: Partial<mcpApi.CreateServerInput>;
    try {
      body = buildMcpPayload(form);
    } catch (ex) {
      setErr(errorMessage(ex));
      return;
    }
    if (form.id && Object.keys(body).length === 0) {
      setForm(null);
      return;
    }
    const targetId = form.id;
    setSaving(true);
    void run(async () => {
      try {
        if (targetId) await mcpApi.patchServer(targetId, body);
        else await mcpApi.createServer({ ...body, name: form.name });
        setForm(null);
        onToast?.(t("MCP server saved"), "ok");
      } finally {
        setSaving(false);
      }
    });
  };

  const editingSameTransport = Boolean(form?.id && form.transport === form.orig?.transport);

  const addAllowedTool = () => {
    if (!form) return;
    const name = form.newAllowedTool.trim();
    if (!name) return;
    setForm({
      ...form,
      allowedTools: form.allowedTools.includes(name) ? form.allowedTools : [...form.allowedTools, name],
      newAllowedTool: "",
    });
  };

  const removeAllowedTool = (name: string) => {
    if (!form) return;
    setForm({
      ...form,
      allowedTools: form.allowedTools.filter((x) => x !== name),
    });
  };

  return (
    <div class="tab-stack">
      {err && <div class="err-inline">{err}</div>}
      <div class="panel-head">
        <h4>{t("MCP Servers")}</h4>
        <button
          type="button"
          class={servers.length === 0 ? "btn-primary btn-xs" : "btn-ghost btn-xs"}
          onClick={() => setForm(createMcpForm())}
        >
          {t("+ Server")}
        </button>
      </div>

      {form && (
        <form class="form-box" onSubmit={save}>
          <div class="grid-2">
            <label class="field">
              <span>{t("Name")} {form.id ? t("(immutable)") : ""}</span>
              <input required disabled={Boolean(form.id)} value={form.name} onInput={(e) => setForm({ ...form, name: e.currentTarget.value })} />
            </label>
            <label class="field">
              <span>{t("Transport")}</span>
              <select
                value={form.transport}
                onChange={(e) => {
                  const next = e.currentTarget.value as McpTransport;
                  setForm({
                    ...form,
                    transport: next,
                    shared: next === "stdio" ? false : form.shared,
                    argsAction: form.id && next === form.orig?.transport ? "keep" : "replace",
                  });
                }}
              >
                <option value="streamable-http">streamable-http</option>
                <option value="stdio">stdio</option>
              </select>
            </label>
            <label class="field">
              <span>{t("Description")}</span>
              <input value={form.description} onInput={(e) => setForm({ ...form, description: e.currentTarget.value })} />
            </label>
            <label class="field">
              <span>{t("Timeout (ms)")}</span>
              <input type="number" min="1" value={form.timeout_ms} onInput={(e) => setForm({ ...form, timeout_ms: e.currentTarget.value })} />
            </label>
          </div>

          {form.transport === "streamable-http" ? (
            <>
              {editingSameTransport && form.orig?.has_url_query && !form.replaceUrl ? (
                <div class="field">
                  <span>{t("URL (query parameters hidden)")}</span>
                  <div class="row gap-2">
                    <span class="mono small truncate">{form.orig.url}?…</span>
                    <label class="check-row">
                      <input type="checkbox" checked={form.replaceUrl} onChange={(e) => setForm({ ...form, replaceUrl: e.currentTarget.checked })} />
                      {t("Replace URL")}
                    </label>
                  </div>
                </div>
              ) : (
                <label class="field">
                  <span>{t("URL")}</span>
                  <div class="row gap-2">
                    <input required value={form.url} onInput={(e) => setForm({ ...form, url: e.currentTarget.value })} style="flex:1" />
                    {editingSameTransport && form.orig?.has_url_query && (
                      <label class="check-row">
                        <input
                          type="checkbox"
                          checked={form.replaceUrl}
                          onChange={(e) =>
                            setForm({
                              ...form,
                              replaceUrl: e.currentTarget.checked,
                              url: form.orig?.url || "",
                            })
                          }
                        />
                        {t("Replace URL")}
                      </label>
                    )}
                  </div>
                </label>
              )}

              {form.id ? (
                <div class="grid-2">
                  <label class="field">
                    <span>{t("Headers")}</span>
                    <select value={form.headersAction} onChange={(e) => setForm({ ...form, headersAction: e.currentTarget.value as McpSecretAction })}>
                      <option value="keep">{form.orig?.has_headers ? t("Keep existing headers") : t("None (unchanged)")}</option>
                      <option value="replace">{t("Replace headers (JSON)")}</option>
                      <option value="clear">{t("Clear headers")}</option>
                    </select>
                  </label>
                  <label class="field">
                    <span>{t("OAuth 2.1")}</span>
                    <select value={form.oauthAction} onChange={(e) => setForm({ ...form, oauthAction: e.currentTarget.value as McpOAuthAction })}>
                      <option value="keep">{form.orig?.has_oauth ? t("Keep existing OAuth config") : t("Disabled (unchanged)")}</option>
                      <option value="replace">{t("Replace / enable OAuth config")}</option>
                      {form.orig?.has_oauth && <option value="disable">{t("Disable OAuth")}</option>}
                    </select>
                  </label>
                </div>
              ) : (
                <label class="check-row">
                  <input
                    type="checkbox"
                    checked={form.oauthAction === "replace"}
                    onChange={(e) => setForm({ ...form, oauthAction: e.currentTarget.checked ? "replace" : "keep" })}
                  />
                  {t("Enable OAuth 2.1")}
                </label>
              )}

              {(!form.id || form.headersAction === "replace") && (
                <label class="field">
                  <span>{t("Headers JSON")} {form.id ? "" : `(${t("optional")})`}</span>
                  <textarea rows={2} placeholder='{"Authorization":"Bearer ..."}' value={form.headersJson} onInput={(e) => setForm({ ...form, headersJson: e.currentTarget.value })} />
                </label>
              )}
              {form.oauthAction === "replace" && (
                <label class="field">
                  <span>{t("OAuth Config JSON (optional)")}</span>
                  <textarea rows={2} placeholder="{}" value={form.oauthJson} onInput={(e) => setForm({ ...form, oauthJson: e.currentTarget.value })} />
                </label>
              )}
            </>
          ) : (
            <>
              <div class="grid-2">
                <label class="field">
                  <span>{t("Command")}</span>
                  <input required value={form.command} onInput={(e) => setForm({ ...form, command: e.currentTarget.value })} />
                </label>
                <label class="field">
                  <span>{t("Working Dir (optional)")}</span>
                  <input value={form.cwd} onInput={(e) => setForm({ ...form, cwd: e.currentTarget.value })} />
                </label>
              </div>
              {form.id ? (
                <div class="grid-2">
                  <label class="field">
                    <span>{t("Args")}</span>
                    <select value={form.argsAction} onChange={(e) => setForm({ ...form, argsAction: e.currentTarget.value as McpSecretAction })}>
                      <option value="keep">{t("Keep existing")} ({form.orig?.arg_count || 0})</option>
                      <option value="replace">{t("Replace args")}</option>
                      <option value="clear">{t("Clear args")}</option>
                    </select>
                  </label>
                  <label class="field">
                    <span>{t("Env")}</span>
                    <select value={form.envAction} onChange={(e) => setForm({ ...form, envAction: e.currentTarget.value as McpSecretAction })}>
                      <option value="keep">{form.orig?.has_env ? t("Keep existing env") : t("None (unchanged)")}</option>
                      <option value="replace">{t("Replace env (JSON)")}</option>
                      <option value="clear">{t("Clear env")}</option>
                    </select>
                  </label>
                </div>
              ) : null}
              {(!form.id || form.argsAction === "replace") && (
                <label class="field">
                  <span>{t("Args (one per line)")}</span>
                  <textarea rows={2} value={form.argsText} onInput={(e) => setForm({ ...form, argsText: e.currentTarget.value })} />
                </label>
              )}
              {(!form.id || form.envAction === "replace") && (
                <label class="field">
                  <span>{t("Env JSON")} {form.id ? "" : `(${t("optional")})`}</span>
                  <textarea rows={2} value={form.envJson} onInput={(e) => setForm({ ...form, envJson: e.currentTarget.value })} />
                </label>
              )}
            </>
          )}

          <label class="field">
            <span>{t("Tool Policy")}</span>
            <select value={form.toolPolicy} onChange={(e) => setForm({ ...form, toolPolicy: e.currentTarget.value as McpToolPolicy })}>
              <option value="all">{t("Allow all tools")}</option>
              <option value="none">{t("Deny all tools")}</option>
              <option value="allowlist">{t("Allow listed tools only")}</option>
            </select>
          </label>
          {form.toolPolicy === "allowlist" && (
            <div class="field">
              <span>{t("Allowed Tools (exact names)")}</span>
              {form.allowedTools.length > 0 && (
                <div class="attach-strip">
                  {form.allowedTools.map((name) => (
                    <div key={name} class="attach-chip tool-chip">
                      <span class="mono">{name}</span>
                      <button type="button" onClick={() => removeAllowedTool(name)}>×</button>
                    </div>
                  ))}
                </div>
              )}
              <div class="row gap-1">
                <input
                  placeholder={t("Exact tool name…")}
                  value={form.newAllowedTool}
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onInput={(e) => setForm({ ...form, newAllowedTool: e.currentTarget.value })}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && !ime.isImeEnter(e)) {
                      e.preventDefault();
                      addAllowedTool();
                    }
                  }}
                  style="flex:1"
                />
                <button type="button" class="btn-ghost btn-xs" onClick={addAllowedTool}>
                  {t("+ Add")}
                </button>
              </div>
            </div>
          )}

          <div class="row gap-2">
            <label class="check-row">
              <input type="checkbox" checked={form.enabled} onChange={(e) => setForm({ ...form, enabled: e.currentTarget.checked })} />
              {t("Enabled")}
            </label>
            <label class="check-row">
              <input type="checkbox" disabled={form.transport === "stdio"} checked={form.shared} onChange={(e) => setForm({ ...form, shared: e.currentTarget.checked })} />
              {t("Sync across cluster")}
            </label>
          </div>
          {form.orig?.shared && !form.shared && (
            <div class="muted small">
              {t("Disabling cluster sync removes the shared server and copies only its configuration. Sign in again on the new local server.")}
            </div>
          )}
          <div class="sticky-form-actions">
            <button type="submit" class="btn-primary btn-xs" disabled={saving}>{saving ? t("Saving…") : t("Save")}</button>
            <button type="button" class="btn-ghost btn-xs" disabled={saving} onClick={() => setForm(null)}>{t("Cancel")}</button>
          </div>
        </form>
      )}

      <div class="item-list" style="gap:10px">
        {servers.length === 0 && !form && (
          <div class="empty-hint small">{t("No MCP servers configured yet.")}</div>
        )}
        {servers.map((s) => {
          const testing = busyTestId === s.id;
          const confirmingDel = confirmDelId === s.id;
          const pr = probe[s.id];
          const grant = oauth[s.id];
          const oauthState = grant?.status;
          const owner = grant?.refresher_node_id;
          const onHost = Boolean(owner && owner === host?.self.node_id);
          const peer = host?.peers.find(p => p.node_id === owner);
          const online = grant?.is_local_refresher || onHost || peer?.online;
          const isAuthorized = oauthState === "authorized";
          const oauthLabel =
            oauthState === "authorized"
              ? t("authorized")
              : oauthState === "required"
                ? t("required")
                : oauthState === "pending"
                  ? t("pending")
                  : oauthState === "disabled"
                    ? t("disabled")
                    : oauthState || "?";
          return (
            <div key={s.id} class="panel">
              <div class="list-row mcp-server-row">
                <div style="min-width:0;flex:1">
                  <div class="row gap-1" style="flex-wrap:wrap">
                    <strong>{s.name}</strong>
                    <span class="pill">{s.transport}</span>
                    {s.shared && <span class="pill pill-succeeded">{t("shared")}</span>}
                    {!s.enabled && <span class="pill">{t("disabled")}</span>}
                    {s.allowed_tools !== null && (
                      <span class="pill">
                        {s.allowed_tools.length === 0
                          ? t("tools: none")
                          : `${t("Tools")}: ${s.allowed_tools.length}`}
                      </span>
                    )}
                    {s.has_oauth && (
                      <span class={`pill ${isAuthorized ? "pill-succeeded" : ""}`}>
                        OAuth: {oauthLabel}
                      </span>
                    )}
                    {s.shared && owner && (
                      <span class="muted small wrap-anywhere">
                        {t("Refresh node")}: {onHost ? host?.self.name : peer?.name || owner} · {online === undefined ? t("Unknown") : online ? t("Online") : t("Offline")}
                        {!grant.refreshable && ` · ${t("Access token only")}`}
                      </span>
                    )}
                  </div>
                  <div class="muted small wrap-anywhere">{s.description || s.url || s.command}</div>
                </div>
                <div class="row gap-1 mcp-server-actions">
                  {confirmingDel ? (
                    <InlineConfirm
                      confirmLabel={t("Delete")}
                      cancelLabel={t("Cancel")}
                      onConfirm={() => {
                        setConfirmDelId(null);
                        void run(() => mcpApi.deleteServer(s.id).then(() => undefined));
                      }}
                      onCancel={() => setConfirmDelId(null)}
                    />
                  ) : (
                    <>
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        disabled={testing}
                        onClick={() => {
                          setBusyTestId(s.id);
                          void run(async () => {
                            try {
                              const res = await mcpApi.testServer(s.id);
                              setProbe((p) => ({ ...p, [s.id]: res }));
                            } finally {
                              setBusyTestId(null);
                            }
                          });
                        }}
                      >
                        {testing ? t("Testing…") : t("Test")}
                      </button>
                      {s.has_oauth && (
                        <button
                          type="button"
                          class="btn-ghost btn-xs"
                          onClick={() =>
                            void run(async () => {
                              const res = await mcpApi.login(s.id);
                              setCallbackUrl(c => ({ ...c, [s.id]: "" }));
                              setLoginInfo((l) => ({ ...l, [s.id]: res }));
                            })
                          }
                        >
                          {isAuthorized ? t("Reauthorize on this node") : t("Login")}
                        </button>
                      )}
                      <button type="button" class="btn-ghost btn-xs" onClick={() => setForm(createMcpForm(s))}>
                        {t("Edit")}
                      </button>
                      <ActionMenu
                        ariaLabel={t("More actions")}
                        items={[
                          ...(s.has_oauth && owner && grant.generation
                            ? [
                                {
                                  label: t("Logout"),
                                  onClick: () => void run(() => logout(s.id, grant)),
                                },
                              ]
                            : []),
                          {
                            label: t("Delete"),
                            danger: true,
                            onClick: () => setConfirmDelId(s.id),
                          },
                        ]}
                      />
                    </>
                  )}
                </div>
              </div>

              {pr && (
                <div class={`probe-box ${pr.ok ? "probe-ok" : "probe-err"}`}>
                  {pr.ok ? (
                    <div class="row gap-1" style="flex-wrap:wrap">
                      <span class="pill pill-succeeded">OK</span>
                      <span class="mono small">{pr.elapsed_ms}ms</span>
                      <span class="mono small">v={pr.protocol_version || "?"}</span>
                      {pr.lists.map((l) => (
                        <span key={l.operation} class="pill mono">
                          {l.operation}: {l.count}{l.has_more ? "+" : ""}
                        </span>
                      ))}
                    </div>
                  ) : (
                    <div class="small">
                      <strong>{t("FAILED at")}</strong> <span class="mono">{pr.stage}</span>: {pr.error}
                    </div>
                  )}
                </div>
              )}

              {loginInfo[s.id] && oauthState === "pending" && (
                <div class="form-box">
                  <div class="small">
                    {t("Authorize here:")}{" "}
                    <a href={loginInfo[s.id]?.authorization_url} target="_blank" rel="noopener noreferrer">
                      {t("Open OAuth Login")}
                    </a>
                  </div>
                  <div class="row gap-1">
                    <input
                      placeholder={t("Paste redirect URL if remote…")}
                      value={callbackUrl[s.id] || ""}
                      onInput={(e) => setCallbackUrl((c) => ({ ...c, [s.id]: e.currentTarget.value }))}
                    />
                    <button
                      type="button"
                      class="btn-primary btn-xs"
                      onClick={() =>
                        void run(async () => {
                          await mcpApi.callback(s.id, { url: callbackUrl[s.id] || "" });
                          setCallbackUrl(c => ({ ...c, [s.id]: "" }));
                          setLoginInfo((l) => ({ ...l, [s.id]: null }));
                        })
                      }
                    >
                      {t("Submit Callback")}
                    </button>
                  </div>
                </div>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}
