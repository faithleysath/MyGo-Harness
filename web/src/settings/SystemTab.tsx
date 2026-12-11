import type { ComponentChildren, TargetedSubmitEvent } from "preact";
import { useEffect, useState } from "preact/hooks";
import { PROXIED_NODE_ID, apiFetch, errorMessage, formatBytesCompact, formatDuration, formatUptime, getRuntime } from "../api.ts";
import {
  checkForUpdates,
  refreshSystemInfo,
  triggerSystemRestart,
  triggerSystemUpdate,
} from "../appStore.ts";
import { formatRelTimeLoc, useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import { Markdown } from "../markdown.tsx";
import { CopyBtn, InlineConfirm } from "../ui.tsx";
import type {
  RuntimeSnapshot,
  SystemInfo,
  UpdateCheck,
} from "../types.ts";
import type { ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

interface ReleaseSettings {
  release_channel: "stable" | "prerelease";
  release_source: string;
}

function SoftwareUpdatesPanel({
  systemInfo,
  updateCheck,
  updateChecking,
  updateCheckErr,
  onOpenChangelog,
  onToast,
}: {
  systemInfo: SystemInfo | null;
  updateCheck: UpdateCheck | null;
  updateChecking: boolean;
  updateCheckErr: string;
  onOpenChangelog: () => void;
  onToast?: ToastFn;
}) {
  const { locale, t } = useI18n();
  const [settings, setSettings] = useState<ReleaseSettings | null>(null);
  const [savedSnapshot, setSavedSnapshot] = useState<ReleaseSettings | null>(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [confirmRestart, setConfirmRestart] = useState(false);
  const [confirmUpdate, setConfirmUpdate] = useState(false);
  const [actionBusy, setActionBusy] = useState(false);

  const loadSettings = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await apiFetch<ReleaseSettings>("/settings/release");
      setSettings(data);
      setSavedSnapshot(data);
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (!PROXIED_NODE_ID) void loadSettings();
    void refreshSystemInfo();
  }, []);

  const isDirty = Boolean(
    settings &&
      savedSnapshot &&
      (settings.release_channel !== savedSnapshot.release_channel ||
        settings.release_source.trim() !== savedSnapshot.release_source.trim())
  );

  const save = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!settings || saving || !isDirty) return;
    setSaving(true);
    setError("");
    try {
      const updated = await apiFetch<ReleaseSettings>("/settings/release", {
        method: "PUT",
        body: { ...settings, release_source: settings.release_source.trim() },
      });
      setSettings(updated);
      setSavedSnapshot(updated);
      onToast?.(t("Release settings saved"), "ok");
      void checkForUpdates(true, false);
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setSaving(false);
    }
  };

  const runAction = async (clearConfirm: () => void, fn: () => Promise<void>) => {
    setActionBusy(true);
    clearConfirm();
    setError("");
    try {
      await fn();
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setActionBusy(false);
    }
  };
  const handleUpdate = () => runAction(() => setConfirmUpdate(false), triggerSystemUpdate);
  const handleRestart = () => runAction(() => setConfirmRestart(false), triggerSystemRestart);

  const job = systemInfo?.update_status;
  const jobBusy =
    job?.phase === "downloading" ||
    job?.phase === "installing" ||
    job?.phase === "restarting";
  const latest = updateCheck?.latest || null;
  const hasUpdate = Boolean(updateCheck?.update_available && latest);
  const modeLabel =
    systemInfo?.mode === "service_user"
      ? t("User service")
      : systemInfo?.mode === "service_system"
        ? t("System service")
        : t("Standalone daemon");

  const phaseText =
    job?.phase === "downloading"
      ? t("Downloading update…")
      : job?.phase === "installing"
        ? `${t("Installing update")} ${job.target_version || ""}…`
        : job?.phase === "restarting"
          ? t("Restarting service…")
          : job?.phase === "updated"
            ? t("Update installed. Restart the daemon to apply.")
            : job?.phase === "up_to_date"
              ? t("Already up to date.")
              : "";

  return (
    <section class="panel">
      <div class="panel-head">
        <h4>{t("Software updates")}</h4>
        <div class="row gap-1" style="flex-wrap:wrap">
          <button type="button" class="btn-ghost btn-xs" onClick={onOpenChangelog}>
            <Icon n="fileText" s={12} />
            <span>{t("Changelog")}</span>
          </button>
          <button
            type="button"
            class="btn-ghost btn-xs"
            disabled={updateChecking || jobBusy || !systemInfo?.can_update}
            onClick={() => void checkForUpdates(true, false)}
          >
            <Icon n="refresh" s={12} />
            <span>{updateChecking ? t("Checking…") : t("Check for updates")}</span>
          </button>
        </div>
      </div>

      {systemInfo && (
        <div class="system-meta-row">
          <div class="row gap-1" style="flex-wrap:wrap;min-width:0">
            <span class="pill mono" title={systemInfo.version}>v{systemInfo.release_version}</span>
            <span class="pill">{modeLabel}</span>
            <span class="pill mono">{systemInfo.os}/{systemInfo.arch}</span>
          </div>
          <div class="row gap-1" style="flex-wrap:wrap">
            {!PROXIED_NODE_ID && (systemInfo.can_restart ? (
              confirmRestart ? (
                <InlineConfirm
                  confirmLabel={t("Restart")}
                  cancelLabel={t("Cancel")}
                  disabled={actionBusy || jobBusy}
                  onConfirm={() => void handleRestart()}
                  onCancel={() => setConfirmRestart(false)}
                >
                  {systemInfo.active_branches > 0 && (
                    <span class="small muted">
                      {systemInfo.active_branches} {t("running")}
                    </span>
                  )}
                </InlineConfirm>
              ) : (
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  disabled={actionBusy || jobBusy}
                  onClick={() => setConfirmRestart(true)}
                >
                  <Icon n="rotateCw" s={12} />
                  <span>{t("Restart service")}</span>
                </button>
              )
            ) : (
              <span class="muted small">{t("Managed service required for web restart")}</span>
            ))}
          </div>
        </div>
      )}

      {(error || updateCheckErr || job?.error) && (
        <div class="err-inline" role="alert">
          {error || updateCheckErr || job?.error}
        </div>
      )}

      {phaseText && (
        <div
          class={`probe-box small ${job?.phase === "updated" || job?.phase === "up_to_date" ? "probe-ok" : ""}`}
          role="status"
        >
          {phaseText}
        </div>
      )}

      {hasUpdate && latest && (
        <div class="update-card">
          <div class="update-card-head">
            <div class="row gap-1" style="flex-wrap:wrap;min-width:0">
              <strong>{t("New version available")}</strong>
              <span class="pill pill-running mono">{latest.tag_name}</span>
              {latest.prerelease && <span class="pill pill-paused">{t("Prerelease")}</span>}
              {latest.published_at && (
                <span class="muted small mono">{latest.published_at.slice(0, 10)}</span>
              )}
            </div>
            <div class="row gap-1" style="flex-wrap:wrap">
              {latest.html_url && (
                <a
                  class="btn-ghost btn-xs row gap-1"
                  href={latest.html_url}
                  target="_blank"
                  rel="noopener noreferrer"
                >
                  <span>GitHub</span>
                  <Icon n="external" s={11} />
                </a>
              )}
              {!PROXIED_NODE_ID && systemInfo?.can_update && latest.has_asset && (
                confirmUpdate ? (
                  <InlineConfirm
                    confirmLabel={systemInfo.can_restart ? t("Update & restart") : t("Install update")}
                    cancelLabel={t("Cancel")}
                    disabled={actionBusy || jobBusy}
                    onConfirm={() => void handleUpdate()}
                    onCancel={() => setConfirmUpdate(false)}
                  />
                ) : (
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    disabled={actionBusy || jobBusy}
                    onClick={() => setConfirmUpdate(true)}
                  >
                    <Icon n="download" s={12} />
                    <span>{systemInfo.can_restart ? t("Update & restart") : t("Install update")}</span>
                  </button>
                )
              )}
            </div>
          </div>
          {latest.body && (
            <div class="update-card-notes">
              <Markdown text={latest.body} />
            </div>
          )}
        </div>
      )}

      {!hasUpdate && updateCheck && !updateChecking && (
        <div class="meta-inline muted small">
          <span>{t("Up to date")}</span>
          {updateCheck.checked_at > 0 && (
            <span>{t("Last checked")}: {formatRelTimeLoc(updateCheck.checked_at, locale)}</span>
          )}
        </div>
      )}

      {!PROXIED_NODE_ID && <details class="release-settings-details">
        <summary class="release-settings-summary">
          <Icon n="chevron" s={12} cls="chev" />
          <span>{t("Release channel & source")}</span>
        </summary>
        <div style="padding-top:10px">
          {loading && <div class="muted small" role="status">{t("Loading…")}</div>}
          {!loading && !settings && (
            <button type="button" class="btn-ghost btn-xs" onClick={() => void loadSettings()}>
              {t("Try again")}
            </button>
          )}
          {settings && (
            <form class="form-box" onSubmit={save}>
              <div class="grid-2">
                <label class="field">
                  <span>{t("Release channel")}</span>
                  <select
                    value={settings.release_channel}
                    disabled={saving}
                    onChange={(e) => {
                      setSettings({
                        ...settings,
                        release_channel: e.currentTarget.value as ReleaseSettings["release_channel"],
                      });
                    }}
                  >
                    <option value="stable">{t("Stable releases")}</option>
                    <option value="prerelease">{t("Include prereleases")}</option>
                  </select>
                </label>
                <label class="field">
                  <span>{t("Release source")}</span>
                  <input
                    value={settings.release_source}
                    disabled={saving}
                    autoComplete="off"
                    placeholder="owner/repository or https://…"
                    onInput={(e) => {
                      setSettings({ ...settings, release_source: e.currentTarget.value });
                    }}
                  />
                </label>
              </div>
              <div class="row gap-1" style="justify-content:space-between;flex-wrap:wrap">
                <span class="muted small">{t("Leave blank to use the built-in default source.")}</span>
                <button type="submit" class="btn-primary btn-xs" disabled={saving || !isDirty}>
                  {saving ? t("Saving…") : t("Save")}
                </button>
              </div>
            </form>
          )}
        </div>
      </details>}
    </section>
  );
}

function PoolBar({ label, used, limit, extra }: { label: string; used: number; limit: number; extra?: string }) {
  const pct = limit > 0 ? Math.min(100, Math.round((used / limit) * 100)) : 0;
  const lvl = pct >= 90 ? "danger" : pct >= 70 ? "warn" : "";
  return (
    <div class="pool-bar-row xs">
      <div class="row gap-1" style="justify-content:space-between">
        <span class="muted">{label}</span>
        <span class="mono">
          {used} / {limit}
          {extra ? ` (${extra})` : ""}
        </span>
      </div>
      <div class="pool-track">
        <div class={`pool-fill ${lvl}`} style={`width:${pct}%`} />
      </div>
    </div>
  );
}

function Kv({ label, value }: { label: string; value: ComponentChildren }) {
  return (
    <div class="obs-kv">
      <span class="muted">{label}</span>
      <span>{value}</span>
    </div>
  );
}

function SettingRow({
  title,
  desc,
  children,
}: {
  title: string;
  desc: string;
  children: ComponentChildren;
}) {
  return (
    <div class="setting-row">
      <div class="setting-row-info">
        <strong>{title}</strong>
        <div class="muted small">{desc}</div>
      </div>
      {children}
    </div>
  );
}

function RuntimePanel() {
  const { locale, t } = useI18n();
  const [rt, setRt] = useState<RuntimeSnapshot | null>(null);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");

  const load = async () => {
    setLoading(true);
    setErr("");
    try {
      setRt(await getRuntime());
    } catch (e) {
      setErr(errorMessage(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load();
  }, []);

  const hasProxy = Boolean(
    rt && (rt.proxy.http_proxy || rt.proxy.https_proxy || rt.proxy.all_proxy || rt.proxy.no_proxy)
  );

  return (
    <section class="panel">
      <div class="panel-head">
        <h4>{t("Runtime & Diagnostics")}</h4>
        <div class="row gap-1">
          {rt && <CopyBtn text={JSON.stringify(rt, null, 2)} label={t("Copy JSON")} />}
          <button type="button" class="btn-ghost btn-xs" disabled={loading} onClick={() => void load()}>
            <Icon n="refresh" s={12} />
            <span>{loading ? t("Loading…") : t("Refresh")}</span>
          </button>
        </div>
      </div>

      {err && <div class="err-inline small">{err}</div>}
      {rt && (
        <>
          <div class="meta-inline mono small muted">
            <span>{t("Uptime")} {formatUptime(rt.process.uptime_ms)}</span>
            {rt.process.footprint_bytes != null ? (
              <span title={t("Physical footprint (matches macOS Activity Monitor; excludes shared system libraries)")}>
                {t("Mem")} {formatBytesCompact(rt.process.footprint_bytes)}
                {rt.process.rss_bytes != null ? ` (RSS ${formatBytesCompact(rt.process.rss_bytes)})` : ""}
              </span>
            ) : (
              rt.process.rss_bytes != null && <span>RSS {formatBytesCompact(rt.process.rss_bytes)}</span>
            )}
            {rt.process.open_fds != null && <span>FD {rt.process.open_fds}</span>}
            <span>
              DB {formatBytesCompact(rt.storage.db_bytes)} + WAL {formatBytesCompact(rt.storage.wal_bytes)}
            </span>
            <span>
              {rt.pools.active_branches} {t("branches")}
            </span>
            <span>
              {rt.pools.codemode_tasks.active} {t("tasks")}
            </span>
          </div>

          <details class="release-settings-details">
            <summary class="release-settings-summary">
              <Icon n="chevron" s={12} cls="chev" />
              <span>{t("Details")}</span>
            </summary>
            <div class="obs-detail-stack small" style="padding-top:8px">
              <div class="obs-section">
                <div class="muted xs">{t("Process & Tokio")}</div>
                <div class="obs-kv-grid mono xs">
                  <Kv label="PID" value={rt.process.pid} />
                  {rt.process.footprint_bytes != null && (
                    <Kv label="Footprint" value={formatBytesCompact(rt.process.footprint_bytes)} />
                  )}
                  {rt.process.rss_bytes != null && (
                    <Kv label="RSS" value={formatBytesCompact(rt.process.rss_bytes)} />
                  )}
                  <Kv label="Tokio workers" value={rt.tokio.workers} />
                  <Kv label="Alive tasks" value={rt.tokio.alive_tasks} />
                  <Kv label="Global queue" value={rt.tokio.global_queue_depth} />
                  <Kv label="JS threads" value={rt.pools.js_threads} />
                  <Kv
                    label={t("HLC drift")}
                    value={`${rt.hlc.drift_ms >= 0 ? "+" : ""}${rt.hlc.drift_ms}ms`}
                  />
                </div>
              </div>

              <div class="obs-section">
                <div class="muted xs">{t("SQLite & Storage")}</div>
                <div class="obs-kv-grid mono xs">
                  <Kv
                    label="DB / WAL / SHM"
                    value={`${formatBytesCompact(rt.storage.db_bytes)} / ${formatBytesCompact(rt.storage.wal_bytes)} / ${formatBytesCompact(rt.storage.shm_bytes)}`}
                  />
                  <Kv label="Schema / Mode" value={`v${rt.storage.user_version} / ${rt.storage.journal_mode}`} />
                  <Kv
                    label={`Pages / ${t("freelist")}`}
                    value={`${rt.storage.page_count}×${rt.storage.page_size}B (${rt.storage.freelist_count})`}
                  />
                  <Kv label={locale === "zh" ? "分支 / 消息 / 收件箱" : "Branches / messages / inbox"}
                    value={`${rt.storage.rows.branches} / ${rt.storage.rows.messages} / ${rt.storage.rows.inbox}`} />
                  <Kv label={locale === "zh" ? "输入计划 / 运行" : "Input plans / runs"}
                    value={`${rt.storage.rows.input_plans} / ${rt.storage.rows.runs}`} />
                  <Kv label={locale === "zh" ? "本地对象 / 缺失对象" : "Local blobs / missing blobs"}
                    value={`${rt.storage.rows.blobs} / ${rt.storage.missing_blobs}`} />
                  <Kv label={locale === "zh" ? "对象存储用量" : "Blob storage"} value={formatBytesCompact(rt.storage.blob_bytes)} />
                  <Kv
                    label={t("Writer batching")}
                    value={`${rt.storage.writer.write_batches_total} ${t("batches")}, ${t("avg")} ${rt.storage.writer.avg_batch_size}, ${rt.storage.writer.last_commit_ms}/${rt.storage.writer.max_commit_ms}ms, ${t("queue")} ${rt.storage.writer.queue_depth}`}
                  />
                </div>
              </div>

              <div class="obs-section">
                <div class="muted xs">{t("Concurrency pools")}</div>
                <div class="pool-grid">
                  <PoolBar
                    label="Codemode tasks"
                    used={rt.pools.codemode_tasks.active}
                    limit={rt.pools.codemode_tasks.limit}
                    extra={`fg:${rt.pools.codemode_tasks.foreground} bg:${rt.pools.codemode_tasks.background}`}
                  />
                  <PoolBar label="I/O slots" used={rt.pools.io_slots.used} limit={rt.pools.io_slots.limit} />
                  <PoolBar
                    label="Uploads"
                    used={rt.pools.uploads.inflight}
                    limit={rt.pools.uploads.limit}
                    extra={`${formatBytesCompact(rt.pools.uploads.bytes_used)}/${formatBytesCompact(rt.pools.uploads.bytes_limit)}`}
                  />
                  <PoolBar
                    label="Remote SSE relays"
                    used={rt.pools.sse.remote_relays}
                    limit={rt.pools.sse.remote_relays_limit}
                  />
                  <PoolBar
                    label="RPC outbound"
                    used={rt.pools.cluster_rpc.outbound_used}
                    limit={rt.pools.cluster_rpc.outbound_limit}
                  />
                  <PoolBar
                    label="RPC inbound (cap / exec)"
                    used={rt.pools.cluster_rpc.inbound_cap_used + rt.pools.cluster_rpc.inbound_exec_used}
                    limit={rt.pools.cluster_rpc.inbound_cap_limit + rt.pools.cluster_rpc.inbound_exec_limit}
                  />
                </div>
                <div class="meta-inline mono xs muted" style="padding-top:4px">
                  <span>{t("SSE streams")}: global {rt.pools.sse.global_subscribers}, branch {rt.pools.sse.branch_subscribers}, drafts {rt.pools.sse.active_drafts} ({formatBytesCompact(rt.pools.sse.active_draft_bytes)})</span>
                  <span>{t("lagged")}: {rt.pools.sse.lagged_resyncs}</span>
                  <span>{t("dedups")}: {rt.pools.sse.relayed_dedups}</span>
                </div>
              </div>

              <div class="obs-section">
                <div class="muted xs">
                  {t("Active MCP clients")} ({rt.mcp.active_clients.length} / {rt.mcp.enabled} enabled)
                </div>
                {rt.mcp.active_clients.length === 0 ? (
                  <div class="muted xs">{t("No active MCP clients.")}</div>
                ) : (
                  <div class="obs-table-wrap">
                    <table class="obs-table mono xs">
                      <thead>
                        <tr>
                          <th>Name</th>
                          <th>Transport</th>
                          <th>PID</th>
                          <th>Idle</th>
                          <th>Inflight</th>
                          <th>OAuth</th>
                        </tr>
                      </thead>
                      <tbody>
                        {rt.mcp.active_clients.map((mc) => (
                          <tr key={`${mc.branch_id}-${mc.server_id}`}>
                            <td>{mc.name}</td>
                            <td>{mc.transport}</td>
                            <td>{mc.pid ?? "—"}</td>
                            <td>{formatDuration(mc.idle_ms)}</td>
                            <td>{mc.inflight_calls}</td>
                            <td>{mc.oauth_status}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>

              <div class="obs-section">
                <div class="muted xs">{t("Proxy environment")}</div>
                {hasProxy ? (
                  <div class="meta-inline mono xs">
                    {rt.proxy.http_proxy && <span class="pill">HTTP={rt.proxy.http_proxy}</span>}
                    {rt.proxy.https_proxy && <span class="pill">HTTPS={rt.proxy.https_proxy}</span>}
                    {rt.proxy.all_proxy && <span class="pill">ALL={rt.proxy.all_proxy}</span>}
                    {rt.proxy.no_proxy && <span class="pill">NO_PROXY={rt.proxy.no_proxy}</span>}
                  </div>
                ) : (
                  <div class="muted xs">{t("No proxy variables configured.")}</div>
                )}
              </div>

              <details class="obs-l3-details">
                <summary class="obs-l3-summary xs" style="justify-content:flex-start">
                  <Icon n="chevron" s={11} cls="chev" />
                  <span>{t("Runtime JSON")}</span>
                </summary>
                <pre class="code-box obs-json-box">{JSON.stringify(rt, null, 2)}</pre>
              </details>
            </div>
          </details>
        </>
      )}
    </section>
  );
}

export function SystemTab({
  systemInfo,
  updateCheck,
  updateChecking,
  updateCheckErr,
  onOpenChangelog,
  onToast,
}: {
  systemInfo: SystemInfo | null;
  updateCheck: UpdateCheck | null;
  updateChecking: boolean;
  updateCheckErr: string;
  onOpenChangelog: () => void;
  onToast?: ToastFn;
}) {
  const { t } = useI18n();

  return (
    <div class="tab-stack">
      <SoftwareUpdatesPanel
        systemInfo={systemInfo}
        updateCheck={updateCheck}
        updateChecking={updateChecking}
        updateCheckErr={updateCheckErr}
        onOpenChangelog={onOpenChangelog}
        onToast={onToast}
      />
      <RuntimePanel />
      <SettingRow
        title={t("API Documentation")}
        desc={t("Scalar interactive reference & OpenAPI schema (loopback only)")}
      >
        <div class="row gap-1" style="flex-wrap:wrap">
          <a class="btn-ghost btn-sm row gap-1" href="/docs" target="_blank" rel="noopener noreferrer">
            <span>/docs</span>
            <Icon n="external" s={12} />
          </a>
          <a class="btn-ghost btn-sm row gap-1" href="/openapi.json" target="_blank" rel="noopener noreferrer">
            <span>/openapi.json</span>
            <Icon n="external" s={12} />
          </a>
        </div>
      </SettingRow>
    </div>
  );
}
