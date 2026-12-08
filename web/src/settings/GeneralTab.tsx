import type { ComponentChildren, TargetedSubmitEvent } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatBytesCompact, formatDuration, formatUptime, getRuntime } from "../api.ts";
import {
  checkForUpdates,
  notifyServiceRestarting,
  refreshSystemInfo,
  triggerSystemRestart,
  triggerSystemUpdate,
} from "../appStore.ts";
import { formatRelTimeLoc, useI18n } from "../i18n.ts";
import type { LocalePref, Msg } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import { Markdown } from "../markdown.tsx";
import { CopyBtn } from "../ui.tsx";
import type {
  MacPermissionEntry,
  MacPermissionsSnapshot,
  MacRequestPermissionsResult,
  MacSetupSigningResult,
  RuntimeSnapshot,
  SystemInfo,
  ThemePref,
  UpdateCheck,
} from "../types.ts";
import { InlineConfirm } from "../ui.tsx";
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
    void loadSettings();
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
            {systemInfo.can_restart ? (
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
            )}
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
              {systemInfo?.can_update && latest.has_asset && (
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

      <details class="release-settings-details">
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
      </details>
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
  const { t } = useI18n();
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
                  <Kv
                    label="Rows"
                    value={`B:${rt.storage.rows.branches} G:${rt.storage.rows.commits} I:${rt.storage.rows.items} C:${rt.storage.rows.llm_calls} A:${rt.storage.rows.attachments}`}
                  />
                  <Kv
                    label="Attachments"
                    value={`${formatBytesCompact(rt.storage.attachment_bytes)}${rt.storage.missing_attachments > 0 ? ` (${rt.storage.missing_attachments} missing)` : ""}`}
                  />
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

const PERM_COPY: Record<string, { name: Msg; desc: Msg }> = {
  full_disk_access: {
    name: "Full Disk Access",
    desc: "Covers Desktop, Documents, Downloads, external & network drives, Mail, Safari and Messages.",
  },
  accessibility: {
    name: "Accessibility",
    desc: "Control macOS UI elements, windows and simulated mouse/keyboard actions.",
  },
  automation: {
    name: "Automation",
    desc: "Allow MyGo to script and control other Mac apps (granted per target app).",
  },
  local_network: {
    name: "Local Network",
    desc: "Connect directly to LAN peers and local services on your subnet.",
  },
  screen_recording: {
    name: "Screen Recording",
    desc: "Capture screenshots and inspect window contents across displays.",
  },
  developer_tools: {
    name: "Developer Tools",
    desc: "Run locally compiled unsigned binaries without Gatekeeper friction.",
  },
  app_management: {
    name: "App Management",
    desc: "Install, update or remove apps inside /Applications (e.g. brew upgrade --cask).",
  },
  input_monitoring: {
    name: "Input Monitoring",
    desc: "Passively monitor global keyboard/mouse events (only needed for global hotkey listeners).",
  },
};

const PERM_PILLS: Record<string, [string, Msg]> = {
  granted: ["pill pill-succeeded", "Granted"],
  denied: ["pill pill-failed", "Not granted"],
  partial: ["pill pill-paused", "Partial"],
  not_determined: ["pill pill-paused", "Not asked"],
  not_running: ["pill", "App not running"],
};

function permStatusPill(status: string, t: (s: Msg) => string): { cls: string; label: string } {
  const [cls, key] = PERM_PILLS[status] || ["pill", "Check in Settings"];
  return { cls, label: t(key) };
}

function MacPermissionsPanel({
  systemInfo,
  onToast,
}: {
  systemInfo: SystemInfo | null;
  onToast?: ToastFn;
}) {
  const { t } = useI18n();
  const [snap, setSnap] = useState<MacPermissionsSnapshot | null>(null);
  const [loading, setLoading] = useState(true);
  const [busyId, setBusyId] = useState<string>("");
  const [signingBusy, setSigningBusy] = useState(false);
  const [restarting, setRestarting] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [customBundleId, setCustomBundleId] = useState("");
  const pollUntilRef = useRef(0);

  const load = async (silent = false) => {
    if (!silent) setLoading(true);
    try {
      const data = await apiFetch<MacPermissionsSnapshot>("/system/permissions");
      setSnap(data);
      if (!silent) setError("");
    } catch (err) {
      if (!silent) setError(errorMessage(err));
    } finally {
      if (!silent) setLoading(false);
    }
  };

  useEffect(() => {
    void load(false);
    const onFocus = () => void load(true);
    window.addEventListener("focus", onFocus);
    const timer = window.setInterval(() => {
      if (Date.now() < pollUntilRef.current) {
        void load(true);
      }
    }, 2500);
    return () => {
      window.removeEventListener("focus", onFocus);
      window.clearInterval(timer);
    };
  }, []);

  const armPolling = () => {
    pollUntilRef.current = Date.now() + 90_000;
  };

  const handleSetupSigning = async (): Promise<boolean> => {
    setSigningBusy(true);
    setError("");
    setNotice(t("Local signing enabled. Confirm Touch ID / password on Mac if prompted."));
    try {
      const res = await apiFetch<MacSetupSigningResult>("/system/permissions/setup-signing", {
        method: "POST",
      });
      setNotice(res.message);
      onToast?.(res.message, "ok");
      if (res.restarting) {
        notifyServiceRestarting();
      } else {
        await load(true);
      }
      return !res.restarting;
    } catch (err) {
      setError(errorMessage(err));
      setNotice("");
      return false;
    } finally {
      setSigningBusy(false);
    }
  };

  const handleRequest = async (ids: string[], automationTargets: string[] = [], label = "all") => {
    setBusyId(label);
    setError("");
    try {
      const res = await apiFetch<MacRequestPermissionsResult>("/system/permissions/request", {
        method: "POST",
        body: {
          ids,
          automation_targets: automationTargets,
          open_settings: true,
          reveal_app: ids.length === 0 || ids.includes("full_disk_access") || ids.includes("developer_tools") || ids.includes("app_management"),
        },
      });
      setSnap(res.snapshot);
      armPolling();
      const noteText = res.notes.length > 0
        ? res.notes.join(" ")
        : t("Permission prompts triggered. Toggle remaining items in System Settings.");
      setNotice(noteText);
      onToast?.(t("Permission prompts triggered. Toggle remaining items in System Settings."), "ok");
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setBusyId("");
    }
  };

  const handleOneClickAll = async () => {
    if (!snap) return;
    if (!snap.signing.persists_across_updates && snap.can_prompt_gui) {
      const readyNow = await handleSetupSigning();
      if (!readyNow) return;
    }
    await handleRequest([], [], "all");
  };

  const handleOpenSettings = async (id: string, revealApp: boolean) => {
    setBusyId(`open:${id}`);
    setError("");
    try {
      await apiFetch<void>("/system/permissions/open-settings", {
        method: "POST",
        body: { id, reveal_app: revealApp },
      });
      armPolling();
      onToast?.(id === "reveal_app" ? t("Revealed MyGo Harness.app in Finder") : t("Opened System Settings"), "ok");
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setBusyId("");
    }
  };

  const handleRestartToApply = async () => {
    setRestarting(true);
    setError("");
    try {
      await triggerSystemRestart();
      window.setTimeout(() => void load(true), 2200);
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setRestarting(false);
    }
  };

  const submitCustomTarget = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const trimmed = customBundleId.trim();
    if (!trimmed) return;
    await handleRequest(["automation"], [trimmed], `target:${trimmed}`);
    setCustomBundleId("");
  };

  const isRemoteHost = !["localhost", "127.0.0.1", "::1"].includes(window.location.hostname);
  const needsSigning = Boolean(snap && !snap.signing.persists_across_updates);
  const signingModeLabel =
    snap?.signing.mode === "developer_id"
      ? t("Developer ID")
      : snap?.signing.mode === "self_signed"
        ? t("Self-signed")
        : snap?.signing.mode === "unsigned"
          ? t("Unsigned")
          : t("Ad-hoc (resets on update)");
  const anyNeedsRestart = Boolean(
    snap?.permissions.some((p) => p.group === "core" && p.needs_restart && p.status !== "granted")
  );
  const corePerms = snap?.permissions.filter((p) => p.group === "core") || [];
  const optPerms = snap?.permissions.filter((p) => p.group === "optional") || [];

  const renderPermissionRow = (p: MacPermissionEntry) => {
    const copy = PERM_COPY[p.id];
    const pill = permStatusPill(p.status, t);
    const isBusy = busyId === p.id || busyId === "all";
    return (
      <div class="perm-row" key={p.id}>
        <div class="perm-row-head">
          <div class="perm-row-info">
            <div class="row gap-1" style="flex-wrap:wrap;align-items:center">
              <strong>{copy ? t(copy.name) : p.id}</strong>
              <span class={pill.cls}>{pill.label}</span>
              {p.group === "optional" && <span class="pill">{t("Optional")}</span>}
              {p.trigger_mode === "settings_only" && p.status !== "granted" && (
                <span class="muted xs">{t("Drag MyGo Harness.app or click +")}</span>
              )}
              {p.needs_restart && p.status !== "granted" && (
                <span class="muted xs">{t("Restart required after toggling")}</span>
              )}
            </div>
            {copy && <div class="muted xs">{t(copy.desc)}</div>}
          </div>
          <div class="row gap-1" style="flex-wrap:wrap">
            {p.trigger_mode !== "settings_only" && (
              <button
                type="button"
                class="btn-ghost btn-xs"
                disabled={isBusy || signingBusy || !snap?.can_prompt_gui}
                onClick={() => void handleRequest([p.id], [], p.id)}
              >
                <Icon n="bolt" s={12} />
                <span>{isBusy ? t("Requesting…") : t("Request")}</span>
              </button>
            )}
            <button
              type="button"
              class="btn-ghost btn-xs"
              disabled={busyId === `open:${p.id}` || !snap?.can_prompt_gui}
              onClick={() => void handleOpenSettings(p.id, p.trigger_mode === "settings_only")}
            >
              <Icon n="external" s={12} />
              <span>{t("Open Settings")}</span>
            </button>
          </div>
        </div>

        {p.id === "automation" && p.targets && (
          <>
            <div class="perm-targets">
              {p.targets.map((target) => {
                const tp = permStatusPill(target.status, t);
                return (
                  <button
                    key={target.bundle_id}
                    type="button"
                    class="btn-ghost btn-xs row gap-1"
                    title={`${target.bundle_id} — ${tp.label}`}
                    disabled={busyId === `target:${target.bundle_id}` || !snap?.can_prompt_gui}
                    onClick={() => void handleRequest(["automation"], [target.bundle_id], `target:${target.bundle_id}`)}
                  >
                    <span>{target.name}</span>
                    <span class={tp.cls}>{tp.label}</span>
                  </button>
                );
              })}
            </div>
            <form class="perm-custom-row" onSubmit={submitCustomTarget}>
              <input
                type="text"
                class="input-sm mono"
                value={customBundleId}
                placeholder={t("Add target Bundle ID (e.g. com.apple.mail)")}
                onInput={(e) => setCustomBundleId((e.target as HTMLInputElement).value)}
              />
              <button
                type="submit"
                class="btn-ghost btn-xs"
                disabled={!customBundleId.trim() || !snap?.can_prompt_gui || busyId !== ""}
              >
                <Icon n="plus" s={12} />
                <span>{t("Request")}</span>
              </button>
            </form>
          </>
        )}
      </div>
    );
  };

  return (
    <section class="panel">
      <div class="panel-head">
        <h4>{t("macOS permissions")}</h4>
        <div class="row gap-1" style="flex-wrap:wrap">
          <button
            type="button"
            class="btn-ghost btn-xs"
            disabled={busyId === "open:reveal_app" || !snap?.can_prompt_gui}
            onClick={() => void handleOpenSettings("reveal_app", false)}
          >
            <Icon n="external" s={12} />
            <span>{t("Locate MyGo Harness.app")}</span>
          </button>
          <button
            type="button"
            class="btn-ghost btn-xs"
            disabled={loading}
            onClick={() => void load(false)}
          >
            <Icon n="refresh" s={12} />
            <span>{t("Refresh")}</span>
          </button>
          <button
            type="button"
            class="btn-primary btn-xs"
            disabled={loading || signingBusy || busyId !== "" || !snap?.can_prompt_gui}
            onClick={() => void handleOneClickAll()}
          >
            <Icon n="bolt" s={12} />
            <span>
              {signingBusy
                ? t("Setting up signing…")
                : busyId === "all"
                  ? t("Requesting…")
                  : needsSigning
                    ? t("Setup signing & request all")
                    : t("One-click request all")}
            </span>
          </button>
        </div>
      </div>

      <div class="muted small">{t("Grant once for unattended runs; permissions apply to MyGo Harness.app and its child commands.")}</div>

      {snap?.can_prompt_gui && (
        <details class="release-settings-details">
          <summary class="release-settings-summary">
            <Icon n="chevron" s={12} cls="chev" />
            <span>{t("Setup guide")}</span>
          </summary>
          <div class="probe-box small muted" style="margin-top:8px">
            {t("Tip: Items like Full Disk Access, Developer Tools and App Management never appear automatically — click \"Locate MyGo Harness.app\" and drag MyGo Harness.app into the Settings list (or click '+'). If macOS asks to \"Quit & Reopen\", click \"Later\" and use \"Restart to apply\" once done.")}
          </div>
        </details>
      )}

      {snap && (
        <div class="system-meta-row">
          <div class="row gap-1" style="flex-wrap:wrap;min-width:0">
            <span class="pill mono" title={snap.bundle.executable_path}>
              {snap.bundle.bundle_path || snap.bundle.executable_path}
            </span>
            <span class={snap.signing.persists_across_updates ? "pill pill-succeeded" : "pill pill-paused"}>
              {snap.signing.persists_across_updates
                ? `${signingModeLabel} (${t("Persists across updates")})`
                : signingModeLabel}
            </span>
          </div>
          <div class="row gap-1" style="flex-wrap:wrap">
            {needsSigning && snap.can_prompt_gui && (
              <button
                type="button"
                class="btn-ghost btn-xs"
                disabled={signingBusy}
                onClick={() => void handleSetupSigning()}
              >
                <Icon n="key" s={12} />
                <span>{signingBusy ? t("Setting up signing…") : t("Enable local signing")}</span>
              </button>
            )}
            {anyNeedsRestart && systemInfo?.can_restart && (
              <button
                type="button"
                class="btn-ghost btn-xs"
                disabled={restarting}
                onClick={() => void handleRestartToApply()}
              >
                <Icon n="rotateCw" s={12} />
                <span>{t("Restart to apply")}</span>
              </button>
            )}
          </div>
        </div>
      )}

      {snap && !snap.can_prompt_gui && (
        <div class="err-inline" role="alert">
          {t("System-scope LaunchDaemon cannot display macOS permission dialogs. Use the user-scope service instead.")}
        </div>
      )}

      {isRemoteHost && snap?.can_prompt_gui && (
        <div class="probe-box small muted">
          {t("Permission dialogs and System Settings open on the Mac desktop.")}
        </div>
      )}

      {error && (
        <div class="err-inline" role="alert">
          {error}
        </div>
      )}

      {notice && (
        <div class="probe-box probe-ok small" role="status">
          {notice}
        </div>
      )}

      {loading && !snap && <div class="muted small">{t("Loading…")}</div>}

      {snap && (
        <div class="perm-list">
          {corePerms.map(renderPermissionRow)}
          {optPerms.map(renderPermissionRow)}
        </div>
      )}
    </section>
  );
}

export function GeneralTab({
  themePref,
  localePref,
  systemInfo,
  updateCheck,
  updateChecking,
  updateCheckErr,
  onOpenChangelog,
  onSetThemePref,
  onSetLocalePref,
  onToast,
  onSignOut,
}: {
  themePref: ThemePref;
  localePref: LocalePref;
  systemInfo: SystemInfo | null;
  updateCheck: UpdateCheck | null;
  updateChecking: boolean;
  updateCheckErr: string;
  onOpenChangelog: () => void;
  onSetThemePref: (pref: ThemePref) => void;
  onSetLocalePref: (pref: LocalePref) => void;
  onToast?: ToastFn;
  onSignOut: () => void;
}) {
  const { t } = useI18n();
  const [gcBusy, setGcBusy] = useState(false);

  const handleStorageCleanup = async () => {
    if (gcBusy) return;
    setGcBusy(true);
    try {
      const res = await apiFetch<{ removed_commits: number }>("/graph/gc", { method: "POST" });
      onToast?.(
        res.removed_commits > 0
          ? `${t("Cleaned orphan commits")}: ${res.removed_commits}`
          : t("No unreachable orphan commits to clean"),
        "ok"
      );
    } catch (e) {
      onToast?.(errorMessage(e), "danger");
    } finally {
      setGcBusy(false);
    }
  };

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
      {systemInfo?.os === "macos" && (
        <MacPermissionsPanel systemInfo={systemInfo} onToast={onToast} />
      )}
      <SettingRow title={t("Language")} desc={t("Interface display language")}>
        <div class="segmented">
          {(
            [
              ["auto", t("Auto"), true],
              ["zh", "中文", false],
              ["en", "English", false],
            ] as const
          ).map(([val, label, hasIcon]) => (
            <button
              key={val}
              type="button"
              class={`seg-btn ${localePref === val ? "active" : ""}`}
              onClick={() => onSetLocalePref(val)}
            >
              {hasIcon && <Icon n="globe" s={13} />}
              <span>{label}</span>
            </button>
          ))}
        </div>
      </SettingRow>
      <SettingRow title={t("Appearance")} desc={t("Theme preference across sessions")}>
        <div class="segmented">
          {(
            [
              ["system", t("System"), "monitor"],
              ["light", t("Light"), "sun"],
              ["dark", t("Dark"), "moon"],
            ] as const
          ).map(([val, label, icon]) => (
            <button
              key={val}
              type="button"
              class={`seg-btn ${themePref === val ? "active" : ""}`}
              onClick={() => onSetThemePref(val)}
            >
              <Icon n={icon} s={13} />
              <span>{label}</span>
            </button>
          ))}
        </div>
      </SettingRow>
      <SettingRow
        title={t("Storage maintenance")}
        desc={t("Clean up unused history records")}
      >
        <button
          type="button"
          class="btn-ghost btn-sm"
          disabled={gcBusy}
          onClick={() => void handleStorageCleanup()}
        >
          <Icon n="trash" s={13} />
          <span>{gcBusy ? t("Cleaning…") : t("Clean up")}</span>
        </button>
      </SettingRow>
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
      <SettingRow title={t("Authentication")} desc={t("Clear stored Bearer token from this browser")}>
        <button type="button" class="btn-danger-muted btn-sm" onClick={onSignOut}>
          <Icon n="key" s={13} />
          <span>{t("Sign out")}</span>
        </button>
      </SettingRow>
      <RuntimePanel />
    </div>
  );
}
