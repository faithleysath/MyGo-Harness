import type { TargetedSubmitEvent } from "preact";
import { useEffect, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "../api.ts";
import {
  checkForUpdates,
  refreshSystemInfo,
  triggerSystemRestart,
  triggerSystemUpdate,
} from "../appStore.ts";
import { formatRelTimeLoc, useI18n } from "../i18n.ts";
import type { LocalePref } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import { Markdown } from "../markdown.tsx";
import type { SystemInfo, ThemePref, UpdateCheck } from "../types.ts";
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

  const handleUpdate = async () => {
    setActionBusy(true);
    setConfirmUpdate(false);
    setError("");
    try {
      await triggerSystemUpdate();
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setActionBusy(false);
    }
  };

  const handleRestart = async () => {
    setActionBusy(true);
    setConfirmRestart(false);
    setError("");
    try {
      await triggerSystemRestart();
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setActionBusy(false);
    }
  };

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
                  {systemInfo.active_sessions > 0 && (
                    <span class="small muted">
                      {systemInfo.active_sessions} {t("running")}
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
      <div class="setting-row">
        <div class="setting-row-info">
          <strong>{t("Language")}</strong>
          <div class="muted small">{t("Interface display language")}</div>
        </div>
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
      </div>
      <div class="setting-row">
        <div class="setting-row-info">
          <strong>{t("Appearance")}</strong>
          <div class="muted small">{t("Theme preference across sessions")}</div>
        </div>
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
      </div>
      <div class="setting-row">
        <div class="setting-row-info">
          <strong>{t("API Documentation")}</strong>
          <div class="muted small">{t("Scalar interactive reference & OpenAPI schema (loopback only)")}</div>
        </div>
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
      </div>
      <div class="setting-row">
        <div class="setting-row-info">
          <strong>{t("Authentication")}</strong>
          <div class="muted small">{t("Clear stored Bearer token from this browser")}</div>
        </div>
        <button type="button" class="btn-danger-muted btn-sm" onClick={onSignOut}>
          <Icon n="key" s={13} />
          <span>{t("Sign out")}</span>
        </button>
      </div>
    </div>
  );
}
