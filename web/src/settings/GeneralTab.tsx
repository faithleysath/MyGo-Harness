import type { TargetedSubmitEvent } from "preact";
import { useEffect, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "../api.ts";
import { useI18n } from "../i18n.ts";
import type { LocalePref } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { ThemePref } from "../types.ts";
import type { ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

interface ReleaseSettings {
  release_channel: "stable" | "prerelease";
  release_source: string;
}

function ReleaseSettingsPanel({ onToast }: { onToast?: ToastFn }) {
  const { t } = useI18n();
  const [settings, setSettings] = useState<ReleaseSettings | null>(null);
  const [savedSnapshot, setSavedSnapshot] = useState<ReleaseSettings | null>(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);

  const load = async () => {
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

  useEffect(() => { void load(); }, []);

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
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setSaving(false);
    }
  };

  return (
    <section class="panel">
      <div class="panel-head"><h4>{t("Software updates")}</h4></div>
      <p class="muted small" style="margin:0">{t("These settings apply only to this node. Command-line options and environment variables take precedence.")}</p>
      {error && <div class="err-inline" role="alert">{error}</div>}
      {loading && <div class="muted small" role="status">{t("Loading…")}</div>}
      {!loading && !settings && <button type="button" class="btn-ghost btn-xs" onClick={() => void load()}>{t("Try again")}</button>}
      {settings && (
        <form class="form-box" onSubmit={save}>
          <label class="field">
            <span>{t("Release channel")}</span>
            <select value={settings.release_channel} disabled={saving} onChange={(e) => {
              setSettings({ ...settings, release_channel: e.currentTarget.value as ReleaseSettings["release_channel"] });
            }}>
              <option value="stable">{t("Stable releases")}</option>
              <option value="prerelease">{t("Include prereleases")}</option>
            </select>
          </label>
          <label class="field">
            <span>{t("Release source")}</span>
            <input value={settings.release_source} disabled={saving} autoComplete="off" placeholder="owner/repository or https://…" onInput={(e) => {
              setSettings({ ...settings, release_source: e.currentTarget.value });
            }} />
            <span class="muted small">{t("Leave blank to use the built-in default source.")}</span>
          </label>
          <div class="row gap-1">
            <button type="submit" class="btn-primary btn-xs" disabled={saving || !isDirty}>{saving ? t("Saving…") : t("Save")}</button>
          </div>
        </form>
      )}
    </section>
  );
}

export function GeneralTab({
  themePref,
  localePref,
  onSetThemePref,
  onSetLocalePref,
  onToast,
  onSignOut,
}: {
  themePref: ThemePref;
  localePref: LocalePref;
  onSetThemePref: (pref: ThemePref) => void;
  onSetLocalePref: (pref: LocalePref) => void;
  onToast?: ToastFn;
  onSignOut: () => void;
}) {
  const { t } = useI18n();
  return (
    <div class="tab-stack">
      <ReleaseSettingsPanel onToast={onToast} />
      <div class="setting-row">
        <div>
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
        <div>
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
        <div>
          <strong>{t("API Documentation")}</strong>
          <div class="muted small">{t("Scalar interactive reference & OpenAPI schema (loopback only)")}</div>
        </div>
        <div class="row gap-1">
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
        <div>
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
