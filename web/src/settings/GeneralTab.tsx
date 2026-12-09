import type { ComponentChildren } from "preact";
import { useState } from "preact/hooks";
import { apiFetch, errorMessage } from "../api.ts";
import { useI18n } from "../i18n.ts";
import type { LocalePref } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { ThemePref } from "../types.ts";
import { ConfirmDialog, Spinner } from "../ui.tsx";
import type { ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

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
  const [gcBusy, setGcBusy] = useState(false);
  const [confirmSignOut, setConfirmSignOut] = useState(false);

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
      <SettingRow title={t("Language")} desc={t("Interface display language")}>
        <div class="segmented" role="group" aria-label={t("Language")}>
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
              aria-pressed={localePref === val}
              onClick={() => onSetLocalePref(val)}
            >
              {hasIcon && <Icon n="globe" s={13} />}
              <span>{label}</span>
            </button>
          ))}
        </div>
      </SettingRow>

      <SettingRow title={t("Appearance")} desc={t("Theme preference across sessions")}>
        <div class="segmented" role="group" aria-label={t("Appearance")}>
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
              aria-pressed={themePref === val}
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
          {gcBusy ? <Spinner size={12} /> : <Icon n="trash" s={13} />}
          <span>{gcBusy ? t("Cleaning…") : t("Clean up")}</span>
        </button>
      </SettingRow>

      <SettingRow title={t("Authentication")} desc={t("Clear stored Bearer token from this browser")}>
        <button type="button" class="btn-danger-muted btn-sm" onClick={() => setConfirmSignOut(true)}>
          <Icon n="key" s={13} />
          <span>{t("Sign out")}</span>
        </button>
      </SettingRow>

      <ConfirmDialog
        open={confirmSignOut}
        title={t("Sign out of this browser?")}
        description={t("You will need the daemon Bearer token (or tray shortcut) to reconnect.")}
        confirmLabel={t("Sign out")}
        danger
        onConfirm={() => {
          setConfirmSignOut(false);
          onSignOut();
        }}
        onCancel={() => setConfirmSignOut(false)}
      />
    </div>
  );
}
