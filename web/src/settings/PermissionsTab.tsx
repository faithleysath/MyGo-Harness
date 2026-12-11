import type { TargetedSubmitEvent } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { PROXIED_NODE_ID, apiFetch, errorMessage } from "../api.ts";
import { notifyServiceRestarting, triggerSystemRestart } from "../appStore.ts";
import { useI18n } from "../i18n.ts";
import type { Msg } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type {
  MacPermissionEntry,
  MacPermissionsSnapshot,
  MacRequestPermissionsResult,
  MacSetupSigningResult,
  SystemInfo,
} from "../types.ts";
import type { ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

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

export function PermissionsTab({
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
          reveal_app:
            ids.length === 0 ||
            ids.includes("full_disk_access") ||
            ids.includes("developer_tools") ||
            ids.includes("app_management"),
        },
      });
      setSnap(res.snapshot);
      armPolling();
      const noteText =
        res.notes.length > 0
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
      onToast?.(
        id === "reveal_app" ? t("Revealed MyGo Harness.app in Finder") : t("Opened System Settings"),
        "ok"
      );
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

  const canManagePermissions = !PROXIED_NODE_ID && snap?.can_prompt_gui;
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
                disabled={isBusy || signingBusy || !canManagePermissions}
                onClick={() => void handleRequest([p.id], [], p.id)}
              >
                <Icon n="bolt" s={12} />
                <span>{isBusy ? t("Requesting…") : t("Request")}</span>
              </button>
            )}
            <button
              type="button"
              class="btn-ghost btn-xs"
              disabled={busyId === `open:${p.id}` || !canManagePermissions}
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
                    disabled={busyId === `target:${target.bundle_id}` || !canManagePermissions}
                    onClick={() =>
                      void handleRequest(["automation"], [target.bundle_id], `target:${target.bundle_id}`)
                    }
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
                disabled={!customBundleId.trim() || !canManagePermissions || busyId !== ""}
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
    <div class="tab-stack">
      <section class="panel">
        <div class="panel-head">
          <h4>{t("macOS permissions")}</h4>
          <div class="row gap-1" style="flex-wrap:wrap">
            <button
              type="button"
              class="btn-ghost btn-xs"
              disabled={busyId === "open:reveal_app" || !canManagePermissions}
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
              disabled={loading || signingBusy || busyId !== "" || !canManagePermissions}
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

        <div class="muted small">
          {t("Grant once for unattended runs; permissions apply to MyGo Harness.app and its child commands.")}
        </div>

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
              {needsSigning && canManagePermissions && (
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
              {!PROXIED_NODE_ID && anyNeedsRestart && systemInfo?.can_restart && (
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
    </div>
  );
}
