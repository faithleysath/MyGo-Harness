import { useEffect, useRef, useState } from "preact/hooks";
import { useI18n } from "./i18n.ts";
import type { LocalePref } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { ClusterTab } from "./settings/ClusterTab.tsx";
import { GeneralTab } from "./settings/GeneralTab.tsx";
import { McpTab } from "./settings/McpTab.tsx";
import { ModelsTab } from "./settings/ModelsTab.tsx";
import { UsageTab } from "./settings/UsageTab.tsx";
import type { ModelInfo, ProviderInfo, SessionInfo, ThemePref } from "./types.ts";
import type { ToastItem } from "./ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

export type SettingsTabId = "models" | "mcp" | "cluster" | "usage" | "general";

export interface SettingsProps {
  providers: ProviderInfo[];
  models: ModelInfo[];
  sessions: SessionInfo[];
  mcpRefreshNonce: number;
  themePref: ThemePref;
  localePref: LocalePref;
  initialTab?: SettingsTabId;
  initialSessionFilter?: string;
  onSetThemePref: (pref: ThemePref) => void;
  onSetLocalePref: (pref: LocalePref) => void;
  onRefreshCatalog: () => Promise<void>;
  onClusterChanged: () => void;
  onToast?: ToastFn;
  onSignOut: () => void;
  onClose: () => void;
}

export function Settings({
  providers,
  models,
  sessions,
  mcpRefreshNonce,
  themePref,
  localePref,
  initialTab,
  initialSessionFilter,
  onSetThemePref,
  onSetLocalePref,
  onRefreshCatalog,
  onClusterChanged,
  onToast,
  onSignOut,
  onClose,
}: SettingsProps) {
  const { t } = useI18n();
  const [tab, setTab] = useState<SettingsTabId>(initialTab || "models");
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onCloseRef.current();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const tabs = [
    { id: "models" as const, label: t("Models & Providers"), icon: "sliders" as const },
    { id: "mcp" as const, label: t("MCP Servers"), icon: "plug" as const },
    { id: "cluster" as const, label: t("Cluster"), icon: "globe" as const },
    { id: "usage" as const, label: t("Usage & Cost"), icon: "chart" as const },
    { id: "general" as const, label: t("General"), icon: "settings" as const },
  ];

  return (
    <div class="modal-backdrop" onClick={onClose}>
      <div class="modal" role="dialog" aria-modal="true" aria-label={t("Settings")} onClick={(e) => e.stopPropagation()}>
        <div class="modal-head">
          <span class="modal-title">{t("Settings")}</span>
          <button type="button" class="btn-icon" aria-label={t("Close settings")} onClick={onClose}>
            <Icon n="x" s={16} />
          </button>
        </div>
        <div class="settings-shell">
          <nav class="settings-nav" aria-label={t("Settings")}>
            {tabs.map((tb) => (
              <button
                key={tb.id}
                type="button"
                class={`tab-btn ${tab === tb.id ? "active" : ""}`}
                aria-current={tab === tb.id ? "page" : undefined}
                onClick={() => setTab(tb.id)}
              >
                <Icon n={tb.icon} s={14} />
                <span class="truncate">{tb.label}</span>
              </button>
            ))}
          </nav>
          <div class="modal-body">
            {tab === "models" && (
              <ModelsTab providers={providers} models={models} onRefresh={onRefreshCatalog} onToast={onToast} />
            )}
            {tab === "mcp" && <McpTab refreshNonce={mcpRefreshNonce} onToast={onToast} />}
            {tab === "cluster" && <ClusterTab onClusterChanged={onClusterChanged} onToast={onToast} />}
            {tab === "usage" && (
              <UsageTab models={models} sessions={sessions} initialSessionId={initialSessionFilter} />
            )}
            {tab === "general" && (
              <GeneralTab
                themePref={themePref}
                localePref={localePref}
                onSetThemePref={onSetThemePref}
                onSetLocalePref={onSetLocalePref}
                onToast={onToast}
                onSignOut={onSignOut}
              />
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
