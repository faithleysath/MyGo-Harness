import { useCallback, useEffect, useState } from "preact/hooks";
import { useI18n } from "./i18n.ts";
import type { LocalePref } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { ClusterTab } from "./settings/ClusterTab.tsx";
import { ExtensionsTab } from "./settings/ExtensionsTab.tsx";
import { GeneralTab } from "./settings/GeneralTab.tsx";
import { McpTab } from "./settings/McpTab.tsx";
import { ModelsTab } from "./settings/ModelsTab.tsx";
import { UsageTab } from "./settings/UsageTab.tsx";
import type { ClusterStatus, ExtensionSummary, ModelInfo, ProviderInfo, SessionInfo, SystemInfo, ThemePref, UpdateCheck } from "./types.ts";
import { ModalDialog } from "./ui.tsx";
import type { ToastItem } from "./ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

export type SettingsTabId = "models" | "mcp" | "extensions" | "cluster" | "usage" | "general";

export interface SettingsProps {
  open: boolean;
  providers: ProviderInfo[];
  models: ModelInfo[];
  extensions: ExtensionSummary[];
  sessions: SessionInfo[];
  clusterStatus?: ClusterStatus | null;
  hostClusterStatus?: ClusterStatus | null;
  nodeNameById?: Map<string, string>;
  mcpRefreshNonce: number;
  themePref: ThemePref;
  localePref: LocalePref;
  systemInfo: SystemInfo | null;
  updateCheck: UpdateCheck | null;
  updateChecking: boolean;
  updateCheckErr: string;
  initialTab?: SettingsTabId;
  initialSessionFilter?: string;
  onOpenChangelog: () => void;
  onSetThemePref: (pref: ThemePref) => void;
  onSetLocalePref: (pref: LocalePref) => void;
  onRefreshCatalog: () => Promise<void>;
  onClusterChanged: () => void;
  onToast?: ToastFn;
  onSignOut: () => void;
  onClose: () => void;
}

export function Settings({
  open,
  providers,
  models,
  extensions,
  sessions,
  clusterStatus,
  hostClusterStatus,
  nodeNameById,
  mcpRefreshNonce,
  themePref,
  localePref,
  systemInfo,
  updateCheck,
  updateChecking,
  updateCheckErr,
  initialTab,
  initialSessionFilter,
  onOpenChangelog,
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
  const [editingForm, setEditingForm] = useState(false);

  useEffect(() => {
    if (open) {
      setTab(initialTab || "models");
      setEditingForm(false);
    }
  }, [open, initialTab]);

  const handleEditingChange = useCallback((editing: boolean) => {
    setEditingForm(editing);
  }, []);

  const hasUpdate = Boolean(updateCheck?.update_available);
  const hasPendingExt = extensions.some(
    (e) => e.trust_status === "pending_approval" || e.trust_status === "hash_changed"
  );

  const tabs = [
    { id: "models" as const, label: t("Models & Providers"), icon: "sliders" as const },
    { id: "mcp" as const, label: t("MCP Servers"), icon: "plug" as const },
    { id: "extensions" as const, label: t("Extensions"), icon: "bolt" as const, dot: hasPendingExt },
    { id: "cluster" as const, label: t("Cluster"), icon: "globe" as const },
    { id: "usage" as const, label: t("Usage & Cost"), icon: "chart" as const },
    { id: "general" as const, label: t("General"), icon: "settings" as const, dot: hasUpdate },
  ];

  return (
    <ModalDialog
      open={open}
      onClose={onClose}
      ariaLabel={t("Settings")}
      className="modal"
      closeOnBackdrop={!editingForm}
    >
      <div class="modal-head">
        <span class="modal-title">{t("Settings")}</span>
        <button type="button" class="btn-icon" aria-label={t("Close settings")} onClick={onClose}>
          <Icon n="x" s={16} />
        </button>
      </div>
      <div class="settings-shell">
        <nav class="settings-nav no-scrollbar" aria-label={t("Settings")}>
          {tabs.map((tb) => (
            <button
              key={tb.id}
              type="button"
              class={`tab-btn ${tab === tb.id ? "active" : ""}`}
              aria-current={tab === tb.id ? "page" : undefined}
              onClick={() => {
                setTab(tb.id);
                setEditingForm(false);
              }}
            >
              <Icon n={tb.icon} s={14} />
              <span class="truncate">{tb.label}</span>
              {"dot" in tb && tb.dot && <span class="nav-dot" aria-hidden="true" />}
            </button>
          ))}
        </nav>
        <div class="modal-body no-scrollbar">
          {tab === "models" && (
            <ModelsTab
              providers={providers}
              models={models}
              onRefresh={onRefreshCatalog}
              onToast={onToast}
              onEditingChange={handleEditingChange}
            />
          )}
          {tab === "mcp" && (
            <McpTab
              refreshNonce={mcpRefreshNonce}
              onToast={onToast}
              onEditingChange={handleEditingChange}
            />
          )}
          {tab === "extensions" && (
            <ExtensionsTab
              extensions={extensions}
              clusterStatus={clusterStatus}
              onRefresh={onRefreshCatalog}
              onToast={onToast}
            />
          )}
          {tab === "cluster" && (
            <ClusterTab
              hostClusterStatus={hostClusterStatus}
              onClusterChanged={onClusterChanged}
              onToast={onToast}
            />
          )}
          {tab === "usage" && (
            <UsageTab
              models={models}
              sessions={sessions}
              nodeNameById={nodeNameById}
              initialSessionId={initialSessionFilter}
            />
          )}
          {tab === "general" && (
            <GeneralTab
              themePref={themePref}
              localePref={localePref}
              systemInfo={systemInfo}
              updateCheck={updateCheck}
              updateChecking={updateChecking}
              updateCheckErr={updateCheckErr}
              onOpenChangelog={onOpenChangelog}
              onSetThemePref={onSetThemePref}
              onSetLocalePref={onSetLocalePref}
              onToast={onToast}
              onSignOut={onSignOut}
            />
          )}
        </div>
      </div>
    </ModalDialog>
  );
}
