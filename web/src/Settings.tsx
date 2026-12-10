import { useCallback, useEffect, useState } from "preact/hooks";
import { useI18n } from "./i18n.ts";
import type { LocalePref, Msg } from "./i18n.ts";
import { Icon, type IconName } from "./Icons.tsx";
import { ClusterTab } from "./settings/ClusterTab.tsx";
import { ExtensionsTab } from "./settings/ExtensionsTab.tsx";
import { GeneralTab } from "./settings/GeneralTab.tsx";
import { McpTab } from "./settings/McpTab.tsx";
import { ModelsTab } from "./settings/ModelsTab.tsx";
import { PermissionsTab } from "./settings/PermissionsTab.tsx";
import { SystemTab } from "./settings/SystemTab.tsx";
import type {
  ClusterStatus,
  ExtensionSummary,
  ModelInfo,
  ProviderInfo,
  SystemInfo,
  ThemePref,
  UpdateCheck,
} from "./types.ts";
import { ModalDialog } from "./ui.tsx";
import type { ToastItem } from "./ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

export type SettingsTabId = "models" | "mcp" | "extensions" | "cluster" | "general" | "permissions" | "system";

export interface SettingsProps {
  open: boolean;
  providers: ProviderInfo[];
  models: ModelInfo[];
  extensions: ExtensionSummary[];
  clusterStatus?: ClusterStatus | null;
  hostClusterStatus?: ClusterStatus | null;
  mcpRefreshNonce: number;
  themePref: ThemePref;
  localePref: LocalePref;
  systemInfo: SystemInfo | null;
  updateCheck: UpdateCheck | null;
  updateChecking: boolean;
  updateCheckErr: string;
  initialTab?: SettingsTabId;
  onOpenChangelog: () => void;
  onSetThemePref: (pref: ThemePref) => void;
  onSetLocalePref: (pref: LocalePref) => void;
  onRefreshCatalog: () => Promise<void>;
  onClusterChanged: () => void;
  onToast?: ToastFn;
  onSignOut: () => void;
  onClose: () => void;
}

interface NavGroup {
  labelKey: Msg;
  items: Array<{ id: SettingsTabId; labelKey: Msg; icon: IconName; dot?: boolean }>;
}

export function Settings({
  open,
  providers,
  models,
  extensions,
  clusterStatus,
  hostClusterStatus,
  mcpRefreshNonce,
  themePref,
  localePref,
  systemInfo,
  updateCheck,
  updateChecking,
  updateCheckErr,
  initialTab,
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

  const isMac = systemInfo?.os === "macos";
  const hasUpdate = Boolean(updateCheck?.update_available);

  useEffect(() => {
    if (!isMac && tab === "permissions") {
      setTab("system");
    }
  }, [isMac, tab]);

  const navGroups: NavGroup[] = [
    {
      labelKey: "AI & Capabilities",
      items: [
        { id: "models", labelKey: "Models & Providers", icon: "sliders" },
        { id: "mcp", labelKey: "MCP Servers", icon: "plug" },
        { id: "extensions", labelKey: "Extensions", icon: "bolt" },
      ],
    },
    {
      labelKey: "Network & Sync",
      items: [{ id: "cluster", labelKey: "Cluster", icon: "globe" }],
    },
    {
      labelKey: "Preferences & System",
      items: [
        { id: "general", labelKey: "General", icon: "settings" },
        ...(isMac
          ? [{ id: "permissions" as const, labelKey: "macOS permissions" as Msg, icon: "shield" as IconName }]
          : []),
        { id: "system", labelKey: "System & Updates", icon: "activity", dot: hasUpdate },
      ],
    },
  ];

  const activeTitle = (() => {
    for (const g of navGroups) {
      const hit = g.items.find((it) => it.id === tab);
      if (hit) return t(hit.labelKey);
    }
    return t("Settings");
  })();

  return (
    <ModalDialog
      open={open}
      onClose={onClose}
      ariaLabel={t("Settings")}
      className="modal"
      closeOnBackdrop={!editingForm}
    >
      <div class="modal-head">
        <div class="row gap-2">
          <span class="modal-title">{t("Settings")}</span>
          <span class="meta-div" aria-hidden="true" />
          <span class="small muted">{activeTitle}</span>
        </div>
        <button type="button" class="btn-icon" aria-label={t("Close settings")} onClick={onClose}>
          <Icon n="x" s={16} />
        </button>
      </div>
      <div class="settings-shell">
        <nav class="settings-nav no-scrollbar" aria-label={t("Settings")}>
          {navGroups.map((group) => (
            <div key={group.labelKey} class="settings-nav-group">
              <div class="settings-nav-heading">{t(group.labelKey)}</div>
              {group.items.map((tb) => (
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
                  <span class="truncate">{t(tb.labelKey)}</span>
                  {tb.dot && <span class="nav-dot" aria-hidden="true" />}
                </button>
              ))}
            </div>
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
          {tab === "general" && (
            <GeneralTab
              themePref={themePref}
              localePref={localePref}
              onSetThemePref={onSetThemePref}
              onSetLocalePref={onSetLocalePref}
              onOpenStorage={() => setTab("system")}
              onSignOut={onSignOut}
            />
          )}
          {tab === "permissions" && isMac && (
            <PermissionsTab systemInfo={systemInfo} onToast={onToast} />
          )}
          {tab === "system" && (
            <SystemTab
              systemInfo={systemInfo}
              updateCheck={updateCheck}
              updateChecking={updateChecking}
              updateCheckErr={updateCheckErr}
              onOpenChangelog={onOpenChangelog}
              onToast={onToast}
            />
          )}
        </div>
      </div>
    </ModalDialog>
  );
}
