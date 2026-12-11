import { ShellContext } from "./context.ts";
import { useEffect, useMemo } from "preact/hooks";
import { PROXIED_NODE_ID, nodeWebuiUrl } from "../api.ts";
import { setAuthed, useAppSelector } from "../appStore.ts";
import { SAFE_MODE, safeModeUrl } from "../ExtHost.tsx";
import { I18nContext } from "../i18n.ts";
import { BrandMark, Icon } from "../Icons.tsx";
import { MarkdownActionsContext } from "../markdown.tsx";
import { Sidebar } from "../Sidebar.tsx";
import { Spinner } from "../ui.tsx";
import { useBootstrap } from "./bootstrap.ts";
import { useShell } from "./useShell.ts";
import { ShellShortcuts } from "./ShellShortcuts.tsx";
import { WorkspaceStage } from "./WorkspaceStage.tsx";
import { GlobalModals } from "./GlobalModals.tsx";
import { Toasts } from "./Toasts.tsx";
import { TokenGate } from "./TokenGate.tsx";

export function App() {
  useBootstrap();
  const shell = useShell();
  const {
    themePref, localePref, locale, t, cycleTheme, cycleLocale, openSettings, markdownActions
  } = shell;
  const hostClusterStatus = useAppSelector(s => PROXIED_NODE_ID ? s.hostClusterStatus : null);
  const clusterStatus = useAppSelector(s => PROXIED_NODE_ID ? s.clusterStatus : null);
  const authed = useAppSelector(s => s.authed);
  const proxiedHostPeer = useMemo(() => {
    if (!PROXIED_NODE_ID || !hostClusterStatus) return null;
    return hostClusterStatus.peers.find((p) => p.node_id === PROXIED_NODE_ID) || null;
  }, [hostClusterStatus]);

  const remoteViewName =
    clusterStatus?.self.name ||
    proxiedHostPeer?.name ||
    (PROXIED_NODE_ID ? PROXIED_NODE_ID.slice(0, 12) : "");
  const hostNodeName = hostClusterStatus?.self.name || "";
  const remoteViewIssue: "offline" | "denied" | null = PROXIED_NODE_ID
    ? proxiedHostPeer
      ? proxiedHostPeer.revoked || proxiedHostPeer.expired || !proxiedHostPeer.can_proxy_api
        ? "denied"
        : !proxiedHostPeer.online
          ? "offline"
          : null
      : hostClusterStatus
        ? "offline"
        : null
    : null;

  useEffect(() => {
    document.title = PROXIED_NODE_ID ? `[${remoteViewName}] MyGo` : "MyGo";
  }, [remoteViewName]);

  return (
    <I18nContext.Provider value={locale}>
      <ShellContext.Provider value={shell}>
      <MarkdownActionsContext.Provider value={markdownActions}>
      <ShellShortcuts />
      {authed === null ? (
        <div class="gate-wrap">
          <div class="boot-card">
            <BrandMark size={26} />
            <div class="row gap-2 muted small">
              <Spinner size={14} />
              <span>{t("Connecting…")}</span>
            </div>
          </div>
        </div>
      ) : !authed ? (
        <TokenGate
          themePref={themePref}
          localePref={localePref}
          onCycleTheme={cycleTheme}
          onCycleLocale={cycleLocale}
          onSuccess={() => setAuthed(true)}
        />
      ) : (
        <div class="app-frame">
          {SAFE_MODE && (
            <div class="safe-mode-bar" role="status">
              <div class="row gap-1 truncate">
                <Icon n="shield" s={14} />
                <span class="truncate">
                  {t("Safe mode active — extension UI panels are disabled.")}
                </span>
              </div>
              <div class="row gap-1">
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() => openSettings("extensions")}
                >
                  {t("Manage extensions")}
                </button>
                <a class="btn-ghost btn-xs" href={safeModeUrl(false)}>
                  {t("Exit safe mode")}
                </a>
              </div>
            </div>
          )}
          {PROXIED_NODE_ID && (
            <div
              class={`remote-view-bar${remoteViewIssue ? " is-warn" : ""}`}
              role="status"
            >
              <div class="remote-view-bar-main truncate">
                <span
                  class={`status-dot ${remoteViewIssue ? "dot-error" : "dot-remote"}`}
                  aria-hidden="true"
                />
                <strong>{t("Remote view")}</strong>
                <span class="meta-div" aria-hidden="true" />
                <span class="truncate">
                  {t("Viewing as")} <strong>{remoteViewName}</strong>
                  {hostNodeName ? ` (${t("via")} ${hostNodeName})` : ""}
                </span>
                {remoteViewIssue === "offline" && (
                  <span class="remote-view-warn-text">
                    — {t("This remote node is currently offline or unreachable from the host node.")}
                  </span>
                )}
                {remoteViewIssue === "denied" && (
                  <span class="remote-view-warn-text">
                    — {t("The host node no longer has API permission for this node.")}
                  </span>
                )}
              </div>
              <a class="remote-view-back" href={nodeWebuiUrl(null)}>
                {t("Back to local")}
              </a>
            </div>
          )}
          <div class="layout">
            <Sidebar />
            <WorkspaceStage />
            <GlobalModals />
            <Toasts />
          </div>
        </div>
      )}
      </MarkdownActionsContext.Provider>
      </ShellContext.Provider>
    </I18nContext.Provider>
  );
}
