import { selectHostCluster, useAppSelector } from "../app/appStore.ts";
import { useShellControls } from "./context.ts";
import { useEffect, useRef, useState } from "preact/hooks";
import { usePanelResize } from "./usePanelResize.ts";
import { PROXIED_NODE_ID, nodeWebuiUrl } from "../api/http.ts";
import { useI18n } from "../shared/i18n.ts";
import { BrandMark, Icon } from "../ui/Icons.tsx";
import type { SettingsTabId } from "../settings/Settings.tsx";
import { ContextMenu, useImeGuard } from "../ui/ui.tsx";
import type { ContextMenuState } from "../ui/ui.tsx";
import { SidebarTree } from "./SidebarTree.tsx";

export const SIDEBAR_DEFAULT_WIDTH = 256;
export const SIDEBAR_MIN_WIDTH = 216;
export const SIDEBAR_MAX_WIDTH = 384;

export function clampSidebarWidth(w: number): number {
  return Math.max(SIDEBAR_MIN_WIDTH, Math.min(SIDEBAR_MAX_WIDTH, Math.round(w)));
}

export function Sidebar() {
  const {
    themePref, route, sidebarOpen: open, setSidebarOpen, searchOpen,
    setSearchOpen: onSetSearchOpen, setPaletteOpen, sidebarWidth: width, sidebarCollapsed: collapsed, searchInputRef,
    navigateRoute: onNavigateRoute, cycleTheme: onCycleTheme, toggleSidebarCollapse: onToggleCollapse, handleChangeSidebarWidth: onChangeWidth, openSettings,
    handleCreateBranch, handleCreateCanvas: onCreateCanvas,
  } = useShellControls();
  const canvases = useAppSelector(s => s.canvases);
  const branches = useAppSelector(s => s.branches);
  const clusterStatus = useAppSelector(s => s.clusterStatus);
  const hostClusterStatus = useAppSelector(selectHostCluster);
  const globalSseStatus = useAppSelector(s => s.globalSseStatus);
  const updateCheck = useAppSelector(s => s.updateCheck);
  const onCreate = () => handleCreateBranch();
  const onOpenCommandPalette = () => setPaletteOpen(true);
  const onOpenSettingsTab = (tab: SettingsTabId) => openSettings(tab);
  const onClose = () => setSidebarOpen(false);
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const [query, setQuery] = useState("");
  const { resizing, onResizeStart, onResizeMove, onResizeEnd } =
    usePanelResize(width, onChangeWidth, clampSidebarWidth, 1, collapsed);
  const [viewMenuOpen, setViewMenuOpen] = useState(false);
  const asideRef = useRef<HTMLElement>(null);
  const viewSwitcherRef = useRef<HTMLDivElement>(null);
  const ime = useImeGuard();

  useEffect(() => {
    if (!viewMenuOpen) return;
    const onDown = (e: MouseEvent) => {
      if (viewSwitcherRef.current && !viewSwitcherRef.current.contains(e.target as Node)) {
        setViewMenuOpen(false);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setViewMenuOpen(false);
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [viewMenuOpen]);

  useEffect(() => {
    const el = asideRef.current;
    if (!el) return;
    if (collapsed && !open) {
      el.setAttribute("inert", "");
    } else {
      el.removeAttribute("inert");
    }
  }, [collapsed, open]);

  const runningCount = branches.filter(
    (b) => b.status === "running" || b.status === "pausing"
  ).length;

  const themeLabel =
    themePref === "system" ? t("System") : themePref === "dark" ? t("Dark") : t("Light");
  const themeIcon = themePref === "system" ? "monitor" : themePref === "dark" ? "moon" : "sun";

  const selfId = clusterStatus?.self.node_id;
  const activePeers = clusterStatus
    ? clusterStatus.peers
    : [];
  const totalNodes = clusterStatus ? 1 + activePeers.length : 0;
  const onlineNodes = clusterStatus ? 1 + activePeers.filter((p) => p.online).length : 0;
  const hostStatus = hostClusterStatus || clusterStatus;
  const hostActivePeers = hostStatus
    ? hostStatus.peers
    : [];
  const showNodeSwitcher = Boolean(
    PROXIED_NODE_ID || (hostStatus && hostStatus.mode === "cluster" && hostActivePeers.length > 0)
  );
  const currentViewName =
    clusterStatus?.self.name ||
    (PROXIED_NODE_ID
      ? hostActivePeers.find((p) => p.node_id === PROXIED_NODE_ID)?.name ||
        PROXIED_NODE_ID.slice(0, 12)
      : hostStatus?.self.name || "MyGo");
  const isReconnecting = globalSseStatus === "reconnecting";
  const hasUpdate = Boolean(updateCheck?.update_available && updateCheck.latest);

  const onResizeKeyDown = (e: KeyboardEvent) => {
    if (e.key === "ArrowLeft") {
      e.preventDefault();
      onChangeWidth(clampSidebarWidth(width - 16));
    } else if (e.key === "ArrowRight") {
      e.preventDefault();
      onChangeWidth(clampSidebarWidth(width + 16));
    } else if (e.key === "Home" || e.key === "Enter") {
      e.preventDefault();
      onChangeWidth(SIDEBAR_DEFAULT_WIDTH);
    }
  };

  return (
    <>
      {open && <div class="backdrop" onClick={onClose} />}
      <aside
        ref={asideRef}
        class={`sidebar ${open ? "open" : ""} ${collapsed ? "collapsed" : ""} ${resizing ? "is-resizing" : ""}`}
        style={`--sidebar-w:${width}px`}
      >
        <div class="sidebar-inner">
          <div class="sidebar-head">
            <div class="brand">
              <BrandMark size={20} />
              <span class="brand-name">MyGo</span>
            </div>
            <div class="row gap-1">
              <button
                type="button"
                class="btn-icon desktop-only"
                title={`${t("Collapse sidebar")} (⌘\\)`}
                aria-label={t("Collapse sidebar")}
                onClick={onToggleCollapse}
              >
                <Icon n="sidebar" s={15} />
              </button>
              <button
                type="button"
                class="btn-icon mobile-only"
                title={t("Close sidebar")}
                aria-label={t("Close sidebar")}
                onClick={onClose}
              >
                <Icon n="x" s={15} />
              </button>
            </div>
          </div>

          <div class="sidebar-top">
            {showNodeSwitcher && hostStatus && (
              <div class="node-switcher" ref={viewSwitcherRef}>
                <button
                  type="button"
                  class={`node-switcher-btn${PROXIED_NODE_ID ? " is-remote" : ""}`}
                  title={t("Switch node view")}
                  aria-expanded={viewMenuOpen}
                  onClick={() => setViewMenuOpen((v) => !v)}
                >
                  <span class="row gap-1 truncate" style="min-width:0;flex:1">
                    <span
                      class={`status-dot ${PROXIED_NODE_ID ? "dot-remote" : "dot-online"}`}
                      aria-hidden="true"
                    />
                    <span class="truncate">{currentViewName}</span>
                    {PROXIED_NODE_ID && <span class="node-switcher-tag">{t("Remote view")}</span>}
                  </span>
                  <Icon n="chevronDown" s={13} cls={`node-switcher-chev${viewMenuOpen ? " open" : ""}`} />
                </button>
                {viewMenuOpen && (
                  <div class="node-switcher-menu" role="menu">
                    <div class={`node-switcher-row${!PROXIED_NODE_ID ? " is-current" : ""}`}>
                      <a
                        class="node-switcher-link"
                        href={nodeWebuiUrl(null)}
                        onClick={() => setViewMenuOpen(false)}
                      >
                        <span class="status-dot dot-online" aria-hidden="true" />
                        <span class="node-switcher-info">
                          <span class="truncate">
                            {hostStatus.self.name || hostStatus.self.node_id.slice(0, 12)}
                          </span>
                          <span class="node-switcher-sub">{t("Host node")}</span>
                        </span>
                        {!PROXIED_NODE_ID && <Icon n="check" s={13} cls="node-switcher-check" />}
                      </a>
                      {PROXIED_NODE_ID && (
                        <a
                          class="node-switcher-ext"
                          href={nodeWebuiUrl(null)}
                          target="_blank"
                          rel="noopener"
                          title={t("Open in new tab")}
                          aria-label={t("Open in new tab")}
                        >
                          <Icon n="external" s={12} />
                        </a>
                      )}
                    </div>
                    {hostActivePeers.map((p) => {
                      const isCurrent = PROXIED_NODE_ID === p.node_id;
                      const canOpen = p.online && Boolean(p.can_proxy_api);
                      const sub = !p.online
                        ? t("Offline")
                        : !p.can_proxy_api
                          ? t("API permission disabled")
                          : p.connection?.rtt_ms != null
                            ? `${Math.round(p.connection.rtt_ms)} ms`
                            : t("Online");
                      const href = nodeWebuiUrl(p.node_id);
                      if (!canOpen && !isCurrent) {
                        return (
                          <div key={p.node_id} class="node-switcher-row is-disabled" title={sub}>
                            <div class="node-switcher-link">
                              <span
                                class={`status-dot ${p.online ? "dot-online" : ""}`}
                                aria-hidden="true"
                              />
                              <span class="node-switcher-info">
                                <span class="truncate">{p.name || p.node_id.slice(0, 12)}</span>
                                <span class="node-switcher-sub">{sub}</span>
                              </span>
                            </div>
                          </div>
                        );
                      }
                      return (
                        <div
                          key={p.node_id}
                          class={`node-switcher-row${isCurrent ? " is-current" : ""}`}
                        >
                          <a
                            class="node-switcher-link"
                            href={href}
                            onClick={() => setViewMenuOpen(false)}
                          >
                            <span
                              class={`status-dot ${isCurrent ? "dot-remote" : p.online ? "dot-online" : ""}`}
                              aria-hidden="true"
                            />
                            <span class="node-switcher-info">
                              <span class="truncate">{p.name || p.node_id.slice(0, 12)}</span>
                              <span class="node-switcher-sub">{sub}</span>
                            </span>
                            {isCurrent && <Icon n="check" s={13} cls="node-switcher-check" />}
                          </a>
                          <a
                            class="node-switcher-ext"
                            href={href}
                            target="_blank"
                            rel="noopener"
                            title={t("Open in new tab")}
                            aria-label={t("Open in new tab")}
                          >
                            <Icon n="external" s={12} />
                          </a>
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            )}

            <button
              type="button"
              class="new-session-btn"
              title={`${t("New Chat")} (Alt+N)`}
              onClick={() => {
                onCreate();
                onClose();
              }}
            >
              <Icon n="plus" s={15} />
              <span class="truncate">{t("New Chat")}</span>
              <kbd class="kbd-hint">⌥N</kbd>
            </button>

            <button
              type="button"
              class="sidebar-cmd-trigger"
              title={`${t("Command Palette")} (⌘K)`}
              onClick={() => {
                onOpenCommandPalette();
                onClose();
              }}
            >
              <span class="row gap-1 truncate">
                <Icon n="search" s={13} />
                <span class="truncate">{t("Search or jump…")}</span>
              </span>
              <kbd class="kbd-chip">⌘K</kbd>
            </button>
          </div>

          <div class="sidebar-section-head">
            <span class="sidebar-section-label">{t("Workspace")}</span>
          </div>
          <nav class="sidebar-nav" aria-label={t("Workspace")}>
            <button
              type="button"
              class={`sidebar-nav-btn ${route === "canvas" ? "active" : ""}`}
              aria-current={route === "canvas" ? "page" : undefined}
              onClick={() => {
                onNavigateRoute("canvas");
                onClose();
              }}
            >
              <span class="row gap-2 truncate">
                <Icon n="network" s={14} />
                <span class="truncate">{t("Spatial Canvas")}</span>
              </span>
              <kbd class="kbd-hint">⌘1</kbd>
            </button>
            <button
              type="button"
              class={`sidebar-nav-btn ${route === "library" ? "active" : ""}`}
              aria-current={route === "library" ? "page" : undefined}
              onClick={() => {
                onNavigateRoute("library");
                onClose();
              }}
            >
              <span class="row gap-2 truncate">
                <Icon n="bookOpen" s={14} />
                <span class="truncate">{t("Skills & Files")}</span>
              </span>
              <kbd class="kbd-hint">⌘2</kbd>
            </button>
            <button
              type="button"
              class={`sidebar-nav-btn ${route === "usage" ? "active" : ""}`}
              aria-current={route === "usage" ? "page" : undefined}
              onClick={() => {
                onNavigateRoute("usage");
                onClose();
              }}
            >
              <span class="row gap-2 truncate">
                <Icon n="chart" s={14} />
                <span class="truncate">{t("Usage & Cost")}</span>
              </span>
              <kbd class="kbd-hint">⌘3</kbd>
            </button>
          </nav>

          <div class="sidebar-section-head">
            <span class="sidebar-section-label row gap-1">
              <span>{zh ? "目录与对话" : "Folders & Chats"}</span>
              {runningCount > 0 && (
                <span class="pill pill-running xs mono">{runningCount}</span>
              )}
            </span>
            <div class="row gap-1">
              <button
                type="button"
                class="btn-icon btn-xs"
                title={t("New folder")}
                aria-label={t("New folder")}
                onClick={() => onCreateCanvas(null)}
              >
                <Icon n="folderPlus" s={13} />
              </button>
              {(branches.length > 3 || canvases.length > 1 || searchOpen || query) && (
                <button
                  type="button"
                  class={`btn-icon btn-xs ${searchOpen || query ? "active-icon" : ""}`}
                  title={t("Filter branches")}
                  aria-label={t("Filter branches")}
                  onClick={() => {
                    const next = !(searchOpen || Boolean(query));
                    onSetSearchOpen(next);
                    if (!next) setQuery("");
                    else requestAnimationFrame(() => searchInputRef.current?.focus());
                  }}
                >
                  <Icon n="search" s={13} />
                </button>
              )}
            </div>
          </div>

          {(searchOpen || query) && (branches.length > 0 || canvases.length > 0) && (
            <div class="search-wrap">
              <div class="search-box">
                <Icon n="search" s={13} />
                <input
                  ref={searchInputRef}
                  type="text"
                  value={query}
                  placeholder={zh ? "筛选目录或对话…" : "Filter folders or chats…"}
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onInput={(e) => setQuery(e.currentTarget.value)}
                  onKeyDown={(e) => {
                    if (ime.isImeEnter(e)) return;
                    if (e.key === "Escape") {
                      setQuery("");
                      onSetSearchOpen(false);
                      e.currentTarget.blur();
                    }
                  }}
                />
                {query && (
                  <button
                    type="button"
                    class="search-clear"
                    aria-label={t("Clear filter")}
                    onClick={() => setQuery("")}
                  >
                    <Icon n="x" s={12} />
                  </button>
                )}
              </div>
            </div>
          )}

          <div class="session-list no-scrollbar">
            <SidebarTree query={query} selfId={selfId} ime={ime} setCtxMenu={setCtxMenu} />
          </div>


          {hasUpdate && updateCheck?.latest && (
            <button
              type="button"
              class="sidebar-update-pill"
              title={`${t("Update available")}: ${updateCheck.latest.tag_name}`}
              onClick={() => {
                onOpenSettingsTab("system");
                onClose();
              }}
            >
              <span class="row gap-1 truncate" style="min-width:0">
                <Icon n="download" s={13} />
                <span class="truncate">{t("Update available")}</span>
              </span>
              <span class="pill pill-running mono">{updateCheck.latest.tag_name}</span>
            </button>
          )}

          {(isReconnecting || totalNodes > 1 || Boolean(PROXIED_NODE_ID)) && (
            <button
              type="button"
              class={`sidebar-health ${isReconnecting ? "is-warn" : ""}`}
              title={t("Cluster & Sync")}
              onClick={() => {
                onOpenSettingsTab("cluster");
                onClose();
              }}
            >
              <span class="row gap-1 truncate" style="min-width:0;flex:1">
                <span
                  class={`status-dot ${isReconnecting ? "dot-pausing" : "dot-online"}`}
                  aria-hidden="true"
                />
                <span class="truncate">
                  {isReconnecting
                    ? t("Daemon reconnecting…")
                    : clusterStatus?.self.name || "MyGo"}
                </span>
              </span>
              {!isReconnecting && clusterStatus && totalNodes > 1 && (
                <span class="mono sidebar-health-meta truncate">
                  {onlineNodes}/{totalNodes} {t("online")}
                </span>
              )}
            </button>
          )}

          <div class="sidebar-foot">
            <button
              type="button"
              class="foot-btn"
              title={`${t("Settings")} (⌘,)`}
              onClick={() => {
                onOpenSettingsTab("models");
                onClose();
              }}
            >
              <Icon n="settings" s={14} />
              <span class="truncate">{t("Settings")}</span>
              <kbd class="kbd-hint">⌘,</kbd>
            </button>
            <button
              type="button"
              class="foot-btn foot-icon-btn"
              title={`${t("Appearance")}: ${themeLabel}`}
              aria-label={`${t("Appearance")}: ${themeLabel}`}
              onClick={onCycleTheme}
            >
              <Icon n={themeIcon} s={14} />
            </button>
          </div>
        </div>

        {!collapsed && (
          <div
            class={`sidebar-resizer desktop-only ${resizing ? "is-active" : ""}`}
            role="separator"
            aria-orientation="vertical"
            aria-label={t("Resize sidebar")}
            aria-valuemin={SIDEBAR_MIN_WIDTH}
            aria-valuemax={SIDEBAR_MAX_WIDTH}
            aria-valuenow={width}
            tabIndex={0}
            onPointerDown={onResizeStart}
            onPointerMove={onResizeMove}
            onPointerUp={onResizeEnd}
            onPointerCancel={onResizeEnd}
            onDblClick={() => onChangeWidth(SIDEBAR_DEFAULT_WIDTH)}
            onKeyDown={onResizeKeyDown}
          />
        )}
      </aside>
      <ContextMenu menu={ctxMenu} onClose={() => setCtxMenu(null)} />
    </>
  );
}
