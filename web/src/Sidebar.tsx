import type { RefObject } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { PROXIED_NODE_ID, formatAbsTime, nodeWebuiUrl } from "./api.ts";
import { dateGroupLabelLoc, formatRelTimeLoc, statusText, useI18n } from "./i18n.ts";
import { BrandMark, Icon } from "./Icons.tsx";
import type { SettingsTabId } from "./Settings.tsx";
import type { BranchInfo, ClusterStatus, SseStatus, ThemePref, UpdateCheck } from "./types.ts";
import { ContextMenu, InlineConfirm, shouldAllowNativeContextMenu, useImeGuard } from "./ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "./ui.tsx";

export const SIDEBAR_DEFAULT_WIDTH = 256;
export const SIDEBAR_MIN_WIDTH = 200;
export const SIDEBAR_MAX_WIDTH = 420;

export function clampSidebarWidth(w: number): number {
  return Math.max(SIDEBAR_MIN_WIDTH, Math.min(SIDEBAR_MAX_WIDTH, Math.round(w)));
}

export interface SidebarExtMount {
  key: string;
  extId: string;
  label: string;
  path: string;
}

export interface SidebarProps {
  branches: BranchInfo[];
  extMounts?: SidebarExtMount[];
  activeExtKey?: string | null;
  activeTab?: string;
  activeId: string | null;
  open: boolean;
  collapsed: boolean;
  width: number;
  searchOpen: boolean;
  clusterStatus: ClusterStatus | null;
  hostClusterStatus: ClusterStatus | null;
  globalSseStatus: SseStatus;
  updateCheck: UpdateCheck | null;
  nodeNameById?: Map<string, string>;
  themePref: ThemePref;
  searchInputRef: RefObject<HTMLInputElement | null>;
  onSelect: (id: string) => void;
  onOpenCanvas?: () => void;
  onSelectExt?: (mount: SidebarExtMount) => void;
  onCreate: () => void;
  onDelete: (id: string) => void;
  onRenameBranch?: (id: string, title: string) => void;
  onForkBranch?: (id: string) => void;
  onCompactBranch?: (id: string) => void;
  onLocateBranch?: (id: string) => void;
  onOpenGlobalSearch?: () => void;
  onOpenSkillsVfs?: () => void;
  onCycleTheme: () => void;
  onOpenSettingsTab: (tab: SettingsTabId) => void;
  onToggleCollapse: () => void;
  onChangeWidth: (width: number) => void;
  onSetSearchOpen: (open: boolean) => void;
  onClose: () => void;
}

export function Sidebar({
  branches,
  extMounts,
  activeExtKey,
  activeTab,
  activeId,
  open,
  collapsed,
  width,
  searchOpen,
  clusterStatus,
  hostClusterStatus,
  globalSseStatus,
  updateCheck,
  nodeNameById,
  themePref,
  searchInputRef,
  onSelect,
  onOpenCanvas,
  onSelectExt,
  onCreate,
  onDelete,
  onRenameBranch,
  onForkBranch,
  onCompactBranch,
  onLocateBranch,
  onOpenGlobalSearch,
  onOpenSkillsVfs,
  onCycleTheme,
  onOpenSettingsTab,
  onToggleCollapse,
  onChangeWidth,
  onSetSearchOpen,
  onClose,
}: SidebarProps) {
  const { locale, t } = useI18n();
  const [confirmId, setConfirmId] = useState<string | null>(null);
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [renameVal, setRenameVal] = useState("");
  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const [query, setQuery] = useState("");
  const [resizing, setResizing] = useState(false);
  const [viewMenuOpen, setViewMenuOpen] = useState(false);
  const asideRef = useRef<HTMLElement>(null);
  const viewSwitcherRef = useRef<HTMLDivElement>(null);
  const renameInputRef = useRef<HTMLInputElement>(null);
  const dragRef = useRef<{ pointerId: number; startX: number; startWidth: number } | null>(null);
  const ime = useImeGuard();

  const startRename = (b: BranchInfo) => {
    setConfirmId(null);
    setRenamingId(b.id);
    setRenameVal(b.title || "");
    requestAnimationFrame(() => {
      renameInputRef.current?.focus();
      renameInputRef.current?.select();
    });
  };

  const commitRename = (b: BranchInfo) => {
    const next = renameVal.trim();
    setRenamingId(null);
    if (next !== b.title) {
      onRenameBranch?.(b.id, next);
    }
  };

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

  useEffect(() => {
    if (!resizing) return;
    document.body.classList.add("is-col-resizing");
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape" && dragRef.current) {
        const restore = dragRef.current.startWidth;
        dragRef.current = null;
        setResizing(false);
        onChangeWidth(restore);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => {
      document.body.classList.remove("is-col-resizing");
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [resizing, onChangeWidth]);

  const sorted = branches.toSorted(
    (a, b) => (b.updated_at || 0) - (a.updated_at || 0) || (b.id > a.id ? 1 : b.id < a.id ? -1 : 0)
  );

  const runningCount = branches.filter((b) => b.status === "running" || b.status === "pausing").length;

  const q = query.trim().toLowerCase();
  const filtered = q
    ? sorted.filter((b) => {
        const title = (b.title || t("Untitled branch")).toLowerCase();
        return title.includes(q) || b.id.toLowerCase().includes(q);
      })
    : sorted;

  const uniqueGroups = new Set(filtered.map((s) => dateGroupLabelLoc(s.updated_at || s.created_at, locale)));
  const showGroups = uniqueGroups.size > 1;
  let lastGroup = "";

  const themeLabel =
    themePref === "system" ? t("System") : themePref === "dark" ? t("Dark") : t("Light");
  const themeIcon = themePref === "system" ? "monitor" : themePref === "dark" ? "moon" : "sun";

  const selfId = clusterStatus?.self.node_id;
  const activePeers = clusterStatus
    ? clusterStatus.peers.filter((p) => !p.revoked && !p.expired)
    : [];
  const totalNodes = clusterStatus ? 1 + activePeers.length : 0;
  const onlineNodes = clusterStatus
    ? 1 + activePeers.filter((p) => p.online).length
    : 0;
  const hostStatus = hostClusterStatus || clusterStatus;
  const hostActivePeers = hostStatus
    ? hostStatus.peers.filter((p) => !p.revoked && !p.expired)
    : [];
  const showNodeSwitcher = Boolean(
    PROXIED_NODE_ID || (hostStatus && hostStatus.mode === "cluster" && hostActivePeers.length > 0)
  );
  const currentViewName =
    clusterStatus?.self.name ||
    (PROXIED_NODE_ID
      ? hostActivePeers.find((p) => p.node_id === PROXIED_NODE_ID)?.name || PROXIED_NODE_ID.slice(0, 12)
      : hostStatus?.self.name || "MyGo");
  const isReconnecting = globalSseStatus === "reconnecting";
  const hasUpdate = Boolean(updateCheck?.update_available && updateCheck.latest);

  const onResizeStart = (e: PointerEvent) => {
    if (e.button !== 0 || collapsed) return;
    e.preventDefault();
    const target = e.currentTarget as HTMLElement;
    target.setPointerCapture?.(e.pointerId);
    dragRef.current = { pointerId: e.pointerId, startX: e.clientX, startWidth: width };
    setResizing(true);
  };

  const onResizeMove = (e: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    onChangeWidth(clampSidebarWidth(drag.startWidth + (e.clientX - drag.startX)));
  };

  const onResizeEnd = (e: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    dragRef.current = null;
    setResizing(false);
    const target = e.currentTarget as HTMLElement;
    if (target.hasPointerCapture?.(e.pointerId)) {
      target.releasePointerCapture(e.pointerId);
    }
  };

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
                <Icon n="sidebar" />
              </button>
              <button
                type="button"
                class="btn-icon mobile-only"
                title={t("Close sidebar")}
                aria-label={t("Close sidebar")}
                onClick={onClose}
              >
                <Icon n="x" />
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
                          <span class="truncate">{hostStatus.self.name || hostStatus.self.node_id.slice(0, 12)}</span>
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
                              <span class={`status-dot ${p.online ? "dot-online" : ""}`} aria-hidden="true" />
                              <span class="node-switcher-info">
                                <span class="truncate">{p.name || p.node_id.slice(0, 12)}</span>
                                <span class="node-switcher-sub">{sub}</span>
                              </span>
                            </div>
                          </div>
                        );
                      }
                      return (
                        <div key={p.node_id} class={`node-switcher-row${isCurrent ? " is-current" : ""}`}>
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
            <div class="new-session-wrap">
              <div class="new-session-row">
                <button
                  type="button"
                  class="new-session-btn"
                  title={`${t("New Chat")} (Alt+N)`}
                  onClick={() => {
                    onCreate();
                    onClose();
                  }}
                >
                  <Icon n="plusCircle" s={15} />
                  <span class="truncate">{t("New Chat")}</span>
                </button>
              </div>
            </div>
          </div>

          <nav class="sidebar-nav" aria-label={t("Workspace")}>
            {onOpenCanvas && (
              <button
                type="button"
                class={`sidebar-nav-btn ${activeTab === "canvas" && !activeExtKey ? "active" : ""}`}
                onClick={() => {
                  onOpenCanvas();
                  onClose();
                }}
              >
                <span class="row gap-1 truncate">
                  <Icon n="network" s={14} />
                  <span class="truncate">{t("Canvas")}</span>
                </span>
              </button>
            )}
            {onOpenSkillsVfs && (
              <button
                type="button"
                class="sidebar-nav-btn"
                onClick={() => {
                  onOpenSkillsVfs();
                  onClose();
                }}
              >
                <span class="row gap-1 truncate">
                  <Icon n="bookOpen" s={14} />
                  <span class="truncate">{t("Skills & Files")}</span>
                </span>
              </button>
            )}
            {onOpenGlobalSearch && (
              <button
                type="button"
                class="sidebar-nav-btn"
                title={`${t("Search branches & nodes")} (⌘K)`}
                onClick={() => {
                  onOpenGlobalSearch();
                  onClose();
                }}
              >
                <span class="row gap-1 truncate">
                  <Icon n="search" s={14} />
                  <span class="truncate">{t("Global Search")}</span>
                </span>
                <kbd class="kbd-hint">⌘K</kbd>
              </button>
            )}
          </nav>

          <div class="sessions-head">
            <span class="sessions-label">
              {t("Conversations")}
              {runningCount > 0 && (
                <span class="pill pill-running xs" style="margin-left:6px">
                  {runningCount} {t("running")}
                </span>
              )}
            </span>
            {branches.length > 0 && (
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

          {(searchOpen || query) && branches.length > 0 && (
            <div class="search-wrap">
              <div class="search-box">
                <Icon n="search" s={13} />
                <input
                  ref={searchInputRef}
                  type="text"
                  value={query}
                  placeholder={t("Filter branches…")}
                  onInput={(e) => setQuery(e.currentTarget.value)}
                  onKeyDown={(e) => {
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
            {sorted.length === 0 && <div class="empty-hint">{t("No branches yet.")}</div>}
            {sorted.length > 0 && filtered.length === 0 && (
              <div class="empty-hint">{t("No matching branches")}</div>
            )}
            {filtered.map((b) => {
              const active = b.id === activeId;
              const busy = b.status === "running" || b.status === "pausing";
              const occupied = busy || Boolean(b.runner_node_id);
              const runnerName = b.runner_node_id
                ? nodeNameById?.get(b.runner_node_id) || b.runner_node_id.slice(0, 8)
                : "";
              const isRemoteRunner = Boolean(runnerName && b.runner_node_id !== selfId);
              const dotClass =
                b.status === "paused" && b.last_error ? "dot-error" : `dot-${b.status}`;
              const confirming = confirmId === b.id;
              const group = dateGroupLabelLoc(b.updated_at || b.created_at, locale);
              const showGroup = showGroups && group !== lastGroup;
              lastGroup = group;
              const baseStatus = runnerName
                ? `${statusText(b.status, locale)} @${runnerName}`
                : statusText(b.status, locale);
              const displayTitle = b.title || t("Untitled branch");
              const tip = b.last_error ? `${baseStatus}: ${b.last_error}` : displayTitle;
              const isRenaming = renamingId === b.id;

              return (
                <div key={b.id}>
                  {showGroup && <div class="session-group-label">{group}</div>}
                  <div
                    class={`session-item ${active ? "active" : ""}`}
                    onContextMenu={(e) => {
                      if (shouldAllowNativeContextMenu(e)) return;
                      e.preventDefault();
                      e.stopPropagation();
                      const items: ContextMenuItem[] = [];
                      if (onRenameBranch) {
                        items.push({
                          key: "rename",
                          label: t("Rename"),
                          icon: "pencil",
                          onSelect: () => startRename(b),
                        });
                      }
                      if (onForkBranch) {
                        items.push({
                          key: "fork",
                          label: t("Fork branch"),
                          icon: "gitBranch",
                          onSelect: () => onForkBranch(b.id),
                        });
                      }
                      if (onLocateBranch) {
                        items.push({
                          key: "locate",
                          label: t("Locate on Canvas"),
                          icon: "crosshair",
                          onSelect: () => {
                            onLocateBranch(b.id);
                            onClose();
                          },
                        });
                      }
                      if (onCompactBranch && b.head_commit_id) {
                        items.push({
                          key: "compact",
                          label: t("Compact"),
                          icon: "layers",
                          onSelect: () => onCompactBranch(b.id),
                        });
                      }
                      items.push({ type: "separator", key: "sep-del" });
                      items.push({
                        key: "delete",
                        label: t("Delete branch"),
                        icon: "trash",
                        danger: true,
                        disabled: occupied,
                        onSelect: () => {
                          setConfirmId(null);
                          onDelete(b.id);
                        },
                      });
                      setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: displayTitle, items });
                    }}
                  >
                    {isRenaming ? (
                      <div style="padding:3px 6px;flex:1;min-width:0">
                        <input
                          ref={renameInputRef}
                          type="text"
                          class="session-rename-input"
                          placeholder={t("Untitled branch")}
                          value={renameVal}
                          onCompositionStart={ime.onCompositionStart}
                          onCompositionEnd={ime.onCompositionEnd}
                          onInput={(e) => setRenameVal(e.currentTarget.value)}
                          onBlur={() => commitRename(b)}
                          onKeyDown={(e) => {
                            if (e.key === "Enter" && !ime.isImeEnter(e)) {
                              e.preventDefault();
                              e.currentTarget.blur();
                            } else if (e.key === "Escape") {
                              e.preventDefault();
                              setRenamingId(null);
                            }
                          }}
                        />
                      </div>
                    ) : (
                      <button
                        type="button"
                        class="session-item-btn"
                        title={tip}
                        aria-current={active ? "page" : undefined}
                        onClick={() => {
                          setConfirmId(null);
                          onSelect(b.id);
                          onClose();
                        }}
                      >
                        <span class={`status-dot ${dotClass}`} aria-hidden="true" />
                        <span class={`session-title ${!b.title ? "muted" : ""}`}>
                          {displayTitle}
                        </span>
                        {isRemoteRunner ? (
                          <span class="session-runner truncate mono" title={`@${runnerName}`}>
                            @{runnerName}
                          </span>
                        ) : (
                          <span class="session-time" title={formatAbsTime(b.updated_at)}>
                            {formatRelTimeLoc(b.updated_at, locale)}
                          </span>
                        )}
                      </button>
                    )}

                    {!occupied && !isRenaming && (
                      <div class={`session-del-wrap ${confirming ? "is-confirm" : ""}`}>
                        {confirming ? (
                          <InlineConfirm
                            confirmLabel={t("Delete")}
                            cancelLabel={t("Cancel")}
                            onConfirm={() => {
                              setConfirmId(null);
                              onDelete(b.id);
                            }}
                            onCancel={() => setConfirmId(null)}
                          />
                        ) : (
                          <button
                            type="button"
                            class="session-del"
                            title={t("Delete branch")}
                            aria-label={t("Delete branch")}
                            onClick={(e) => {
                              e.stopPropagation();
                              setConfirmId(b.id);
                            }}
                          >
                            <Icon n="trash" s={13} />
                          </button>
                        )}
                      </div>
                    )}
                  </div>
                </div>
              );
            })}
          </div>

          {extMounts && extMounts.length > 0 && (
            <div class="sidebar-ext-list">
              <div class="sessions-head">
                <span class="sessions-label">{t("Extensions")}</span>
              </div>
              {extMounts.map((m) => (
                <button
                  key={m.key}
                  type="button"
                  class={`sidebar-ext-btn ${activeExtKey === m.key ? "active" : ""}`}
                  onClick={() => {
                    onSelectExt?.(m);
                    onClose();
                  }}
                >
                  <Icon n="bolt" s={13} />
                  <span class="truncate">{m.label}</span>
                </button>
              ))}
            </div>
          )}

          {hasUpdate && updateCheck?.latest && (
            <button
              type="button"
              class="sidebar-update-pill"
              title={`${t("Update available")}: ${updateCheck.latest.tag_name}`}
              onClick={() => {
                onOpenSettingsTab("general");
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
            </button>
            <button
              type="button"
              class="foot-btn"
              style="flex:0 0 auto;padding:6px 8px"
              title={themeLabel}
              aria-label={themeLabel}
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
            title={t("Drag to resize, double-click to reset")}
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
