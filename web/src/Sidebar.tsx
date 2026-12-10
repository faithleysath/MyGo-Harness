import type { VNode } from "preact";
import type { RefObject } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { PROXIED_NODE_ID, formatAbsTime, nodeWebuiUrl } from "./api.ts";
import { formatRelTimeLoc, statusText, useI18n } from "./i18n.ts";
import { BrandMark, Icon } from "./Icons.tsx";
import type { SettingsTabId } from "./Settings.tsx";
import type {
  BranchInfo,
  CanvasTreeItem,
  ClusterStatus,
  SseStatus,
  ThemePref,
  UpdateCheck,
  WorkspaceRoute,
} from "./types.ts";
import {
  ContextMenu,
  shouldAllowNativeContextMenu,
  useImeGuard,
} from "./ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "./ui.tsx";

export const SIDEBAR_DEFAULT_WIDTH = 256;
export const SIDEBAR_MIN_WIDTH = 216;
export const SIDEBAR_MAX_WIDTH = 384;

export function clampSidebarWidth(w: number): number {
  return Math.max(SIDEBAR_MIN_WIDTH, Math.min(SIDEBAR_MAX_WIDTH, Math.round(w)));
}

const rootDirectory: CanvasTreeItem = { id: "", parent_id: null, path: "/", title: "/", updated_at: 0 };

export interface SidebarExtMount {
  key: string;
  contentHash: string;
  extId: string;
  label: string;
  path: string;
}

export interface SidebarProps {
  canvases: CanvasTreeItem[];
  activeCanvasId: string | null;
  branches: BranchInfo[];
  extMounts?: SidebarExtMount[];
  activeExtKey?: string | null;
  route: WorkspaceRoute;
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
  onSelectBranch: (id: string) => void;
  onSelectCanvas: (canvasId: string | null, openCanvasView?: boolean) => void;
  onCreateCanvas: (parentId?: string | null) => void;
  onRenameCanvas: (canvasId: string, title: string) => void;
  onRequestDeleteCanvas: (canvas: CanvasTreeItem) => void;
  onCreateBranchInCanvas?: (canvasId: string) => void;
  onNavigateRoute: (route: Exclude<WorkspaceRoute, "branch">) => void;
  onSelectExt?: (mount: SidebarExtMount) => void;
  onCreate: () => void;
  onRequestDeleteBranch: (branch: BranchInfo) => void;
  onRenameBranch?: (id: string, title: string) => void;
  onForkBranch?: (id: string) => void;
  onCompactBranch?: (id: string) => void;
  onLocateBranch?: (id: string) => void;
  onOpenCommandPalette: () => void;
  onCycleTheme: () => void;
  onOpenSettingsTab: (tab: SettingsTabId) => void;
  onToggleCollapse: () => void;
  onChangeWidth: (width: number) => void;
  onSetSearchOpen: (open: boolean) => void;
  onClose: () => void;
}

export function Sidebar({
  canvases,
  activeCanvasId,
  branches,
  extMounts,
  activeExtKey,
  route,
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
  onSelectBranch,
  onSelectCanvas,
  onCreateCanvas,
  onRenameCanvas,
  onRequestDeleteCanvas,
  onCreateBranchInCanvas,
  onNavigateRoute,
  onSelectExt,
  onCreate,
  onRequestDeleteBranch,
  onRenameBranch,
  onForkBranch,
  onCompactBranch,
  onLocateBranch,
  onOpenCommandPalette,
  onCycleTheme,
  onOpenSettingsTab,
  onToggleCollapse,
  onChangeWidth,
  onSetSearchOpen,
  onClose,
}: SidebarProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [renamingCanvasId, setRenamingCanvasId] = useState<string | null>(null);
  const [renameVal, setRenameVal] = useState("");
  const [expandedDirectories, setExpandedDirectories] = useState<Set<string>>(() => new Set([""]));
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
    setRenamingCanvasId(null);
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

  const startRenameCanvas = (c: CanvasTreeItem) => {
    setRenamingId(null);
    setRenamingCanvasId(c.id);
    setRenameVal(c.title || "");
    requestAnimationFrame(() => {
      renameInputRef.current?.focus();
      renameInputRef.current?.select();
    });
  };

  const commitRenameCanvas = (c: CanvasTreeItem) => {
    const next = renameVal.trim();
    setRenamingCanvasId(null);
    if (next && next !== c.title) {
      onRenameCanvas(c.id, next);
    }
  };

  const toggleCanvasExpand = (cid: string) => {
    setExpandedDirectories((prev) => {
      const next = new Set(prev);
      if (next.has(cid)) next.delete(cid);
      else next.add(cid);
      return next;
    });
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

  const sorted = useMemo(() => branches.toSorted(
    (a, b) => b.updated_at - a.updated_at || b.id.localeCompare(a.id)
  ), [branches]);

  const runningCount = branches.filter(
    (b) => b.status === "running" || b.status === "pausing"
  ).length;

  const q = query.trim().toLowerCase();

  const { children, groupedBranches, unlistedBranches, directories } = useMemo(() => {
    const directories = new Map(canvases.filter((c) => c.id).map((c) => [c.id, c]));
    const children = new Map<string, CanvasTreeItem[]>();
    for (const dir of directories.values()) {
      const parent = dir.parent_id && directories.has(dir.parent_id) ? dir.parent_id : "";
      const siblings = children.get(parent) || [];
      siblings.push(dir);
      children.set(parent, siblings);
    }
    const groupedBranches = new Map<string, BranchInfo[]>();
    const unlistedBranches: BranchInfo[] = [];
    for (const branch of sorted) {
      const parent = branch.directory_id || "";
      if (parent && !directories.has(parent)) { unlistedBranches.push(branch); continue; }
      const list = groupedBranches.get(parent) || [];
      list.push(branch);
      groupedBranches.set(parent, list);
    }
    return { children, groupedBranches, unlistedBranches, directories };
  }, [canvases, sorted]);

  const activeDirectory = activeCanvasId ? directories.get(activeCanvasId) : null;
  useEffect(() => {
    if (!activeDirectory) return;
    setExpandedDirectories((old) => {
      const expanded = new Set(old);
      let dir: CanvasTreeItem | undefined = activeDirectory;
      while (dir) {
        const parent = dir.parent_id || "";
        expanded.add(parent);
        dir = directories.get(parent);
      }
      return expanded;
    });
  }, [activeDirectory?.id, activeDirectory?.path]);

  const filtered = q
    ? sorted.filter((b) => {
        const title = (b.title || t("Untitled branch")).toLowerCase();
        return title.includes(q) || b.id.toLowerCase().includes(q);
      })
    : sorted;

  const createBranchHere = (id: string) => {
    if (onCreateBranchInCanvas) onCreateBranchInCanvas(id);
    else { onSelectCanvas(id || null, false); onCreate(); }
    onClose();
  };

  const buildCanvasContextItems = (dir: CanvasTreeItem): ContextMenuItem[] => {
    const items: ContextMenuItem[] = [
      { key: "open", label: t("Open Canvas"), icon: "network", onSelect: () => { onSelectCanvas(dir.id || null, true); onClose(); } },
      { key: "chat", label: t("New Chat"), icon: "chat", onSelect: () => createBranchHere(dir.id) },
      { key: "sub", label: t("New folder"), icon: "folderPlus", onSelect: () => onCreateCanvas(dir.id || null) },
    ];
    if (dir.id) items.push(
      { key: "rename", label: t("Rename"), icon: "pencil", onSelect: () => startRenameCanvas(dir) },
      { type: "separator", key: "sep-delete" },
      { key: "delete", label: t("Delete"), icon: "trash", danger: true, onSelect: () => onRequestDeleteCanvas(dir) }
    );
    return items;
  };

  const themeLabel =
    themePref === "system" ? t("System") : themePref === "dark" ? t("Dark") : t("Light");
  const themeIcon = themePref === "system" ? "monitor" : themePref === "dark" ? "moon" : "sun";

  const selfId = clusterStatus?.self.node_id;
  const activePeers = clusterStatus
    ? clusterStatus.peers.filter((p) => !p.revoked && !p.expired)
    : [];
  const totalNodes = clusterStatus ? 1 + activePeers.length : 0;
  const onlineNodes = clusterStatus ? 1 + activePeers.filter((p) => p.online).length : 0;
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
      ? hostActivePeers.find((p) => p.node_id === PROXIED_NODE_ID)?.name ||
        PROXIED_NODE_ID.slice(0, 12)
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

  const buildBranchContextItems = (b: BranchInfo, occupied: boolean): ContextMenuItem[] => {
    const items: ContextMenuItem[] = [];
    if (onRenameBranch) {
      items.push({ key: "rename", label: t("Rename"), icon: "pencil", onSelect: () => startRename(b) });
    }
    if (onForkBranch) {
      items.push({ key: "fork", label: t("Fork branch"), icon: "gitBranch", onSelect: () => onForkBranch(b.id) });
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
    if (onCompactBranch && b.head_message_id) {
      items.push({ key: "compact", label: t("Compact"), icon: "layers", onSelect: () => onCompactBranch(b.id) });
    }
    items.push({ type: "separator", key: "sep-del" });
    items.push({
      key: "delete",
      label: t("Delete branch"),
      icon: "trash",
      danger: true,
      disabled: occupied,
      onSelect: () => onRequestDeleteBranch(b),
    });
    return items;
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
              class={`sidebar-nav-btn ${route === "canvas" && !activeExtKey ? "active" : ""}`}
              aria-current={route === "canvas" && !activeExtKey ? "page" : undefined}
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
              class={`sidebar-nav-btn ${route === "library" && !activeExtKey ? "active" : ""}`}
              aria-current={route === "library" && !activeExtKey ? "page" : undefined}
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
              class={`sidebar-nav-btn ${route === "usage" && !activeExtKey ? "active" : ""}`}
              aria-current={route === "usage" && !activeExtKey ? "page" : undefined}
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
            {(() => {
              const renderBranchRow = (b: BranchInfo, depth: number): VNode => {
                const active = route === "branch" && !activeExtKey && b.id === activeId;
                const busy = b.status === "running" || b.status === "pausing";
                const occupied = busy || Boolean(b.runner_node_id);
                const runnerName = b.runner_node_id
                  ? nodeNameById?.get(b.runner_node_id) || b.runner_node_id.slice(0, 8)
                  : "";
                const isRemoteRunner = Boolean(runnerName && b.runner_node_id !== selfId);
                const dotClass =
                  b.status === "paused" && b.last_error ? "dot-error" : `dot-${b.status}`;
                const baseStatus = runnerName
                  ? `${statusText(b.status, locale)} @${runnerName}`
                  : statusText(b.status, locale);
                const displayTitle = b.title || t("Untitled branch");
                const tip = b.last_error ? `${baseStatus}: ${b.last_error}` : displayTitle;
                const isRenaming = renamingId === b.id;

                return (
                  <div
                    key={b.id}
                    class={`session-item ${active ? "active" : ""}`}
                    style={`padding-left:${depth * 14}px`}
                    onContextMenu={(e) => {
                      if (shouldAllowNativeContextMenu(e)) return;
                      e.preventDefault();
                      e.stopPropagation();
                      setCtxMenu({
                        x: e.clientX,
                        y: e.clientY,
                        ariaLabel: displayTitle,
                        items: buildBranchContextItems(b, occupied),
                      });
                    }}
                  >
                    {isRenaming ? (
                      <div style="padding:4px 8px;flex:1;min-width:0">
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
                      <>
                        <button
                          type="button"
                          class="session-item-btn"
                          title={tip}
                          aria-current={active ? "page" : undefined}
                          onClick={() => {
                            onSelectBranch(b.id);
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
                        <div class="session-more-wrap">
                          <button
                            type="button"
                            class="btn-icon btn-xs"
                            title={t("More actions")}
                            aria-label={t("More actions")}
                            aria-haspopup="menu"
                            onClick={(e) => {
                              e.stopPropagation();
                              const rect = e.currentTarget.getBoundingClientRect();
                              setCtxMenu({
                                x: Math.round(rect.left),
                                y: Math.round(rect.bottom + 4),
                                ariaLabel: displayTitle,
                                items: buildBranchContextItems(b, occupied),
                              });
                            }}
                          >
                            <Icon n="more" s={14} />
                          </button>
                        </div>
                      </>
                    )}
                  </div>
                );
              };

              if (q) {
                const matchedCanvases = canvases.filter((c) =>
                  c.path.toLowerCase().includes(q)
                );
                if (matchedCanvases.length === 0 && filtered.length === 0) {
                  return <div class="empty-hint">{t("No matching branches")}</div>;
                }
                return (
                  <>
                    {matchedCanvases.map((c) => (
                      <div
                        key={c.id}
                        class={`canvas-tree-row ${route === "canvas" && activeCanvasId === c.id ? "active" : ""}`}
                      >
                        <button
                          type="button"
                          class="canvas-tree-btn"
                          onClick={() => {
                            onSelectCanvas(c.id, true);
                            onClose();
                          }}
                        >
                          <Icon n="folder" s={13} />
                          <span class="truncate" title={c.path}>{c.path}</span>
                        </button>
                      </div>
                    ))}
                    {filtered.map((b) => renderBranchRow(b, 0))}
                  </>
                );
              }

              const renderCanvasNode = (c: CanvasTreeItem, depth: number): VNode => {
                const subCanvases = children.get(c.id) || [];
                const cBranches = groupedBranches.get(c.id) || [];
                const isExpanded = expandedDirectories.has(c.id);
                const current = (activeCanvasId || "") === c.id;
                const isActiveCanvas = !activeExtKey && current && route === "canvas";
                const isRenaming = Boolean(c.id) && renamingCanvasId === c.id;
                const displayTitle = c.parent_id || c.path === `/${c.title}` ? c.title : c.path;
                const hasChildren = subCanvases.length > 0 || cBranches.length > 0;

                return (
                  <div key={c.id} class="canvas-tree-node">
                    <div
                      class={`canvas-tree-row ${isActiveCanvas ? "active" : ""} ${current ? "is-current-scope" : ""}`}
                      style={`padding-left:${depth * 14 + 4}px`}
                      onContextMenu={(e) => {
                        if (shouldAllowNativeContextMenu(e)) return;
                        e.preventDefault();
                        e.stopPropagation();
                        setCtxMenu({
                          x: e.clientX,
                          y: e.clientY,
                          ariaLabel: displayTitle,
                          items: buildCanvasContextItems(c),
                        });
                      }}
                    >
                      <button
                        type="button"
                        class="canvas-tree-chev"
                        disabled={!hasChildren}
                        aria-expanded={hasChildren ? isExpanded : undefined}
                        aria-label={isExpanded ? (zh ? "折叠目录" : "Collapse folder") : (zh ? "展开目录" : "Expand folder")}
                        onClick={(e) => {
                          e.stopPropagation();
                          toggleCanvasExpand(c.id);
                        }}
                        style={{ opacity: hasChildren ? 1 : 0.3 }}
                      >
                        <Icon n={isExpanded ? "chevronDown" : "chevron"} s={12} />
                      </button>

                      {isRenaming ? (
                        <input
                          ref={renameInputRef}
                          type="text"
                          class="session-rename-input"
                          value={renameVal}
                          onCompositionStart={ime.onCompositionStart}
                          onCompositionEnd={ime.onCompositionEnd}
                          onInput={(e) => setRenameVal(e.currentTarget.value)}
                          onBlur={() => commitRenameCanvas(c)}
                          onKeyDown={(e) => {
                            if (e.key === "Enter" && !ime.isImeEnter(e)) {
                              e.preventDefault();
                              e.currentTarget.blur();
                            } else if (e.key === "Escape") {
                              e.preventDefault();
                              setRenamingCanvasId(null);
                            }
                          }}
                        />
                      ) : (
                        <>
                          <button
                            type="button"
                            class="canvas-tree-btn"
                            title={c.path}
                            aria-current={isActiveCanvas ? "page" : undefined}
                            onClick={() => {
                              onSelectCanvas(c.id || null, true);
                              onClose();
                            }}
                          >
                            <Icon n={isExpanded ? "folderOpen" : "folder"} s={13} />
                            <span class="truncate">{displayTitle}</span>
                          </button>
                          <div class="canvas-tree-actions">
                            <button
                              type="button"
                              class="btn-icon btn-xs"
                              title={t("New Chat")}
                              aria-label={t("New Chat")}
                              onClick={() => createBranchHere(c.id)}
                            >
                              <Icon n="plus" s={12} />
                            </button>
                            <button
                              type="button"
                              class="btn-icon btn-xs"
                              title={t("More actions")}
                              aria-label={t("More actions")}
                              onClick={(e) => {
                                e.stopPropagation();
                                const rect = e.currentTarget.getBoundingClientRect();
                                setCtxMenu({
                                  x: Math.round(rect.left),
                                  y: Math.round(rect.bottom + 4),
                                  ariaLabel: displayTitle,
                                  items: buildCanvasContextItems(c),
                                });
                              }}
                            >
                              <Icon n="more" s={12} />
                            </button>
                          </div>
                        </>
                      )}
                    </div>

                    {isExpanded && (
                      <div class="canvas-tree-children">
                        {subCanvases.map((child) => renderCanvasNode(child, depth + 1))}
                        {cBranches.map((b) => renderBranchRow(b, depth + 1))}
                      </div>
                    )}
                  </div>
                );
              };

              return <>
                {renderCanvasNode(rootDirectory, 0)}
                {unlistedBranches.length > 0 && <div class="sidebar-section-label">{zh ? "其他对话" : "Other conversations"}</div>}
                {unlistedBranches.map((b) => renderBranchRow(b, 0))}
              </>;
            })()}
          </div>

          {extMounts && extMounts.length > 0 && (
            <div class="sidebar-ext-list">
              <div class="sidebar-section-head">
                <span class="sidebar-section-label">{t("Extensions")}</span>
              </div>
              {extMounts.map((m) => (
                <button
                  key={m.key}
                  type="button"
                  class={`sidebar-ext-btn ${activeExtKey === m.key ? "active" : ""}`}
                  aria-current={activeExtKey === m.key ? "page" : undefined}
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
