import type { RefObject } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { formatAbsTime } from "./api.ts";
import { dateGroupLabelLoc, formatRelTimeLoc, statusText, useI18n } from "./i18n.ts";
import { BrandMark, Icon } from "./Icons.tsx";
import type { SettingsTabId } from "./Settings.tsx";
import type { ClusterStatus, SessionInfo, SseStatus, ThemePref, UpdateCheck } from "./types.ts";
import { InlineConfirm } from "./ui.tsx";

export const SIDEBAR_DEFAULT_WIDTH = 256;
export const SIDEBAR_MIN_WIDTH = 200;
export const SIDEBAR_MAX_WIDTH = 420;

export function clampSidebarWidth(w: number): number {
  return Math.max(SIDEBAR_MIN_WIDTH, Math.min(SIDEBAR_MAX_WIDTH, Math.round(w)));
}

export interface SidebarProps {
  sessions: SessionInfo[];
  activeId: string | null;
  open: boolean;
  collapsed: boolean;
  width: number;
  searchOpen: boolean;
  clusterStatus: ClusterStatus | null;
  globalSseStatus: SseStatus;
  updateCheck: UpdateCheck | null;
  nodeNameById?: Map<string, string>;
  themePref: ThemePref;
  searchInputRef: RefObject<HTMLInputElement | null>;
  onSelect: (id: string) => void;
  onCreate: () => void;
  onDelete: (id: string) => void;
  onCycleTheme: () => void;
  onOpenSettingsTab: (tab: SettingsTabId) => void;
  onToggleCollapse: () => void;
  onChangeWidth: (width: number) => void;
  onSetSearchOpen: (open: boolean) => void;
  onClose: () => void;
}

export function Sidebar({
  sessions,
  activeId,
  open,
  collapsed,
  width,
  searchOpen,
  clusterStatus,
  globalSseStatus,
  updateCheck,
  nodeNameById,
  themePref,
  searchInputRef,
  onSelect,
  onCreate,
  onDelete,
  onCycleTheme,
  onOpenSettingsTab,
  onToggleCollapse,
  onChangeWidth,
  onSetSearchOpen,
  onClose,
}: SidebarProps) {
  const { locale, t } = useI18n();
  const [confirmId, setConfirmId] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const [resizing, setResizing] = useState(false);
  const asideRef = useRef<HTMLElement>(null);
  const dragRef = useRef<{ pointerId: number; startX: number; startWidth: number } | null>(null);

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

  const sorted = [...sessions].sort(
    (a, b) => (b.updated_at || 0) - (a.updated_at || 0) || (b.id > a.id ? 1 : b.id < a.id ? -1 : 0)
  );

  const q = query.trim().toLowerCase();
  const filtered = q
    ? sorted.filter((s) => {
        const title = (s.title || t("Untitled session")).toLowerCase();
        return title.includes(q) || s.id.toLowerCase().includes(q);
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
              <span class="brand-tag">Harness</span>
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
            <button
              type="button"
              class="new-session-btn"
              title={`${t("New Session")} (Alt+N)`}
              onClick={() => {
                onCreate();
                onClose();
              }}
            >
              <span class="row gap-1 truncate">
                <Icon n="plus" s={14} />
                <span class="truncate">{t("New Session")}</span>
              </span>
            </button>
          </div>

          <div class="sessions-head">
            <span class="sessions-label">{t("Sessions")}</span>
            {sessions.length > 0 && (
              <button
                type="button"
                class={`btn-icon btn-xs ${searchOpen || query ? "active-icon" : ""}`}
                title={`${t("Search sessions")} (⌘K)`}
                aria-label={t("Search sessions")}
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

          {(searchOpen || query) && sessions.length > 0 && (
            <div class="search-wrap">
              <div class="search-box">
                <Icon n="search" s={13} />
                <input
                  ref={searchInputRef}
                  type="text"
                  value={query}
                  placeholder={t("Filter sessions… (⌘K)")}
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
            {sorted.length === 0 && <div class="empty-hint">{t("No sessions yet.")}</div>}
            {sorted.length > 0 && filtered.length === 0 && (
              <div class="empty-hint">{t("No matching sessions")}</div>
            )}
            {filtered.map((s) => {
              const active = s.id === activeId;
              const busy = s.status === "running" || s.status === "pausing";
              const occupied = busy || Boolean(s.runner_node_id);
              const runnerName = s.runner_node_id
                ? nodeNameById?.get(s.runner_node_id) || s.runner_node_id.slice(0, 8)
                : "";
              const isRemoteRunner = Boolean(runnerName && s.runner_node_id !== selfId);
              const dotClass =
                s.status === "paused" && s.last_error ? "dot-error" : `dot-${s.status}`;
              const confirming = confirmId === s.id;
              const group = dateGroupLabelLoc(s.updated_at || s.created_at, locale);
              const showGroup = showGroups && group !== lastGroup;
              lastGroup = group;
              const baseStatus = runnerName
                ? `${statusText(s.status, locale)} @${runnerName}`
                : statusText(s.status, locale);
              const tip = s.last_error
                ? `${baseStatus}: ${s.last_error}`
                : `${baseStatus} (${s.id})`;
              const displayTitle = s.title || t("Untitled session");

              return (
                <div key={s.id}>
                  {showGroup && <div class="session-group-label">{group}</div>}
                  <div class={`session-item ${active ? "active" : ""}`}>
                    <button
                      type="button"
                      class="session-item-btn"
                      title={tip}
                      aria-current={active ? "page" : undefined}
                      onClick={() => {
                        setConfirmId(null);
                        onSelect(s.id);
                        onClose();
                      }}
                    >
                      <span class={`status-dot ${dotClass}`} aria-hidden="true" />
                      <span class={`session-title ${!s.title ? "muted" : ""}`}>
                        {displayTitle}
                      </span>
                      {isRemoteRunner ? (
                        <span class="session-runner truncate mono" title={`@${runnerName}`}>
                          @{runnerName}
                        </span>
                      ) : (
                        <span class="session-time" title={formatAbsTime(s.updated_at)}>
                          {formatRelTimeLoc(s.updated_at, locale)}
                        </span>
                      )}
                    </button>

                    {!occupied && (
                      <div class={`session-del-wrap ${confirming ? "is-confirm" : ""}`}>
                        {confirming ? (
                          <InlineConfirm
                            confirmLabel={t("Delete")}
                            cancelLabel={t("Cancel")}
                            onConfirm={() => {
                              setConfirmId(null);
                              onDelete(s.id);
                            }}
                            onCancel={() => setConfirmId(null)}
                          />
                        ) : (
                          <button
                            type="button"
                            class="session-del"
                            title={t("Delete session")}
                            aria-label={t("Delete session")}
                            onClick={(e) => {
                              e.stopPropagation();
                              setConfirmId(s.id);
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
            {!isReconnecting && clusterStatus && (
              <span class="mono sidebar-health-meta truncate">
                {totalNodes > 1
                  ? `${onlineNodes}/${totalNodes} ${t("online")}`
                  : t("Local node")}
              </span>
            )}
          </button>

          <div class="sidebar-foot">
            <button type="button" class="foot-btn" title={themeLabel} onClick={onCycleTheme}>
              <Icon n={themeIcon} s={14} />
              <span class="truncate">{themeLabel}</span>
            </button>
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
    </>
  );
}
