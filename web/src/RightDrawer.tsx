import type { ComponentChildren } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "./api.ts";
import { ArtifactPreview } from "./ArtifactPreview.tsx";
import { formatRelTimeLoc, useI18n } from "./i18n.ts";
import { Icon, type IconName } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type { BranchInfo, CanvasNodeDetailResp, CanvasNodeView, ComposerNodeRef } from "./types.ts";
import { ContextMenu, EmptyState, SkeletonLines, shouldAllowNativeContextMenu } from "./ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "./ui.tsx";

export const RIGHT_DRAWER_DEFAULT_WIDTH = 420;
export const RIGHT_DRAWER_MIN_WIDTH = 320;
export const RIGHT_DRAWER_MAX_WIDTH = 680;

export function clampRightDrawerWidth(w: number): number {
  return Math.max(RIGHT_DRAWER_MIN_WIDTH, Math.min(RIGHT_DRAWER_MAX_WIDTH, Math.round(w)));
}

function nodeIcon(kind: string): IconName {
  if (kind === "artifact") return "layout";
  if (kind === "note") return "fileText";
  if (kind === "table") return "table";
  if (kind === "attachment") return "paperclip";
  if (kind.includes("pr")) return "gitPr";
  if (kind.includes("issue")) return "circleDot";
  return "box";
}

function extractTablePreview(data: Record<string, unknown>): { columns: string[]; rows: string[][] } | null {
  const cols = Array.isArray(data.columns)
    ? data.columns.map((c) => (typeof c === "string" ? c : String((c as { name?: unknown })?.name ?? "")))
    : [];
  const rawRows = Array.isArray(data.rows) ? data.rows : [];
  if (!cols.length && !rawRows.length) return null;
  const rows: string[][] = rawRows.slice(0, 20).map((r) => {
    if (Array.isArray(r)) return r.map((v) => String(v ?? ""));
    if (r && typeof r === "object") {
      const obj = r as Record<string, unknown>;
      return cols.map((c) => String(obj[c] ?? ""));
    }
    return [];
  });
  return { columns: cols, rows };
}

export interface RightDrawerProps {
  mode: "canvas_companion" | "chat_companion";
  width: number;
  theme: "light" | "dark";
  activeBranch: BranchInfo | null;
  refreshNonce: number;
  onChangeWidth: (w: number) => void;
  onClose: () => void;
  onOpenCanvas: () => void;
  onOpenChat: () => void;
  onCreateBranch: () => void;
  onReferenceNode?: (node: ComposerNodeRef) => void;
  onOpenWorkbench?: (nodeId: string) => void;
  onLocateNode?: (nodeId: string) => void;
  onDeleteNode?: (node: CanvasNodeView) => void;
  chatContent?: ComponentChildren;
}

export function RightDrawer({
  mode,
  width,
  theme,
  activeBranch,
  refreshNonce,
  onChangeWidth,
  onClose,
  onOpenCanvas,
  onOpenChat,
  onCreateBranch,
  onReferenceNode,
  onOpenWorkbench,
  onLocateNode,
  onDeleteNode,
  chatContent,
}: RightDrawerProps) {
  const { locale, t } = useI18n();
  const [resizing, setResizing] = useState(false);
  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const dragRef = useRef<{ pointerId: number; startX: number; startWidth: number } | null>(null);

  const [nodes, setNodes] = useState<CanvasNodeView[]>([]);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");
  const [filter, setFilter] = useState<"all" | "artifact" | "note">("all");
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<CanvasNodeDetailResp | null>(null);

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

  useEffect(() => {
    if (mode !== "canvas_companion") return;
    let alive = true;
    setLoading(true);
    setErr("");
    apiFetch<CanvasNodeView[] | { nodes?: CanvasNodeView[] }>("/canvas/nodes")
      .then((res) => {
        if (!alive) return;
        const list = Array.isArray(res) ? res : Array.isArray(res?.nodes) ? res.nodes : [];
        const sorted = [...list].sort(
          (a, b) => (b.updated_at || 0) - (a.updated_at || 0)
        );
        setNodes(sorted);
        if (selectedId && !sorted.some((n) => n.id === selectedId)) {
          setSelectedId(null);
          setDetail(null);
        }
      })
      .catch((e) => {
        if (alive) setErr(errorMessage(e));
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [mode, refreshNonce]);

  useEffect(() => {
    if (mode !== "canvas_companion" || !selectedId) {
      setDetail(null);
      return;
    }
    let alive = true;
    apiFetch<CanvasNodeDetailResp>(`/canvas/nodes/${encodeURIComponent(selectedId)}`)
      .then((resp) => {
        if (alive) setDetail(resp);
      })
      .catch(() => {
        if (alive) setDetail(null);
      });
    return () => {
      alive = false;
    };
  }, [mode, selectedId, refreshNonce]);

  const filteredNodes = useMemo(() => {
    if (filter === "all") return nodes;
    return nodes.filter((n) => n.kind === filter);
  }, [nodes, filter]);

  const selectedNode = useMemo(
    () => (selectedId ? nodes.find((n) => n.id === selectedId) || detail?.node || null : null),
    [selectedId, nodes, detail]
  );

  const onResizeStart = (e: PointerEvent) => {
    if (e.button !== 0) return;
    e.preventDefault();
    (e.currentTarget as HTMLElement).setPointerCapture?.(e.pointerId);
    dragRef.current = { pointerId: e.pointerId, startX: e.clientX, startWidth: width };
    setResizing(true);
  };

  const onResizeMove = (e: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    onChangeWidth(clampRightDrawerWidth(drag.startWidth - (e.clientX - drag.startX)));
  };

  const onResizeEnd = (e: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    dragRef.current = null;
    setResizing(false);
    const el = e.currentTarget as HTMLElement;
    if (el.hasPointerCapture?.(e.pointerId)) el.releasePointerCapture(e.pointerId);
  };

  const onResizeKeyDown = (e: KeyboardEvent) => {
    if (e.key === "ArrowLeft") {
      e.preventDefault();
      onChangeWidth(clampRightDrawerWidth(width + 20));
    } else if (e.key === "ArrowRight") {
      e.preventDefault();
      onChangeWidth(clampRightDrawerWidth(width - 20));
    } else if (e.key === "Home" || e.key === "Enter") {
      e.preventDefault();
      onChangeWidth(RIGHT_DRAWER_DEFAULT_WIDTH);
    }
  };

  return (
    <aside
      class={`right-drawer ${resizing ? "is-resizing" : ""}`}
      style={`--drawer-w:${width}px`}
      aria-label={mode === "chat_companion" ? t("Chat Companion") : t("Canvas & Artifacts")}
    >
      <div
        class={`right-drawer-resizer desktop-only ${resizing ? "is-active" : ""}`}
        role="separator"
        aria-orientation="vertical"
        aria-label={t("Resize panel")}
        aria-valuemin={RIGHT_DRAWER_MIN_WIDTH}
        aria-valuemax={RIGHT_DRAWER_MAX_WIDTH}
        aria-valuenow={width}
        tabIndex={0}
        onPointerDown={onResizeStart}
        onPointerMove={onResizeMove}
        onPointerUp={onResizeEnd}
        onPointerCancel={onResizeEnd}
        onDblClick={() => onChangeWidth(RIGHT_DRAWER_DEFAULT_WIDTH)}
        onKeyDown={onResizeKeyDown}
      />

      {mode === "chat_companion" ? (
        <div class="right-drawer-inner">
          <div class="right-drawer-head">
            <div class="row gap-1 truncate" style="min-width:0">
              <Icon n="chat" s={14} />
              <span class="right-drawer-title truncate">
                {activeBranch ? activeBranch.title || t("Untitled branch") : t("Chat Companion")}
              </span>
            </div>
            <div class="row gap-1">
              {activeBranch && (
                <button
                  type="button"
                  class="btn-icon btn-xs"
                  title={t("Chat")}
                  aria-label={t("Chat")}
                  onClick={onOpenChat}
                >
                  <Icon n="expand" s={13} />
                </button>
              )}
              <button
                type="button"
                class="btn-icon btn-xs"
                title={t("Close")}
                aria-label={t("Close")}
                onClick={onClose}
              >
                <Icon n="x" s={14} />
              </button>
            </div>
          </div>
          {activeBranch ? (
            <div class="right-drawer-chat">{chatContent}</div>
          ) : (
            <EmptyState
              compact
              icon="chat"
              title={t("Chat Companion")}
              description={t("Start a chat to collaborate alongside your workspace.")}
              actions={
                <button type="button" class="btn-primary btn-sm" onClick={onCreateBranch}>
                  <Icon n="plus" s={13} />
                  <span>{t("New Chat")}</span>
                </button>
              }
            />
          )}
        </div>
      ) : (
        <div class="right-drawer-inner">
          <div class="right-drawer-head">
            {selectedNode ? (
              <div class="row gap-1 truncate" style="min-width:0;flex:1">
                <button
                  type="button"
                  class="btn-icon btn-xs"
                  title={t("Back to list")}
                  aria-label={t("Back to list")}
                  onClick={() => setSelectedId(null)}
                >
                  <Icon n="chevron" s={14} cls="icon-flip-left" />
                </button>
                <Icon n={nodeIcon(selectedNode.kind)} s={14} />
                <span class="right-drawer-title truncate">{selectedNode.title || selectedNode.kind}</span>
              </div>
            ) : (
              <div class="row gap-1 truncate" style="min-width:0;flex:1">
                <Icon n="layout" s={14} />
                <span class="right-drawer-title truncate">{t("Canvas & Artifacts")}</span>
              </div>
            )}
            <div class="row gap-1">
              {selectedNode && onReferenceNode && activeBranch && (
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  title={t("Reference in chat")}
                  onClick={() =>
                    onReferenceNode({
                      id: selectedNode.id,
                      title: selectedNode.title || selectedNode.kind,
                      kind: selectedNode.kind,
                    })
                  }
                >
                  <Icon n="atSign" s={12} />
                  <span>{t("Reference in chat")}</span>
                </button>
              )}
              {selectedNode && selectedNode.kind === "artifact" && onOpenWorkbench && (
                <button
                  type="button"
                  class="btn-icon btn-xs"
                  title={t("Open Workbench")}
                  aria-label={t("Open Workbench")}
                  onClick={() => onOpenWorkbench(selectedNode.id)}
                >
                  <Icon n="expand" s={13} />
                </button>
              )}
              {!selectedNode && (
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  title={t("Open in Canvas")}
                  onClick={onOpenCanvas}
                >
                  <Icon n="network" s={12} />
                  <span>{t("Canvas")}</span>
                </button>
              )}
              <button
                type="button"
                class="btn-icon btn-xs"
                title={t("Close")}
                aria-label={t("Close")}
                onClick={onClose}
              >
                <Icon n="x" s={14} />
              </button>
            </div>
          </div>

          {!selectedNode ? (
            <>
              <div class="right-drawer-filters">
                {(["all", "artifact", "note"] as const).map((f) => (
                  <button
                    key={f}
                    type="button"
                    class={`right-filter-pill ${filter === f ? "active" : ""}`}
                    onClick={() => setFilter(f)}
                  >
                    {f === "all" ? t("All") : f === "artifact" ? t("Artifacts") : t("Notes")}
                  </button>
                ))}
              </div>
              <div class="right-drawer-list no-scrollbar">
                {err && <div class="err-inline small">{err}</div>}
                {loading && nodes.length === 0 && (
                  <div style="padding:8px">
                    <SkeletonLines rows={4} compact />
                  </div>
                )}
                {!loading && filteredNodes.length === 0 && (
                  <EmptyState
                    compact
                    icon="layout"
                    title={t("No canvas items yet")}
                    description={t("Create a note or artifact on the canvas, or pin any reply here.")}
                    actions={
                      <button type="button" class="btn-ghost btn-sm" onClick={onOpenCanvas}>
                        <Icon n="network" s={13} />
                        <span>{t("Open Canvas")}</span>
                      </button>
                    }
                  />
                )}
                {filteredNodes.map((n) => (
                  <div
                    key={n.id}
                    class="drawer-node-row"
                    onContextMenu={(e) => {
                      if (shouldAllowNativeContextMenu(e)) return;
                      e.preventDefault();
                      e.stopPropagation();
                      const menuItems: ContextMenuItem[] = [
                        {
                          key: "preview",
                          label: t("Preview"),
                          icon: "eye",
                          onSelect: () => setSelectedId(n.id),
                        },
                      ];
                      if (n.kind === "artifact" && onOpenWorkbench) {
                        menuItems.push({
                          key: "wb",
                          label: t("Open Workbench"),
                          icon: "expand",
                          onSelect: () => onOpenWorkbench(n.id),
                        });
                      }
                      if (onReferenceNode && activeBranch) {
                        menuItems.push({
                          key: "ref",
                          label: t("Reference in chat"),
                          icon: "atSign",
                          onSelect: () =>
                            onReferenceNode({
                              id: n.id,
                              title: n.title || n.kind,
                              kind: n.kind,
                            }),
                        });
                      }
                      if (onLocateNode) {
                        menuItems.push({
                          key: "locate",
                          label: t("Locate on Canvas"),
                          icon: "crosshair",
                          onSelect: () => onLocateNode(n.id),
                        });
                      }
                      if (onDeleteNode) {
                        menuItems.push({ type: "separator", key: "sep-del" });
                        menuItems.push({
                          key: "del",
                          label: t("Delete"),
                          icon: "trash",
                          danger: true,
                          onSelect: () => onDeleteNode(n),
                        });
                      }
                      setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: n.title || n.kind, items: menuItems });
                    }}
                  >
                    <button
                      type="button"
                      class="drawer-node-main"
                      onClick={() => setSelectedId(n.id)}
                    >
                      <span class={`drawer-node-ic kind-${n.kind}`}>
                        <Icon n={nodeIcon(n.kind)} s={14} />
                      </span>
                      <span class="drawer-node-meta">
                        <span class="drawer-node-title truncate">{n.title || n.kind}</span>
                        <span class="drawer-node-sub">
                          <span>{formatRelTimeLoc(n.updated_at || n.created_at, locale)}</span>
                          {n.open_comment_count > 0 && (
                            <span class="drawer-comment-count">
                              <Icon n="message" s={11} />
                              {n.open_comment_count}
                            </span>
                          )}
                        </span>
                      </span>
                    </button>
                    {onReferenceNode && activeBranch && (
                      <button
                        type="button"
                        class="btn-icon btn-xs drawer-node-ref"
                        title={t("Reference in chat")}
                        aria-label={t("Reference in chat")}
                        onClick={(e) => {
                          e.stopPropagation();
                          onReferenceNode({
                            id: n.id,
                            title: n.title || n.kind,
                            kind: n.kind,
                          });
                        }}
                      >
                        <Icon n="atSign" s={13} />
                      </button>
                    )}
                  </div>
                ))}
              </div>
            </>
          ) : (
            <div class="right-drawer-preview no-scrollbar">
              {selectedNode.kind === "artifact" && typeof selectedNode.data?.vfs_dir === "string" ? (
                <div class="drawer-artifact-frame">
                  <ArtifactPreview
                    vfsDir={selectedNode.data.vfs_dir}
                    artifactType={String(selectedNode.data.artifact_type || "html")}
                    entryFile={
                      typeof selectedNode.data.entry === "string" ? selectedNode.data.entry : undefined
                    }
                    revKey={`${selectedNode.rev}-${refreshNonce}`}
                    comments={detail?.comments}
                    theme={theme}
                  />
                </div>
              ) : selectedNode.kind === "note" ? (
                <div class="drawer-note-body">
                  {typeof selectedNode.data?.markdown === "string" && selectedNode.data.markdown.trim() ? (
                    <Markdown text={selectedNode.data.markdown} />
                  ) : (
                    <div class="muted small">{t("No preview available")}</div>
                  )}
                </div>
              ) : selectedNode.kind === "table" ? (
                (() => {
                  const tbl = extractTablePreview(selectedNode.data || {});
                  if (!tbl) return <div class="muted small">{t("No preview available")}</div>;
                  return (
                    <div class="drawer-table-wrap md-table-wrap">
                      <table>
                        <thead>
                          <tr>
                            {tbl.columns.map((c, idx) => (
                              <th key={idx}>{c}</th>
                            ))}
                          </tr>
                        </thead>
                        <tbody>
                          {tbl.rows.map((r, ri) => (
                            <tr key={ri}>
                              {tbl.columns.map((_, ci) => (
                                <td key={ci}>{r[ci] ?? ""}</td>
                              ))}
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  );
                })()
              ) : (
                <div class="drawer-note-body">
                  <pre class="code-box">{JSON.stringify(selectedNode.data || {}, null, 2)}</pre>
                </div>
              )}
            </div>
          )}
        </div>
      )}
      <ContextMenu menu={ctxMenu} onClose={() => setCtxMenu(null)} />
    </aside>
  );
}
