import { renameCanvas as storeRenameCanvas, useAppSelector } from "../app/appStore.ts";
import { useNodeNames } from "./useNodeNames.ts";
import { useShellControls } from "./context.ts";
import type { VNode } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { formatAbsTime } from "../shared/format.ts";
import { formatRelTimeLoc, statusText, useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import type { BranchInfo, CanvasTreeItem } from "../shared/types.ts";
import { shouldAllowNativeContextMenu, type useImeGuard } from "../ui/ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "../ui/ui.tsx";

const rootDirectory: CanvasTreeItem = { id: "", parent_id: null, path: "/", title: "/", updated_at: 0 };

interface SidebarTreeProps {
  query: string;
  selfId?: string;
  ime: ReturnType<typeof useImeGuard>;
  setCtxMenu: (menu: ContextMenuState) => void;
}

export function SidebarTree({ query, selfId, ime, setCtxMenu }: SidebarTreeProps) {
  const {
    route, setSidebarOpen,
    handleOpenBranch: onSelectBranch, handleCreateBranch, handleForkBranch: onForkBranch, handleSelectCanvas: onSelectCanvas, handleCreateCanvas: onCreateCanvas,
    handleRequestDeleteCanvas: onRequestDeleteCanvas, handleCreateBranchInCanvas: onCreateBranchInCanvas, handleRenameBranch: onRenameBranch, handleRequestDeleteBranch: onRequestDeleteBranch,
    handleLocateBranchOnCanvas: onLocateBranch
  } = useShellControls();
  const nodeNameById = useNodeNames();
  const canvases = useAppSelector(s => s.canvases);
  const activeCanvasId = useAppSelector(s => s.activeCanvasId);
  const branches = useAppSelector(s => s.branches);
  const activeId = useAppSelector(s => s.activeId);
  const onRenameCanvas = (cid: string, nextTitle: string) => void storeRenameCanvas(cid, nextTitle);
  const onCreate = () => handleCreateBranch();
  const onClose = () => setSidebarOpen(false);
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [renamingCanvasId, setRenamingCanvasId] = useState<string | null>(null);
  const [renameVal, setRenameVal] = useState("");
  const [expandedDirectories, setExpandedDirectories] = useState<Set<string>>(() => new Set([""]));
  const renameInputRef = useRef<HTMLInputElement>(null);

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

  const sorted = useMemo(() => branches.toSorted(
    (a, b) => b.updated_at - a.updated_at || b.id.localeCompare(a.id)
  ), [branches]);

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

  const buildBranchContextItems = (b: BranchInfo, occupied: boolean): ContextMenuItem[] => {
    const items: ContextMenuItem[] = [];
    items.push({ key: "rename", label: t("Rename"), icon: "pencil", onSelect: () => startRename(b) });
    items.push({ key: "fork", label: t("Fork branch"), icon: "gitBranch", onSelect: () => onForkBranch(b.id) });
    items.push({
      key: "locate",
      label: t("Locate on Canvas"),
      icon: "crosshair",
      onSelect: () => {
        onLocateBranch(b.id);
        onClose();
      },
    });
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

  const renderBranchRow = (b: BranchInfo, depth: number): VNode => {
    const active = route === "branch" && b.id === activeId;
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
    const isActiveCanvas = current && route === "canvas";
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
}
