import { formatBytesCompact } from "../shared/format.ts";
import { Icon } from "../ui/Icons.tsx";
import type { FolderNode } from "./explorerTypes.ts";
import type { Explorer } from "./useExplorer.ts";

export function FolderTree({ explorer }: { explorer: Explorer }) {
  const {
    currentDir, treeOpen, expandedDirs, setExpandedDirs, searchGlobal
  } = explorer.explorerNavigation;
  const {
    inspectorExpanded
  } = explorer.inspectorSelection;
  const {
    dragTargetPath, setDragTargetPath
  } = explorer.transferState;
  const {
    t, zh, lists, fullTree, entryByPath, folderTree, folderStatsByPath, totalFileCount, totalBytes,
    navigateToDir, quickPlaces
  } = explorer.directoryView;
  const {
    handleDirDragOver, handleDirDrop, openEntryContextMenu
  } = explorer.explorerInteractions;
  // Recursive folder tree renderer (for Left Sidebar AND Move/Copy dialog)
  const renderSidebarTreeNode = (node: FolderNode, depth: number) => {
    const isExpanded = expandedDirs.has(node.path);
    const hasKids = node.children.length > 0 || (!fullTree && !lists.has(`dir:${node.path}`) && !lists.has(`tree:${node.path}`));
    const isActive = currentDir === node.path;
    const isDrop = dragTargetPath === node.path;
    const count = folderStatsByPath.get(node.path)?.directCount ?? 0;

    return (
      <div key={node.path} class="vfs-tree-branch">
        <div
          class={`vfs-tree-row ${isActive ? "is-active" : ""} ${isDrop ? "is-drop-target" : ""}`}
          style={`padding-left:${8 + depth * 14}px`}
          onDragOver={(e) => handleDirDragOver(e, node.path)}
          onDragLeave={() => {
            if (dragTargetPath === node.path) setDragTargetPath(null);
          }}
          onDrop={(e) => void handleDirDrop(e, node.path)}
          onContextMenu={(e) => {
            const ent = entryByPath.get(node.path);
            if (ent) openEntryContextMenu(e, ent);
          }}
        >
          <button
            type="button"
            class={`vfs-tree-twist ${hasKids ? "" : "is-leaf"}`}
            tabIndex={hasKids ? 0 : -1}
            aria-label={isExpanded ? t("Collapse") : t("Expand")}
            aria-expanded={hasKids ? isExpanded : undefined}
            onClick={(e) => {
              e.stopPropagation();
              if (!hasKids) return;
              setExpandedDirs((prev) => {
                const next = new Set(prev);
                if (next.has(node.path)) next.delete(node.path);
                else next.add(node.path);
                return next;
              });
            }}
          >
            <Icon n={isExpanded ? "chevronDown" : "chevron"} s={11} />
          </button>
          <button
            type="button"
            class="vfs-tree-btn"
            onClick={() => navigateToDir(node.path)}
          >
            <Icon n={isActive ? "folderOpen" : "folder"} s={13} cls="vfs-tree-ico" />
            <span class="truncate">{node.name}</span>
            {count > 0 && <span class="vfs-tree-cnt mono tnum">{count}</span>}
          </button>
        </div>
        {hasKids && isExpanded && (
          <div class="vfs-tree-children">
            {node.children.map((child) => renderSidebarTreeNode(child, depth + 1))}
          </div>
        )}
      </div>
    );
  };

  return (<>
    {/* Left Places & Folder Tree */}
    {treeOpen && !inspectorExpanded && (
      <aside class="vfs-nav" aria-label={t("Folder navigation")}>
        <div class="vfs-nav-scroll no-scrollbar">
          <div class="vfs-nav-section">
            <div class="vfs-nav-heading">{t("Places")}</div>
            {quickPlaces.filter(qp => qp.path === "/" || entryByPath.has(qp.path)).map((qp) => {
              const isActive = currentDir === qp.path && !searchGlobal;
              const isDrop = dragTargetPath === qp.path;
              const count =
                qp.path === "/"
                  ? totalFileCount
                  : (folderStatsByPath.get(qp.path)?.totalFiles ?? 0);
              return (
                <button
                  key={qp.path}
                  type="button"
                  class={`vfs-place-btn ${isActive ? "is-active" : ""} ${isDrop ? "is-drop-target" : ""}`}
                  onClick={() => navigateToDir(qp.path)}
                  onDragOver={(e) => handleDirDragOver(e, qp.path)}
                  onDragLeave={() => {
                    if (dragTargetPath === qp.path) setDragTargetPath(null);
                  }}
                  onDrop={(e) => void handleDirDrop(e, qp.path)}
                >
                  <Icon n={qp.icon} s={14} cls="vfs-place-ico" />
                  <span class="truncate">{qp.label}</span>
                  {count > 0 && <span class="vfs-tree-cnt mono tnum">{count}</span>}
                </button>
              );
            })}
          </div>

          <div class="vfs-nav-section">
            <div class="vfs-nav-heading">{t("Folders")}</div>
            <div class="vfs-tree">
              {folderTree.children.length === 0 ? (
                <div class="vfs-tree-empty xs muted">{t("No subfolders")}</div>
              ) : (
                folderTree.children.map((child) => renderSidebarTreeNode(child, 0))
              )}
            </div>
          </div>
        </div>

        <div class="vfs-nav-foot xs muted mono tnum">
          <span>
            {zh ? `${totalFileCount} 个文件` : `${totalFileCount} files`}
          </span>
          <span>{formatBytesCompact(totalBytes)}</span>
        </div>
      </aside>
    )}
  </>);
}
