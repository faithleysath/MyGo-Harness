import { Icon } from "../ui/Icons.tsx";
import { ActionMenu } from "../ui/ui.tsx";
import { normalizeVfsPath } from "./vfsUtils.ts";
import { VIEW_STORAGE_KEY, TREE_OPEN_KEY } from "./explorerTypes.ts";
import type { Explorer } from "./useExplorer.ts";

export function ExplorerToolbar({ explorer }: { explorer: Explorer }) {
  const {
    onOpenCanvas
  } = explorer.props;
  const {
    currentDir, treeOpen, setTreeOpen, viewMode, setViewMode, searchQuery, setSearchQuery, searchGlobal,
    setSearchGlobal, editingPathBar, setEditingPathBar, pathBarDraft, setPathBarDraft
  } = explorer.explorerNavigation;
  const {
    inspectorOpen, setInspectorOpen
  } = explorer.inspectorSelection;
  const {
    dragTargetPath, setDragTargetPath, uploadFileInputRef, setCreateModal, setCreateDraft
  } = explorer.transferState;
  const {
    t, zh, ime, searchInputRef, entryByPath, guardUnsaved, navigateToDir, canGoBack, canGoForward, goBack,
    goForward, goUp, breadcrumbs, sortMenuItems
  } = explorer.directoryView;
  const {
    handleDirDragOver, handleDirDrop
  } = explorer.explorerInteractions;
  return (<>
    {/* Main File Manager Toolbar */}
    <div class="vfs-toolbar" role="toolbar" aria-label={t("File manager toolbar")}>
      <div class="vfs-tb-left" role="group" aria-label={t("Navigation")}>
        <button
          type="button"
          class={`btn-icon btn-xs ${treeOpen ? "is-active-toggle" : ""}`}
          title={t("Toggle folder tree")}
          aria-label={t("Toggle folder tree")}
          aria-pressed={treeOpen}
          onClick={() => {
            setTreeOpen((v) => {
              const next = !v;
              try {
                localStorage.setItem(TREE_OPEN_KEY, next ? "1" : "0");
              } catch {}
              return next;
            });
          }}
        >
          <Icon n="sidebar" s={14} />
        </button>

        <div class="vfs-nav-btns">
          <button
            type="button"
            class="btn-icon btn-xs"
            title={`${t("Back")} (Alt+←)`}
            aria-label={t("Back")}
            disabled={!canGoBack}
            onClick={goBack}
          >
            <Icon n="arrowLeft" s={13} />
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={`${t("Forward")} (Alt+→)`}
            aria-label={t("Forward")}
            disabled={!canGoForward}
            onClick={goForward}
          >
            <Icon n="arrowRight" s={13} />
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={`${t("Parent folder")} (Alt+↑)`}
            aria-label={t("Parent folder")}
            disabled={currentDir === "/"}
            onClick={goUp}
          >
            <Icon n="arrowUp" s={13} />
          </button>
        </div>

        {/* Interactive Breadcrumb / Path Bar */}
        {editingPathBar ? (
          <form
            class="vfs-path-form"
            onSubmit={(e) => {
              e.preventDefault();
              const dest = normalizeVfsPath(pathBarDraft);
              setEditingPathBar(false);
              navigateToDir(dest);
            }}
          >
            <input
              type="text"
              class="vfs-path-input mono xs"
              value={pathBarDraft}
              onCompositionStart={ime.onCompositionStart}
              onCompositionEnd={ime.onCompositionEnd}
              autoFocus
              aria-label={t("Go to path")}
              onInput={(e) => setPathBarDraft(e.currentTarget.value)}
              onBlur={() => setEditingPathBar(false)}
              onKeyDown={(e) => {
                if (ime.isImeEnter(e)) { if (e.key === "Enter") e.preventDefault(); return; }
                if (e.key === "Escape") {
                  e.stopPropagation();
                  setEditingPathBar(false);
                }
              }}
            />
          </form>
        ) : (
          <nav
            class="vfs-crumbs no-scrollbar"
            aria-label={t("Current path")}
            onDblClick={() => {
              setPathBarDraft(currentDir);
              setEditingPathBar(true);
            }}
          >
            {breadcrumbs.map((bc, idx) => {
              const isLast = idx === breadcrumbs.length - 1;
              const isDrop = dragTargetPath === bc.path;
              return (
                <span key={bc.path} class="vfs-crumb-seg">
                  {idx > 0 && <Icon n="chevron" s={11} cls="vfs-crumb-sep" />}
                  <button
                    type="button"
                    class={`vfs-crumb ${isLast ? "is-current" : ""} ${isDrop ? "is-drop-target" : ""}`}
                    aria-current={isLast ? "location" : undefined}
                    onClick={() => {
                      if (bc.path !== currentDir) navigateToDir(bc.path);
                    }}
                    onDragOver={(e) => handleDirDragOver(e, bc.path)}
                    onDragLeave={() => {
                      if (dragTargetPath === bc.path) setDragTargetPath(null);
                    }}
                    onDrop={(e) => void handleDirDrop(e, bc.path)}
                  >
                    {bc.label}
                  </button>
                </span>
              );
            })}
            <button
              type="button"
              class="vfs-crumb-edit-btn"
              title={t("Go to path")}
              aria-label={t("Go to path")}
              onClick={() => {
                setPathBarDraft(currentDir);
                setEditingPathBar(true);
              }}
            >
              <Icon n="pencil" s={11} />
            </button>
          </nav>
        )}
      </div>

      <div class="vfs-tb-right" role="group" aria-label={t("View and file actions")}>
        <div class="vfs-search-wrap">
          <Icon n="search" s={13} cls="vfs-search-ico" />
          <input
            ref={searchInputRef}
            type="search"
            class="vfs-search-input"
            value={searchQuery}
            onCompositionStart={ime.onCompositionStart}
            onCompositionEnd={ime.onCompositionEnd}
            placeholder={searchGlobal ? t("Search all files…") : t("Filter folder…")}
            aria-label={t("Search files")}
            onInput={(e) => setSearchQuery(e.currentTarget.value)}
            onKeyDown={(e) => {
              if (e.key === "Escape") {
                setSearchQuery("");
                e.currentTarget.blur();
              }
            }}
          />
          <button
            type="button"
            class={`vfs-search-scope ${searchGlobal ? "is-global" : ""}`}
            title={searchGlobal ? t("Searching all folders") : t("Search all folders")}
            aria-pressed={searchGlobal}
            onClick={() => setSearchGlobal((v) => !v)}
          >
            {searchGlobal ? t("All") : t("Here")}
          </button>
        </div>

        <div class="vfs-view-seg" role="group" aria-label={t("Layout")}>
          <button
            type="button"
            class={`vfs-seg-ico ${viewMode === "list" ? "is-active" : ""}`}
            title={t("List view")}
            aria-label={t("List view")}
            aria-pressed={viewMode === "list"}
            onClick={() => {
              setViewMode("list");
              try {
                localStorage.setItem(VIEW_STORAGE_KEY, "list");
              } catch {}
            }}
          >
            <Icon n="listView" s={13} />
          </button>
          <button
            type="button"
            class={`vfs-seg-ico ${viewMode === "grid" ? "is-active" : ""}`}
            title={t("Grid view")}
            aria-label={t("Grid view")}
            aria-pressed={viewMode === "grid"}
            onClick={() => {
              setViewMode("grid");
              try {
                localStorage.setItem(VIEW_STORAGE_KEY, "grid");
              } catch {}
            }}
          >
            <Icon n="gridView" s={13} />
          </button>
          {onOpenCanvas && (currentDir === "/" || entryByPath.get(currentDir)?.entry_id) && (
            <button class="vfs-seg-ico" title={zh ? "空间画布" : "Spatial canvas"} aria-label={zh ? "空间画布" : "Spatial canvas"}
              onClick={() => guardUnsaved(() => onOpenCanvas(entryByPath.get(currentDir)?.entry_id || null))}><Icon n="network" s={14} /></button>
          )}
        </div>

        {viewMode === "grid" && (
          <ActionMenu items={sortMenuItems} ariaLabel={t("Sort by")} align="right" iconSize={13} />
        )}

        <button
          type="button"
          class={`btn-icon btn-xs ${inspectorOpen ? "is-active-toggle" : ""}`}
          title={`${t("Preview panel")} (Space)`}
          aria-label={t("Preview panel")}
          aria-pressed={inspectorOpen}
          onClick={() => {
            if (inspectorOpen) {
              guardUnsaved(() => setInspectorOpen(false));
            } else {
              setInspectorOpen(true);
            }
          }}
        >
          <Icon n="panelRight" s={14} />
        </button>

        <span class="vfs-tb-sep" role="separator" aria-orientation="vertical" />

        <button
          type="button"
          class="btn-ghost btn-xs"
          title={t("New folder")}
          aria-label={t("New folder")}
          onClick={() => {
            setCreateModal({ kind: "dir", dir: currentDir });
            setCreateDraft("");
          }}
        >
          <Icon n="folderPlus" s={13} />
        </button>
        <button
          type="button"
          class="btn-ghost btn-xs"
          title={t("New file")}
          aria-label={t("New file")}
          onClick={() => {
            setCreateModal({ kind: "file", dir: currentDir });
            setCreateDraft("");
          }}
        >
          <Icon n="filePlus" s={13} />
        </button>

        {/* Single Primary CTA in toolbar */}
        <button
          type="button"
          class="btn-primary btn-xs"
          onClick={() => uploadFileInputRef.current?.click()}
        >
          <Icon n="upload" s={12} />
          <span>{t("Upload")}</span>
        </button>
      </div>
    </div>
  </>);
}
