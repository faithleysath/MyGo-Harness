import type { VfsEntryInfo } from "../shared/types.ts";
import { formatAbsTime, formatBytesCompact } from "../shared/format.ts";
import { Icon } from "../ui/Icons.tsx";
import { EmptyState, SkeletonLines, Spinner } from "../ui/ui.tsx";
import { classifyVfsEntry, formatVfsTime, parentVfsDir } from "./vfsUtils.ts";
import { VfsThumb } from "./VfsThumb.tsx";
import type { Explorer } from "./useExplorer.ts";

export function FileList({ explorer }: { explorer: Explorer }) {
  const {
    onToast
  } = explorer.props;
  const {
    currentDir, viewMode, sortKey, sortDir, searchQuery, setSearchQuery, searchGlobal, setSearchGlobal
  } = explorer.explorerNavigation;
  const {
    selectedPaths, focusedPath, renamingPath, setRenamingPath, renameDraft,
    setRenameDraft, renameInputRef, renameSession
  } = explorer.inspectorSelection;
  const {
    setClipboard, dragTargetPath, setDragTargetPath, externalDragOver, uploadProgress, uploadAbortRef,
    uploadFileInputRef, setCreateModal, setCreateDraft, setTransferModal
  } = explorer.transferState;
  const {
    locale, t, zh, ime, stageRef, selectAllRef, allEntries, loading, loadError, loadAllEntries,
    folderStatsByPath, visibleEntries, pageEntries, selectedEntries, allVisibleSelected, handleSort,
    commitSelection, selectEntryClick, toggleCheckboxSelection, toggleSelectAll, openEntry, cutSet
  } = explorer.directoryView;
  const {
    commitInlineRename, requestDeleteEntries
  } = explorer.fileOperations;
  const {
    handleRowDragStart, handleRowDragEnd, handleDirDragOver, handleDirDrop, downloadEntries,
    openEntryMenuAt, openEntryContextMenu, openBlankContextMenu
  } = explorer.explorerInteractions;
  function entryView(ent: VfsEntryInfo) {
    const grid = viewMode === "grid";
    const cls = classifyVfsEntry(ent);
    const isDir = ent.entry_type === "dir";
    const isSelected = selectedPaths.has(ent.path);
    const isFocused = focusedPath === ent.path;
    const isRenaming = renamingPath === ent.path;
    const isCut = Boolean(cutSet?.has(ent.path));
    const isDrop = isDir && dragTargetPath === ent.path;
    const dirCount = isDir
      ? (folderStatsByPath.get(ent.path)?.directCount ?? 0)
      : 0;
    const events = {
      "data-vfs-path": ent.path,
      class: `${grid ? "vfs-card" : "vfs-row"} ${isSelected ? "is-selected" : ""} ${isFocused ? "is-focused" : ""} ${isCut ? "is-cut" : ""} ${isDrop ? "is-drop-target" : ""}`,
      draggable: !isRenaming,
      onDragStart: (e: DragEvent) => handleRowDragStart(e, ent),
      onDragEnd: handleRowDragEnd,
      onDragOver: isDir ? (e: DragEvent) => handleDirDragOver(e, ent.path) : undefined,
      onDragLeave: isDrop ? () => setDragTargetPath(null) : undefined,
      onDrop: isDir ? (e: DragEvent) => void handleDirDrop(e, ent.path) : undefined,
      onClick: (e: MouseEvent) => { if (!isRenaming) selectEntryClick(ent, e); },
      onDblClick: () => { if (!isRenaming) openEntry(ent, false); },
      onContextMenu: (e: MouseEvent) => openEntryContextMenu(e, ent),
    };
    const checkbox = (
      <input
        type="checkbox"
        checked={isSelected}
        aria-label={`${t("Select")} ${ent.name}`}
        onChange={() => toggleCheckboxSelection(ent.path)}
      />
    );
    const moreActions = (
      <button
        type="button"
        class={grid ? "btn-icon btn-xs" : "btn-icon btn-xs vfs-row-more"}
        aria-label={`${t("Actions for")} ${ent.name}`}
        title={t("Actions")}
        aria-haspopup="menu"
        onClick={(e) => {
          e.stopPropagation();
          const r = e.currentTarget.getBoundingClientRect();
          openEntryMenuAt(r.right, r.bottom + 4, ent);
        }}
      >
        <Icon n="more" s={13} />
      </button>
    );
    const renameInput = isRenaming ? (
      <input
        ref={renameInputRef}
        type="text"
        class={`vfs-rename-input mono${grid ? " xs" : ""}`}
        value={renameDraft}
        onClick={(e) => e.stopPropagation()}
        onDblClick={(e) => e.stopPropagation()}
        onCompositionStart={ime.onCompositionStart}
        onCompositionEnd={ime.onCompositionEnd}
        onInput={(e) => setRenameDraft(e.currentTarget.value)}
        onBlur={() => void commitInlineRename()}
        onKeyDown={(e) => {
          e.stopPropagation();
          if (e.key === "Escape" && !ime.isImeEnter(e)) {
            renameSession.current = null;
            setRenamingPath(null);
          } else if (e.key === "Enter" && !ime.isImeEnter(e)) {
            e.preventDefault();
            void commitInlineRename();
          }
        }}
      />
    ) : null;
    return { events, checkbox, moreActions, renameInput, cls, isDir, dirCount };
  }
  return (<>
    {/* Main Scrollable File Area */}
    <div
      class="vfs-content"
      onClick={(e) => {
        if (e.target === e.currentTarget) {
          commitSelection(new Set());
          stageRef.current?.focus({ preventScroll: true });
        }
      }}
      onContextMenu={(e) => {
        if (
          e.target === e.currentTarget ||
          (e.target instanceof HTMLElement && e.target.closest(".vfs-blank-area"))
        ) {
          openBlankContextMenu(e);
        }
      }}
    >
      {loading && allEntries.length === 0 ? (
        <div style="padding:20px 24px">
          <SkeletonLines rows={6} />
        </div>
      ) : loadError && allEntries.length === 0 ? (
        <EmptyState
          icon="alert"
          title={t("Unable to load workspace files")}
          description={loadError}
          actions={
            <button
              type="button"
              class="btn-primary btn-sm"
              onClick={() => void loadAllEntries(false)}
            >
              <Icon n="refresh" s={13} />
              <span>{t("Retry")}</span>
            </button>
          }
        />
      ) : visibleEntries.length === 0 ? (
        <div class="vfs-blank-area" style="flex:1;display:flex;flex-direction:column">
          <EmptyState
            icon={searchQuery.trim() ? "search" : "folder"}
            title={
              searchQuery.trim()
                ? t("No matching files")
                : t("This folder is empty")
            }
            description={
              searchQuery.trim()
                ? searchGlobal
                  ? t("Try a different keyword or clear the search filter.")
                  : t("No files match in this folder. Switch to All to search the entire workspace.")
                : t("Drag and drop files or folders here, or create a new file to get started.")
            }
            actions={
              searchQuery.trim() ? (
                <div class="row gap-2">
                  {!searchGlobal && (
                    <button
                      type="button"
                      class="btn-primary btn-sm"
                      onClick={() => setSearchGlobal(true)}
                    >
                      <Icon n="search" s={13} />
                      <span>{t("Search all folders")}</span>
                    </button>
                  )}
                  <button
                    type="button"
                    class="btn-ghost btn-sm"
                    onClick={() => setSearchQuery("")}
                  >
                    {t("Clear filter")}
                  </button>
                </div>
              ) : (
                <div class="row gap-2">
                  <button
                    type="button"
                    class="btn-primary btn-sm"
                    onClick={() => uploadFileInputRef.current?.click()}
                  >
                    <Icon n="upload" s={13} />
                    <span>{t("Upload files")}</span>
                  </button>
                  <button
                    type="button"
                    class="btn-ghost btn-sm"
                    onClick={() => {
                      setCreateModal({ kind: "file", dir: currentDir });
                      setCreateDraft("");
                    }}
                  >
                    <Icon n="filePlus" s={13} />
                    <span>{t("New file")}</span>
                  </button>
                  <button
                    type="button"
                    class="btn-ghost btn-sm"
                    onClick={() => {
                      setCreateModal({ kind: "dir", dir: currentDir });
                      setCreateDraft("");
                    }}
                  >
                    <Icon n="folderPlus" s={13} />
                    <span>{t("New folder")}</span>
                  </button>
                </div>
              )
            }
          />
        </div>
      ) : viewMode === "list" ? (
        <div
          class="vfs-table-wrap vfs-blank-area"
          role="region"
          aria-label={t("File list")}
          tabIndex={0}
        >
          <table class="vfs-table">
            <caption class="sr-only">{t("Workspace Files")}</caption>
            <thead>
              <tr>
                <th scope="col" class="vfs-col-check">
                  <input
                    ref={selectAllRef}
                    type="checkbox"
                    checked={allVisibleSelected}
                    aria-label={t("Select all")}
                    onChange={toggleSelectAll}
                  />
                </th>
                <th
                  scope="col"
                  class="vfs-col-name"
                  aria-sort={
                    sortKey === "name"
                      ? sortDir === "asc"
                        ? "ascending"
                        : "descending"
                      : undefined
                  }
                >
                  <button
                    type="button"
                    class="vfs-th-btn"
                    aria-description="Sortable"
                    onClick={() => handleSort("name")}
                  >
                    <span>{t("Name")}</span>
                    <span class="vfs-sort-arrow" aria-hidden="true" />
                  </button>
                </th>
                <th
                  scope="col"
                  class="vfs-col-kind"
                  aria-sort={
                    sortKey === "kind"
                      ? sortDir === "asc"
                        ? "ascending"
                        : "descending"
                      : undefined
                  }
                >
                  <button
                    type="button"
                    class="vfs-th-btn"
                    aria-description="Sortable"
                    onClick={() => handleSort("kind")}
                  >
                    <span>{t("Kind")}</span>
                    <span class="vfs-sort-arrow" aria-hidden="true" />
                  </button>
                </th>
                <th
                  scope="col"
                  class="vfs-col-size"
                  aria-sort={
                    sortKey === "size"
                      ? sortDir === "asc"
                        ? "ascending"
                        : "descending"
                      : undefined
                  }
                >
                  <button
                    type="button"
                    class="vfs-th-btn is-right"
                    aria-description="Sortable"
                    onClick={() => handleSort("size")}
                  >
                    <span>{t("Size")}</span>
                    <span class="vfs-sort-arrow" aria-hidden="true" />
                  </button>
                </th>
                <th
                  scope="col"
                  class="vfs-col-date"
                  aria-sort={
                    sortKey === "modified"
                      ? sortDir === "asc"
                        ? "ascending"
                        : "descending"
                      : undefined
                  }
                >
                  <button
                    type="button"
                    class="vfs-th-btn is-right"
                    aria-description="Sortable"
                    onClick={() => handleSort("modified")}
                  >
                    <span>{t("Modified")}</span>
                    <span class="vfs-sort-arrow" aria-hidden="true" />
                  </button>
                </th>
                <th scope="col" class="vfs-col-act">
                  <span class="sr-only">{t("Actions")}</span>
                </th>
              </tr>
            </thead>
            <tbody>
              {pageEntries.map((ent) => {
                const { events, checkbox, moreActions, renameInput, cls, isDir, dirCount } = entryView(ent);
                return (
                  <tr
                    key={ent.path}
                    {...events}
                  >
                    <td
                      class="vfs-col-check"
                      onClick={(e) => e.stopPropagation()}
                      onDblClick={(e) => e.stopPropagation()}
                    >
                      {checkbox}
                    </td>
                    <td class="vfs-col-name">
                      <div class="vfs-name-cell">
                        <span
                          class={`vfs-type-badge cat-${cls.category}`}
                          aria-hidden="true"
                        >
                          <Icon n={cls.icon} s={14} />
                        </span>
                        <div class="vfs-name-copy">
                          {renameInput ?? (
                            <>
                              <span class="vfs-entry-name truncate" title={ent.name}>
                                {ent.name}
                              </span>
                              {searchGlobal && searchQuery.trim() && (
                                <span class="vfs-entry-subpath mono xs muted truncate">
                                  {parentVfsDir(ent.path)}
                                </span>
                              )}
                            </>
                          )}
                        </div>
                      </div>
                    </td>
                    <td class="vfs-col-kind muted">
                      <span class="truncate">{zh ? cls.labelZh : cls.labelEn}</span>
                    </td>
                    <td class="vfs-col-size mono tnum muted">
                      {isDir
                        ? zh
                          ? `${dirCount} 项`
                          : `${dirCount} items`
                        : formatBytesCompact(ent.byte_len)}
                    </td>
                    <td
                      class="vfs-col-date mono tnum muted"
                      title={formatAbsTime(ent.updated_at)}
                    >
                      {formatVfsTime(ent.updated_at, locale)}
                    </td>
                    <td
                      class="vfs-col-act"
                      onClick={(e) => e.stopPropagation()}
                      onDblClick={(e) => e.stopPropagation()}
                    >
                      {moreActions}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      ) : (
        <div class="vfs-grid-wrap vfs-blank-area">
          <div class="vfs-grid">
            {pageEntries.map((ent) => {
              const { events, checkbox, moreActions, renameInput, cls, isDir, dirCount } = entryView(ent);
              return (
                <div
                  key={ent.path}
                  {...events}
                >
                  <div
                    class="vfs-card-check"
                    onClick={(e) => e.stopPropagation()}
                    onDblClick={(e) => e.stopPropagation()}
                  >
                    {checkbox}
                  </div>
                  <div
                    class="vfs-card-more"
                    onClick={(e) => e.stopPropagation()}
                    onDblClick={(e) => e.stopPropagation()}
                  >
                    {moreActions}
                  </div>

                  <VfsThumb entry={ent} />

                  <div class="vfs-card-foot">
                    {renameInput ?? (
                      <div class="vfs-card-name truncate" title={ent.name}>
                        {ent.name}
                      </div>
                    )}
                    <div class="vfs-card-meta xs muted mono tnum truncate">
                      {isDir
                        ? zh
                          ? `${dirCount} 项`
                          : `${dirCount} items`
                        : `${formatBytesCompact(ent.byte_len)} · ${zh ? cls.labelZh : cls.labelEn}`}
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      )}

      {/* Floating Bulk Action Dock (zero layout shift on selection / double-click) */}
      {selectedEntries.length > 0 && !uploadProgress && (
        <div
          class="vfs-bulk-dock"
          role="region"
          aria-label={t("Selected actions")}
          onClick={(e) => e.stopPropagation()}
        >
          <span class="vfs-bulk-count tnum">
            {zh ? `已选 ${selectedEntries.length} 项` : `${selectedEntries.length} selected`}
          </span>
          <span class="vfs-tb-sep" role="separator" aria-orientation="vertical" />
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={() =>
              setTransferModal({
                mode: "move",
                entries: selectedEntries,
                targetDir: currentDir,
                addingFolder: false,
                newFolderDraft: "",
                busy: false,
              })
            }
          >
            <Icon n="folderInput" s={12} />
            <span>{t("Move to…")}</span>
          </button>
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={() => {
              const paths = selectedEntries.map((x) => x.path);
              setClipboard({ mode: "copy", paths });
              onToast(zh ? `已复制 ${paths.length} 项` : `Copied ${paths.length} item(s)`, "ok");
            }}
          >
            <Icon n="copy" s={12} />
            <span>{t("Copy")}</span>
          </button>
          {selectedEntries.some((x) => x.entry_type === "file") && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => {
                void downloadEntries(selectedEntries);
              }}
            >
              <Icon n="download" s={12} />
              <span>{t("Download")}</span>
            </button>
          )}
          <button
            type="button"
            class="btn-danger-muted btn-xs"
            onClick={() => requestDeleteEntries(selectedEntries)}
          >
            <Icon n="trash" s={12} />
            <span>{t("Delete")}</span>
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={`${t("Clear selection")} (Esc)`}
            aria-label={t("Clear selection")}
            onClick={() => commitSelection(new Set())}
          >
            <Icon n="x" s={13} />
          </button>
        </div>
      )}

      {/* External Drag-and-Drop Full-Stage Overlay */}
      {externalDragOver && (
        <div class="vfs-drop-overlay" aria-hidden="true">
          <div class="vfs-drop-box">
            <Icon n="upload" s={24} />
            <div class="vfs-drop-title">{t("Drop files or folders to upload")}</div>
            <div class="xs muted mono">{currentDir}</div>
          </div>
        </div>
      )}

      {/* Floating Upload Progress Indicator */}
      {uploadProgress && (
        <div class="vfs-upload-card" role="status" aria-live="polite">
          <div class="row gap-2" style="justify-content:space-between">
            <div class="row gap-2 truncate" style="min-width:0">
              <Spinner size={13} />
              <span class="small truncate">
                {zh
                  ? `正在上传 (${uploadProgress.done}/${uploadProgress.total})`
                  : `Uploading (${uploadProgress.done}/${uploadProgress.total})`}
              </span>
            </div>
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => {
                uploadAbortRef.current = true;
              }}
            >
              {t("Cancel")}
            </button>
          </div>
          <div class="xs muted mono truncate">{uploadProgress.currentName}</div>
          <div class="vfs-upload-track">
            <div
              class="vfs-upload-fill"
              style={`width:${Math.round((uploadProgress.done / Math.max(1, uploadProgress.total)) * 100)}%`}
            />
          </div>
        </div>
      )}
    </div>
  </>);
}
