import { formatBytesCompact } from "../shared/format.ts";
import { Icon } from "../ui/Icons.tsx";
import { VfsPreviewPane } from "./VfsPreviewPane.tsx";
import type { VfsExplorerProps } from "./explorerTypes.ts";
import { useExplorer } from "./useExplorer.ts";
import { FolderTree } from "./FolderTree.tsx";
import { ExplorerToolbar } from "./ExplorerToolbar.tsx";
import { FileList } from "./FileList.tsx";
import { FileDialogs } from "./FileDialogs.tsx";

export function VfsExplorer(props: VfsExplorerProps) {
  const explorer = useExplorer(props);
  const {
    onOpenDoc, onToast
  } = explorer.props;
  const {
    currentDir, searchQuery
  } = explorer.explorerNavigation;
  const {
    inspectorOpen, setInspectorOpen, inspectorEditInit, inspectorExpanded, setInspectorExpanded,
    inspectorWidth, dirtyEntry, setDirtyEntry
  } = explorer.inspectorSelection;
  const {
    clipboard, setClipboard, setExternalDragOver, externalDragDepthRef, uploadFileInputRef,
    uploadFolderInputRef, setCreateModal, setCreateDraft, setTransferModal, liveStatus
  } = explorer.transferState;
  const {
    t, zh, stageRef, loadAllEntries, folderStatsByPath, guardUnsaved, navigateToDir, visibleEntries,
    setPage, lastPage, currentPage, selectedEntries, activeEntry, selectedTotalBytes
  } = explorer.directoryView;
  const {
    startInlineRename, executeTransfer, handleDuplicate, requestDeleteEntries, uploadBatch
  } = explorer.fileOperations;
  const {
    isExternalFileDrag, handleDirDrop, handleExplorerKeyDown, startInspectorResize
  } = explorer.explorerInteractions;
  const folderUploadAttrs = { webkitdirectory: "", directory: "" } as Record<string, string>;

  return (
    <div
      ref={stageRef}
      class="vfs-shell"
      tabIndex={-1}
      onKeyDown={handleExplorerKeyDown}
    >
      {/* Hidden native file inputs for Upload Files & Upload Folder */}
      <input
        ref={uploadFileInputRef}
        type="file"
        multiple
        style="display:none"
        onChange={(e) => {
          const files = e.currentTarget.files ? Array.from(e.currentTarget.files) : [];
          e.currentTarget.value = "";
          if (files.length > 0) {
            void uploadBatch(
              files.map((f) => ({ relPath: f.name, file: f })),
              [],
              currentDir
            );
          }
        }}
      />
      <input
        ref={uploadFolderInputRef}
        type="file"
        multiple
        {...folderUploadAttrs}
        style="display:none"
        onChange={(e) => {
          const files = e.currentTarget.files ? Array.from(e.currentTarget.files) : [];
          e.currentTarget.value = "";
          if (files.length > 0) {
            void uploadBatch(
              files
                .filter((f) => f.name !== ".DS_Store")
                .map((f) => ({
                  relPath:
                    (f as File & { webkitRelativePath?: string }).webkitRelativePath || f.name,
                  file: f,
                })),
              [],
              currentDir
            );
          }
        }}
      />

      <FolderTree explorer={explorer} />
      {/* Center File Stage */}
      {!inspectorExpanded && (
        <section
          class="vfs-stage"
          aria-label={t("Workspace Files")}
          onDragEnter={(e) => {
            if (!isExternalFileDrag(e.dataTransfer)) return;
            e.preventDefault();
            externalDragDepthRef.current += 1;
            setExternalDragOver(true);
          }}
          onDragOver={(e) => {
            if (!isExternalFileDrag(e.dataTransfer)) return;
            e.preventDefault();
            if (e.dataTransfer) e.dataTransfer.dropEffect = "copy";
          }}
          onDragLeave={(e) => {
            if (!isExternalFileDrag(e.dataTransfer)) return;
            externalDragDepthRef.current = Math.max(0, externalDragDepthRef.current - 1);
            if (externalDragDepthRef.current === 0) setExternalDragOver(false);
          }}
          onDrop={(e) => {
            if (!isExternalFileDrag(e.dataTransfer)) return;
            void handleDirDrop(e, currentDir);
          }}
        >
          <ExplorerToolbar explorer={explorer} />
          <FileList explorer={explorer} />
          {/* Finder-style Status Bar */}
          <div class="vfs-statusbar xs muted">
            <div class="row gap-2 truncate" style="min-width:0">
              <span class="mono tnum">
                {searchQuery.trim()
                  ? zh
                    ? `匹配 ${visibleEntries.length} 项`
                    : `${visibleEntries.length} matches`
                  : zh
                    ? `${visibleEntries.length} 项`
                    : `${visibleEntries.length} items`}
              </span>
              {selectedEntries.length > 0 && (
                <>
                  <span class="meta-div" aria-hidden="true" />
                  <span class="mono tnum">
                    {zh
                      ? `已选 ${selectedEntries.length} 项 (${formatBytesCompact(selectedTotalBytes)})`
                      : `${selectedEntries.length} selected (${formatBytesCompact(selectedTotalBytes)})`}
                  </span>
                </>
              )}
              {clipboard && clipboard.entries.length > 0 && (
                <>
                  <span class="meta-div" aria-hidden="true" />
                  <span class="vfs-clip-pill">
                    <span>
                      {clipboard.mode === "cut"
                        ? zh
                          ? `待移动 ${clipboard.entries.length} 项`
                          : `${clipboard.entries.length} cut`
                        : zh
                          ? `待粘贴 ${clipboard.entries.length} 项`
                          : `${clipboard.entries.length} copied`}
                    </span>
                    <button
                      type="button"
                      class="vfs-clip-act"
                      onClick={() =>
                        void executeTransfer(
                          clipboard.mode === "cut" ? "move" : "copy",
                          clipboard.entries,
                          currentDir,
                          { allowRenameConflict: clipboard.mode === "copy" }
                        )
                      }
                    >
                      {t("Paste")}
                    </button>
                    <button
                      type="button"
                      class="vfs-clip-x"
                      aria-label={t("Clear clipboard")}
                      onClick={() => setClipboard(null)}
                    >
                      <Icon n="x" s={10} />
                    </button>
                  </span>
                </>
              )}
            </div>
            {lastPage > 0 && <div class="row gap-1">
              <button class="btn-icon btn-xs" aria-label={t("Back")} disabled={currentPage === 0} onClick={() => setPage(currentPage - 1)}><Icon n="arrowLeft" s={13} /></button>
              <span class="mono tnum">{currentPage + 1} / {lastPage + 1}</span>
              <button class="btn-icon btn-xs" aria-label={t("Forward")} disabled={currentPage === lastPage} onClick={() => setPage(currentPage + 1)}><Icon n="arrowRight" s={13} /></button>
            </div>}
            <div class="vfs-status-hints mono">
              <span>Space {t("Preview")}</span>
              <span>·</span>
              <span>F2 {t("Rename")}</span>
              <span>·</span>
              <span>⌘V {t("Paste / Upload")}</span>
            </div>
          </div>
        </section>
      )}

      {/* Right Preview / Editor / Inspector Pane */}
      {inspectorOpen && (
        <VfsPreviewPane
          key={dirtyEntry?.entry_id || (selectedEntries.length > 1 ? "multi" : activeEntry?.entry_id || activeEntry?.path || "none")}
          onOpenDoc={onOpenDoc}
          selectedEntries={dirtyEntry ? [dirtyEntry] : selectedEntries}
          activeEntry={activeEntry}
          folderStatsByPath={folderStatsByPath}
          initialEditMode={inspectorEditInit}
          expanded={inspectorExpanded}
          width={inspectorWidth}
          onToggleExpand={() => setInspectorExpanded((v) => !v)}
          onStartResize={startInspectorResize}
          onClose={() =>
            guardUnsaved(() => {
              setInspectorOpen(false);
              setInspectorExpanded(false);
            })
          }
          onOpenFolder={(p) => {
            setInspectorExpanded(false);
            navigateToDir(p);
          }}
          onNewFileInFolder={(dirPath) => {
            setCreateModal({ kind: "file", dir: dirPath });
            setCreateDraft("");
          }}
          onRename={(ent) => {
            setInspectorExpanded(false);
            startInlineRename(ent);
          }}
          onDuplicate={(ent) => void handleDuplicate([ent])}
          onMoveEntries={(ents) =>
            setTransferModal({
              mode: "move",
              entries: ents,
              targetDir: currentDir,
              addingFolder: false,
              newFolderDraft: "",
              busy: false,
            })
          }
          onDeleteEntries={requestDeleteEntries}
          onSaved={() => void loadAllEntries(true)}
          onDirtyChange={setDirtyEntry}
          onToast={onToast}
        />
      )}

      <FileDialogs explorer={explorer} />
      {/* Screen-reader live region for sort and file actions */}
      <div class="sr-only" role="status" aria-live="polite">
        {liveStatus}
      </div>
    </div>
  );
}
