import { errorMessage } from "../shared/errors.ts";
import { Icon } from "../ui/Icons.tsx";
import { ConfirmDialog, ContextMenu, ModalDialog, Spinner } from "../ui/ui.tsx";
import { isDescendantOrSame, joinVfsPath, validateSingleSegmentName } from "./vfsUtils.ts";
import type { FolderNode } from "./explorerTypes.ts";
import type { Explorer } from "./useExplorer.ts";
import * as vfsApi from "../api/vfs.ts";

export function FileDialogs({ explorer }: { explorer: Explorer }) {
  const {
    onToast
  } = explorer.props;
  const {
    createModal, setCreateModal, createDraft, setCreateDraft, createBusy, transferModal, setTransferModal,
    ctxMenu, setCtxMenu, confirmState, setConfirmState
  } = explorer.transferState;
  const {
    t, zh, ime, loadAllEntries, folderTree
  } = explorer.directoryView;
  const {
    handleCreateSubmit, executeTransfer
  } = explorer.fileOperations;
  const renderTransferTreeNode = (node: FolderNode, depth: number) => {
    if (!transferModal) return null;
    const blocked = transferModal.entries.some(
      (ent) => ent.entry_type === "dir" && isDescendantOrSame(ent.path, node.path)
    );
    const selected = transferModal.targetDir === node.path;
    return (
      <div key={node.path}>
        <button
          type="button"
          class={`vfs-picker-row ${selected ? "is-selected" : ""}`}
          style={`padding-left:${10 + depth * 16}px`}
          disabled={blocked}
          onClick={() =>
            setTransferModal((prev) => (prev ? { ...prev, targetDir: node.path } : prev))
          }
        >
          <Icon n={selected ? "folderOpen" : "folder"} s={13} />
          <span class="truncate">{node.name}</span>
          {selected && <Icon n="check" s={12} cls="vfs-picker-check" />}
        </button>
        {node.children.map((child) => renderTransferTreeNode(child, depth + 1))}
      </div>
    );
  };

  // Selected summary bytes for status bar
  return (<>
    {/* New Folder / New File Dialog (maskClosable=false) */}
    <ModalDialog
      open={Boolean(createModal)}
      onClose={() => {
        if (!createBusy) setCreateModal(null);
      }}
      ariaLabel={createModal?.kind === "dir" ? t("New folder") : t("New file")}
      className="modal modal-compact"
      closeOnBackdrop={false}
    >
      {createModal && (
        <div class="vfs-dialog-inner">
          <div class="vfs-dialog-head">
            <h2 class="modal-title">
              {createModal.kind === "dir" ? t("New folder") : t("New file")}
            </h2>
            <button
              type="button"
              class="btn-icon btn-xs"
              aria-label={t("Close")}
              disabled={createBusy}
              onClick={() => setCreateModal(null)}
            >
              <Icon n="x" s={14} />
            </button>
          </div>
          <div class="vfs-dialog-body">
            <label class="vfs-field">
              <span class="vfs-field-label">
                {createModal.kind === "dir" ? t("Folder name") : t("File name")}
              </span>
              <input
                type="text"
                class="mono"
                placeholder={createModal.kind === "dir" ? "docs" : "notes.md"}
                value={createDraft}
                autoFocus
                onCompositionStart={ime.onCompositionStart}
                onCompositionEnd={ime.onCompositionEnd}
                onInput={(e) => setCreateDraft(e.currentTarget.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && !ime.isImeEnter(e)) {
                    e.preventDefault();
                    void handleCreateSubmit();
                  }
                }}
              />
              <span class="xs muted mono">
                {t("Location")}: {createModal.dir}
              </span>
            </label>
          </div>
          <div class="vfs-dialog-foot">
            <button
              type="button"
              class="btn-ghost btn-sm"
              disabled={createBusy}
              onClick={() => setCreateModal(null)}
            >
              {t("Cancel")}
            </button>
            <button
              type="button"
              class="btn-primary btn-sm"
              disabled={!createDraft.trim() || createBusy}
              onClick={() => void handleCreateSubmit()}
            >
              {createBusy && <Spinner size={12} />}
              <span>{t("Create")}</span>
            </button>
          </div>
        </div>
      )}
    </ModalDialog>

    {/* Move / Copy Destination Folder Picker Dialog */}
    <ModalDialog
      open={Boolean(transferModal)}
      onClose={() => {
        if (!transferModal?.busy) setTransferModal(null);
      }}
      ariaLabel={transferModal?.mode === "copy" ? t("Copy to…") : t("Move to…")}
      className="modal modal-compact vfs-transfer-modal"
      closeOnBackdrop={false}
    >
      {transferModal && (
        <div class="vfs-dialog-inner">
          <div class="vfs-dialog-head">
            <h2 class="modal-title">
              {transferModal.mode === "copy"
                ? zh
                  ? `复制 ${transferModal.entries.length} 项到`
                  : `Copy ${transferModal.entries.length} item(s) to`
                : zh
                  ? `移动 ${transferModal.entries.length} 项到`
                  : `Move ${transferModal.entries.length} item(s) to`}
            </h2>
            <button
              type="button"
              class="btn-icon btn-xs"
              aria-label={t("Close")}
              disabled={transferModal.busy}
              onClick={() => setTransferModal(null)}
            >
              <Icon n="x" s={14} />
            </button>
          </div>
          <div class="vfs-dialog-body">
            <div class="vfs-picker-tree no-scrollbar">
              {renderTransferTreeNode(folderTree, 0)}
            </div>
            {transferModal.addingFolder ? (
              <div class="row gap-2" style="margin-top:8px">
                <input
                  type="text"
                  class="mono xs"
                  style="flex:1"
                  placeholder={t("New subfolder name")}
                  value={transferModal.newFolderDraft}
                  autoFocus
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onInput={(e) => {
                    const val = e.currentTarget.value;
                    setTransferModal((prev) => (prev ? { ...prev, newFolderDraft: val } : prev));
                  }}
                  onKeyDown={async (e) => {
                    if (e.key === "Escape") {
                      setTransferModal((prev) =>
                        prev ? { ...prev, addingFolder: false, newFolderDraft: "" } : prev
                      );
                    } else if (e.key === "Enter" && !ime.isImeEnter(e)) {
                      e.preventDefault();
                      const name = transferModal.newFolderDraft.trim();
                      if (!name || validateSingleSegmentName(name)) return;
                      const full = joinVfsPath(transferModal.targetDir, name);
                      try {
                        await vfsApi.makeVfsDirectory({ path: full });
                        await loadAllEntries(true);
                        setTransferModal((prev) =>
                          prev
                            ? { ...prev, targetDir: full, addingFolder: false, newFolderDraft: "" }
                            : prev
                        );
                      } catch (err) {
                        onToast(errorMessage(err), "danger");
                      }
                    }
                  }}
                />
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() =>
                    setTransferModal((prev) =>
                      prev ? { ...prev, addingFolder: false, newFolderDraft: "" } : prev
                    )
                  }
                >
                  {t("Cancel")}
                </button>
              </div>
            ) : (
              <div class="row gap-2" style="justify-content:space-between;margin-top:8px">
                <span class="xs muted mono truncate">{transferModal.targetDir}</span>
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() =>
                    setTransferModal((prev) =>
                      prev ? { ...prev, addingFolder: true, newFolderDraft: "" } : prev
                    )
                  }
                >
                  <Icon n="folderPlus" s={12} />
                  <span>{t("New folder")}</span>
                </button>
              </div>
            )}
          </div>
          <div class="vfs-dialog-foot">
            <button
              type="button"
              class="btn-ghost btn-sm"
              disabled={transferModal.busy}
              onClick={() => setTransferModal(null)}
            >
              {t("Cancel")}
            </button>
            <button
              type="button"
              class="btn-primary btn-sm"
              disabled={transferModal.busy}
              onClick={async () => {
                const snap = transferModal;
                setTransferModal(null);
                await executeTransfer(
                  snap.mode,
                  snap.entries.map((x) => x.path),
                  snap.targetDir
                );
              }}
            >
              <span>{transferModal.mode === "copy" ? t("Copy here") : t("Move here")}</span>
            </button>
          </div>
        </div>
      )}
    </ModalDialog>

    <ContextMenu menu={ctxMenu} onClose={() => setCtxMenu(null)} />
    <ConfirmDialog
      open={Boolean(confirmState)}
      title={confirmState?.title || ""}
      description={confirmState?.description}
      confirmLabel={confirmState?.confirmLabel || t("Delete")}
      danger={confirmState?.danger ?? true}
      onConfirm={() => confirmState?.onConfirm()}
      onCancel={() => setConfirmState(null)}
    />
  </>);
}
