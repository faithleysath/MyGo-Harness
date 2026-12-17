import type { TargetedKeyboardEvent } from "preact";
import { useEffect } from "preact/hooks";
import { copyText } from "../shared/clipboard.ts";
import { downloadAuthPath } from "../api/media.ts";
import { entryRawPath } from "../api/vfs.ts";
import { errorMessage } from "../shared/errors.ts";
import type { VfsEntryInfo } from "../shared/types.ts";
import { shouldAllowNativeContextMenu } from "../ui/ui.tsx";
import type { ActionMenuItem, ContextMenuItem } from "../ui/ui.tsx";
import {
  classifyVfsEntry,
  extractDroppedPayload,
  isDescendantOrSame,
  normalizeVfsPath,
  parentVfsDir,
} from "./vfsUtils.ts";
import { INTERNAL_DND_MIME, INSPECTOR_WIDTH_KEY, isInteractiveTarget, isEditableFocus } from "./explorerTypes.ts";
import type { VfsExplorerProps } from "./explorerTypes.ts";
import type { ExplorerNavigation } from "./useExplorerNavigation.ts";
import type { InspectorSelection } from "./useInspectorSelection.ts";
import type { TransferState } from "./useTransferState.ts";
import type { DirectoryView } from "./useDirectoryView.ts";
import type { FileOperations } from "./useFileOperations.ts";

export function useExplorerInteractions(props: VfsExplorerProps, explorerNavigation: ExplorerNavigation, inspectorSelection: InspectorSelection, transferState: TransferState, directoryView: DirectoryView, fileOperations: FileOperations) {
  const {
    currentDir, viewMode, searchQuery, setSearchQuery, searchGlobal
  } = explorerNavigation;
  const {
    selectedPaths, setAnchorPath, focusedPath, renamingPath,
    resizeCleanup, inspectorOpen, setInspectorOpen, setInspectorEditInit, inspectorExpanded,
    setInspectorExpanded, inspectorWidth, setInspectorWidth
  } = inspectorSelection;
  const {
    clipboard, setClipboard, setDragTargetPath, draggingPathsRef, setExternalDragOver, externalDragDepthRef,
    uploadFileInputRef, uploadFolderInputRef, createModal, setCreateModal, setCreateDraft, transferModal,
    setTransferModal, ctxMenu, setCtxMenu, confirmState
  } = transferState;
  const {
    t, zh, stageRef, searchInputRef, loadAllEntries, entryByPath, guardUnsaved, navigateToDir, goBack,
    goForward, goUp, visibleEntries, pageSize, setPage, selectedEntries, activeEntry, commitSelection, selectEntryClick,
    openEntry
  } = directoryView;
  const {
    startInlineRename, executeTransfer, handleDuplicate, requestDeleteEntries, uploadBatch
  } = fileOperations;
  const {
    onToast
  } = props;
  const handleRowDragStart = (e: DragEvent, entry: VfsEntryInfo) => {
    if (!e.dataTransfer || renamingPath === entry.path) {
      e.preventDefault();
      return;
    }
    const paths = selectedPaths.has(entry.path) ? Array.from(selectedPaths) : [entry.path];
    if (!selectedPaths.has(entry.path) && !commitSelection(new Set(paths), entry.path)) {
      e.preventDefault();
      return;
    }
    draggingPathsRef.current = paths;
    e.dataTransfer.effectAllowed = "copyMove";
    const sources = selectedPaths.has(entry.path) ? selectedEntries : [entry];
    e.dataTransfer.setData(INTERNAL_DND_MIME, JSON.stringify(sources.map(({ path, entry_id }) => ({ path, entry_id }))));
    e.dataTransfer.setData("text/plain", paths.join("\n"));
  };

  const handleRowDragEnd = () => {
    draggingPathsRef.current = [];
    setDragTargetPath(null);
  };

  const canDropInternalOnDir = (dt: DataTransfer | null, targetDir: string, copyMode: boolean): boolean => {
    if (!dt || !Array.from(dt.types).includes(INTERNAL_DND_MIME)) return false;
    const normTarget = normalizeVfsPath(targetDir);
    const paths = draggingPathsRef.current;
    if (paths.length === 0) return true;
    for (const p of paths) {
      const ent = entryByPath.get(p);
      if (ent?.entry_type === "dir" && isDescendantOrSame(p, normTarget)) return false;
      if (!copyMode && parentVfsDir(p) === normTarget) return false;
    }
    return true;
  };

  const handleDirDragOver = (e: DragEvent, targetDir: string) => {
    const dt = e.dataTransfer;
    if (!dt) return;
    if (canDropInternalOnDir(dt, targetDir, e.altKey)) {
      e.preventDefault();
      e.stopPropagation();
      dt.dropEffect = e.altKey ? "copy" : "move";
      setDragTargetPath(targetDir);
    } else if (isExternalFileDrag(dt)) {
      e.preventDefault();
      e.stopPropagation();
      dt.dropEffect = "copy";
      setDragTargetPath(targetDir);
    }
  };

  const handleDirDrop = async (e: DragEvent, targetDir: string) => {
    e.preventDefault();
    e.stopPropagation();
    draggingPathsRef.current = [];
    setDragTargetPath(null);
    setExternalDragOver(false);
    externalDragDepthRef.current = 0;

    const dt = e.dataTransfer;
    if (!dt) return;
    const rawInternal = dt.getData(INTERNAL_DND_MIME);
    if (rawInternal) {
      try {
        const sources: { path: string; entry_id: string }[] = JSON.parse(rawInternal);
        if (!Array.isArray(sources)) return;
        const entries = sources.map(({ path, entry_id }) => {
          const entry = entryByPath.get(path);
          return entry_id && entry?.entry_id === entry_id ? entry : null;
        });
        if (entries.every(e => e !== null)) await executeTransfer(e.altKey ? "copy" : "move", entries, targetDir);
        else onToast(zh ? "源项目已变化，请重新拖动" : "Source changed. Drag again.", "danger");
      } catch {}
      return;
    }
    if (dt.items?.length || dt.files?.length) {
      const payload = await extractDroppedPayload(dt);
      await uploadBatch(payload.files, payload.emptyDirs, targetDir);
    }
  };

  const isExternalFileDrag = (dt: DataTransfer | null): boolean => {
    if (!dt) return false;
    const types = Array.from(dt.types);
    return types.includes("Files") && !types.includes(INTERNAL_DND_MIME);
  };

  // =========================================================================
  // Keyboard Shortcuts & System Clipboard Paste Upload
  // =========================================================================

  useEffect(() => {
    const onPaste = (e: ClipboardEvent) => {
      if (isEditableFocus(e.target)) return;
      const files = e.clipboardData?.files ? Array.from(e.clipboardData.files) : [];
      if (files.length > 0) {
        e.preventDefault();
        void uploadBatch(
          files.map((f) => ({ relPath: f.name, file: f })),
          [],
          currentDir
        );
      } else if (clipboard && clipboard.entries.length > 0) {
        e.preventDefault();
        void executeTransfer(
          clipboard.mode === "cut" ? "move" : "copy",
          clipboard.entries,
          currentDir,
          { allowRenameConflict: clipboard.mode === "copy" }
        );
      }
    };
    window.addEventListener("paste", onPaste);
    return () => window.removeEventListener("paste", onPaste);
  }, [clipboard, currentDir, executeTransfer, uploadBatch]);

  const handleExplorerKeyDown = (e: TargetedKeyboardEvent<HTMLDivElement>) => {
    if (isEditableFocus(e.target) || createModal || transferModal || confirmState) return;
    const mod = e.metaKey || e.ctrlKey;

    if (mod && e.key.toLowerCase() === "f") {
      e.preventDefault();
      searchInputRef.current?.focus();
      searchInputRef.current?.select();
      return;
    }
    if (mod && e.key.toLowerCase() === "a") {
      e.preventDefault();
      commitSelection(new Set(visibleEntries.map((x) => x.path)));
      return;
    }
    if (mod && e.key.toLowerCase() === "c" && selectedEntries.length > 0) {
      e.preventDefault();
      setClipboard({ mode: "copy", entries: selectedEntries });
      onToast(zh ? `已复制 ${selectedEntries.length} 项` : `Copied ${selectedEntries.length} item(s)`, "ok");
      return;
    }
    if (mod && e.key.toLowerCase() === "x" && selectedEntries.length > 0) {
      e.preventDefault();
      setClipboard({ mode: "cut", entries: selectedEntries });
      onToast(zh ? `已剪切 ${selectedEntries.length} 项` : `Cut ${selectedEntries.length} item(s)`);
      return;
    }
    if (mod && e.key.toLowerCase() === "d" && selectedEntries.length > 0) {
      e.preventDefault();
      void handleDuplicate(selectedEntries);
      return;
    }
    if (e.altKey && e.key === "ArrowUp") {
      e.preventDefault();
      goUp();
      return;
    }
    if (e.altKey && e.key === "ArrowLeft") {
      e.preventDefault();
      goBack();
      return;
    }
    if (e.altKey && e.key === "ArrowRight") {
      e.preventDefault();
      goForward();
      return;
    }
    if (e.key === "Escape") {
      if (ctxMenu) {
        setCtxMenu(null);
      } else if (selectedPaths.size > 0) {
        commitSelection(new Set());
      } else if (inspectorOpen) {
        guardUnsaved(() => {
          setInspectorOpen(false);
          setInspectorExpanded(false);
        });
      }
      return;
    }
    if (e.key === "F2" && activeEntry) {
      e.preventDefault();
      startInlineRename(activeEntry);
      return;
    }
    if (e.key === " " && activeEntry && !isInteractiveTarget(e.target)) {
      e.preventDefault();
      if (inspectorOpen && !inspectorExpanded) {
        guardUnsaved(() => setInspectorOpen(false));
      } else {
        setInspectorEditInit(false);
        setInspectorOpen(true);
      }
      return;
    }
    if (e.key === "Enter" && activeEntry && !isInteractiveTarget(e.target)) {
      e.preventDefault();
      openEntry(activeEntry);
      return;
    }
    if ((e.key === "Backspace" || e.key === "Delete") && selectedEntries.length > 0 && !isInteractiveTarget(e.target)) {
      e.preventDefault();
      requestDeleteEntries(selectedEntries);
      return;
    }
    if (
      (e.key === "ArrowDown" ||
        e.key === "ArrowUp" ||
        (viewMode === "grid" && (e.key === "ArrowLeft" || e.key === "ArrowRight"))) &&
      visibleEntries.length > 0
    ) {
      e.preventDefault();
      const curIdx = focusedPath ? visibleEntries.findIndex((x) => x.path === focusedPath) : -1;
      const delta = e.key === "ArrowDown" || e.key === "ArrowRight" ? 1 : -1;
      const nextIdx =
        curIdx === -1
          ? delta > 0
            ? 0
            : visibleEntries.length - 1
          : Math.max(0, Math.min(visibleEntries.length - 1, curIdx + delta));
      const nextEntry = visibleEntries[nextIdx];
      if (nextEntry) {
        selectEntryClick(nextEntry, { shiftKey: e.shiftKey, keepFocus: true }, () => {
          setPage(Math.floor(nextIdx / pageSize));
          requestAnimationFrame(() => {
            const row = stageRef.current?.querySelector<HTMLElement>(
              `[data-vfs-path="${CSS.escape(nextEntry.path)}"]`
            );
            row?.scrollIntoView({ block: "nearest" });
          });
        });
      }
    }
  };

  // Resizable right preview pane drag
  const startInspectorResize = (e: PointerEvent) => {
    if (e.button !== 0) return;
    e.preventDefault();
    resizeCleanup.current?.();
    const pointer = e.pointerId;
    const startX = e.clientX;
    const startW = inspectorWidth;
    let lastW = startW;
    document.body.classList.add("is-col-resizing");
    const onMove = (ev: PointerEvent) => {
      if (ev.pointerId !== pointer) return;
      lastW = Math.max(320, Math.min(760, Math.round(startW + startX - ev.clientX)));
      setInspectorWidth(lastW);
    };
    const stop = (ev?: PointerEvent) => {
      if (ev && ev.pointerId !== pointer) return;
      document.body.classList.remove("is-col-resizing");
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", stop);
      window.removeEventListener("pointercancel", stop);
      resizeCleanup.current = null;
      try { localStorage.setItem(INSPECTOR_WIDTH_KEY, String(lastW)); } catch {}
    };
    resizeCleanup.current = stop;
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", stop);
    window.addEventListener("pointercancel", stop);
  };

  // =========================================================================
  // Context Menus (Item + Blank Area + Tree Folder)
  // =========================================================================

  const downloadEntries = async (entries: VfsEntryInfo[]) => {
    for (const entry of entries) {
      if (entry.entry_type !== "file") continue;
      if (entry.heads.length > 1) {
        onToast(zh ? "请先选择版本" : "Choose a revision first", "danger");
        continue;
      }
      if (!entry.entry_id || !entry.revision_id) {
        onToast(zh ? "文件修订尚未同步" : "File revision not yet available", "danger");
        continue;
      }
      try { await downloadAuthPath(entryRawPath(entry.entry_id, entry.revision_id), entry.name); }
      catch (e) { onToast(errorMessage(e), "danger"); }
    }
  };

  const buildEntryActionItems = (entry: VfsEntryInfo): ActionMenuItem[] => {
    const batch = selectedPaths.has(entry.path) && selectedEntries.length > 1 ? selectedEntries : [entry];
    const isBatch = batch.length > 1;
    const isDir = entry.entry_type === "dir";
    const items: ActionMenuItem[] = [];

    if (!isBatch) {
      items.push({
        label: isDir ? t("Open folder") : t("Preview"),
        icon: isDir ? "folderOpen" : "eye",
        shortcut: "↵",
        onClick: () => openEntry(entry, false),
      });
      if (!isDir && classifyVfsEntry(entry).isTextPreferred) {
        items.push({
          label: t("Edit"),
          icon: "pencil",
          onClick: () => openEntry(entry, true),
        });
      }
      if (searchGlobal && searchQuery.trim()) {
        items.push({
          label: t("Reveal in folder"),
          icon: "folder",
          onClick: () => {
            setSearchQuery("");
            navigateToDir(parentVfsDir(entry.path), { selectPath: entry.path });
          },
        });
      }
      items.push({ type: "separator" });
    }

    if (!isBatch) {
      items.push({
        label: t("Rename"),
        icon: "pencil",
        shortcut: "F2",
        onClick: () => startInlineRename(entry),
      });
    }
    items.push({
      label: t("Copy"),
      icon: "copy",
      shortcut: "⌘C",
      onClick: () => {
        setClipboard({ mode: "copy", entries: batch });
        onToast(zh ? `已复制 ${batch.length} 项` : `Copied ${batch.length} item(s)`, "ok");
      },
    });
    items.push({
      label: t("Cut"),
      icon: "scissors",
      shortcut: "⌘X",
      onClick: () => {
        setClipboard({ mode: "cut", entries: batch });
        onToast(zh ? `已剪切 ${batch.length} 项` : `Cut ${batch.length} item(s)`);
      },
    });
    items.push({
      label: t("Duplicate"),
      icon: "layers",
      shortcut: "⌘D",
      onClick: () => void handleDuplicate(batch),
    });
    items.push({
      label: t("Move to…"),
      icon: "folderInput",
      onClick: () =>
        setTransferModal({
          mode: "move",
          entries: batch,
          targetDir: currentDir,
          addingFolder: false,
          newFolderDraft: "",
          busy: false,
        }),
    });

    const fileBatch = batch.filter((x) => x.entry_type === "file");
    if (fileBatch.length > 0) {
      items.push({ type: "separator" });
      items.push({
        label:
          fileBatch.length === 1
            ? t("Download")
            : zh
              ? `下载 ${fileBatch.length} 个文件`
              : `Download ${fileBatch.length} files`,
        icon: "download",
        onClick: () => void downloadEntries(fileBatch),
      });
    }

    if (!isBatch) {
      items.push({
        label: t("Copy path"),
        icon: "link",
        onClick: () =>
          void copyText(entry.path).then((ok) => {
            if (ok) onToast(t("Copied to clipboard"), "ok");
          }),
      });
    }

    items.push({ type: "separator" });
    items.push({
      label: isBatch
        ? zh
          ? `删除 ${batch.length} 项`
          : `Delete ${batch.length} items`
        : t("Delete"),
      icon: "trash",
      shortcut: "⌫",
      danger: true,
      onClick: () => requestDeleteEntries(batch),
    });
    return items;
  };

  const openEntryMenuAt = (x: number, y: number, entry: VfsEntryInfo) => {
    const showMenu = () => {
      const actionItems = buildEntryActionItems(entry);
      const items: ContextMenuItem[] = actionItems.map((it, idx) =>
        it.type === "separator"
          ? { type: "separator", key: `sep-${idx}` }
          : {
              key: `item-${idx}`,
              label: it.label,
              icon: it.icon,
              shortcut: it.shortcut,
              danger: it.danger,
              disabled: it.disabled,
              onSelect: it.onClick,
            }
      );
      setCtxMenu({ x, y, ariaLabel: entry.name, items });
    };
    if (selectedPaths.has(entry.path)) showMenu();
    else commitSelection(new Set([entry.path]), entry.path, () => {
      setAnchorPath(entry.path);
      showMenu();
    });
  };

  const openEntryContextMenu = (e: MouseEvent, entry: VfsEntryInfo) => {
    if (shouldAllowNativeContextMenu(e)) return;
    e.preventDefault();
    e.stopPropagation();
    openEntryMenuAt(e.clientX, e.clientY, entry);
  };

  const openBlankContextMenu = (e: MouseEvent) => {
    if (shouldAllowNativeContextMenu(e)) return;
    e.preventDefault();
    const items: ContextMenuItem[] = [
      {
        key: "new-folder",
        label: t("New folder"),
        icon: "folderPlus",
        onSelect: () => {
          setCreateModal({ kind: "dir", dir: currentDir });
          setCreateDraft("");
        },
      },
      {
        key: "new-file",
        label: t("New file"),
        icon: "filePlus",
        onSelect: () => {
          setCreateModal({ kind: "file", dir: currentDir });
          setCreateDraft("");
        },
      },
      { type: "separator", key: "sep-up" },
      {
        key: "upload-files",
        label: t("Upload files…"),
        icon: "upload",
        onSelect: () => uploadFileInputRef.current?.click(),
      },
      {
        key: "upload-folder",
        label: t("Upload folder…"),
        icon: "folderOpen",
        onSelect: () => uploadFolderInputRef.current?.click(),
      },
    ];
    if (clipboard && clipboard.entries.length > 0) {
      items.push({ type: "separator", key: "sep-paste" });
      items.push({
        key: "paste",
        label: zh
          ? `粘贴 ${clipboard.entries.length} 项到此处`
          : `Paste ${clipboard.entries.length} item(s) here`,
        icon: "copy",
        shortcut: "⌘V",
        onSelect: () =>
          void executeTransfer(
            clipboard.mode === "cut" ? "move" : "copy",
            clipboard.entries,
            currentDir,
            { allowRenameConflict: clipboard.mode === "copy" }
          ),
      });
    }
    items.push({ type: "separator", key: "sep-ref" });
    items.push({
      key: "copy-dir-path",
      label: t("Copy folder path"),
      icon: "link",
      onSelect: () =>
        void copyText(currentDir).then((ok) => {
          if (ok) onToast(t("Copied to clipboard"), "ok");
        }),
    });
    items.push({
      key: "refresh",
      label: t("Refresh"),
      icon: "refresh",
      onSelect: () => void loadAllEntries(false),
    });
    setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: currentDir, items });
  };

  return {
    handleRowDragStart, handleRowDragEnd, handleDirDragOver, isExternalFileDrag, handleDirDrop,
    handleExplorerKeyDown, startInspectorResize, downloadEntries, openEntryMenuAt, openEntryContextMenu,
    openBlankContextMenu
  };
}
