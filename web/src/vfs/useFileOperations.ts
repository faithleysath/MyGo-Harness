import { useCallback, useRef } from "preact/hooks";
import { makeIdempotencyKey } from "../api/http.ts";
import { errorMessage } from "../shared/errors.ts";
import { formatBytesCompact } from "../shared/format.ts";
import type { VfsEntryInfo } from "../shared/types.ts";
import {
  arrayBufferToBase64,
  baseVfsName,
  classifyVfsEntry,
  isDescendantOrSame,
  joinVfsPath,
  MAX_VFS_FILE_BYTES,
  normalizeVfsPath,
  parentVfsDir,
  splitStemAndExt,
  uniqueVfsName,
  validateSingleSegmentName,
} from "./vfsUtils.ts";
import type { VfsExplorerProps } from "./explorerTypes.ts";
import type { ExplorerNavigation } from "./useExplorerNavigation.ts";
import type { InspectorSelection } from "./useInspectorSelection.ts";
import type { TransferState } from "./useTransferState.ts";
import type { DirectoryView } from "./useDirectoryView.ts";
import * as vfsApi from "../api/vfs.ts";

export function useFileOperations(props: VfsExplorerProps, explorerNavigation: ExplorerNavigation, inspectorSelection: InspectorSelection, transferState: TransferState, directoryView: DirectoryView) {
  const {
    currentDir, setCurrentDir, setExpandedDirs
  } = explorerNavigation;
  const {
    setSelectedPaths, anchorPath, setAnchorPath, focusedPath, setFocusedPath, renamingPath, setRenamingPath,
    renameDraft, setRenameDraft, renameInputRef, renameSession, setInspectorOpen, setInspectorEditInit,
    setInspectorExpanded, setPreviewDirty
  } = inspectorSelection;
  const {
    setClipboard, setUploadProgress, uploadAbortRef, createModal, setCreateModal, createDraft,
    setCreateDraft, createBusy, setCreateBusy, setConfirmState, setLiveStatus
  } = transferState;
  const {
    t, zh, loadAllEntries, entryByPath, childrenByDir
  } = directoryView;
  const {
    onOpenDoc, onToast
  } = props;
  // An edit can start or finish while the write and directory refresh are in flight.
  const previewDirty = useRef(inspectorSelection.previewDirty);
  previewDirty.current = inspectorSelection.previewDirty;

  const startInlineRename = useCallback((entry: VfsEntryInfo) => {
    renameSession.current = entry.path;
    setRenamingPath(entry.path);
    setRenameDraft(entry.name);
    requestAnimationFrame(() => {
      const inp = renameInputRef.current;
      if (!inp) return;
      inp.focus();
      const [stem] = splitStemAndExt(entry.name, entry.entry_type === "dir");
      inp.setSelectionRange(0, stem.length);
    });
  }, []);

  const commitInlineRename = async () => {
    if (!renamingPath || renameSession.current !== renamingPath) return;
    renameSession.current = null;
    const entry = entryByPath.get(renamingPath);
    setRenamingPath(null);
    if (!entry) return;

    const trimmed = renameDraft.trim();
    if (!trimmed || trimmed === entry.name) return;
    const err = validateSingleSegmentName(trimmed);
    if (err) {
      onToast(t("Invalid file or folder name"), "danger");
      return;
    }

    const parent = parentVfsDir(entry.path);
    const dest = joinVfsPath(parent, trimmed);
    if (entryByPath.has(dest)) {
      onToast(t("An item with this name already exists"), "danger");
      return;
    }

    try {
      await vfsApi.moveVfsTree({ from: entry.path, to: dest });
      await loadAllEntries(true);
      setSelectedPaths((prev) => {
        if (!prev.has(entry.path)) return prev;
        const next = new Set(prev);
        next.delete(entry.path);
        next.add(dest);
        return next;
      });
      if (focusedPath === entry.path) setFocusedPath(dest);
      if (anchorPath === entry.path) setAnchorPath(dest);
      if (currentDir === entry.path || currentDir.startsWith(`${entry.path}/`)) {
        const suffix = currentDir.slice(entry.path.length);
        setCurrentDir(`${dest}${suffix}`);
      }
      onToast(t("Renamed"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleCreateSubmit = async () => {
    if (!createModal || createBusy) return;
    const raw = createDraft.trim().replace(/^\/+/, "").replace(/\/+$/, "");
    if (!raw || raw.includes("..") || raw.includes("\\") || raw.includes("\0")) {
      onToast(t("Invalid path name"), "danger");
      return;
    }
    const fullPath = joinVfsPath(createModal.dir, raw);
    if (entryByPath.has(fullPath)) {
      onToast(t("An item with this name already exists"), "danger");
      return;
    }

    setCreateBusy(true);
    try {
      if (createModal.kind === "dir") {
        await vfsApi.makeVfsDirectory({ path: fullPath });
        setCreateModal(null);
        setCreateDraft("");
        await loadAllEntries(true);
        if (!previewDirty.current) {
          setSelectedPaths(new Set([fullPath]));
          setFocusedPath(fullPath);
        }
        onToast(t("Folder created"), "ok");
      } else {
        const created = await vfsApi.writeVfsFile({ command_id: makeIdempotencyKey(), path: fullPath, content: "" });
        setCreateModal(null);
        setCreateDraft("");
        await loadAllEntries(true);
        if (!previewDirty.current) {
          const createdParent = parentVfsDir(created.path);
          if (createdParent !== currentDir) {
            setCurrentDir(createdParent);
          }
          setSelectedPaths(new Set([created.path]));
          setFocusedPath(created.path);
          setAnchorPath(created.path);
          if (onOpenDoc && created.entry_id && classifyVfsEntry(created).category === "markdown") onOpenDoc(created.entry_id);
          else { setInspectorEditInit(true); setInspectorOpen(true); }
        }
        onToast(t("File created"), "ok");
      }
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setCreateBusy(false);
    }
  };

  const executeTransfer = useCallback(
    async (
      mode: "move" | "copy",
      sourcePaths: string[],
      targetDir: string,
      opts?: { allowRenameConflict?: boolean }
    ) => {
      const destDir = normalizeVfsPath(targetDir);
      const existingNames = new Set((childrenByDir.get(destDir) || []).map((e) => e.name));
      const planned: Array<{ from: string; to: string; conflicts: boolean }> = [];

      for (const rawFrom of sourcePaths) {
        const from = normalizeVfsPath(rawFrom);
        const ent = entryByPath.get(from);
        if (!ent) continue;
        if (ent.entry_type === "dir" && isDescendantOrSame(from, destDir)) {
          onToast(t("Cannot move or copy a folder into itself"), "danger");
          continue;
        }
        const fromParent = parentVfsDir(from);
        if (mode === "move" && fromParent === destDir) continue;

        let targetName = ent.name;
        let conflicts = existingNames.has(targetName);
        if (conflicts && (opts?.allowRenameConflict || (mode === "copy" && fromParent === destDir))) {
          targetName = uniqueVfsName(
            ent.name,
            existingNames,
            ent.entry_type === "dir",
            zh ? "副本" : "copy"
          );
          conflicts = false;
        }
        existingNames.add(targetName);
        planned.push({ from, to: joinVfsPath(destDir, targetName), conflicts });
      }

      if (planned.length === 0) return;

      const runAll = async () => {
        let okCount = 0;
        const newPaths: string[] = [];
        for (const item of planned) {
          try {
            const transfer = mode === "move" ? vfsApi.moveVfsTree : vfsApi.copyVfsTree;
            await transfer({ from: item.from, to: item.to });
            okCount += 1;
            newPaths.push(item.to);
          } catch (e) {
            onToast(`${baseVfsName(item.from)}: ${errorMessage(e)}`, "danger");
          }
        }
        if (okCount > 0) {
          await loadAllEntries(true);
          if (mode === "move") {
            setClipboard((prev) => (prev?.mode === "cut" ? null : prev));
          }
          if (!previewDirty.current) {
            if (destDir === currentDir && newPaths.length > 0) {
              setSelectedPaths(new Set(newPaths));
              setFocusedPath(newPaths[0]);
              setAnchorPath(newPaths[0]);
            } else if (mode === "move") {
              setSelectedPaths(new Set());
              setFocusedPath(null);
            }
          }
          const msg =
            mode === "move"
              ? zh
                ? `已移动 ${okCount} 项到 ${destDir}`
                : `Moved ${okCount} item(s) to ${destDir}`
              : zh
                ? `已复制 ${okCount} 项到 ${destDir}`
                : `Copied ${okCount} item(s) to ${destDir}`;
          onToast(msg, "ok");
          setLiveStatus(msg);
        }
      };

      const conflictCount = planned.filter((p) => p.conflicts).length;
      if (conflictCount > 0) {
        setConfirmState({
          title: zh
            ? `目标位置已有 ${conflictCount} 个同名项目`
            : `${conflictCount} item(s) already exist at destination`,
          description: zh
            ? `继续${mode === "move" ? "移动" : "复制"}将覆盖目标目录中的同名文件。`
            : `Continuing will overwrite existing item(s) in ${destDir}.`,
          confirmLabel: t("Overwrite"),
          danger: true,
          onConfirm: async () => {
            setConfirmState(null);
            await runAll();
          },
        });
      } else {
        await runAll();
      }
    },
    [childrenByDir, currentDir, entryByPath, loadAllEntries, onToast, t, zh]
  );

  const handleDuplicate = useCallback(
    async (entries: VfsEntryInfo[]) => {
      if (!entries.length) return;
      const destDir = parentVfsDir(entries[0].path);
      await executeTransfer(
        "copy",
        entries.map((e) => e.path),
        destDir,
        { allowRenameConflict: true }
      );
    },
    [executeTransfer]
  );

  const requestDeleteEntries = useCallback(
    (entries: VfsEntryInfo[]) => {
      if (!entries.length) return;
      const single = entries.length === 1 ? entries[0] : null;
      const hasDir = entries.some((e) => e.entry_type === "dir");
      setConfirmState({
        title: single
          ? `${t("Delete")} "${single.name}"?`
          : zh
            ? `彻底删除选中的 ${entries.length} 个项目？`
            : `Delete ${entries.length} selected items?`,
        description: hasDir
          ? t("This permanently deletes selected folders and all files inside them.")
          : t("This permanently removes the selected files from workspace storage."),
        confirmLabel: t("Delete permanently"),
        danger: true,
        onConfirm: async () => {
          const targets = new Set(entries.map(e => e.path));
          const deleted = new Set<string>();
          const inside = (path: string, roots: Set<string>): boolean => {
            for (let p = path; p !== "/"; p = parentVfsDir(p)) if (roots.has(p)) return true;
            return roots.has("/");
          };
          for (const ent of entries) {
            if (inside(parentVfsDir(ent.path), targets)) continue;
            try {
              await vfsApi.deleteVfsEntry(ent.path, ent.entry_type === "dir");
              deleted.add(ent.path);
            } catch (e) { onToast(errorMessage(e), "danger"); }
          }
          setConfirmState(null);
          const removed = deleted.size;
          if (removed) {
            setSelectedPaths(prev => new Set(Array.from(prev).filter(p => !inside(p, deleted))));
            setAnchorPath(prev => prev && !inside(prev, deleted) ? prev : null);
            setFocusedPath(prev => prev && !inside(prev, deleted) ? prev : null);
            setExpandedDirs(prev => new Set(Array.from(prev).filter(p => !inside(p, deleted))));
            if (focusedPath && inside(focusedPath, deleted)) {
              setPreviewDirty(false);
              setInspectorOpen(false);
              setInspectorExpanded(false);
            }
            for (const path of deleted) if (isDescendantOrSame(path, currentDir)) setCurrentDir(parentVfsDir(path));
            await loadAllEntries(true);
            const msg = zh ? `已删除 ${removed} 项` : `Deleted ${removed} item(s)`;
            onToast(msg, "ok");
            setLiveStatus(msg);
          }
        },
      });
    },
    [currentDir, focusedPath, loadAllEntries, onToast, t, zh]
  );

  const uploadBatch = useCallback(
    async (files: Array<{ relPath: string; file: File }>, emptyDirs: string[] = [], targetDir = currentDir) => {
      const destRoot = normalizeVfsPath(targetDir);
      const total = files.length + emptyDirs.length;
      if (total === 0) return;

      uploadAbortRef.current = false;
      setUploadProgress({ done: 0, total, currentName: files[0]?.file.name || emptyDirs[0] || "", cancelled: false });

      let okCount = 0;
      let skippedTooLarge = 0;
      let done = 0;
      const uploadedTopPaths: string[] = [];

      for (const relDir of emptyDirs) {
        if (uploadAbortRef.current) break;
        const cleanRel = relDir.replace(/^\/+/, "").replace(/\/+$/, "");
        if (!cleanRel || cleanRel.includes("..")) {
          done += 1;
          continue;
        }
        const fullDir = joinVfsPath(destRoot, cleanRel);
        setUploadProgress({ done, total, currentName: cleanRel, cancelled: false });
        try {
          await vfsApi.makeVfsDirectory({ path: fullDir });
          okCount += 1;
        } catch (e) {
          onToast(`${cleanRel}: ${errorMessage(e)}`, "danger");
        }
        done += 1;
      }

      for (const item of files) {
        if (uploadAbortRef.current) break;
        const cleanRel = item.relPath.replace(/^\/+/, "").replace(/\/+$/, "");
        if (!cleanRel || cleanRel.includes("..")) {
          done += 1;
          continue;
        }
        setUploadProgress({ done, total, currentName: item.file.name, cancelled: false });
        if (item.file.size > MAX_VFS_FILE_BYTES) {
          skippedTooLarge += 1;
          onToast(
            `${item.file.name}: ${zh ? "超过 50 MiB" : "exceeds 50 MiB"} (${formatBytesCompact(item.file.size)})`,
            "danger"
          );
          done += 1;
          continue;
        }
        const fullPath = joinVfsPath(destRoot, cleanRel);
        try {
          const existing = entryByPath.get(fullPath);
          const buf = await item.file.arrayBuffer();
          const b64 = arrayBufferToBase64(buf);
          await vfsApi.writeVfsFile({
              path: fullPath,
              command_id: makeIdempotencyKey(),
              ...(existing ? { entry_id: existing.entry_id, base_revision: existing.revision_id } : {}),
              content_base64: b64,
              mime_type: item.file.type || undefined,
            });
          okCount += 1;
          const firstSeg = cleanRel.split("/")[0];
          const top = joinVfsPath(destRoot, firstSeg);
          if (!uploadedTopPaths.includes(top)) uploadedTopPaths.push(top);
        } catch (e) {
          onToast(`${item.file.name}: ${errorMessage(e)}`, "danger");
        }
        done += 1;
      }

      setUploadProgress(null);
      if (okCount > 0) {
        await loadAllEntries(true);
        if (!previewDirty.current && destRoot === currentDir && uploadedTopPaths.length > 0) {
          setSelectedPaths(new Set(uploadedTopPaths));
          setFocusedPath(uploadedTopPaths[0]);
          setAnchorPath(uploadedTopPaths[0]);
        }
        const msg = uploadAbortRef.current
          ? zh
            ? `已取消上传（已完成 ${okCount} 项）`
            : `Upload cancelled (${okCount} uploaded)`
          : skippedTooLarge > 0
            ? zh
              ? `已上传 ${okCount} 项，跳过 ${skippedTooLarge} 个超大文件`
              : `Uploaded ${okCount} item(s), skipped ${skippedTooLarge} over 50 MiB`
            : zh
              ? `已上传 ${okCount} 项到 ${destRoot}`
              : `Uploaded ${okCount} item(s) to ${destRoot}`;
        onToast(msg, "ok");
        setLiveStatus(msg);
      }
    },
    [currentDir, entryByPath, loadAllEntries, onToast, t, zh]
  );

  // =========================================================================
  // Drag & Drop (Internal Move + External OS Files/Folders Upload)
  // =========================================================================

  return {
    startInlineRename, commitInlineRename, handleCreateSubmit, executeTransfer, handleDuplicate,
    requestDeleteEntries, uploadBatch
  };
}

export type FileOperations = ReturnType<typeof useFileOperations>;
