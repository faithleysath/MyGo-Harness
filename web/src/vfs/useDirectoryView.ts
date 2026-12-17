import { createContext } from "preact";
import { getVfsEntry } from "../api/vfs.ts";
import { useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { useI18n } from "../shared/i18n.ts";
import type { IconName } from "../ui/Icons.tsx";
import type { VfsEntryInfo } from "../shared/types.ts";
import { useImeGuard } from "../ui/ui.tsx";
import type { ActionMenuItem } from "../ui/ui.tsx";
import { useVfsListing } from "./useVfsListing.ts";
import type { FolderStats } from "./previewTypes.ts";
import { baseVfsName, classifyVfsEntry, normalizeVfsPath, parentVfsDir } from "./vfsUtils.ts";
import { COLLATOR } from "./explorerTypes.ts";
import type { SortKey, SortDir, FolderNode, VfsExplorerProps } from "./explorerTypes.ts";
import type { ExplorerNavigation } from "./useExplorerNavigation.ts";
import type { InspectorSelection } from "./useInspectorSelection.ts";
import type { TransferState } from "./useTransferState.ts";

export const VfsEditingPath = createContext<{ current: string | null } | null>(null);

export function useDirectoryView(props: VfsExplorerProps, explorerNavigation: ExplorerNavigation, inspectorSelection: InspectorSelection, transferState: TransferState) {
  const {
    currentDir, setCurrentDir, history, setHistory, historyIdx, setHistoryIdx, treeOpen, expandedDirs,
    setExpandedDirs, sortKey, setSortKey, sortDir, setSortDir, searchQuery, setSearchQuery, searchGlobal,
    setEditingPathBar
  } = explorerNavigation;
  const {
    selectedPaths, setSelectedPaths, anchorPath, setAnchorPath, focusedPath, setFocusedPath,
    setRenamingPath, resizeCleanup, inspectorOpen, setInspectorOpen, setInspectorEditInit, previewDirty,
    dirtyEntry, setDirtyEntry
  } = inspectorSelection;
  const {
    clipboard, uploadAbortRef, transferModal, setConfirmState, setLiveStatus
  } = transferState;
  const {
    onOpenDoc, initialFile, jumpPath, onJumpHandled, onDirtyChange
  } = props;
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();
  const stageRef = useRef<HTMLDivElement>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);
  const selectAllRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    onDirtyChange?.(previewDirty);
    return () => onDirtyChange?.(false);
  }, [previewDirty, onDirtyChange]);

  const { allEntries, loading, loadError, load: loadAllEntries, lists, fullTree } = useVfsListing(
    currentDir, expandedDirs, treeOpen, Boolean(searchGlobal && searchQuery.trim()) || !!transferModal,
    inspectorOpen ? selectedPaths : null
  );
  useEffect(() => () => { uploadAbortRef.current = true; resizeCleanup.current?.(); }, []);

  // Handle jumpPath hint from Skills tab or Command Palette
  useEffect(() => {
    if (!jumpPath) return;
    const norm = normalizeVfsPath(jumpPath);
    setCurrentDir(norm);
    setHistory([norm]);
    setHistoryIdx(0);
    setSearchQuery("");
    setSelectedPaths(new Set());
    setFocusedPath(null);
    setExpandedDirs((prev) => {
      const next = new Set(prev);
      let cur = norm;
      while (cur !== "/") {
        next.add(cur);
        cur = parentVfsDir(cur);
      }
      next.add("/");
      return next;
    });
    onJumpHandled?.();
  }, [jumpPath]);

  useEffect(() => {
    if (!initialFile) return;
    setCurrentDir(initialFile.parent_dir);
    setSelectedPaths(new Set([initialFile.path]));
    setFocusedPath(initialFile.path);
    setAnchorPath(initialFile.path);
    setInspectorOpen(true);
  }, [initialFile?.entry_id]);

  // Build normalized lookup maps, folder tree, and folder stats in a single pass
  const { entryByPath, childrenByDir, folderTree, folderStatsByPath, totalFileCount, totalBytes } =
    useMemo(() => {
      const byPath = new Map<string, VfsEntryInfo>();
      const dirSet = new Set<string>(["/"]);

      for (const raw of allEntries) {
        const path = normalizeVfsPath(raw.path);
        const entry: VfsEntryInfo = { ...raw, path, name: raw.name || baseVfsName(path) };
        byPath.set(path, entry);
        if (entry.entry_type === "dir") dirSet.add(path);
      }

      const byDir = new Map<string, VfsEntryInfo[]>();
      const stats = new Map<string, FolderStats>();
      const ensureStats = (dir: string): FolderStats => {
        let s = stats.get(dir);
        if (!s) {
          s = { directCount: 0, totalFiles: 0, totalDirs: 0, totalBytes: 0 };
          stats.set(dir, s);
        }
        return s;
      };

      let files = 0;
      let bytes = 0;

      for (const entry of byPath.values()) {
        const p = parentVfsDir(entry.path);
        let bucket = byDir.get(p);
        if (!bucket) {
          bucket = [];
          byDir.set(p, bucket);
        }
        bucket.push(entry);
        ensureStats(p).directCount += 1;

        if (entry.entry_type === "file") {
          files += 1;
          bytes += entry.byte_len || 0;
        }

        // Accumulate recursive stats up to root
        let anc = p;
        while (true) {
          const st = ensureStats(anc);
          if (entry.entry_type === "dir") {
            st.totalDirs += 1;
          } else {
            st.totalFiles += 1;
            st.totalBytes += entry.byte_len || 0;
          }
          if (anc === "/") break;
          anc = parentVfsDir(anc);
        }
      }

      // Build folder tree recursively
      const childDirsByParent = new Map<string, string[]>();
      for (const d of dirSet) {
        if (d === "/") continue;
        const p = parentVfsDir(d);
        let arr = childDirsByParent.get(p);
        if (!arr) {
          arr = [];
          childDirsByParent.set(p, arr);
        }
        arr.push(d);
      }
      for (const arr of childDirsByParent.values()) {
        arr.sort((a, b) => COLLATOR.compare(baseVfsName(a), baseVfsName(b)));
      }
      const buildNode = (dirPath: string): FolderNode => ({
        path: dirPath,
        name: dirPath === "/" ? (zh ? "全部文件" : "All Files") : baseVfsName(dirPath),
        children: (childDirsByParent.get(dirPath) || []).map(buildNode),
      });

      return {
        entryByPath: byPath,
        childrenByDir: byDir,
        folderTree: buildNode("/"),
        folderStatsByPath: stats,
        totalFileCount: files,
        totalBytes: bytes,
      };
    }, [allEntries, zh]);

  const guardUnsaved = useCallback(
    (action: () => void) => {
      if (!previewDirty) {
        action();
        return;
      }
      setConfirmState({
        title: t("Discard unsaved changes?"),
        description: t("Your current edits have not been saved yet and will be lost."),
        confirmLabel: t("Discard changes"),
        danger: true,
        onConfirm: () => {
          setConfirmState(null);
          setDirtyEntry(null);
          action();
        },
      });
    },
    [previewDirty, t]
  );

  const navigateToDir = useCallback(
    (rawDir: string, opts?: { pushHistory?: boolean; selectPath?: string | null }) => {
      const target = normalizeVfsPath(rawDir);
      const push = opts?.pushHistory ?? true;
      guardUnsaved(() => {
        setCurrentDir(target);
        setEditingPathBar(false);
        setRenamingPath(null);
        if (opts?.selectPath) {
          setSelectedPaths(new Set([opts.selectPath]));
          setFocusedPath(opts.selectPath);
          setAnchorPath(opts.selectPath);
        } else {
          setSelectedPaths(new Set());
          setFocusedPath(null);
          setAnchorPath(null);
        }
        if (push && target !== currentDir) {
          setHistory((prev) => {
            const sliced = prev.slice(0, historyIdx + 1);
            sliced.push(target);
            if (sliced.length > 50) sliced.shift();
            return sliced;
          });
          setHistoryIdx((idx) => Math.min(idx + 1, 49));
        }
        setExpandedDirs((prev) => {
          const next = new Set(prev);
          let cur = target;
          while (cur !== "/") {
            next.add(cur);
            cur = parentVfsDir(cur);
          }
          next.add("/");
          return next;
        });
      });
    },
    [currentDir, guardUnsaved, historyIdx]
  );

  const canGoBack = historyIdx > 0;
  const canGoForward = historyIdx < history.length - 1;

  const goBack = useCallback(() => {
    if (!canGoBack) return;
    const nextIdx = historyIdx - 1;
    const target = history[nextIdx];
    guardUnsaved(() => {
      setHistoryIdx(nextIdx);
      setCurrentDir(target);
      setSelectedPaths(new Set());
      setFocusedPath(null);
    });
  }, [canGoBack, guardUnsaved, history, historyIdx]);

  const goForward = useCallback(() => {
    if (!canGoForward) return;
    const nextIdx = historyIdx + 1;
    const target = history[nextIdx];
    guardUnsaved(() => {
      setHistoryIdx(nextIdx);
      setCurrentDir(target);
      setSelectedPaths(new Set());
      setFocusedPath(null);
    });
  }, [canGoForward, guardUnsaved, history, historyIdx]);

  const goUp = useCallback(() => {
    if (currentDir === "/") return;
    navigateToDir(parentVfsDir(currentDir));
  }, [currentDir, navigateToDir]);

  // Visible entries (current folder or filtered / global search)
  const visibleEntries = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    let base: VfsEntryInfo[];
    if (q && searchGlobal) {
      base = Array.from(entryByPath.values()).filter(
        (e) => e.name.toLowerCase().includes(q) || e.path.toLowerCase().includes(q)
      );
    } else {
      base = [...(childrenByDir.get(currentDir) || [])];
      if (q) {
        base = base.filter((e) => e.name.toLowerCase().includes(q));
      }
    }

    const factor = sortDir === "asc" ? 1 : -1;
    base.sort((a, b) => {
      // Folders always stay grouped before files (standard Finder/Drive convention)
      if ((a.entry_type === "dir") !== (b.entry_type === "dir")) return a.entry_type === "dir" ? -1 : 1;
      let cmp = 0;
      if (sortKey === "name") {
        cmp = COLLATOR.compare(a.name, b.name);
      } else if (sortKey === "kind") {
        const ka = classifyVfsEntry(a);
        const kb = classifyVfsEntry(b);
        cmp = COLLATOR.compare(zh ? ka.labelZh : ka.labelEn, zh ? kb.labelZh : kb.labelEn);
      } else if (sortKey === "size") {
        const sa =
          a.entry_type === "dir"
            ? (folderStatsByPath.get(a.path)?.directCount ?? 0)
            : a.byte_len;
        const sb =
          b.entry_type === "dir"
            ? (folderStatsByPath.get(b.path)?.directCount ?? 0)
            : b.byte_len;
        cmp = sa - sb;
      } else if (sortKey === "modified") {
        cmp = (a.updated_at || 0) - (b.updated_at || 0);
      }
      if (cmp !== 0) return cmp * factor;
      return COLLATOR.compare(a.name, b.name);
    });
    return base;
  }, [
    childrenByDir,
    currentDir,
    entryByPath,
    folderStatsByPath,
    searchGlobal,
    searchQuery,
    sortDir,
    sortKey,
    zh,
  ]);

  // Page after filtering and sorting. Select-all and range selection still use the full result.
  const pageSize = 100;
  const [page, setPage] = useState(0);
  const lastPage = Math.max(0, Math.ceil(visibleEntries.length / pageSize) - 1);
  const currentPage = Math.min(page, lastPage);
  const pageEntries = useMemo(() => visibleEntries.slice(currentPage * pageSize, (currentPage + 1) * pageSize), [visibleEntries, currentPage]);
  useEffect(() => setPage(0), [currentDir, searchQuery, searchGlobal, sortKey, sortDir]);
  useEffect(() => {
    if (!focusedPath) return;
    const index = visibleEntries.findIndex(entry => entry.path === focusedPath);
    if (index >= 0) setPage(Math.floor(index / pageSize));
  }, [focusedPath, visibleEntries]);

  const selectedEntries = useMemo(() => {
    const out: VfsEntryInfo[] = [];
    for (const p of selectedPaths) {
      const e = entryByPath.get(p);
      if (e) out.push(e);
    }
    return out;
  }, [entryByPath, selectedPaths]);

  // Directory invalidations may remove the old path or give it to another ID.
  const listed = useMemo(() => dirtyEntry && allEntries.find(e => e.entry_id === dirtyEntry.entry_id), [allEntries, dirtyEntry]);
  const [moved, setMoved] = useState<VfsEntryInfo | null>(null);
  useEffect(() => {
    if (!dirtyEntry?.entry_id || listed) return;
    const ac = new AbortController();
    void getVfsEntry(dirtyEntry.entry_id, { signal: ac.signal })
      .then(entry => { if (!ac.signal.aborted) setMoved(entry); })
      .catch(() => {}); // Keep the editable draft even if the entry was retired.
    return () => ac.abort();
  }, [dirtyEntry, listed, allEntries]);
  const activeEntry = useMemo(() => {
    if (dirtyEntry) return listed || (moved?.entry_id === dirtyEntry.entry_id ? moved : null) || dirtyEntry;
    if (focusedPath && entryByPath.has(focusedPath)) return entryByPath.get(focusedPath) || null;
    if (selectedEntries.length === 1) return selectedEntries[0];
    return null;
  }, [entryByPath, focusedPath, selectedEntries, dirtyEntry, listed, moved]);
  useLayoutEffect(() => {
    if (!dirtyEntry || !activeEntry || activeEntry.path === focusedPath) return;
    setSelectedPaths(new Set([activeEntry.path]));
    setFocusedPath(activeEntry.path);
    setAnchorPath(activeEntry.path);
  }, [dirtyEntry, activeEntry, focusedPath]);

  const editingPath = useContext(VfsEditingPath);
  useLayoutEffect(() => {
    if (!editingPath) return;
    editingPath.current = previewDirty ? activeEntry?.path ?? null : null;
    return () => { editingPath.current = null; };
  }, [editingPath, previewDirty, activeEntry?.path]);

  // Keep Select-All header checkbox indeterminate state strictly synced (EP25)
  const visibleSelectedCount = useMemo(
    () => visibleEntries.filter((e) => selectedPaths.has(e.path)).length,
    [selectedPaths, visibleEntries]
  );
  const allVisibleSelected =
    visibleEntries.length > 0 && visibleSelectedCount === visibleEntries.length;

  useEffect(() => {
    const el = selectAllRef.current;
    if (!el) return;
    el.indeterminate = visibleSelectedCount > 0 && visibleSelectedCount < visibleEntries.length;
  }, [visibleSelectedCount, visibleEntries.length]);

  const handleSort = (key: SortKey) => {
    let nextDir: SortDir = "asc";
    if (sortKey === key) {
      nextDir = sortDir === "asc" ? "desc" : "asc";
    } else if (key === "modified" || key === "size") {
      nextDir = "desc";
    }
    setSortKey(key);
    setSortDir(nextDir);
    setLiveStatus(
      zh
        ? `已按${key === "name" ? "名称" : key === "kind" ? "类型" : key === "size" ? "大小" : "修改时间"}${nextDir === "asc" ? "升序" : "降序"}排列`
        : `Sorted by ${key} ${nextDir === "asc" ? "ascending" : "descending"}`
    );
  };

  // Preview follows focus even when the last checkbox is cleared.
  const commitSelection = (next: Set<string>, focus = focusedPath, after?: () => void) => {
    const apply = () => {
      setSelectedPaths(next);
      setFocusedPath(focus);
      after?.();
    };
    if (inspectorOpen && previewDirty) {
      const selected = [...next].filter(path => entryByPath.has(path));
      const single = focus && entryByPath.has(focus) ? focus : selected[0];
      if (selected.length > 1 || !single || entryByPath.get(single)?.entry_id !== dirtyEntry?.entry_id) {
        guardUnsaved(apply);
        return false;
      }
    }
    apply();
    return true;
  };

  const toggleCheckboxSelection = (path: string, after?: () => void) => {
    const next = new Set(selectedPaths);
    if (!next.delete(path)) next.add(path);
    commitSelection(next, path, () => {
      setAnchorPath(path);
      after?.();
    });
  };

  const selectEntryClick = (
    entry: VfsEntryInfo,
    e: { metaKey?: boolean; ctrlKey?: boolean; shiftKey?: boolean; keepFocus?: boolean },
    after?: () => void
  ) => {
    const finish = () => {
      if (!e.keepFocus) stageRef.current?.focus({ preventScroll: true });
      after?.();
    };
    if (e.shiftKey && anchorPath) {
      const idx = visibleEntries.findIndex((x) => x.path === entry.path);
      const anchorIdx = visibleEntries.findIndex((x) => x.path === anchorPath);
      if (anchorIdx !== -1 && idx !== -1) {
        const [lo, hi] = anchorIdx < idx ? [anchorIdx, idx] : [idx, anchorIdx];
        const range = new Set<string>(e.metaKey || e.ctrlKey ? selectedPaths : []);
        for (let i = lo; i <= hi; i++) range.add(visibleEntries[i].path);
        commitSelection(range, entry.path, finish);
        return;
      }
    }
    if (e.metaKey || e.ctrlKey) {
      toggleCheckboxSelection(entry.path, finish);
      return;
    }
    commitSelection(new Set([entry.path]), entry.path, () => {
      setAnchorPath(entry.path);
      setInspectorEditInit(false);
      finish();
    });
  };

  const toggleSelectAll = () => {
    commitSelection(new Set(allVisibleSelected ? [] : visibleEntries.map((e) => e.path)));
  };

  const openEntry = useCallback(
    (entry: VfsEntryInfo, editMode = false) => {
      if (entry.entry_type === "dir") {
        navigateToDir(entry.path);
        return;
      }
      if (onOpenDoc && entry.entry_id && classifyVfsEntry(entry).category === "markdown") {
        guardUnsaved(() => onOpenDoc(entry.entry_id!));
        return;
      }
      const switching = previewDirty && dirtyEntry?.entry_id !== entry.entry_id;
      const run = () => {
        setSelectedPaths(new Set([entry.path]));
        setFocusedPath(entry.path);
        setAnchorPath(entry.path);
        setInspectorEditInit(editMode);
        setInspectorOpen(true);
      };
      if (switching) guardUnsaved(run);
      else run();
    },
    [dirtyEntry, guardUnsaved, navigateToDir, onOpenDoc, previewDirty]
  );

  // Breadcrumbs
  const breadcrumbs = useMemo(() => {
    const rootLabel = t("Root");
    if (currentDir === "/") return [{ label: rootLabel, path: "/" }];
    const parts = currentDir.split("/").filter(Boolean);
    const out = [{ label: rootLabel, path: "/" }];
    let acc = "";
    for (const p of parts) {
      acc += `/${p}`;
      out.push({ label: p, path: acc });
    }
    return out;
  }, [currentDir, t]);

  const quickPlaces: Array<{ path: string; label: string; icon: IconName }> = [
    { path: "/", label: t("All Files"), icon: "hardDrive" },
    { path: "/files", label: t("User Files"), icon: "folder" },
    { path: "/skills", label: t("Global Skills"), icon: "bookOpen" },
  ];

  const cutSet = useMemo(
    () => (clipboard?.mode === "cut" ? new Set(clipboard.entries.map(e => e.path)) : null),
    [clipboard]
  );
  const selectedTotalBytes = useMemo(() => {
    let sum = 0;
    for (const ent of selectedEntries) {
      if (ent.entry_type === "file") sum += ent.byte_len || 0;
      else sum += folderStatsByPath.get(ent.path)?.totalBytes ?? 0;
    }
    return sum;
  }, [folderStatsByPath, selectedEntries]);

  const sortMenuItems: ActionMenuItem[] = [
    {
      label: `${t("Name")}${sortKey === "name" ? (sortDir === "asc" ? " ↑" : " ↓") : ""}`,
      onClick: () => handleSort("name"),
    },
    {
      label: `${t("Kind")}${sortKey === "kind" ? (sortDir === "asc" ? " ↑" : " ↓") : ""}`,
      onClick: () => handleSort("kind"),
    },
    {
      label: `${t("Size")}${sortKey === "size" ? (sortDir === "asc" ? " ↑" : " ↓") : ""}`,
      onClick: () => handleSort("size"),
    },
    {
      label: `${t("Modified")}${sortKey === "modified" ? (sortDir === "asc" ? " ↑" : " ↓") : ""}`,
      onClick: () => handleSort("modified"),
    },
  ];

  return {
    locale, t, zh, ime, stageRef, searchInputRef, selectAllRef, allEntries, loading, loadError,
    loadAllEntries, lists, fullTree, entryByPath, childrenByDir, folderTree, folderStatsByPath,
    totalFileCount, totalBytes, guardUnsaved, navigateToDir, canGoBack, canGoForward, goBack, goForward,
    goUp, visibleEntries, pageSize, setPage, lastPage, currentPage, pageEntries, selectedEntries,
    activeEntry, allVisibleSelected, handleSort, commitSelection, selectEntryClick, toggleCheckboxSelection, toggleSelectAll,
    openEntry, breadcrumbs, quickPlaces, cutSet, selectedTotalBytes, sortMenuItems
  };
}

export type DirectoryView = ReturnType<typeof useDirectoryView>;
