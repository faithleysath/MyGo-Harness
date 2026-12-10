import type { TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  apiFetch,
  copyText,
  acquireEntryUrl,
  downloadAuthPath,
  entryRawPath,
  makeIdempotencyKey,
  errorMessage,
  formatAbsTime,
  formatBytesCompact,
} from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { IconName } from "./Icons.tsx";
import type { VfsEntryInfo } from "./types.ts";
import {
  ActionMenu,
  ConfirmDialog,
  ContextMenu,
  EmptyState,
  ModalDialog,
  SkeletonLines,
  Spinner,
  shouldAllowNativeContextMenu,
  useImeGuard,
} from "./ui.tsx";
import type { ActionMenuItem, ContextMenuItem, ContextMenuState } from "./ui.tsx";
import { useVfsListing } from "./useVfsListing.ts";
import { VfsPreviewPane } from "./VfsPreviewPane.tsx";
import type { FolderStats } from "./VfsPreviewPane.tsx";
import {
  arrayBufferToBase64,
  baseVfsName,
  classifyVfsEntry,
  extractDroppedPayload,
  formatVfsTime,
  isDescendantOrSame,
  joinVfsPath,
  MAX_THUMB_BYTES,
  MAX_VFS_FILE_BYTES,
  normalizeVfsPath,
  parentVfsDir,
  splitStemAndExt,
  uniqueVfsName,
  validateSingleSegmentName,
} from "./vfsUtils.ts";

const INTERNAL_DND_MIME = "application/x-mygo-vfs-paths";
const VIEW_STORAGE_KEY = "mygo_vfs_view";
const INSPECTOR_WIDTH_KEY = "mygo_vfs_inspector_w";
const TREE_OPEN_KEY = "mygo_vfs_tree_open";
const COLLATOR = new Intl.Collator(undefined, { numeric: true, sensitivity: "base" });

type SortKey = "name" | "kind" | "size" | "modified";
type SortDir = "asc" | "desc";
type ViewMode = "list" | "grid";

interface VfsClipboard {
  mode: "copy" | "cut";
  paths: string[];
}

interface UploadProgress {
  done: number;
  total: number;
  currentName: string;
  cancelled: boolean;
}

interface PendingConfirm {
  title: string;
  description: string;
  confirmLabel: string;
  danger?: boolean;
  onConfirm: () => Promise<void> | void;
}

interface FolderNode {
  path: string;
  name: string;
  children: FolderNode[];
}

export interface VfsExplorerProps {
  onOpenDoc?: (id: string) => void;
  onOpenCanvas?: (id: string | null) => void;
  initialFile?: VfsEntryInfo | null;
  jumpPath?: string | null;
  onJumpHandled?: () => void;
  onDirtyChange?: (dirty: boolean) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

function readStoredView(): ViewMode {
  try {
    return localStorage.getItem(VIEW_STORAGE_KEY) === "grid" ? "grid" : "list";
  } catch {
    return "list";
  }
}

function readStoredInspectorWidth(): number {
  try {
    const n = Number(localStorage.getItem(INSPECTOR_WIDTH_KEY));
    if (Number.isFinite(n) && n >= 320 && n <= 760) return n;
  } catch {}
  return 440;
}

function readStoredTreeOpen(): boolean {
  try {
    const v = localStorage.getItem(TREE_OPEN_KEY);
    if (v === "0") return false;
    if (v === "1") return true;
  } catch {}
  return typeof window !== "undefined" ? window.innerWidth >= 1024 : true;
}

function isInteractiveTarget(target: EventTarget | null): boolean {
  const el = target instanceof HTMLElement ? target : null;
  if (!el) return false;
  return Boolean(el.closest('button, a, input, textarea, select, [role="menuitem"]'));
}

function isEditableFocus(target: EventTarget | null): boolean {
  const el = target instanceof HTMLElement ? target : null;
  if (!el) return false;
  if (el.isContentEditable) return true;
  const tag = el.tagName;
  return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT";
}

function VfsThumb({ entry }: { entry: VfsEntryInfo }) {
  const hostRef = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(false);
  const [url, setUrl] = useState<string | null>(null);
  const [failed, setFailed] = useState(false);
  const cls = classifyVfsEntry(entry);
  const canThumb = cls.isImage && entry.local_present && !!entry.entry_id && !!entry.revision_id && entry.byte_len > 0 && entry.byte_len <= MAX_THUMB_BYTES;

  useEffect(() => {
    if (!canThumb) return;
    const el = hostRef.current;
    if (!el || typeof IntersectionObserver === "undefined") {
      setVisible(true);
      return;
    }
    const obs = new IntersectionObserver(
      (items) => {
        if (items.some((i) => i.isIntersecting)) {
          setVisible(true);
          obs.disconnect();
        }
      },
      { rootMargin: "120px" }
    );
    obs.observe(el);
    return () => obs.disconnect();
  }, [canThumb, entry.path]);

  useEffect(() => {
    if (!canThumb || !visible) return;
    let alive = true;
    let release: (() => void) | null = null;
    setFailed(false);
    acquireEntryUrl(entry.entry_id!, entry.revision_id!)
      .then((handle) => {
        if (!alive) {
          handle.release();
          return;
        }
        release = handle.release;
        setUrl(handle.url);
      })
      .catch(() => {
        if (alive) setFailed(true);
      });
    return () => {
      alive = false;
      release?.();
    };
  }, [canThumb, visible, entry.entry_id, entry.revision_id]);

  return (
    <div ref={hostRef} class={`vfs-card-media cat-${cls.category}`}>
      {canThumb && url && !failed ? (
        <img src={url} alt="" class="vfs-card-thumb media-img" loading="lazy" decoding="async" />
      ) : (
        <span class={`vfs-card-icon-wrap cat-${cls.category}`} aria-hidden="true">
          <Icon n={cls.icon} s={26} />
        </span>
      )}
    </div>
  );
}

export function VfsExplorer({
  onOpenDoc,
  onOpenCanvas,
  initialFile = null,
  jumpPath = null,
  onJumpHandled,
  onDirtyChange,
  onToast,
}: VfsExplorerProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();

  // Navigation & history stack
  const [currentDir, setCurrentDir] = useState(jumpPath || initialFile?.parent_dir || "/");
  const [history, setHistory] = useState<string[]>(["/"]);
  const [historyIdx, setHistoryIdx] = useState(0);

  // View, tree, search, sorting
  const [treeOpen, setTreeOpen] = useState<boolean>(readStoredTreeOpen);
  const [expandedDirs, setExpandedDirs] = useState<Set<string>>(() => new Set(["/"]));
  const [viewMode, setViewMode] = useState<ViewMode>(readStoredView);
  const [sortKey, setSortKey] = useState<SortKey>("name");
  const [sortDir, setSortDir] = useState<SortDir>("asc");
  const [searchQuery, setSearchQuery] = useState("");
  const [searchGlobal, setSearchGlobal] = useState(false);

  // Direct path bar editing
  const [editingPathBar, setEditingPathBar] = useState(false);
  const [pathBarDraft, setPathBarDraft] = useState("/");

  // Selection, focus cursor, inline rename
  const [selectedPaths, setSelectedPaths] = useState<Set<string>>(() => new Set());
  const [anchorPath, setAnchorPath] = useState<string | null>(null);
  const [focusedPath, setFocusedPath] = useState<string | null>(null);
  const [renamingPath, setRenamingPath] = useState<string | null>(null);
  const [renameDraft, setRenameDraft] = useState("");
  const renameInputRef = useRef<HTMLInputElement>(null);
  const renameSession = useRef<string | null>(null);
  const resizeCleanup = useRef<(() => void) | null>(null);

  // Right preview/editor inspector pane
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [inspectorEditInit, setInspectorEditInit] = useState(false);
  const [inspectorExpanded, setInspectorExpanded] = useState(false);
  const [inspectorWidth, setInspectorWidth] = useState<number>(readStoredInspectorWidth);
  const [previewDirty, setPreviewDirty] = useState(false);

  // Virtual clipboard & Drag-and-Drop
  const [clipboard, setClipboard] = useState<VfsClipboard | null>(null);
  const [dragTargetPath, setDragTargetPath] = useState<string | null>(null);
  const draggingPathsRef = useRef<string[]>([]);
  const [externalDragOver, setExternalDragOver] = useState(false);
  const externalDragDepthRef = useRef(0);

  // Upload queue progress
  const [uploadProgress, setUploadProgress] = useState<UploadProgress | null>(null);
  const uploadAbortRef = useRef(false);
  const uploadFileInputRef = useRef<HTMLInputElement>(null);
  const uploadFolderInputRef = useRef<HTMLInputElement>(null);

  // Modals & menus
  const [createModal, setCreateModal] = useState<{ kind: "file" | "dir"; dir: string } | null>(null);
  const [createDraft, setCreateDraft] = useState("");
  const [createBusy, setCreateBusy] = useState(false);

  const [transferModal, setTransferModal] = useState<{
    mode: "move" | "copy";
    entries: VfsEntryInfo[];
    targetDir: string;
    addingFolder: boolean;
    newFolderDraft: string;
    busy: boolean;
  } | null>(null);

  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const [confirmState, setConfirmState] = useState<PendingConfirm | null>(null);
  const [liveStatus, setLiveStatus] = useState("");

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
          setPreviewDirty(false);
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

  const activeEntry = useMemo(() => {
    if (focusedPath && entryByPath.has(focusedPath)) return entryByPath.get(focusedPath) || null;
    if (selectedEntries.length === 1) return selectedEntries[0];
    return null;
  }, [entryByPath, focusedPath, selectedEntries]);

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

  // Selection helpers
  const selectEntryClick = (
    entry: VfsEntryInfo,
    e: { metaKey?: boolean; ctrlKey?: boolean; shiftKey?: boolean; keepFocus?: boolean }
  ) => {
    if (!e.keepFocus) {
      stageRef.current?.focus({ preventScroll: true });
    }
    const idx = visibleEntries.findIndex((x) => x.path === entry.path);
    if (e.shiftKey && anchorPath) {
      const anchorIdx = visibleEntries.findIndex((x) => x.path === anchorPath);
      if (anchorIdx !== -1 && idx !== -1) {
        const [lo, hi] = anchorIdx < idx ? [anchorIdx, idx] : [idx, anchorIdx];
        const range = new Set<string>(e.metaKey || e.ctrlKey ? selectedPaths : []);
        for (let i = lo; i <= hi; i++) range.add(visibleEntries[i].path);
        setSelectedPaths(range);
        setFocusedPath(entry.path);
        return;
      }
    }
    if (e.metaKey || e.ctrlKey) {
      const next = new Set(selectedPaths);
      if (next.has(entry.path)) next.delete(entry.path);
      else next.add(entry.path);
      setSelectedPaths(next);
      setFocusedPath(entry.path);
      setAnchorPath(entry.path);
      return;
    }
    // Plain single click: switch selection (guard unsaved only if preview pane is open on a different file)
    const switchingOpenPreview =
      inspectorOpen && previewDirty && activeEntry?.path !== entry.path;
    const apply = () => {
      setSelectedPaths(new Set([entry.path]));
      setFocusedPath(entry.path);
      setAnchorPath(entry.path);
      setInspectorEditInit(false);
    };
    if (switchingOpenPreview) guardUnsaved(apply);
    else apply();
  };

  const toggleCheckboxSelection = (path: string) => {
    setSelectedPaths((prev) => {
      const next = new Set(prev);
      if (next.has(path)) next.delete(path);
      else next.add(path);
      return next;
    });
    setFocusedPath(path);
    setAnchorPath(path);
  };

  const toggleSelectAll = () => {
    if (allVisibleSelected) {
      setSelectedPaths(new Set());
    } else {
      setSelectedPaths(new Set(visibleEntries.map((e) => e.path)));
    }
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
      const switching = previewDirty && activeEntry?.path !== entry.path;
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
    [activeEntry?.path, guardUnsaved, navigateToDir, onOpenDoc, previewDirty]
  );

  // =========================================================================
  // CRUD Operations (Create, Rename, Duplicate, Copy/Move, Delete, Upload)
  // =========================================================================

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
      await apiFetch("/vfs/move", {
        method: "POST",
        body: { from: entry.path, to: dest },
      });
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
        await apiFetch("/vfs/mkdir", { method: "POST", body: { path: fullPath } });
        setCreateModal(null);
        setCreateDraft("");
        await loadAllEntries(true);
        setSelectedPaths(new Set([fullPath]));
        setFocusedPath(fullPath);
        onToast(t("Folder created"), "ok");
      } else {
        const created = await apiFetch<VfsEntryInfo>("/vfs/file", {
          method: "PUT",
          body: { command_id: makeIdempotencyKey(), path: fullPath, content: "" },
        });
        setCreateModal(null);
        setCreateDraft("");
        await loadAllEntries(true);
        const createdParent = parentVfsDir(created.path);
        if (createdParent !== currentDir) {
          setCurrentDir(createdParent);
        }
        setSelectedPaths(new Set([created.path]));
        setFocusedPath(created.path);
        setAnchorPath(created.path);
        if (onOpenDoc && created.entry_id && classifyVfsEntry(created).category === "markdown") onOpenDoc(created.entry_id);
        else { setInspectorEditInit(true); setInspectorOpen(true); }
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
            await apiFetch(mode === "move" ? "/vfs/move" : "/vfs/copy", {
              method: "POST",
              body: { from: item.from, to: item.to },
            });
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
          if (destDir === currentDir && newPaths.length > 0) {
            setSelectedPaths(new Set(newPaths));
            setFocusedPath(newPaths[0]);
            setAnchorPath(newPaths[0]);
          } else if (mode === "move") {
            setSelectedPaths(new Set());
            setFocusedPath(null);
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
              await apiFetch(`/vfs/file?path=${encodeURIComponent(ent.path)}&recursive=${ent.entry_type === "dir"}`, { method: "DELETE" });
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
          await apiFetch("/vfs/mkdir", { method: "POST", body: { path: fullDir } });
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
          await apiFetch<VfsEntryInfo>("/vfs/file", {
            method: "PUT",
            body: {
              path: fullPath,
              command_id: makeIdempotencyKey(),
              ...(existing ? { entry_id: existing.entry_id, base_revision: existing.revision_id } : {}),
              content_base64: b64,
              mime_type: item.file.type || undefined,
            },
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
        if (destRoot === currentDir && uploadedTopPaths.length > 0) {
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

  const handleRowDragStart = (e: DragEvent, entry: VfsEntryInfo) => {
    if (!e.dataTransfer || renamingPath === entry.path) {
      e.preventDefault();
      return;
    }
    const paths = selectedPaths.has(entry.path) ? Array.from(selectedPaths) : [entry.path];
    if (!selectedPaths.has(entry.path)) {
      setSelectedPaths(new Set([entry.path]));
      setFocusedPath(entry.path);
    }
    draggingPathsRef.current = paths;
    e.dataTransfer.effectAllowed = "copyMove";
    e.dataTransfer.setData(INTERNAL_DND_MIME, JSON.stringify(paths));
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
        const paths = JSON.parse(rawInternal) as string[];
        if (Array.isArray(paths) && paths.length > 0) {
          await executeTransfer(e.altKey ? "copy" : "move", paths, targetDir);
        }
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
      } else if (clipboard && clipboard.paths.length > 0) {
        e.preventDefault();
        void executeTransfer(
          clipboard.mode === "cut" ? "move" : "copy",
          clipboard.paths,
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
      setSelectedPaths(new Set(visibleEntries.map((x) => x.path)));
      return;
    }
    if (mod && e.key.toLowerCase() === "c" && selectedEntries.length > 0) {
      e.preventDefault();
      const paths = selectedEntries.map((x) => x.path);
      setClipboard({ mode: "copy", paths });
      onToast(zh ? `已复制 ${paths.length} 项` : `Copied ${paths.length} item(s)`, "ok");
      return;
    }
    if (mod && e.key.toLowerCase() === "x" && selectedEntries.length > 0) {
      e.preventDefault();
      const paths = selectedEntries.map((x) => x.path);
      setClipboard({ mode: "cut", paths });
      onToast(zh ? `已剪切 ${paths.length} 项` : `Cut ${paths.length} item(s)`);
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
        setSelectedPaths(new Set());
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
        setPage(Math.floor(nextIdx / pageSize));
        selectEntryClick(nextEntry, { shiftKey: e.shiftKey, keepFocus: true });
        requestAnimationFrame(() => {
          const row = stageRef.current?.querySelector<HTMLElement>(
            `[data-vfs-path="${CSS.escape(nextEntry.path)}"]`
          );
          row?.scrollIntoView({ block: "nearest" });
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
      if (!entry.entry_id || !entry.revision_id) { onToast(zh ? "请先选择版本" : "Choose a revision first", "danger"); continue; }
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
        const paths = batch.map((x) => x.path);
        setClipboard({ mode: "copy", paths });
        onToast(zh ? `已复制 ${paths.length} 项` : `Copied ${paths.length} item(s)`, "ok");
      },
    });
    items.push({
      label: t("Cut"),
      icon: "scissors",
      shortcut: "⌘X",
      onClick: () => {
        const paths = batch.map((x) => x.path);
        setClipboard({ mode: "cut", paths });
        onToast(zh ? `已剪切 ${paths.length} 项` : `Cut ${paths.length} item(s)`);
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
    if (!selectedPaths.has(entry.path)) {
      setSelectedPaths(new Set([entry.path]));
      setFocusedPath(entry.path);
      setAnchorPath(entry.path);
    }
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
    if (clipboard && clipboard.paths.length > 0) {
      items.push({ type: "separator", key: "sep-paste" });
      items.push({
        key: "paste",
        label: zh
          ? `粘贴 ${clipboard.paths.length} 项到此处`
          : `Paste ${clipboard.paths.length} item(s) here`,
        icon: "copy",
        shortcut: "⌘V",
        onSelect: () =>
          void executeTransfer(
            clipboard.mode === "cut" ? "move" : "copy",
            clipboard.paths,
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
    () => (clipboard?.mode === "cut" ? new Set(clipboard.paths) : null),
    [clipboard]
  );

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

          {/* Main Scrollable File Area */}
          <div
            class="vfs-content"
            onClick={(e) => {
              if (e.target === e.currentTarget) {
                setSelectedPaths(new Set());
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

                      return (
                        <tr
                          key={ent.path}
                          data-vfs-path={ent.path}
                          class={`vfs-row ${isSelected ? "is-selected" : ""} ${isFocused ? "is-focused" : ""} ${isCut ? "is-cut" : ""} ${isDrop ? "is-drop-target" : ""}`}
                          draggable={!isRenaming}
                          onDragStart={(e) => handleRowDragStart(e, ent)}
                          onDragEnd={handleRowDragEnd}
                          onDragOver={isDir ? (e) => handleDirDragOver(e, ent.path) : undefined}
                          onDragLeave={
                            isDir
                              ? () => {
                                  if (dragTargetPath === ent.path) setDragTargetPath(null);
                                }
                              : undefined
                          }
                          onDrop={isDir ? (e) => void handleDirDrop(e, ent.path) : undefined}
                          onClick={(e) => {
                            if (isRenaming) return;
                            selectEntryClick(ent, e);
                          }}
                          onDblClick={() => {
                            if (isRenaming) return;
                            openEntry(ent, false);
                          }}
                          onContextMenu={(e) => openEntryContextMenu(e, ent)}
                        >
                          <td
                            class="vfs-col-check"
                            onClick={(e) => e.stopPropagation()}
                            onDblClick={(e) => e.stopPropagation()}
                          >
                            <input
                              type="checkbox"
                              checked={isSelected}
                              aria-label={`${t("Select")} ${ent.name}`}
                              onChange={() => toggleCheckboxSelection(ent.path)}
                            />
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
                                {isRenaming ? (
                                  <input
                                    ref={renameInputRef}
                                    type="text"
                                    class="vfs-rename-input mono"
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
                                ) : (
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
                            <button
                              type="button"
                              class="btn-icon btn-xs vfs-row-more"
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

                    return (
                      <div
                        key={ent.path}
                        data-vfs-path={ent.path}
                        class={`vfs-card ${isSelected ? "is-selected" : ""} ${isFocused ? "is-focused" : ""} ${isCut ? "is-cut" : ""} ${isDrop ? "is-drop-target" : ""}`}
                        draggable={!isRenaming}
                        onDragStart={(e) => handleRowDragStart(e, ent)}
                        onDragEnd={handleRowDragEnd}
                        onDragOver={isDir ? (e) => handleDirDragOver(e, ent.path) : undefined}
                        onDragLeave={
                          isDir
                            ? () => {
                                if (dragTargetPath === ent.path) setDragTargetPath(null);
                              }
                            : undefined
                        }
                        onDrop={isDir ? (e) => void handleDirDrop(e, ent.path) : undefined}
                        onClick={(e) => {
                          if (isRenaming) return;
                          selectEntryClick(ent, e);
                        }}
                        onDblClick={() => {
                          if (isRenaming) return;
                          openEntry(ent, false);
                        }}
                        onContextMenu={(e) => openEntryContextMenu(e, ent)}
                      >
                        <div
                          class="vfs-card-check"
                          onClick={(e) => e.stopPropagation()}
                          onDblClick={(e) => e.stopPropagation()}
                        >
                          <input
                            type="checkbox"
                            checked={isSelected}
                            aria-label={`${t("Select")} ${ent.name}`}
                            onChange={() => toggleCheckboxSelection(ent.path)}
                          />
                        </div>
                        <div
                          class="vfs-card-more"
                          onClick={(e) => e.stopPropagation()}
                          onDblClick={(e) => e.stopPropagation()}
                        >
                          <button
                            type="button"
                            class="btn-icon btn-xs"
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
                        </div>

                        <VfsThumb entry={ent} />

                        <div class="vfs-card-foot">
                          {isRenaming ? (
                            <input
                              ref={renameInputRef}
                              type="text"
                              class="vfs-rename-input mono xs"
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
                          ) : (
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
                  onClick={() => setSelectedPaths(new Set())}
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
              {clipboard && clipboard.paths.length > 0 && (
                <>
                  <span class="meta-div" aria-hidden="true" />
                  <span class="vfs-clip-pill">
                    <span>
                      {clipboard.mode === "cut"
                        ? zh
                          ? `待移动 ${clipboard.paths.length} 项`
                          : `${clipboard.paths.length} cut`
                        : zh
                          ? `待粘贴 ${clipboard.paths.length} 项`
                          : `${clipboard.paths.length} copied`}
                    </span>
                    <button
                      type="button"
                      class="vfs-clip-act"
                      onClick={() =>
                        void executeTransfer(
                          clipboard.mode === "cut" ? "move" : "copy",
                          clipboard.paths,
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
          key={selectedEntries.length > 1 ? "multi" : activeEntry?.entry_id || activeEntry?.path || "none"}
          onOpenDoc={onOpenDoc}
          selectedEntries={selectedEntries}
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
          onDirtyChange={setPreviewDirty}
          onToast={onToast}
        />
      )}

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
                          await apiFetch("/vfs/mkdir", { method: "POST", body: { path: full } });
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

      {/* Screen-reader live region for sort and file actions */}
      <div class="sr-only" role="status" aria-live="polite">
        {liveStatus}
      </div>
    </div>
  );
}
