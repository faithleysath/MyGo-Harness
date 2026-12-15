import { useAppearance } from "./useAppearance.ts";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { scopedStorageKey } from "../api/http.ts";
import { createBranch as storeCreateBranch, createCanvas as storeCreateCanvas, deleteBranch, deleteCanvas as
  storeDeleteCanvas, loadCatalog, onAttachNodeRef, patchBranch, selectBranch, selectCanvas as storeSelectCanvas, showToast, signOut, syncGlobal, useAppSelector } from "../app/appStore.ts";
import type { CreateBranchOpts } from "../app/appStore.ts";
import { RIGHT_DRAWER_DEFAULT_WIDTH, clampRightDrawerWidth } from "./RightDrawer.tsx";
import type { SettingsTabId } from "../settings/Settings.tsx";
import { SIDEBAR_DEFAULT_WIDTH, clampSidebarWidth } from "./Sidebar.tsx";
import type { VfsEntryInfo, BranchInfo, CanvasTreeItem, ComposerNodeRef, WorkspaceRoute } from "../shared/types.ts";
import { parseErrorSummary } from "../ui/ui.tsx";
import * as vfsApi from "../api/vfs.ts";

function readSidebarWidth(): number {
  try {
    const raw = Number(localStorage.getItem("mygo_sidebar_width"));
    if (Number.isFinite(raw) && raw > 0) return clampSidebarWidth(raw);
  } catch {}
  return SIDEBAR_DEFAULT_WIDTH;
}

function readRightDrawerWidth(): number {
  try {
    const raw = Number(localStorage.getItem("mygo_right_drawer_width"));
    if (Number.isFinite(raw) && raw > 0) return clampRightDrawerWidth(raw);
  } catch {}
  return RIGHT_DRAWER_DEFAULT_WIDTH;
}

function readRightDrawerOpen(): boolean {
  try {
    return localStorage.getItem("mygo_right_drawer_open") === "1";
  } catch {
    return false;
  }
}

function extractPinTitle(markdown: string, fallback: string): string {
  for (const rawLine of markdown.split(/\r?\n/)) {
    const clean = rawLine.replace(/^[\s#>*`-]+/, "").trim();
    if (clean) return clean.length > 36 ? `${clean.slice(0, 36)}…` : clean;
  }
  return fallback;
}

function readInitialRoute(): WorkspaceRoute {
  try {
    const v = localStorage.getItem(scopedStorageKey("mygo_route"));
    if (v === "branch" || v === "canvas" || v === "library" || v === "usage") return v;
  } catch {}
  return "branch";
}

interface PendingConfirm {
  title: string;
  description?: string;
  confirmLabel: string;
  danger?: boolean;
  onConfirm: () => Promise<void> | void;
}

export function useShell() {
  const activeId = useAppSelector(s => s.activeId);
  const canvases = useAppSelector(s => s.canvases);
  const activeCanvasId = useAppSelector(s => s.activeCanvasId);
  const branches = useAppSelector(s => s.branches);
  const bannerErr = useAppSelector(s => s.bannerErr);
  const appearance = useAppearance();
  const { locale, t } = appearance;

  const [route, setRouteState] = useState<WorkspaceRoute>(readInitialRoute);
  const [libraryTab, setLibraryTabState] = useState<"skills" | "vfs">(() => {
    try {
      return localStorage.getItem("mygo_library_tab") === "vfs" ? "vfs" : "skills";
    } catch {
      return "skills";
    }
  });
  const setLibraryTab = useCallback((next: "skills" | "vfs") => {
    setLibraryTabState(next);
    try {
      localStorage.setItem("mygo_library_tab", next);
    } catch {}
  }, []);
  const [librarySkillHint, setLibrarySkillHint] = useState<string | null>(null);
  const [libraryVfsJumpPath, setLibraryVfsJumpPath] = useState<string | null>(null);
  const [skillsCount, setSkillsCount] = useState<number | null>(null);
  const [libraryDirty, setLibraryDirty] = useState(false);
  const libraryEditingPath = useRef<string | null>(null);
  const [canvasDirty, setCanvasDirty] = useState(false);
  const [usageBranchFilter, setUsageBranchFilter] = useState("");

  const [sidebarOpen, setSidebarOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [sidebarWidth, setSidebarWidth] = useState<number>(readSidebarWidth);
  const [rightDrawerOpen, setRightDrawerOpen] = useState<boolean>(readRightDrawerOpen);
  const [rightDrawerWidth, setRightDrawerWidth] = useState<number>(readRightDrawerWidth);
  const [activeDocId, setActiveDocId] = useState<string | null>(null);
  const docReturnRoute = useRef<WorkspaceRoute>("canvas");
  const [docDirty, setDocDirty] = useState(false);
  const navigation = useRef(0);
  useLayoutEffect(() => {
    return () => { navigation.current++; };
  }, [route, libraryTab, activeDocId, activeId, activeCanvasId, libraryDirty, canvasDirty, docDirty]);
  const [xray, setXRay] = useState<{ branchId: string } | null>(null);
  const openLiveXRay = () => { if (activeId) setXRay({ branchId: activeId }); };
  const [highlightItem, setHighlightItem] = useState<{ id: string; nonce: number } | null>(null);
  const [embedLightbox, setEmbedLightbox] = useState<{ url: string; alt?: string } | null>(null);
  const [canvasFocusTarget, setCanvasFocusTarget] = useState<{
    id: string;
    kind: "node" | "branch" | "card";
    nonce: number;
  } | null>(null);
  const [sidebarCollapsed, setSidebarCollapsed] = useState<boolean>(() => {
    try {
      return localStorage.getItem("mygo_sidebar_collapsed") === "1";
    } catch {
      return false;
    }
  });
  const [settingsState, setSettingsState] = useState<{
    open: boolean;
    tab: SettingsTabId;
  }>({ open: false, tab: "models" });
  const [changelogOpen, setChangelogOpen] = useState(false);
  const [dismissedErrKey, setDismissedErrKey] = useState("");
  const [errExpanded, setErrExpanded] = useState(false);
  const [confirmState, setConfirmState] = useState<PendingConfirm | null>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);

  const setRouteDirect = useCallback((next: WorkspaceRoute) => {
    setRouteState(next);
    if (next !== "doc") {
      try {
        localStorage.setItem(scopedStorageKey("mygo_route"), next);
      } catch {}
    }
  }, []);

  const guardNavigation = useCallback(
    (action: () => void | Promise<void>) => {
      if ((route === "library" && libraryDirty) || (route === "canvas" && canvasDirty) || (route === "doc" && docDirty)) {
        setConfirmState({
          title: route === "doc" ? (locale === "zh" ? "离开未保存的文档？" : "Leave unsaved document?") : t("Discard unsaved changes?"),
          description: route === "doc"
            ? (locale === "zh" ? "文档有未保存的更改或批注，未提交的批注将丢失。" : "There are unsaved changes or comments. Unsubmitted comments will be lost.")
            : route === "canvas"
              ? t("Your current edits have not been saved yet and will be lost.")
              : t("Your edits in Skills & Files have not been saved yet and will be lost."),
          confirmLabel: route === "doc" ? (locale === "zh" ? "离开" : "Leave") : t("Discard changes"),
          danger: true,
          onConfirm: async () => {
            await action();
            setConfirmState(null);
          },
        });
        return;
      }
      action();
    },
    [route, libraryDirty, canvasDirty, docDirty, locale, t]
  );

  const navigateRoute = useCallback(
    (next: WorkspaceRoute, onDone?: () => void) => {
      // A new target can replace the editor without changing the top-level route.
      if (next === route) {
        if (onDone) guardNavigation(onDone);
        return;
      }
      guardNavigation(() => {
        setRouteDirect(next);
        onDone?.();
      });
    },
    [route, guardNavigation, setRouteDirect]
  );

  const toggleSidebarCollapse = useCallback(() => {
    setSidebarCollapsed((prev) => {
      const next = !prev;
      try {
        if (next) localStorage.setItem("mygo_sidebar_collapsed", "1");
        else localStorage.removeItem("mygo_sidebar_collapsed");
      } catch {}
      return next;
    });
  }, []);

  const handleChangeSidebarWidth = useCallback((nextWidth: number) => {
    const clamped = clampSidebarWidth(nextWidth);
    setSidebarWidth(clamped);
    try {
      if (clamped === SIDEBAR_DEFAULT_WIDTH) localStorage.removeItem("mygo_sidebar_width");
      else localStorage.setItem("mygo_sidebar_width", String(clamped));
    } catch {}
  }, []);

  const toggleRightDrawer = useCallback(() => {
    setRightDrawerOpen((prev) => {
      const next = !prev;
      try {
        if (next) localStorage.setItem("mygo_right_drawer_open", "1");
        else localStorage.removeItem("mygo_right_drawer_open");
      } catch {}
      return next;
    });
  }, []);

  const handleChangeRightDrawerWidth = useCallback((nextWidth: number) => {
    const clamped = clampRightDrawerWidth(nextWidth);
    setRightDrawerWidth(clamped);
    try {
      if (clamped === RIGHT_DRAWER_DEFAULT_WIDTH) localStorage.removeItem("mygo_right_drawer_width");
      else localStorage.setItem("mygo_right_drawer_width", String(clamped));
    } catch {}
  }, []);

  const openSidebar = useCallback(() => {
    setSidebarCollapsed(false);
    try {
      localStorage.removeItem("mygo_sidebar_collapsed");
    } catch {}
    setSidebarOpen(true);
  }, []);

  const openSettings = useCallback(
    (tab: SettingsTabId) => setSettingsState({ open: true, tab }),
    []
  );

  const closeSettings = useCallback(
    () => setSettingsState((s) => ({ ...s, open: false })),
    []
  );

  const openModelsSettings = useCallback(() => openSettings("models"), [openSettings]);

  const openUsageForBranch = useCallback(
    (bid: string) => {
      navigateRoute("usage", () => setUsageBranchFilter(String(bid)));
    },
    [navigateRoute]
  );

  const openLibrary = useCallback(
    (tab: "skills" | "vfs" = "skills", skillName: string | null = null) => {
      if (route === "library") {
        if (tab !== libraryTab && libraryDirty) {
          guardNavigation(() => {
            setLibraryTab(tab);
            if (skillName) setLibrarySkillHint(skillName);
          });
          return;
        }
        setLibraryTab(tab);
        if (skillName) setLibrarySkillHint(skillName);
        return;
      }
      navigateRoute("library", () => {
        setLibraryTab(tab);
        if (skillName) setLibrarySkillHint(skillName);
      });
    },
    [route, libraryTab, libraryDirty, guardNavigation, navigateRoute]
  );

  const handleOpenBranch = useCallback(
    (bid: string) => {
      navigateRoute("branch", () => {
        selectBranch(bid);
      });
    },
    [navigateRoute]
  );

  const handleCreateBranch = useCallback(
    (opts?: CreateBranchOpts, onCreated?: () => void) => {
      guardNavigation(async () => {
        const id = ++navigation.current;
        const res = await storeCreateBranch({ ...opts, select: false });
        if (id !== navigation.current) return;
        if (res.status === "no_models") openSettings("models");
        if (res.status === "ok" && res.added) {
          selectBranch(res.branch.id);
          setRouteDirect("branch");
          onCreated?.();
        }
      });
    },
    [guardNavigation, openSettings, setRouteDirect]
  );

  const handleForkBranch = useCallback(
    (bid: string) => {
      handleCreateBranch({ from_branch_id: bid }, () => showToast(t("Forked into new branch"), "ok"));
    },
    [handleCreateBranch, t]
  );

  const handleForkFromItem = useCallback((messageId: string) => {
    if (activeId) void handleCreateBranch({ from_branch_id: activeId, head_message_id: messageId });
  }, [activeId, handleCreateBranch]);

  const handlePinToCanvas = useCallback(
    (msgText: string) => {
      const title = extractPinTitle(msgText, locale === "zh" ? "文档" : "Doc");
      const directory = canvases.find((c) => c.id === activeCanvasId);
      const name = title.replace(/[/\\\x00-\x1f]/g, "_");
      void vfsApi.writeVfsFile({ path: `${directory?.path || ""}/${name}.md`, content: msgText, mime_type: "text/markdown" })
        .then(() => {
          showToast(t("Pinned to Canvas"), "ok");
        })
        .catch((e) => showToast(errorMessage(e), "danger"));
    },
    [activeCanvasId, canvases, locale, t]
  );

  const handleSelectCanvas = useCallback(
    (canvasId: string | null, openCanvasView = true) => {
      if (!openCanvasView) return storeSelectCanvas(canvasId);
      if (route === "canvas" && canvasId === activeCanvasId) return;
      navigateRoute("canvas", () => storeSelectCanvas(canvasId));
    },
    [route, activeCanvasId, navigateRoute]
  );

  const handleCreateCanvas = useCallback(
    (parentId?: string | null) => {
      const title = window.prompt(locale === "zh" ? "新目录名称" : "New directory name")?.trim();
      if (!title) return;
      void storeCreateCanvas(title, parentId).then((created) => {
        if (created) {
          navigateRoute("canvas");
          showToast(locale === "zh" ? "已创建画布" : "Canvas created", "ok");
        }
      });
    },
    [locale, navigateRoute]
  );

  const handleRequestDeleteCanvas = useCallback(
    (c: CanvasTreeItem) => {
      const label = c.title || (locale === "zh" ? "未命名画布" : "Untitled Canvas");
      setConfirmState({
        title: `${locale === "zh" ? "删除画布" : "Delete canvas"} "${label}"?`,
        description:
          locale === "zh"
            ? "这会永久删除该目录及其下的文件和子目录。"
            : "This permanently deletes the directory and all its files and subdirectories.",
        confirmLabel: t("Delete permanently"),
        danger: true,
        onConfirm: async () => {
          await storeDeleteCanvas(c.id);
          setConfirmState(null);
        },
      });
    },
    [locale, t]
  );

  const handleCreateBranchInCanvas = useCallback(
    (canvasId: string) => {
      handleCreateBranch({ directory_id: canvasId });
    },
    [handleCreateBranch]
  );

  const handleOpenEntry = useCallback((id: string) => {
    void vfsApi.getVfsEntry(id).then((entry) => {
      if (entry.entry_type === "dir") return handleSelectCanvas(id);
      if (/\.md$/i.test(entry.name)) {
        navigateRoute("doc", () => {
          if (route !== "doc") docReturnRoute.current = route;
          storeSelectCanvas(entry.parent_id);
          setActiveDocId(id);
        });
      } else {
        navigateRoute("library", () => { setLibraryTab("vfs"); setLibraryVfsJumpPath(entry.path); });
      }
    }).catch((e) => showToast(errorMessage(e), "danger"));
  }, [route, handleSelectCanvas, navigateRoute, setLibraryTab]);

  const openDoc = useCallback((id: string) => {
    if (route === "doc" && activeDocId === id) return;
    navigateRoute("doc", () => {
      if (route !== "doc") docReturnRoute.current = route;
      setActiveDocId(id);
    });
  }, [route, activeDocId, navigateRoute]);
  const openVfsPath = useCallback((path: string) => {
    if (route === "library" && libraryTab === "vfs" && libraryEditingPath.current === path) return;
    navigateRoute("library", () => { setLibraryTab("vfs"); setLibraryVfsJumpPath(path); });
  }, [route, libraryTab, navigateRoute, setLibraryTab]);

  const markdownActions = useMemo(
    () => ({
      onOpenEntry: handleOpenEntry,
      onOpenCanvas: (cid: string) => handleSelectCanvas(cid, true),
      onLightbox: (url: string, alt?: string) => setEmbedLightbox({ url, alt }),
    }),
    [handleOpenEntry, handleSelectCanvas]
  );

  const canvasChain = useMemo<CanvasTreeItem[]>(() => {
    if (!activeCanvasId) return [];
    const byId = new Map(canvases.map((c) => [c.id, c]));
    const chain: CanvasTreeItem[] = [];
    const seen = new Set<string>();
    let cur = byId.get(activeCanvasId);
    while (cur && !seen.has(cur.id)) {
      seen.add(cur.id);
      chain.unshift(cur);
      cur = cur.parent_id ? byId.get(cur.parent_id) : undefined;
    }
    return chain;
  }, [canvases, activeCanvasId]);

  const handleReferenceNode = useCallback(
    (node: ComposerNodeRef) => {
      const bid = activeId;
      if (!bid) return;
      onAttachNodeRef(bid, node);
      showToast(t("Referenced in chat"), "ok");
    },
    [activeId, t]
  );

  const handleRenameBranch = useCallback((bid: string, nextTitle: string) => {
    void patchBranch(bid, { title: nextTitle });
  }, []);

  const handleRequestDeleteBranch = useCallback(
    (br: BranchInfo) => {
      const label = br.title || t("Untitled branch");
      setConfirmState({
        title: `${t("Delete branch")} "${label}"?`,
        description: t(
          "This removes the conversation from your workspace. This action cannot be undone."
        ),
        confirmLabel: t("Delete permanently"),
        danger: true,
        onConfirm: async () => {
          await deleteBranch(br.id);
          setConfirmState(null);
        },
      });
    },
    [t]
  );

  const handleLocateBranchOnCanvas = useCallback(
    (bid: string) => {
      navigateRoute("canvas", () => {
        selectBranch(bid);
        setCanvasFocusTarget({ id: bid, kind: "branch", nonce: Date.now() });
      });
    },
    [navigateRoute]
  );

  const handleLocateNodeOnCanvas = useCallback(
    (nodeId: string) => {
      void vfsApi.getVfsEntry(nodeId).then((entry) => {
        navigateRoute("canvas", () => {
          storeSelectCanvas(entry.parent_id);
          setCanvasFocusTarget({ id: nodeId, kind: "node", nonce: Date.now() });
        });
      }).catch((e) => showToast(errorMessage(e), "danger"));
    },
    [canvases, navigateRoute]
  );

  const handleRequestDeleteNodeFromDrawer = useCallback(
    (node: VfsEntryInfo) => {
      setConfirmState({
        title: `${t("Delete")} "${node.path}"?`,
        description: node.entry_type === "dir"
          ? t("This permanently deletes selected folders and all files inside them.")
          : t("This permanently removes the selected files from workspace storage."),
        confirmLabel: t("Delete permanently"),
        danger: true,
        onConfirm: async () => {
          try {
            await vfsApi.deleteVfsEntry(node.path, node.entry_type === "dir");
            showToast(t("Node deleted"), "ok");
          } catch (e) {
            showToast(errorMessage(e), "danger");
          } finally {
            setConfirmState(null);
          }
        },
      });
    },
    [t]
  );

  const handleClusterChanged = useCallback(() => {
    void loadCatalog().catch(() => {});
    syncGlobal();
  }, []);

  const handleSignOut = useCallback(() => {
    setSettingsState({ open: false, tab: "models" });
    signOut();
  }, []);

  const activeBranch = useMemo(
    () => branches.find((b) => b.id === activeId) || null,
    [branches, activeId]
  );

  const runningBranchCount = useMemo(
    () => branches.filter((b) => b.status === "running" || b.status === "pausing").length,
    [branches]
  );



  const branchErrKey =
    activeBranch && activeBranch.last_error
      ? `${activeBranch.id}:${activeBranch.last_error}`
      : "";
  const branchErrVisible = Boolean(branchErrKey && dismissedErrKey !== branchErrKey);
  const effectiveBannerErr =
    bannerErr || (branchErrVisible ? activeBranch?.last_error || "" : "");
  const parsedErr = useMemo(
    () => (effectiveBannerErr ? parseErrorSummary(effectiveBannerErr) : null),
    [effectiveBannerErr]
  );

  useEffect(() => {
    setErrExpanded(false);
  }, [activeBranch?.id, effectiveBannerErr]);

  return {
    ...appearance,
    route, libraryTab,
    setLibraryTab, librarySkillHint, libraryVfsJumpPath, setLibraryVfsJumpPath, skillsCount, setSkillsCount,
    setLibraryDirty, libraryEditingPath, setCanvasDirty, usageBranchFilter, setUsageBranchFilter,
    sidebarOpen, setSidebarOpen, searchOpen, setSearchOpen, paletteOpen,
    setPaletteOpen, sidebarWidth, rightDrawerOpen, setRightDrawerOpen, rightDrawerWidth, activeDocId, setDocDirty,
    docReturnRoute, xray, setXRay, openLiveXRay, highlightItem, setHighlightItem, embedLightbox,
    setEmbedLightbox, canvasFocusTarget, sidebarCollapsed, settingsState, setSettingsState, changelogOpen,
    setChangelogOpen, setDismissedErrKey, errExpanded, setErrExpanded, confirmState, setConfirmState,
    searchInputRef, guardNavigation, navigateRoute, toggleSidebarCollapse,
    handleChangeSidebarWidth, toggleRightDrawer, handleChangeRightDrawerWidth, openSidebar, openSettings,
    closeSettings, openModelsSettings, openUsageForBranch, openLibrary, handleOpenBranch,
    handleCreateBranch, handleForkBranch, handleForkFromItem, handlePinToCanvas, handleSelectCanvas,
    handleCreateCanvas, handleRequestDeleteCanvas, handleCreateBranchInCanvas, handleOpenEntry, openDoc,
    openVfsPath, markdownActions, canvasChain, handleReferenceNode, handleRenameBranch,
    handleRequestDeleteBranch, handleLocateBranchOnCanvas, handleLocateNodeOnCanvas,
    handleRequestDeleteNodeFromDrawer, handleClusterChanged, handleSignOut,
    activeBranch, runningBranchCount,
    branchErrKey, branchErrVisible, effectiveBannerErr, parsedErr
  };
}

export type Shell = ReturnType<typeof useShell>;
