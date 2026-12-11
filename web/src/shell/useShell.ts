import { useAppearance } from "./useAppearance.ts";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { errorMessage, scopedStorageKey } from "../api.ts";
import { createBranch as storeCreateBranch, createCanvas as storeCreateCanvas, deleteBranch, deleteCanvas as
  storeDeleteCanvas, loadCatalog, onAttachNodeRef, patchBranch, selectBranch, selectCanvas as storeSelectCanvas, showToast, signOut, syncGlobal, useAppSelector } from "../appStore.ts";
import type { CreateBranchOpts } from "../appStore.ts";
import { SAFE_MODE } from "../ExtHost.tsx";
import { RIGHT_DRAWER_DEFAULT_WIDTH, clampRightDrawerWidth } from "../RightDrawer.tsx";
import type { SettingsTabId } from "../Settings.tsx";
import { SIDEBAR_DEFAULT_WIDTH, clampSidebarWidth } from "../Sidebar.tsx";
import type { SidebarExtMount } from "../Sidebar.tsx";
import type { VfsEntryInfo, BranchInfo, CanvasTreeItem, ComposerNodeRef, WorkspaceRoute } from "../types.ts";
import { parseErrorSummary } from "../ui.tsx";
import * as branchesApi from "../api/branches.ts";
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
  const extensions = useAppSelector(s => s.extensions);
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
  const [usageBranchFilter, setUsageBranchFilter] = useState("");

  const [selectedExtMount, setActiveExtMount] = useState<SidebarExtMount | null>(null);
  const [selectedAction, setActionModalMount] = useState<SidebarExtMount | null>(null);
  const currentMount = (mount: SidebarExtMount | null) => mount && extensions.some((ext) =>
    ext.id === mount.extId && ext.enabled && ext.content_hash === mount.contentHash &&
    ext.effective_permissions.includes("ui.panel") && ext.ui_mounts.some((item) => item.path === mount.path)
  ) ? mount : null;
  const activeExtMount = currentMount(selectedExtMount);
  const actionModalMount = currentMount(selectedAction);
  const [sidebarOpen, setSidebarOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [sidebarWidth, setSidebarWidth] = useState<number>(readSidebarWidth);
  const [rightDrawerOpen, setRightDrawerOpen] = useState<boolean>(readRightDrawerOpen);
  const [rightDrawerWidth, setRightDrawerWidth] = useState<number>(readRightDrawerWidth);
  const [activeDocId, setActiveDocId] = useState<string | null>(null);
  const docReturnRoute = useRef<WorkspaceRoute>("canvas");
  const [xray, setXRay] = useState<{ branchId: string; runId?: string } | null>(null);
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
    (action: () => void) => {
      if (route === "library" && libraryDirty) {
        setConfirmState({
          title: t("Discard unsaved changes?"),
          description: t("Your edits in Skills & Files have not been saved yet and will be lost."),
          confirmLabel: t("Discard changes"),
          danger: true,
          onConfirm: () => {
            setConfirmState(null);
            setLibraryDirty(false);
            action();
          },
        });
        return;
      }
      action();
    },
    [route, libraryDirty, t]
  );

  const navigateRoute = useCallback(
    (next: WorkspaceRoute, onDone?: () => void) => {
      if (next === route && !activeExtMount) {
        onDone?.();
        return;
      }
      guardNavigation(() => {
        setActiveExtMount(null);
        setRouteDirect(next);
        onDone?.();
      });
    },
    [route, activeExtMount, guardNavigation, setRouteDirect]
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
      if (route === "library" && !activeExtMount) {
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
    [route, activeExtMount, libraryTab, libraryDirty, guardNavigation, navigateRoute]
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
    async (opts?: CreateBranchOpts): Promise<BranchInfo | null> => {
      const res = await storeCreateBranch(opts);
      if (res.status === "no_models") {
        openSettings("models");
        return null;
      }
      if (res.status === "ok") {
        if (opts?.select !== false) {
          setActiveExtMount(null);
          setRouteDirect("branch");
        }
        return res.branch;
      }
      return null;
    },
    [openSettings, setRouteDirect]
  );

  const handleForkBranch = useCallback(
    (bid: string) => {
      void handleCreateBranch({ from_branch_id: bid }).then((br) => {
        if (br) showToast(t("Forked into new branch"), "ok");
      });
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
      storeSelectCanvas(canvasId);
      if (openCanvasView) {
        navigateRoute("canvas");
      }
    },
    [navigateRoute]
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
      guardNavigation(() => {
        storeSelectCanvas(canvasId);
        void handleCreateBranch({ directory_id: canvasId });
      });
    },
    [guardNavigation, handleCreateBranch]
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

  const openDoc = useCallback((id: string) => navigateRoute("doc", () => {
    if (route !== "doc") docReturnRoute.current = route;
    setActiveDocId(id);
  }), [route, navigateRoute]);
  const openVfsPath = useCallback((path: string) => {
    navigateRoute("library", () => { setLibraryTab("vfs"); setLibraryVfsJumpPath(path); });
  }, [navigateRoute, setLibraryTab]);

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
        description: t(
          "This permanently deletes the canvas node and its linked comments from the workspace."
        ),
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

  const handleCompactBranch = useCallback(
    (bid: string) => {
      const summary = window.prompt(locale === "zh" ? "检查点摘要" : "Checkpoint summary")?.trim();
      if (!summary) return;
      void branchesApi.checkpointBranch(bid, { summary, keep_recent_turns: 1 })
        .then(() => {
          showToast(locale === "zh" ? "已创建压缩检查点" : "Compaction checkpoint created", "ok");
        })
        .catch((e) => showToast(errorMessage(e), "danger"));
    },
    [locale]
  );

  const handleClusterChanged = useCallback(() => {
    void loadCatalog().catch(() => {});
    syncGlobal();
  }, []);

  const handleSignOut = useCallback(() => {
    setSettingsState({ open: false, tab: "models" });
    signOut();
  }, []);

  const trustedExtensions = useMemo(
    () =>
      SAFE_MODE
        ? []
        : extensions.filter(
            (e) => e.enabled && e.effective_permissions.includes("ui.panel")
          ),
    [extensions]
  );

  const sidebarExtMounts = useMemo<SidebarExtMount[]>(() => {
    const out: SidebarExtMount[] = [];
    for (const ext of trustedExtensions) {
      for (const m of ext.ui_mounts || []) {
        if (m.slot === "sidebar") {
          out.push({
            key: `${ext.id}:${ext.content_hash}:${m.path}`, contentHash: ext.content_hash,
            extId: ext.id,
            label: m.label || ext.name,
            path: m.path,
          });
        }
      }
    }
    return out;
  }, [trustedExtensions]);

  const branchActionMounts = useMemo<SidebarExtMount[]>(() => {
    const out: SidebarExtMount[] = [];
    for (const ext of trustedExtensions) {
      for (const m of ext.ui_mounts || []) {
        if (m.slot === "branch_action") {
          out.push({
            key: `${ext.id}:${ext.content_hash}:${m.path}`, contentHash: ext.content_hash,
            extId: ext.id,
            label: m.label || ext.name,
            path: m.path,
          });
        }
      }
    }
    return out;
  }, [trustedExtensions]);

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
    setLibraryDirty, usageBranchFilter, setUsageBranchFilter, setActiveExtMount, setActionModalMount,
    activeExtMount, actionModalMount, sidebarOpen, setSidebarOpen, searchOpen, setSearchOpen, paletteOpen,
    setPaletteOpen, sidebarWidth, rightDrawerOpen, setRightDrawerOpen, rightDrawerWidth, activeDocId,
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
    handleRequestDeleteNodeFromDrawer, handleCompactBranch, handleClusterChanged, handleSignOut,
    sidebarExtMounts, branchActionMounts, activeBranch, runningBranchCount,
    branchErrKey, branchErrVisible, effectiveBannerErr, parsedErr
  };
}

export type Shell = ReturnType<typeof useShell>;
