import { useNodeNames } from "./useNodeNames.ts";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { errorMessage } from "../api.ts";
import { patchBranch, setBannerErr, useAppSelector } from "../appStore.ts";
import { statusText, useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { SidebarExtMount } from "../Sidebar.tsx";
import type { BranchExtensionEntry, BranchInfo, ExtensionSummary } from "../types.ts";
import { ActionMenu, useImeGuard } from "../ui.tsx";
import type { ActionMenuItem } from "../ui.tsx";
import { mountLabel } from "./mountLabel.ts";
import { useShellControls } from "./context.ts";
import * as branchesApi from "../api/branches.ts";

function resolveBranchExtState(
  ext: ExtensionSummary,
  branchEntries: BranchExtensionEntry[] | undefined
): { mounted: boolean; mode: "default" | "pinned_on" | "pinned_off"; config?: Record<string, unknown> } {
  for (const item of branchEntries || []) {
    if (typeof item === "string") {
      if (item === ext.id) return { mounted: true, mode: "pinned_on" };
    } else if (item && typeof item === "object" && item.id === ext.id) {
      const en = item.enabled !== false;
      return { mounted: en, mode: en ? "pinned_on" : "pinned_off", config: item.config };
    }
  }
  return { mounted: Boolean(ext.auto_attach), mode: "default" };
}

function BranchExtensionsPopover({
  branch,
  extensions,
  onPatchBranch,
  onOpenSettings,
}: {
  branch: BranchInfo;
  extensions: ExtensionSummary[];
  onPatchBranch: (
    bid: string,
    patch: Partial<Pick<BranchInfo, "extensions">>
  ) => void;
  onOpenSettings: () => void;
}) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const [open, setOpen] = useState(false);
  const wrapRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent) => {
      if (wrapRef.current && !wrapRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setOpen(false);
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [open]);

  const eligible = useMemo(
    () =>
      extensions.filter(
        (e) =>
          e.enabled &&
          (e.trust_status === "builtin" ||
            e.trust_status === "trusted_gov" ||
            e.trust_status === "trusted_local")
      ),
    [extensions]
  );

  const [localEntries, setLocalEntries] = useState<BranchExtensionEntry[] | null>(null);
  const branchExtSig = JSON.stringify(branch.extensions || []);

  useEffect(() => {
    setLocalEntries(null);
  }, [branch.id, branchExtSig]);

  const currentEntries = localEntries ?? branch.extensions ?? [];
  const mountedCount = useMemo(
    () => eligible.filter((e) => resolveBranchExtState(e, currentEntries).mounted).length,
    [eligible, currentEntries]
  );

  const [savingExtension, setSavingExtension] = useState(false);
  const toggleExt = async (ext: ExtensionSummary) => {
    setSavingExtension(true);
    try {
      const latest = await branchesApi.getBranch(branch.id);
      const base = latest.extensions ?? [];
      const cur = resolveBranchExtState(ext, base);
      const nextMounted = !cur.mounted;
      const filtered = base.filter((item) =>
        typeof item === "string" ? item !== ext.id : item.id !== ext.id
      );
      if (nextMounted !== Boolean(ext.auto_attach) || (cur.config && Object.keys(cur.config).length > 0)) {
        filtered.push({
          id: ext.id,
          enabled: nextMounted,
          ...(cur.config ? { config: cur.config } : {}),
        });
      }
      setLocalEntries(filtered);
      await onPatchBranch(branch.id, { extensions: filtered });
    } catch (err) {
      setBannerErr(errorMessage(err));
    } finally {
      setSavingExtension(false);
    }
  };

  return (
    <div class="branch-ext-pop-wrap" ref={wrapRef}>
      <button
        type="button"
        class={`btn-icon branch-ext-trigger ${open ? "is-active-toggle" : ""}`}
        title={zh ? "当前分支挂载的扩展" : "Extensions mounted on this branch"}
        aria-label={zh ? "分支扩展挂载" : "Branch Extensions"}
        aria-expanded={open}
        onClick={() => setOpen((v) => !v)}
      >
        <Icon n="plug" s={15} />
        {mountedCount > 0 && <span class="branch-ext-count mono">{mountedCount}</span>}
      </button>
      {open && (
        <div class="branch-ext-popover" role="dialog" aria-label={zh ? "分支扩展挂载" : "Branch Extensions"}>
          <div class="branch-ext-pop-head">
            <strong>{zh ? "分支扩展挂载" : "Branch Extensions"}</strong>
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => {
                setOpen(false);
                onOpenSettings();
              }}
            >
              {zh ? "全局管理" : "Manage"}
            </button>
          </div>
          <div class="muted xs" style="margin-bottom:8px">
            {zh
              ? "按分支独立控制启用中的扩展（默认继承全局自动挂载配置）。"
              : "Toggle enabled extensions for this branch independently of global auto-attach."}
          </div>
          {eligible.length === 0 ? (
            <div class="muted small" style="padding:10px 0;text-align:center">
              {zh ? "暂无已启用且受信任的扩展。" : "No enabled trusted extensions yet."}
            </div>
          ) : (
            <div class="branch-ext-list">
              {eligible.map((ext) => {
                const st = resolveBranchExtState(ext, currentEntries);
                return (
                  <label key={ext.id} class={`branch-ext-row ${st.mounted ? "is-on" : ""}`}>
                    <input
                      type="checkbox"
                      checked={st.mounted}
                      disabled={savingExtension}
                      onChange={() => toggleExt(ext)}
                    />
                    <div class="branch-ext-meta">
                      <div class="row gap-1">
                        <strong class="truncate">{ext.name || ext.id}</strong>
                        <span class="pill xs mono">{ext.scope}</span>
                        {st.mode === "default" ? (
                          <span class="muted xs">
                            {ext.auto_attach
                              ? zh ? "默认自动" : "auto"
                              : zh ? "默认未挂" : "opt-in"}
                          </span>
                        ) : (
                          <span class="pill xs">
                            {st.mode === "pinned_on"
                              ? zh ? "已挂载" : "mounted"
                              : zh ? "已关闭" : "muted"}
                          </span>
                        )}
                      </div>
                      {ext.description && (
                        <div class="muted xs truncate">{ext.description}</div>
                      )}
                    </div>
                  </label>
                );
              })}
            </div>
          )}
        </div>
      )}
    </div>
  );
}


export function TopBar() {
  const {
    route, libraryTab, setLibraryTab, skillsCount, setActionModalMount, setPaletteOpen, rightDrawerOpen,
    openLiveXRay: onOpenContextXRay, sidebarCollapsed, setDismissedErrKey, guardNavigation, navigateRoute, toggleRightDrawer: onToggleRightDrawer,
    openSidebar: onOpenSidebar, openSettings, openUsageForBranch: onOpenBranchUsage, handleOpenBranch, handleCreateBranch, handleForkBranch: onForkBranch,
    handleSelectCanvas, canvasChain, handleRequestDeleteBranch: onRequestDeleteBranch, handleLocateBranchOnCanvas: onLocateBranch,
    handleCompactBranch: onCompactBranch, branchActionMounts: branchActions, activeBranch, runningBranchCount, branchErrKey,
    branchErrVisible
  } = useShellControls();
  const nodeNameById = useNodeNames();
  const sseStatus = useAppSelector(s => s.sseStatus);
  const extensions = useAppSelector(s => s.extensions);
  const bannerErr = useAppSelector(s => s.bannerErr);
  const branches = useAppSelector(s => s.branches);
  const activeCanvasId = useAppSelector(s => s.activeCanvasId);
  const branch = activeBranch;
  const runnerNodeName = activeBranch?.runner_node_id
  ? nodeNameById.get(activeBranch.runner_node_id) ||
    activeBranch.runner_node_id
  : null;
  const hasHiddenError = Boolean(
                      branchErrKey && !branchErrVisible && !bannerErr
                    );
  const onReopenError = () => setDismissedErrKey("");
  const onSelectLibraryTab = (nextTab: "skills" | "vfs") => {
                      if (nextTab === libraryTab) return;
                      guardNavigation(() => setLibraryTab(nextTab));
                    };
  const onSelectCanvas = (cid: string) => handleSelectCanvas(cid, true);
  const onSwitchWorkspaceView = (view: "branch" | "canvas") => {
                      if (view === "canvas") {
                        navigateRoute("canvas");
                      } else if (activeBranch) {
                        handleOpenBranch(activeBranch.id);
                      } else {
                        const inCanvas = branches.find((b) => (b.directory_id || null) === activeCanvasId) || branches[0];
                        if (inCanvas) handleOpenBranch(inCanvas.id);
                        else void handleCreateBranch({ directory_id: activeCanvasId });
                      }
                    };
  const onOpenExtensionsSettings = () => openSettings("extensions");
  const onOpenBranchAction = (m: SidebarExtMount) => setActionModalMount(m);
  const onOpenCommandPalette = () => setPaletteOpen(true);
  const onPatchBranch = patchBranch;
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const [title, setTitle] = useState(branch?.title || "");
  const [editingTitle, setEditingTitle] = useState(false);
  const titleInputRef = useRef<HTMLInputElement>(null);
  const ime = useImeGuard();

  useEffect(() => {
    setTitle(branch?.title || "");
    setEditingTitle(false);
  }, [branch?.id, branch?.title]);

  const isBusy = branch?.status === "running" || branch?.status === "pausing";
  const occupied = Boolean(isBusy || branch?.runner_node_id);
  const showStatusPill = Boolean(branch && (isBusy || branch.status === "paused"));

  const startEditTitle = () => {
    if (!branch) return;
    setTitle(branch.title || "");
    setEditingTitle(true);
    requestAnimationFrame(() => {
      titleInputRef.current?.focus();
      titleInputRef.current?.select();
    });
  };

  const commitTitle = () => {
    setEditingTitle(false);
    if (!branch) return;
    const next = title.trim();
    if (next !== branch.title) {
      onPatchBranch(branch.id, { title: next });
    } else {
      setTitle(branch.title);
    }
  };

  const cancelTitle = () => {
    setEditingTitle(false);
    setTitle(branch?.title || "");
  };

  const overflowItems: ActionMenuItem[] = useMemo(() => {
    if (!branch) return [];
    const items: ActionMenuItem[] = [
      {
        label: t("Locate on Canvas"),
        icon: "crosshair",
        onClick: () => onLocateBranch(branch.id),
      },
      {
        label: t("Fork branch"),
        icon: "gitBranch",
        onClick: () => onForkBranch(branch.id),
      },
    ];
    if (branch.head_message_id) {
      items.push({
        label: t("Compact"),
        icon: "layers",
        onClick: () => onCompactBranch(branch.id),
      });
    }
    items.push({
      label: t("Usage & Cost"),
      icon: "chart",
      onClick: () => onOpenBranchUsage(branch.id),
    });
    if (branchActions && branchActions.length > 0) {
      items.push({ type: "separator" });
      for (const act of branchActions) {
        const label = mountLabel(act, t);
        items.push({
          label,
          icon: "bolt",
          onClick: () => onOpenBranchAction?.(act),
        });
      }
    }
    items.push({ type: "separator" });
    items.push({
      label: t("Delete branch"),
      icon: "trash",
      danger: true,
      disabled: occupied,
      onClick: () => onRequestDeleteBranch(branch),
    });
    return items;
  }, [
    branch,
    branchActions,
    occupied,
    t,
    onLocateBranch,
    onForkBranch,
    onCompactBranch,
    onOpenBranchUsage,
    onOpenBranchAction,
    onRequestDeleteBranch,
  ]);

  return (
    <header class="topbar-shell">
      <div class="topbar-row-main">
        <div class="topbar-left">
          <button
            type="button"
            class={`btn-icon ${sidebarCollapsed ? "" : "mobile-only"}`}
            title={t("Show branches")}
            aria-label={t("Show branches")}
            onClick={onOpenSidebar}
          >
            <Icon n="sidebar" s={16} />
          </button>

          {route === "branch" && branch ? (
            <>
              {editingTitle ? (
                <input
                  ref={titleInputRef}
                  class="title-input-edit"
                  placeholder={t("Untitled branch")}
                  value={title}
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onInput={(e) => setTitle(e.currentTarget.value)}
                  onBlur={commitTitle}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && !ime.isImeEnter(e)) e.currentTarget.blur();
                    else if (e.key === "Escape") {
                      e.preventDefault();
                      cancelTitle();
                    }
                  }}
                />
              ) : (
                <button
                  type="button"
                  class="title-display"
                  title={t("Rename branch")}
                  onClick={startEditTitle}
                >
                  <span class={`truncate ${!branch.title ? "muted" : ""}`}>
                    {branch.title || t("Untitled branch")}
                  </span>
                  <Icon n="pencil" s={12} cls="title-edit-icon" />
                </button>
              )}

              <div class="topbar-meta">
                {showStatusPill && (
                  <span class={`pill pill-${branch.status}`}>
                    {isBusy && <span class="pulse-dot" />}
                    {statusText(branch.status, locale)}
                  </span>
                )}
                {runningBranchCount > 1 && (
                  <span class="pill pill-running hide-mobile">
                    {runningBranchCount} {t("branches running")}
                  </span>
                )}
                {runnerNodeName && (
                  <span class="pill hide-mobile" title={t("Running on")}>
                    @{runnerNodeName}
                  </span>
                )}
                {hasHiddenError && (
                  <button
                    type="button"
                    class="pill pill-error err-reopen-pill"
                    onClick={onReopenError}
                  >
                    <Icon n="alert" s={12} />
                    <span>{t("Show error")}</span>
                  </button>
                )}
                {sseStatus === "reconnecting" && (
                  <span class="pill pill-paused">{t("reconnecting")}</span>
                )}
              </div>
            </>
          ) : route === "canvas" || route === "doc" ? (
            <>
              <nav class="canvas-breadcrumb" aria-label="Canvas path">
                <Icon n="network" s={14} cls="muted" />
                {canvasChain.length > 0 ? (
                  canvasChain.map((c, idx) => (
                    <span key={c.id} class="row gap-1" style="min-width:0">
                      {idx > 0 && <span class="muted">/</span>}
                      <button
                        type="button"
                        class={`canvas-crumb-btn truncate ${route === "canvas" && idx === canvasChain.length - 1 ? "is-current" : ""}`}
                        onClick={() => onSelectCanvas(c.id)}
                      >
                        {c.title || (zh ? "未命名画布" : "Untitled Canvas")}
                      </button>
                    </span>
                  ))
                ) : (
                  <span class="topbar-page-title">{t("Spatial Canvas")}</span>
                )}
                {route === "doc" && (
                  <span class="row gap-1" style="min-width:0">
                    <span class="muted">/</span>
                    <span class="canvas-crumb-btn is-current">{zh ? "文档" : "Doc"}</span>
                  </span>
                )}
              </nav>
            </>
          ) : route === "library" ? (
            <>
              <div class="topbar-page-title">
                <Icon n="bookOpen" s={15} cls="muted" />
                <span>{t("Skills & Files")}</span>
              </div>
              <div class="segmented topbar-seg" role="tablist" aria-label={t("Skills & Files")}>
                <button
                  type="button"
                  role="tab"
                  aria-selected={libraryTab === "skills"}
                  class={`seg-btn ${libraryTab === "skills" ? "active" : ""}`}
                  onClick={() => onSelectLibraryTab("skills")}
                >
                  <span>{t("Global Skills")}</span>
                  {skillsCount != null && <span class="tab-count mono">{skillsCount}</span>}
                </button>
                <button
                  type="button"
                  role="tab"
                  aria-selected={libraryTab === "vfs"}
                  class={`seg-btn ${libraryTab === "vfs" ? "active" : ""}`}
                  onClick={() => onSelectLibraryTab("vfs")}
                >
                  <span>{t("Workspace Files")}</span>
                </button>
              </div>
            </>
          ) : (
            <div class="topbar-page-title">
              <Icon n="chart" s={15} cls="muted" />
              <span>{t("Usage & Cost")}</span>
            </div>
          )}
        </div>

        <div class="topbar-right">
          {(route === "branch" || route === "canvas" || route === "doc") && (
            <div class="segmented topbar-view-toggle" role="tablist" aria-label={zh ? "视角切换" : "Workspace View"}>
              <button
                type="button"
                role="tab"
                aria-selected={route === "branch"}
                class={`seg-btn ${route === "branch" ? "active" : ""}`}
                onClick={() => onSwitchWorkspaceView("branch")}
              >
                <Icon n="chat" s={12} />
                <span>{zh ? "对话" : "Chat"}</span>
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={route === "canvas" || route === "doc"}
                class={`seg-btn ${route === "canvas" || route === "doc" ? "active" : ""}`}
                onClick={() => onSwitchWorkspaceView("canvas")}
              >
                <Icon n="network" s={12} />
                <span>{zh ? "画布" : "Canvas"}</span>
              </button>
            </div>
          )}

          {route === "branch" && branch && (
            <>
              <BranchExtensionsPopover
                branch={branch}
                extensions={extensions}
                onPatchBranch={onPatchBranch}
                onOpenSettings={onOpenExtensionsSettings}
              />
              <button
                type="button"
                class="btn-icon"
                title={zh ? "上下文透视 (查看模型实际可见的全部内容)" : "Context X-Ray (0% Black-Box)"}
                aria-label={zh ? "上下文透视" : "Context X-Ray"}
                onClick={onOpenContextXRay}
              >
                <Icon n="eye" s={15} />
              </button>
            </>
          )}

          {sidebarCollapsed && (
            <button
              type="button"
              class="btn-icon"
              title={`${t("Command Palette")} (⌘K)`}
              aria-label={t("Command Palette")}
              onClick={onOpenCommandPalette}
            >
              <Icon n="search" s={15} />
            </button>
          )}

          <button
            type="button"
            class={`btn-icon ${rightDrawerOpen ? "is-active-toggle" : ""}`}
            title={`${t("Toggle split panel")} (⌘.)`}
            aria-label={t("Toggle split panel")}
            aria-pressed={rightDrawerOpen}
            onClick={onToggleRightDrawer}
          >
            <Icon n="panelRight" s={15} />
          </button>

          {route === "branch" && branch && (
            <ActionMenu
              ariaLabel={t("Branch actions")}
              align="right"
              triggerClass="btn-icon"
              iconSize={15}
              items={overflowItems}
            />
          )}
        </div>
      </div>
    </header>
  );
}
