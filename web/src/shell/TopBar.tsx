import { useNodeNames } from "./useNodeNames.ts";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { patchBranch, useAppSelector } from "../app/appStore.ts";
import { statusText, useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import { ActionMenu, useImeGuard } from "../ui/ui.tsx";
import type { ActionMenuItem } from "../ui/ui.tsx";
import { useShellControls } from "./context.ts";
export function TopBar() {
  const {
    route, libraryTab, setLibraryTab, skillsCount, setPaletteOpen, rightDrawerOpen,
    openLiveXRay: onOpenContextXRay, sidebarCollapsed, setDismissedErrKey, guardNavigation, navigateRoute, toggleRightDrawer: onToggleRightDrawer,
    openSidebar: onOpenSidebar, openUsageForBranch: onOpenBranchUsage, handleOpenBranch, handleCreateBranch, handleForkBranch: onForkBranch,
    handleSelectCanvas, canvasChain, handleRequestDeleteBranch: onRequestDeleteBranch, handleLocateBranchOnCanvas: onLocateBranch,
    activeBranch, runningBranchCount, branchErrKey,
    branchErrVisible
  } = useShellControls();
  const nodeNameById = useNodeNames();
  const sseStatus = useAppSelector(s => s.sseStatus);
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
    items.push({
      label: t("Usage & Cost"),
      icon: "chart",
      onClick: () => onOpenBranchUsage(branch.id),
    });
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
    occupied,
    t,
    onLocateBranch,
    onForkBranch,
    onOpenBranchUsage,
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
              <button
                type="button"
                class="btn-icon"
                title={zh ? "预览当前上下文" : "Preview current context"}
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
