import { useNodeNames } from "./useNodeNames.ts";
import { useMemo } from "preact/hooks";
import { copyText } from "../api.ts";
import { resumeBranch, setBannerErr, showToast, useAppSelector } from "../appStore.ts";
import { CanvasView } from "../Canvas.tsx";
import { DocPageView } from "../DocPageView.tsx";
import { ExtFrame, SAFE_MODE } from "../ExtHost.tsx";
import { BrandMark, Icon } from "../Icons.tsx";
import { LibraryView } from "../LibraryView.tsx";
import { RightDrawer } from "../RightDrawer.tsx";
import { UsageView } from "../UsageView.tsx";
import { useShellControls } from "./context.ts";
import { ChatStage } from "./ChatStage.tsx";
import { TopBar } from "./TopBar.tsx";

export function WorkspaceStage() {
  const {
    locale, t, route, libraryTab, setLibraryTab, librarySkillHint, libraryVfsJumpPath,
    setLibraryVfsJumpPath, setSkillsCount, setLibraryDirty, usageBranchFilter, setUsageBranchFilter,
    setActiveExtMount, activeExtMount, rightDrawerOpen, setRightDrawerOpen, rightDrawerWidth, activeDocId,
    docReturnRoute, setXRay, canvasFocusTarget, sidebarCollapsed, setDismissedErrKey, errExpanded,
    setErrExpanded, guardNavigation, navigateRoute, handleChangeRightDrawerWidth, openSidebar,
    openModelsSettings, handleOpenBranch, handleCreateBranch, handleSelectCanvas, openDoc, openVfsPath,
    handleReferenceNode, handleLocateNodeOnCanvas, handleRequestDeleteNodeFromDrawer, resolvedTheme,
    activeBranch, branchErrKey, effectiveBannerErr, parsedErr
  } = useShellControls();
  const nodeNameById = useNodeNames();
  const models = useAppSelector(s => s.models);
  const activeId = useAppSelector(s => s.activeId);
  const bannerErr = useAppSelector(s => s.bannerErr);
  const activeCanvasId = useAppSelector(s => s.activeCanvasId);
  const branches = useAppSelector(s => s.branches);
  const extensions = useAppSelector(s => s.extensions);
  const canvases = useAppSelector(s => s.canvases);
  const availableModelsCount = useMemo(
    () => models.filter((m) => !m.archived_at && !m.provider_archived_at).length,
    [models]
  );

  const showWorkspace = Boolean(route !== "branch" || activeBranch);
  const drawerMode: "chat_companion" | "canvas_companion" =
    route === "branch" ? "canvas_companion" : "chat_companion";

  return (
    <main class="main">
      {activeExtMount && !SAFE_MODE ? (
        <div class="ext-panel-shell">
          <header class="ext-panel-head">
            <div class="row gap-2 truncate">
              <button
                type="button"
                class={`btn-icon ${sidebarCollapsed ? "" : "mobile-only"}`}
                aria-label={t("Show branches")}
                onClick={openSidebar}
              >
                <Icon n="sidebar" s={16} />
              </button>
              <Icon n="bolt" s={14} />
              <strong>{activeExtMount.label}</strong>
              <span class="mono xs muted">{activeExtMount.extId}</span>
            </div>
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => setActiveExtMount(null)}
            >
              {t("Back to workspace")}
            </button>
          </header>
          <ExtFrame
            key={activeExtMount.key}
            extId={activeExtMount.extId}
            contentHash={activeExtMount.contentHash}
            path={activeExtMount.path}
            branchId={activeId}
            theme={resolvedTheme}
            locale={locale}
            title={activeExtMount.label}
            onToast={showToast}
          />
        </div>
      ) : showWorkspace ? (
        <>
          <TopBar />

          {effectiveBannerErr && parsedErr && (
            <div class="status-banner" role="alert">
              <div class="status-banner-row">
                <div class="status-banner-main">
                  <Icon n="alert" s={14} />
                  <span class="status-banner-summary" title={effectiveBannerErr}>
                    {parsedErr.summary}
                  </span>
                </div>
                <div class="status-banner-actions">
                  {parsedErr.hasDetail && (
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      onClick={() => setErrExpanded((v) => !v)}
                    >
                      {errExpanded ? t("Hide details") : t("Details")}
                    </button>
                  )}
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    onClick={() => {
                      void copyText(effectiveBannerErr).then((ok) => {
                        if (ok) showToast(t("Copied error"), "ok");
                      });
                    }}
                  >
                    <Icon n="copy" s={11} />
                    <span>{t("Copy")}</span>
                  </button>
                  {activeBranch?.status === "paused" &&
                    activeBranch.last_error &&
                    !bannerErr && (
                      <button
                        type="button"
                        class="btn-primary btn-xs"
                        onClick={() => resumeBranch(activeBranch.id)}
                      >
                        <Icon n="play" s={11} />
                        <span>{t("Resume")}</span>
                      </button>
                    )}
                  <button
                    type="button"
                    class="btn-icon btn-xs"
                    aria-label={t("Dismiss")}
                    title={t("Dismiss")}
                    onClick={() => {
                      if (bannerErr) setBannerErr("");
                      else if (branchErrKey) setDismissedErrKey(branchErrKey);
                    }}
                  >
                    <Icon n="x" s={13} />
                  </button>
                </div>
              </div>
              {errExpanded && (
                <pre class="status-banner-detail">{effectiveBannerErr}</pre>
              )}
            </div>
          )}

          <div class="workspace-split">
            <div class="workspace-main">
              {route === "canvas" && (
                <CanvasView
                  canvasId={activeCanvasId}
                  branches={branches}
                  extensions={extensions}
                  activeBranch={activeBranch}
                  onCreateBranch={handleCreateBranch}
                  onReferenceEntry={activeBranch ? entry => {
                    if (entry.entry_id) handleReferenceNode({ id: entry.entry_id, title: entry.name, kind: entry.entry_type });
                  } : undefined}
                  theme={resolvedTheme}
                  focusTarget={canvasFocusTarget}
                  onEnterCanvas={handleSelectCanvas}
                  onOpenBranchChat={handleOpenBranch}
                  onOpenDoc={openDoc}
                  onToast={showToast}
                />
              )}

              {route === "doc" && activeDocId && (
                <DocPageView
                  key={activeDocId}
                  docId={activeDocId}
                  onBackToCanvas={() => navigateRoute(docReturnRoute.current)}
                  onReferenceBlock={(blk) => {
                    handleReferenceNode({
                      id: blk.id,
                      title: blk.title || blk.kind,
                      kind: blk.kind,
                    });
                    if (activeBranch) handleOpenBranch(activeBranch.id);
                  }}
                  onToast={showToast}
                />
              )}

              {route === "library" && (
                <LibraryView
                  tab={libraryTab}
                  selectedSkillHint={librarySkillHint}
                  onOpenDoc={openDoc}
                  onOpenCanvas={handleSelectCanvas}
                  vfsJumpPath={libraryVfsJumpPath}
                  onSkillsCountChange={setSkillsCount}
                  onOpenVfsPath={(p) => {
                    guardNavigation(() => {
                      setLibraryVfsJumpPath(p);
                      setLibraryTab("vfs");
                    });
                  }}
                  onVfsJumpHandled={() => setLibraryVfsJumpPath(null)}
                  onDirtyChange={setLibraryDirty}
                  onToast={showToast}
                />
              )}

              {route === "usage" && (
                <UsageView
                  models={models}
                  branches={branches}
                  nodeNameById={nodeNameById}
                  branchFilter={usageBranchFilter}
                  onChangeBranchFilter={setUsageBranchFilter}
                  onInspectRun={(branchId, runId) => setXRay({ branchId, runId })}
                  onOpenBranch={handleOpenBranch}
                />
              )}

              {route === "branch" && activeBranch && <ChatStage isDrawer={false} />}
            </div>

            {rightDrawerOpen && (
              <RightDrawer
                mode={drawerMode}
                width={rightDrawerWidth}
                theme={resolvedTheme}
                activeBranch={activeBranch}
                directoryPath={canvases.find((c) => c.id === activeCanvasId)?.path || "/"}
                onChangeWidth={handleChangeRightDrawerWidth}
                onClose={() => {
                  setRightDrawerOpen(false);
                  try {
                    localStorage.removeItem("mygo_right_drawer_open");
                  } catch {}
                }}
                onOpenCanvas={() => navigateRoute("canvas")}
                onOpenChat={() => {
                  if (activeBranch) handleOpenBranch(activeBranch.id);
                }}
                onCreateBranch={() => void handleCreateBranch()}
                onReferenceNode={handleReferenceNode}
                onOpenVfsPath={openVfsPath}
                onOpenDoc={openDoc}
                onLocateNode={handleLocateNodeOnCanvas}
                onDeleteNode={handleRequestDeleteNodeFromDrawer}
                chatContent={
                  drawerMode === "chat_companion" && activeBranch
                    ? <ChatStage isDrawer />
                    : undefined
                }
              />
            )}
          </div>
        </>
      ) : (
        <div class="welcome">
          <button
            type="button"
            class={`btn-icon welcome-menu ${sidebarCollapsed ? "" : "mobile-only"}`}
            aria-label={t("Show branches")}
            onClick={openSidebar}
          >
            <Icon n="sidebar" s={16} />
          </button>
          <div class="welcome-card">
            <div class="brand">
              <BrandMark size={26} />
              <span class="brand-name">MyGo</span>
            </div>
            {availableModelsCount === 0 ? (
              <>
                <p class="muted">
                  {t(
                    "No available models configured yet — open Settings to add a provider and model."
                  )}
                </p>
                <div class="row gap-2">
                  <button
                    type="button"
                    class="btn-primary"
                    onClick={openModelsSettings}
                  >
                    <Icon n="sliders" s={14} />
                    <span>{t("Configure first model")}</span>
                  </button>
                  <button
                    type="button"
                    class="btn-ghost"
                    onClick={() => navigateRoute("canvas")}
                  >
                    <Icon n="network" s={14} />
                    <span>{t("Open Canvas")}</span>
                  </button>
                </div>
              </>
            ) : (
              <>
                <p class="muted">
                  {t(
                    "Select a branch from the sidebar, create a new one, or explore the global canvas."
                  )}
                </p>
                <div class="row gap-2">
                  <button
                    type="button"
                    class="btn-primary"
                    onClick={() => void handleCreateBranch()}
                  >
                    <Icon n="plus" s={14} />
                    <span>{t("New Chat")}</span>
                  </button>
                  <button
                    type="button"
                    class="btn-ghost"
                    onClick={() => navigateRoute("canvas")}
                  >
                    <Icon n="network" s={14} />
                    <span>{t("Spatial Canvas")}</span>
                  </button>
                </div>
              </>
            )}
          </div>
        </div>
      )}
    </main>
  );
}
