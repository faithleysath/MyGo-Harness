import {
  selectHostCluster,
  dismissRestartOverlay,
  loadCatalog,
  selectBranch,
  showToast,
  useAppSelector,
} from "../appStore.ts";
import { useMemo } from "preact/hooks";
import { PROXIED_NODE_ID, nodeWebuiUrl } from "../api.ts";
import { ChangelogModal } from "../ChangelogModal.tsx";
import { CommandPalette } from "../CommandPalette.tsx";
import type { CommandPaletteAction } from "../CommandPalette.tsx";
import { ContextXRayModal } from "../ContextXRay.tsx";
import { ExtFrame, SAFE_MODE } from "../ExtHost.tsx";
import { Icon } from "../Icons.tsx";
import { Settings } from "../Settings.tsx";
import { ConfirmDialog, Lightbox, ModalDialog } from "../ui.tsx";
import { mountLabel } from "./mountLabel.ts";
import { useShellControls } from "./context.ts";

export function GlobalModals() {
  const {
    themePref, setThemePrefState, localePref, setLocalePrefState, locale, t, setActionModalMount,
    actionModalMount, paletteOpen, setPaletteOpen, xray, setXRay, setHighlightItem, embedLightbox,
    setEmbedLightbox, settingsState, changelogOpen, setChangelogOpen, confirmState, setConfirmState,
    guardNavigation, navigateRoute, cycleTheme, toggleRightDrawer, openSettings, closeSettings, openLibrary,
    handleOpenBranch, handleCreateBranch, handleOpenEntry, openDoc, openVfsPath, handleClusterChanged,
    handleSignOut, resolvedTheme
  } = useShellControls();
  const branches = useAppSelector(s => s.branches);
  const activeId = useAppSelector(s => s.activeId);
  const providers = useAppSelector(s => s.providers);
  const models = useAppSelector(s => s.models);
  const extensions = useAppSelector(s => s.extensions);
  const clusterStatus = useAppSelector(s => s.clusterStatus);
  const hostClusterStatus = useAppSelector(selectHostCluster);
  const mcpRefreshNonce = useAppSelector(s => s.mcpRefreshNonce);
  const systemInfo = useAppSelector(s => s.systemInfo);
  const updateCheck = useAppSelector(s => s.updateCheck);
  const updateChecking = useAppSelector(s => s.updateChecking);
  const updateCheckErr = useAppSelector(s => s.updateCheckErr);
  const restartState = useAppSelector(s => s.restartState);
  const restartTargetVersion = useAppSelector(s => s.restartTargetVersion);
  const paletteActions = useMemo<CommandPaletteAction[]>(
    () => [
      {
        id: "new-chat",
        label: t("New Chat"),
        icon: "plus",
        shortcut: "⌥N",
        keywords: "new chat branch conversation create",
        onRun: () => guardNavigation(() => void handleCreateBranch()),
      },
      {
        id: "go-canvas",
        label: t("Spatial Canvas"),
        icon: "network",
        shortcut: "⌘1",
        keywords: "canvas graph board nodes",
        onRun: () => navigateRoute("canvas"),
      },
      {
        id: "go-library",
        label: t("Skills & Files"),
        icon: "bookOpen",
        shortcut: "⌘2",
        keywords: "skills vfs files library",
        onRun: () => navigateRoute("library"),
      },
      {
        id: "go-usage",
        label: t("Usage & Cost"),
        icon: "chart",
        shortcut: "⌘3",
        keywords: "usage cost tokens telemetry billing",
        onRun: () => navigateRoute("usage"),
      },
      {
        id: "toggle-drawer",
        label: t("Toggle split panel"),
        icon: "panelRight",
        shortcut: "⌘.",
        keywords: "split drawer companion panel",
        onRun: toggleRightDrawer,
      },
      {
        id: "open-settings",
        label: t("Settings"),
        icon: "settings",
        shortcut: "⌘,",
        keywords: "settings models providers mcp cluster preferences",
        onRun: () => openSettings("models"),
      },
      {
        id: "cycle-theme",
        label: t("Switch appearance theme"),
        icon: themePref === "dark" ? "moon" : themePref === "light" ? "sun" : "monitor",
        keywords: "theme dark light system appearance",
        onRun: cycleTheme,
      },
    ],
    [
      t,
      themePref,
      guardNavigation,
      handleCreateBranch,
      navigateRoute,
      toggleRightDrawer,
      openSettings,
      cycleTheme,
    ]
  );

  return (<>
    <CommandPalette
      open={paletteOpen}
      branches={branches}
      activeBranchId={activeId}
      actions={paletteActions}
      onSelectBranch={handleOpenBranch}
      onOpenDoc={openDoc}
      onOpenVfsPath={openVfsPath}
      onOpenSkill={(name) => openLibrary("skills", name)}
      onClose={() => setPaletteOpen(false)}
    />

    <Settings
      open={settingsState.open}
      providers={providers}
      models={models}
      extensions={extensions}
      clusterStatus={clusterStatus}
      hostClusterStatus={hostClusterStatus}
      mcpRefreshNonce={mcpRefreshNonce}
      themePref={themePref}
      localePref={localePref}
      systemInfo={systemInfo}
      updateCheck={updateCheck}
      updateChecking={updateChecking}
      updateCheckErr={updateCheckErr}
      initialTab={settingsState.tab}
      onOpenChangelog={() => setChangelogOpen(true)}
      onSetThemePref={setThemePrefState}
      onSetLocalePref={setLocalePrefState}
      onRefreshCatalog={loadCatalog}
      onClusterChanged={handleClusterChanged}
      onToast={showToast}
      onSignOut={handleSignOut}
      onClose={closeSettings}
    />
    <ChangelogModal
      open={changelogOpen}
      updateCheck={updateCheck}
      onClose={() => setChangelogOpen(false)}
    />
    <ModalDialog
      open={Boolean(actionModalMount) && !SAFE_MODE}
      onClose={() => setActionModalMount(null)}
      ariaLabel={
        mountLabel(actionModalMount, t)
      }
      className="modal modal-compact ext-action-modal"
    >
      <div class="modal-head">
        <div class="row gap-1">
          <Icon n="bolt" s={14} />
          <span class="modal-title">
            {mountLabel(actionModalMount, t)}
          </span>
        </div>
        <button
          type="button"
          class="btn-icon btn-xs"
          aria-label={t("Close")}
          onClick={() => setActionModalMount(null)}
        >
          <Icon n="x" s={14} />
        </button>
      </div>
      <div class="modal-body ext-action-modal-body">
        {actionModalMount && (
          <ExtFrame
            key={`${actionModalMount.key}:${activeId || ""}`}
            extId={actionModalMount.extId}
            contentHash={actionModalMount.contentHash}
            path={actionModalMount.path}
            branchId={activeId}
            theme={resolvedTheme}
            locale={locale}
            autoHeight
            title={actionModalMount.label}
            onClose={() => setActionModalMount(null)}
            onToast={showToast}
          />
        )}
      </div>
    </ModalDialog>
    <ModalDialog
      open={restartState !== "idle"}
      onClose={() => {
        if (restartState === "reauth") dismissRestartOverlay();
      }}
      ariaLabel={t("Restarting service")}
      className="modal modal-compact"
      closeOnBackdrop={false}
    >
      <div class="modal-head">
        <span class="modal-title">
          {restartState === "reauth"
            ? t("Service restarted")
            : t("Restarting service")}
        </span>
      </div>
      <div class="modal-body no-scrollbar">
        {restartState === "restarting" ? (
          <div class="tab-stack">
            <div class="thinking-row" style="padding:0">
              <span class="dots" aria-hidden="true">
                <i />
                <i />
                <i />
              </span>
              <span>
                {restartTargetVersion
                  ? `${t("Updating to")} ${restartTargetVersion}…`
                  : t("Waiting for MyGo Harness to come back…")}
              </span>
            </div>
            <p class="muted small" style="margin:0">
              {t("This page will reconnect automatically once the service is ready.")}
            </p>
          </div>
        ) : PROXIED_NODE_ID ? (
          <div class="tab-stack">
            <p class="small" style="margin:0">
              {t(
                "Remote node did not reconnect in time. Check the node or switch back to your local node."
              )}
            </p>
            <div class="row gap-1">
              <button
                type="button"
                class="btn-primary btn-sm"
                onClick={() => location.reload()}
              >
                {t("Retry")}
              </button>
              <a class="btn-ghost btn-sm" href={nodeWebuiUrl(null)}>
                {t("Back to local")}
              </a>
            </div>
          </div>
        ) : (
          <div class="tab-stack">
            <p class="small" style="margin:0">
              {t(
                "The service restarted with a new session token. Run mygo webui (or open WebUI from the tray) to sign in automatically, or enter the new token manually."
              )}
            </p>
            <div class="row gap-1">
              <button
                type="button"
                class="btn-primary btn-sm"
                onClick={dismissRestartOverlay}
              >
                {t("Sign in again")}
              </button>
            </div>
          </div>
        )}
      </div>
    </ModalDialog>
    <ConfirmDialog
      open={Boolean(confirmState)}
      title={confirmState?.title || ""}
      description={confirmState?.description}
      confirmLabel={confirmState?.confirmLabel || t("Delete")}
      danger={confirmState?.danger ?? true}
      onConfirm={() => confirmState?.onConfirm()}
      onCancel={() => setConfirmState(null)}
    />
    {xray && (
      <ContextXRayModal
        {...xray}
        onOpenBlock={(id) => { setXRay(null); handleOpenEntry(id); }}
        onJumpToItem={(itemId) => {
          setXRay(null);
          navigateRoute("branch", () => {
            selectBranch(xray.branchId);
            setHighlightItem({ id: itemId, nonce: Date.now() });
          });
        }}
        onClose={() => setXRay(null)}
      />
    )}
    <Lightbox directSrc={embedLightbox} onClose={() => setEmbedLightbox(null)} />
  </>);
}
