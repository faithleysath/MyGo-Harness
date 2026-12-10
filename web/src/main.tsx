import type { TargetedSubmitEvent } from "preact";
import { render } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  PROXIED_NODE_ID,
  apiFetch,
  consumeHashToken,
  copyText,
  errorMessage,
  getContextPreview,
  nodeWebuiUrl,
  scopedStorageKey,
  setToken,
} from "./api.ts";
import {
  EMPTY_ITEMS,
  bumpGraphRefresh,
  createBranch as storeCreateBranch,
  createCanvas as storeCreateCanvas,
  deleteBranch,
  deleteCanvas as storeDeleteCanvas,
  dismissRestartOverlay,
  initAuth,
  killTask,
  loadCatalog,
  loadMore,
  onAttachNodeRef,
  onChangeRunNode,
  onChangeText,
  onRemoveAttachment,
  onRemoveNodeRef,
  onSubmitComposer,
  onToggleTasksOpen,
  onUploadFiles,
  patchBranch,
  pauseBranch,
  refreshClusterBadge,
  renameCanvas as storeRenameCanvas,
  resumeBranch,
  selectBranch,
  selectCanvas as storeSelectCanvas,
  setAuthed,
  setBannerErr,
  setStoreLocale,
  showToast,
  signOut,
  syncGlobal,
  useAppState,
  withdrawActiveMsg,
} from "./appStore.ts";
import type { CreateBranchOpts } from "./appStore.ts";
import { ArtifactWorkbench } from "./ArtifactWorkbench.tsx";
import { CanvasView } from "./Canvas.tsx";
import { ChangelogModal } from "./ChangelogModal.tsx";
import { CommandPalette } from "./CommandPalette.tsx";
import type { CommandPaletteAction } from "./CommandPalette.tsx";
import { Composer } from "./Composer.tsx";
import type { ClusterNodeOption } from "./Composer.tsx";
import { ContextXRayModal } from "./ContextXRay.tsx";
import { DocPageView } from "./DocPageView.tsx";
import { ExtFrame, SAFE_MODE, safeModeUrl } from "./ExtHost.tsx";
import {
  I18nContext,
  getTranslator,
  readLocalePref,
  resolveLocale,
  saveLocalePref,
  statusText,
  useI18n,
} from "./i18n.ts";
import type { LocalePref } from "./i18n.ts";
import { BrandMark, Icon } from "./Icons.tsx";
import { LibraryView } from "./LibraryView.tsx";
import { MarkdownActionsContext } from "./markdown.tsx";
import { RIGHT_DRAWER_DEFAULT_WIDTH, RightDrawer, clampRightDrawerWidth } from "./RightDrawer.tsx";
import { Settings } from "./Settings.tsx";
import type { SettingsTabId } from "./Settings.tsx";
import { SIDEBAR_DEFAULT_WIDTH, Sidebar, clampSidebarWidth } from "./Sidebar.tsx";
import type { SidebarExtMount } from "./Sidebar.tsx";
import { emptyComposer } from "./state.ts";
import { Timeline } from "./Timeline.tsx";
import type {
  BlockDetailResp,
  BlockView,
  BranchExtensionEntry,
  BranchInfo,
  CanvasTreeItem,
  ClusterStatus,
  ComposerNodeRef,
  ContextItem,
  ContextPreviewResp,
  ExtensionSummary,
  SseStatus,
  ThemePref,
  WorkspaceRoute,
} from "./types.ts";
import {
  ActionMenu,
  ConfirmDialog,
  Lightbox,
  ModalDialog,
  Spinner,
  ToastHost,
  parseErrorSummary,
  useImeGuard,
} from "./ui.tsx";
import type { ActionMenuItem } from "./ui.tsx";
import { UsageView } from "./UsageView.tsx";

consumeHashToken();

function readThemePref(): ThemePref {
  try {
    const v = localStorage.getItem("mygo_theme");
    if (v === "light" || v === "dark") return v;
  } catch {}
  return "system";
}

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

function resolveTheme(pref: ThemePref): "light" | "dark" {
  if (pref === "light" || pref === "dark") return pref;
  return matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
}

interface PendingConfirm {
  title: string;
  description?: string;
  confirmLabel: string;
  danger?: boolean;
  onConfirm: () => Promise<void> | void;
}

function TokenGate({
  themePref,
  localePref,
  onCycleTheme,
  onCycleLocale,
  onSuccess,
}: {
  themePref: ThemePref;
  localePref: LocalePref;
  onCycleTheme: () => void;
  onCycleLocale: () => void;
  onSuccess: () => void;
}) {
  const { locale, t } = useI18n();
  const [value, setValue] = useState("");
  const [show, setShow] = useState(false);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");

  const themeIcon = themePref === "system" ? "monitor" : themePref === "dark" ? "moon" : "sun";
  const themeLabel =
    themePref === "system" ? t("System") : themePref === "dark" ? t("Dark") : t("Light");
  const langLabel = localePref === "auto" ? t("Auto") : locale === "zh" ? "中文" : "EN";

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const token = value.trim();
    if (!token) return;
    setBusy(true);
    setErr("");
    try {
      await apiFetch<ClusterStatus>("/cluster", { token, scope: "host" });
      setToken(token);
      if (!PROXIED_NODE_ID) {
        try {
          const ret = sessionStorage.getItem("mygo_return_to");
          if (ret && ret.startsWith("/nodes/")) {
            sessionStorage.removeItem("mygo_return_to");
            location.replace(ret);
            return;
          }
        } catch {}
      }
      onSuccess();
    } catch (ex) {
      setErr(errorMessage(ex) || t("Invalid Bearer token"));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div class="gate-wrap">
      <div class="gate-tools">
        <button type="button" class="btn-ghost btn-xs" onClick={onCycleLocale} title={t("Language")}>
          <Icon n="globe" s={13} />
          <span>{langLabel}</span>
        </button>
        <button type="button" class="btn-ghost btn-xs" onClick={onCycleTheme} title={themeLabel}>
          <Icon n={themeIcon} s={13} />
          <span>{themeLabel}</span>
        </button>
      </div>
      <form class="gate-card" onSubmit={submit}>
        <div class="brand">
          <BrandMark size={24} />
          <span class="brand-name">MyGo</span>
        </div>
        <p class="muted">{t("Enter the daemon TCP Bearer token to connect.")}</p>
        {err && <div class="err-inline" role="alert">{err}</div>}
        <div class="token-input-wrap">
          {show ? (
            <input
              key="tok"
              type="text"
              placeholder={t("Bearer token")}
              autoFocus
              value={value}
              onInput={(e) => setValue(e.currentTarget.value)}
            />
          ) : (
            <input
              key="tok"
              type="password"
              autocomplete="current-password"
              placeholder={t("Bearer token")}
              autoFocus
              value={value}
              onInput={(e) => setValue(e.currentTarget.value)}
            />
          )}
          <button
            type="button"
            class="btn-icon"
            title={show ? t("Hide token") : t("Show token")}
            aria-label={show ? t("Hide token") : t("Show token")}
            onClick={() => setShow((v) => !v)}
          >
            <Icon n={show ? "eyeOff" : "eye"} />
          </button>
        </div>
        <button type="submit" class="btn-primary" disabled={busy || !value.trim()}>
          {busy && <Spinner size={13} />}
          <span>{busy ? t("Verifying…") : t("Connect")}</span>
        </button>
        <div class="muted small">
          {t("Run")} <code class="md-inline-code">mygo service status</code>{" "}
          {t("on the host to view the token.")}
        </div>
      </form>
    </div>
  );
}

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

  const toggleExt = (ext: ExtensionSummary) => {
    const base = localEntries ?? branch.extensions ?? [];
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
    onPatchBranch(branch.id, { extensions: filtered });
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

function TopBar({
  route,
  branch,
  canvasChain,
  runningBranchCount,
  runnerNodeName,
  sseStatus,
  sidebarCollapsed,
  rightDrawerOpen,
  libraryTab,
  skillsCount,
  extensions,
  branchActions,
  hasHiddenError,
  onReopenError,
  onSelectLibraryTab,
  onSelectCanvas,
  onSwitchWorkspaceView,
  onOpenContextXRay,
  onOpenExtensionsSettings,
  onOpenBranchAction,
  onOpenSidebar,
  onToggleRightDrawer,
  onOpenCommandPalette,
  onPatchBranch,
  onLocateBranch,
  onForkBranch,
  onCompactBranch,
  onOpenBranchUsage,
  onRequestDeleteBranch,
}: {
  route: WorkspaceRoute;
  branch: BranchInfo | null;
  canvasChain: CanvasTreeItem[];
  runningBranchCount: number;
  runnerNodeName: string | null;
  sseStatus: SseStatus;
  sidebarCollapsed: boolean;
  rightDrawerOpen: boolean;
  libraryTab: "skills" | "vfs";
  skillsCount: number | null;
  extensions: ExtensionSummary[];
  branchActions?: SidebarExtMount[];
  hasHiddenError: boolean;
  onReopenError: () => void;
  onSelectLibraryTab: (tab: "skills" | "vfs") => void;
  onSelectCanvas: (canvasId: string) => void;
  onSwitchWorkspaceView: (view: "branch" | "canvas") => void;
  onOpenContextXRay: () => void;
  onOpenExtensionsSettings: () => void;
  onOpenBranchAction?: (mount: SidebarExtMount) => void;
  onOpenSidebar: () => void;
  onToggleRightDrawer: () => void;
  onOpenCommandPalette: () => void;
  onPatchBranch: (
    bid: string,
    patch: Partial<
      Pick<BranchInfo, "title" | "model_id" | "reasoning_effort" | "cache_ttl" | "head_commit_id" | "extensions">
    >
  ) => void;
  onLocateBranch: (bid: string) => void;
  onForkBranch: (bid: string) => void;
  onCompactBranch: (bid: string) => void;
  onOpenBranchUsage: (bid: string) => void;
  onRequestDeleteBranch: (branch: BranchInfo) => void;
}) {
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
    if (branch.head_commit_id) {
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
        const label = act.label === "Migrate Node" ? t("Migrate Node") : act.label;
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

function App() {
  const store = useAppState();
  const [themePref, setThemePrefState] = useState<ThemePref>(readThemePref);
  const [localePref, setLocalePrefState] = useState<LocalePref>(readLocalePref);
  const locale = useMemo(() => resolveLocale(localePref), [localePref]);
  const t = getTranslator(locale);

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

  const [activeExtMount, setActiveExtMount] = useState<SidebarExtMount | null>(null);
  const [actionModalMount, setActionModalMount] = useState<SidebarExtMount | null>(null);
  const [sidebarOpen, setSidebarOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [sidebarWidth, setSidebarWidth] = useState<number>(readSidebarWidth);
  const [rightDrawerOpen, setRightDrawerOpen] = useState<boolean>(readRightDrawerOpen);
  const [rightDrawerWidth, setRightDrawerWidth] = useState<number>(readRightDrawerWidth);
  const [drawerWorkbenchNodeId, setDrawerWorkbenchNodeId] = useState<string | null>(null);
  const [activeDocId, setActiveDocId] = useState<string | null>(null);
  const [contextXRayOpen, setContextXRayOpen] = useState(false);
  const [contextPreview, setContextPreview] = useState<ContextPreviewResp | null>(null);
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

  useEffect(() => {
    initAuth();
  }, []);

  useEffect(() => {
    const apply = () => {
      const resolved = resolveTheme(themePref);
      document.documentElement.dataset.theme = resolved === "dark" ? "dark" : "";
      const meta = document.querySelector<HTMLMetaElement>('meta[name="color-scheme"]');
      if (meta) {
        meta.content = themePref === "system" ? "light dark" : themePref;
      }
    };
    apply();
    try {
      if (themePref === "system") localStorage.removeItem("mygo_theme");
      else localStorage.setItem("mygo_theme", themePref);
    } catch {}
    const onStorage = (e: StorageEvent) => {
      if (e.key === "mygo_theme") {
        setThemePrefState(readThemePref());
      }
    };
    window.addEventListener("storage", onStorage);
    if (themePref !== "system") {
      return () => window.removeEventListener("storage", onStorage);
    }
    const mq = matchMedia("(prefers-color-scheme: dark)");
    mq.addEventListener("change", apply);
    return () => {
      window.removeEventListener("storage", onStorage);
      mq.removeEventListener("change", apply);
    };
  }, [themePref]);

  useEffect(() => {
    saveLocalePref(localePref);
    setStoreLocale(locale);
    document.documentElement.lang = locale === "zh" ? "zh-CN" : "en";
  }, [localePref, locale]);

  const cycleTheme = useCallback(() => {
    setThemePrefState((cur) => (cur === "system" ? "light" : cur === "light" ? "dark" : "system"));
  }, []);

  const cycleLocale = useCallback(() => {
    setLocalePrefState((cur) => (cur === "auto" ? "zh" : cur === "zh" ? "en" : "auto"));
  }, []);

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

  const handleForkFromItem = useCallback(
    (itemId: string) => {
      const bid = store.activeId;
      if (!bid) return;
      void apiFetch<ContextItem[] | { items?: ContextItem[] }>(
        `/branches/${encodeURIComponent(bid)}/context`
      )
        .then((res) => {
          const list = Array.isArray(res) ? res : res?.items || [];
          const match = list.find((it) => it.item_id === itemId && it.commit_id);
          if (!match?.commit_id) {
            showToast(t("Unable to locate commit for this turn"), "danger");
            return;
          }
          return handleCreateBranch({
            from_branch_id: bid,
            head_commit_id: match.commit_id,
          }).then((br) => {
            if (br) showToast(t("Forked from this turn"), "ok");
          });
        })
        .catch((e) => showToast(errorMessage(e), "danger"));
    },
    [store.activeId, handleCreateBranch, t]
  );

  const handlePinToCanvas = useCallback(
    (msgText: string) => {
      const title = extractPinTitle(msgText, locale === "zh" ? "文档" : "Doc");
      void apiFetch("/blocks", {
        method: "POST",
        body: {
          kind: "doc",
          title,
          ...(store.activeCanvasId ? { parent_id: store.activeCanvasId } : {}),
          markdown: msgText,
        },
      })
        .then(() => {
          bumpGraphRefresh();
          showToast(t("Pinned to Canvas"), "ok");
        })
        .catch((e) => showToast(errorMessage(e), "danger"));
    },
    [store.activeCanvasId, locale, t]
  );

  const handleSelectCanvas = useCallback(
    (canvasId: string, openCanvasView = true) => {
      storeSelectCanvas(canvasId);
      if (openCanvasView) {
        navigateRoute("canvas");
      }
    },
    [navigateRoute]
  );

  const handleCreateCanvas = useCallback(
    (parentId?: string | null) => {
      const defaultTitle = locale === "zh" ? "新建画布" : "New Canvas";
      void storeCreateCanvas(defaultTitle, parentId).then((created) => {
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
            ? "这会删除该画布及其包含的文档和子块。此操作不可撤销。"
            : "This permanently deletes this canvas and its nested blocks.",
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
        void handleCreateBranch({ canvas_id: canvasId });
      });
    },
    [guardNavigation, handleCreateBranch]
  );

  const handleOpenBlockFromMarkdown = useCallback(
    (blockId: string) => {
      void apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(blockId)}`)
        .then((res) => {
          const blk = res.block;
          if (blk.kind === "artifact") {
            setDrawerWorkbenchNodeId(blk.id);
          } else if (blk.kind === "doc") {
            if (blk.parent_id && store.canvases.some((c) => c.id === blk.parent_id)) {
              storeSelectCanvas(blk.parent_id);
            }
            setActiveDocId(blk.id);
            navigateRoute("doc");
          } else if (blk.kind === "canvas") {
            handleSelectCanvas(blk.id, true);
          } else {
            if (blk.parent_id && store.canvases.some((c) => c.id === blk.parent_id)) {
              storeSelectCanvas(blk.parent_id);
            }
            navigateRoute("canvas", () => {
              setCanvasFocusTarget({ id: blk.id, kind: "node", nonce: Date.now() });
            });
          }
        })
        .catch((e) => showToast(errorMessage(e), "danger"));
    },
    [store.canvases, handleSelectCanvas, navigateRoute]
  );

  const markdownActions = useMemo(
    () => ({
      onOpenBlock: handleOpenBlockFromMarkdown,
      onOpenCanvas: (cid: string) => handleSelectCanvas(cid, true),
      onLightbox: (url: string, alt?: string) => setEmbedLightbox({ url, alt }),
    }),
    [handleOpenBlockFromMarkdown, handleSelectCanvas]
  );

  const canvasChain = useMemo<CanvasTreeItem[]>(() => {
    if (!store.activeCanvasId) return [];
    const byId = new Map(store.canvases.map((c) => [c.id, c]));
    const chain: CanvasTreeItem[] = [];
    const seen = new Set<string>();
    let cur = byId.get(store.activeCanvasId);
    while (cur && !seen.has(cur.id)) {
      seen.add(cur.id);
      chain.unshift(cur);
      cur = cur.parent_id ? byId.get(cur.parent_id) : undefined;
    }
    return chain;
  }, [store.canvases, store.activeCanvasId]);

  const handleReferenceNode = useCallback(
    (node: ComposerNodeRef) => {
      const bid = store.activeId;
      if (!bid) return;
      onAttachNodeRef(bid, node);
      showToast(t("Referenced in chat"), "ok");
    },
    [store.activeId, t]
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
      void apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(nodeId)}`)
        .then((res) => {
          const blk = res.block;
          if (blk.kind === "canvas") {
            storeSelectCanvas(blk.id);
          } else if (blk.parent_id && store.canvases.some((c) => c.id === blk.parent_id)) {
            storeSelectCanvas(blk.parent_id);
          }
          navigateRoute("canvas", () => {
            setCanvasFocusTarget({ id: nodeId, kind: "node", nonce: Date.now() });
          });
        })
        .catch(() => {
          navigateRoute("canvas", () => {
            setCanvasFocusTarget({ id: nodeId, kind: "node", nonce: Date.now() });
          });
        });
    },
    [store.canvases, navigateRoute]
  );

  const handleLocateCommitOnCanvas = useCallback(
    (cardId: string, canvasId?: string | null) => {
      const curBranchCanvas = store.branches.find((b) => b.id === store.activeId)?.canvas_id || null;
      const targetCanvas = canvasId || curBranchCanvas;
      if (targetCanvas && store.canvases.some((c) => c.id === targetCanvas)) {
        storeSelectCanvas(targetCanvas);
      }
      navigateRoute("canvas", () => {
        setCanvasFocusTarget({ id: cardId, kind: "card", nonce: Date.now() });
      });
    },
    [navigateRoute, store.canvases, store.branches, store.activeId]
  );

  const handleRequestDeleteNodeFromDrawer = useCallback(
    (node: BlockView) => {
      setConfirmState({
        title: `${t("Delete")} "${node.title || node.kind}"?`,
        description: t(
          "This permanently deletes the canvas node and its linked comments from the workspace."
        ),
        confirmLabel: t("Delete permanently"),
        danger: true,
        onConfirm: async () => {
          try {
            await apiFetch(`/blocks/${encodeURIComponent(node.id)}`, { method: "DELETE" });
            bumpGraphRefresh();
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
      void apiFetch(`/branches/${encodeURIComponent(bid)}/compact`, {
        method: "POST",
        body: { keep_recent_turns: 1 },
      })
        .then(() => {
          bumpGraphRefresh();
          showToast(locale === "zh" ? "已创建压缩检查点" : "Compaction checkpoint created", "ok");
        })
        .catch((e) => showToast(errorMessage(e), "danger"));
    },
    [locale]
  );

  const handleClusterChanged = useCallback(() => {
    void refreshClusterBadge();
    void loadCatalog().catch(() => {});
    syncGlobal();
  }, []);

  const handleSignOut = useCallback(() => {
    setSettingsState({ open: false, tab: "models" });
    signOut();
  }, []);

  useEffect(() => {
    if (!store.authed) return;
    const onKey = (e: KeyboardEvent) => {
      const mod = e.metaKey || e.ctrlKey;
      const key = e.key.toLowerCase();
      if (mod && key === "k") {
        e.preventDefault();
        if (settingsState.open) return;
        setPaletteOpen((v) => !v);
      } else if (mod && e.key === ",") {
        e.preventDefault();
        setPaletteOpen(false);
        setSettingsState((prev) =>
          prev.open ? { ...prev, open: false } : { open: true, tab: prev.tab || "models" }
        );
      } else if (mod && e.key === "\\") {
        e.preventDefault();
        toggleSidebarCollapse();
      } else if (mod && e.key === ".") {
        e.preventDefault();
        if (settingsState.open) return;
        toggleRightDrawer();
      } else if (mod && !e.shiftKey && !e.altKey && e.key === "1" && !settingsState.open) {
        e.preventDefault();
        navigateRoute("canvas");
      } else if (mod && !e.shiftKey && !e.altKey && e.key === "2" && !settingsState.open) {
        e.preventDefault();
        navigateRoute("library");
      } else if (mod && !e.shiftKey && !e.altKey && e.key === "3" && !settingsState.open) {
        e.preventDefault();
        navigateRoute("usage");
      } else if (e.altKey && !mod && key === "n" && !settingsState.open) {
        e.preventDefault();
        guardNavigation(() => void handleCreateBranch());
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [
    store.authed,
    settingsState.open,
    toggleSidebarCollapse,
    toggleRightDrawer,
    navigateRoute,
    guardNavigation,
    handleCreateBranch,
  ]);

  const items = store.itemsState.bid === store.activeId ? store.itemsState.list : EMPTY_ITEMS;
  const resolvedTheme = resolveTheme(themePref);

  const trustedExtensions = useMemo(
    () =>
      SAFE_MODE
        ? []
        : store.extensions.filter(
            (e) => e.enabled && e.effective_permissions.includes("ui.panel")
          ),
    [store.extensions]
  );

  const sidebarExtMounts = useMemo<SidebarExtMount[]>(() => {
    const out: SidebarExtMount[] = [];
    for (const ext of trustedExtensions) {
      for (const m of ext.ui_mounts || []) {
        if (m.slot === "sidebar") {
          out.push({
            key: `${ext.id}:${m.path}`,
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
            key: `${ext.id}:${m.path}`,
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
    () => store.branches.find((b) => b.id === store.activeId) || null,
    [store.branches, store.activeId]
  );

  const activeBranchExtSig = useMemo(
    () => JSON.stringify(activeBranch?.extensions || []),
    [activeBranch?.extensions]
  );

  useEffect(() => {
    if (!store.authed || !activeBranch?.id) {
      setContextPreview(null);
      return;
    }
    const ctrl = new AbortController();
    const timer = window.setTimeout(() => {
      getContextPreview(activeBranch.id, ctrl.signal)
        .then((res) => {
          if (!ctrl.signal.aborted) setContextPreview(res);
        })
        .catch(() => {});
    }, 120);
    return () => {
      window.clearTimeout(timer);
      ctrl.abort();
    };
  }, [
    store.authed,
    activeBranch?.id,
    activeBranch?.model_id,
    activeBranch?.head_commit_id,
    activeBranch?.status,
    activeBranchExtSig,
    items.length,
    store.contextRefreshNonce,
    store.graphRefreshNonce,
    store.skillsRefreshNonce,
  ]);

  const runningBranchCount = useMemo(
    () => store.branches.filter((b) => b.status === "running" || b.status === "pausing").length,
    [store.branches]
  );

  const clusterNodes = useMemo<ClusterNodeOption[]>(() => {
    if (!store.clusterStatus) return [];
    return [
      {
        id: store.clusterStatus.self.node_id,
        name: store.clusterStatus.self.name,
        online: true,
        isSelf: true,
      },
      ...store.clusterStatus.peers
        .filter((p) => !p.revoked && !p.expired && p.acl.exec.run)
        .map((p) => ({
          id: p.node_id,
          name: p.name,
          online: p.online,
          isSelf: false,
        })),
    ];
  }, [store.clusterStatus]);

  const nodeNameById = useMemo(() => {
    const map = new Map<string, string>();
    if (store.clusterStatus) {
      map.set(store.clusterStatus.self.node_id, store.clusterStatus.self.name);
      for (const p of store.clusterStatus.peers) {
        map.set(p.node_id, p.name);
      }
    }
    return map;
  }, [store.clusterStatus]);

  const modelsById = useMemo(() => new Map(store.models.map((m) => [m.id, m])), [store.models]);
  const activeModel = activeBranch?.model_id ? modelsById.get(activeBranch.model_id) : undefined;
  const availableModelsCount = useMemo(
    () => store.models.filter((m) => !m.archived_at && !m.provider_archived_at).length,
    [store.models]
  );

  const branchErrKey =
    activeBranch && activeBranch.last_error
      ? `${activeBranch.id}:${activeBranch.last_error}`
      : "";
  const branchErrVisible = Boolean(branchErrKey && dismissedErrKey !== branchErrKey);
  const effectiveBannerErr =
    store.bannerErr || (branchErrVisible ? activeBranch?.last_error || "" : "");
  const parsedErr = useMemo(
    () => (effectiveBannerErr ? parseErrorSummary(effectiveBannerErr) : null),
    [effectiveBannerErr]
  );

  useEffect(() => {
    setErrExpanded(false);
  }, [activeBranch?.id, effectiveBannerErr]);

  const activeIsBusy =
    activeBranch?.status === "running" || activeBranch?.status === "pausing";
  const isChatEmpty =
    Boolean(activeBranch) &&
    items.length === 0 &&
    !store.hasDraft &&
    !activeIsBusy &&
    !store.hasMore &&
    !store.loadingMore &&
    !store.retryNotice;

  const activeRunNodeName = useMemo(() => {
    if (!activeBranch) return null;
    const chosenId = activeBranch.runner_node_id || store.runNodeByBid[activeBranch.id];
    if (chosenId) return nodeNameById.get(chosenId) || chosenId.slice(0, 8);
    return store.clusterStatus?.self.name || null;
  }, [activeBranch, store.runNodeByBid, nodeNameById, store.clusterStatus]);

  const proxiedHostPeer = useMemo(() => {
    if (!PROXIED_NODE_ID || !store.hostClusterStatus) return null;
    return store.hostClusterStatus.peers.find((p) => p.node_id === PROXIED_NODE_ID) || null;
  }, [store.hostClusterStatus]);

  const remoteViewName =
    store.clusterStatus?.self.name ||
    proxiedHostPeer?.name ||
    (PROXIED_NODE_ID ? PROXIED_NODE_ID.slice(0, 12) : "");
  const hostNodeName = store.hostClusterStatus?.self.name || "";
  const remoteViewIssue: "offline" | "denied" | null = PROXIED_NODE_ID
    ? proxiedHostPeer
      ? proxiedHostPeer.revoked || proxiedHostPeer.expired || !proxiedHostPeer.can_proxy_api
        ? "denied"
        : !proxiedHostPeer.online
          ? "offline"
          : null
      : store.hostClusterStatus
        ? "offline"
        : null
    : null;

  useEffect(() => {
    document.title = PROXIED_NODE_ID ? `[${remoteViewName}] MyGo` : "MyGo";
  }, [remoteViewName]);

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

  const showWorkspace = Boolean(route !== "branch" || activeBranch);
  const drawerMode: "chat_companion" | "canvas_companion" =
    route === "branch" ? "canvas_companion" : "chat_companion";

  const renderChatStage = (isDrawer: boolean) => {
    if (!activeBranch) return null;
    return (
      <div class={`chat-stage ${isDrawer ? "is-drawer" : ""} ${isChatEmpty ? "is-empty" : ""}`}>
        <Timeline
          branch={activeBranch}
          items={items}
          hasMore={store.hasMore}
          loadingMore={store.loadingMore}
          queuedIds={store.queuedIds}
          retryNotice={store.retryNotice}
          callsById={store.callsById}
          contextPreview={contextPreview}
          highlightItem={highlightItem}
          activeModel={activeModel}
          effortLabel={activeBranch.reasoning_effort}
          runNodeName={activeRunNodeName}
          nodeNameById={nodeNameById}
          multiNode={clusterNodes.length > 1}
          onLoadMore={loadMore}
          onWithdraw={withdrawActiveMsg}
          onOpenSettings={openModelsSettings}
          onOpenContextXRay={() => setContextXRayOpen(true)}
          onOpenBlock={handleOpenBlockFromMarkdown}
          onForkFromItem={handleForkFromItem}
          onPinToCanvas={handlePinToCanvas}
          onToast={showToast}
        />
        <Composer
          branch={activeBranch}
          providers={store.providers}
          models={store.models}
          draft={store.composers[activeBranch.id] || emptyComposer()}
          uploading={Boolean(store.uploadingByBid[activeBranch.id])}
          sending={Boolean(store.sendingByBid[activeBranch.id])}
          tasks={store.tasks}
          tasksOpen={store.tasksOpen}
          onToggleTasksOpen={onToggleTasksOpen}
          queuedCount={store.queuedIds.size}
          summary={store.summary}
          items={items}
          callsById={store.callsById}
          graphRefreshNonce={store.graphRefreshNonce}
          vfsRefreshNonce={store.vfsRefreshNonce}
          skillsRefreshNonce={store.skillsRefreshNonce}
          clusterNodes={clusterNodes}
          hostNodeId={PROXIED_NODE_ID ? store.hostClusterStatus?.self.node_id : undefined}
          nodeNameById={nodeNameById}
          runNode={store.runNodeByBid[activeBranch.id] || ""}
          onChangeRunNode={onChangeRunNode}
          onChangeText={onChangeText}
          onUploadFiles={onUploadFiles}
          onRemoveAttachment={onRemoveAttachment}
          onAttachNodeRef={onAttachNodeRef}
          onRemoveNodeRef={onRemoveNodeRef}
          onSubmit={onSubmitComposer}
          onPause={(mode) => pauseBranch(activeBranch.id, mode)}
          onKillTask={(tid) => killTask(activeBranch.id, tid)}
          onPatchBranch={patchBranch}
          onOpenUsage={openUsageForBranch}
          onOpenContextXRay={() => setContextXRayOpen(true)}
          onOpenModels={openModelsSettings}
        />
      </div>
    );
  };

  return (
    <I18nContext.Provider value={locale}>
      <MarkdownActionsContext.Provider value={markdownActions}>
      {store.authed === null ? (
        <div class="gate-wrap">
          <div class="boot-card">
            <BrandMark size={26} />
            <div class="row gap-2 muted small">
              <Spinner size={14} />
              <span>{t("Connecting…")}</span>
            </div>
          </div>
        </div>
      ) : !store.authed ? (
        <TokenGate
          themePref={themePref}
          localePref={localePref}
          onCycleTheme={cycleTheme}
          onCycleLocale={cycleLocale}
          onSuccess={() => setAuthed(true)}
        />
      ) : (
        <div class="app-frame">
          {SAFE_MODE && (
            <div class="safe-mode-bar" role="status">
              <div class="row gap-1 truncate">
                <Icon n="shield" s={14} />
                <span class="truncate">
                  {t("Safe mode active — extension UI panels are disabled.")}
                </span>
              </div>
              <div class="row gap-1">
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() => openSettings("extensions")}
                >
                  {t("Manage extensions")}
                </button>
                <a class="btn-ghost btn-xs" href={safeModeUrl(false)}>
                  {t("Exit safe mode")}
                </a>
              </div>
            </div>
          )}
          {PROXIED_NODE_ID && (
            <div
              class={`remote-view-bar${remoteViewIssue ? " is-warn" : ""}`}
              role="status"
            >
              <div class="remote-view-bar-main truncate">
                <span
                  class={`status-dot ${remoteViewIssue ? "dot-error" : "dot-remote"}`}
                  aria-hidden="true"
                />
                <strong>{t("Remote view")}</strong>
                <span class="meta-div" aria-hidden="true" />
                <span class="truncate">
                  {t("Viewing as")} <strong>{remoteViewName}</strong>
                  {hostNodeName ? ` (${t("via")} ${hostNodeName})` : ""}
                </span>
                {remoteViewIssue === "offline" && (
                  <span class="remote-view-warn-text">
                    — {t("This remote node is currently offline or unreachable from the host node.")}
                  </span>
                )}
                {remoteViewIssue === "denied" && (
                  <span class="remote-view-warn-text">
                    — {t("The host node no longer has API permission for this node.")}
                  </span>
                )}
              </div>
              <a class="remote-view-back" href={nodeWebuiUrl(null)}>
                {t("Back to local")}
              </a>
            </div>
          )}
          <div class="layout">
            <Sidebar
              canvases={store.canvases}
              activeCanvasId={store.activeCanvasId}
              branches={store.branches}
              extMounts={sidebarExtMounts}
              activeExtKey={activeExtMount?.key ?? null}
              route={route}
              activeId={store.activeId}
              open={sidebarOpen}
              collapsed={sidebarCollapsed}
              width={sidebarWidth}
              searchOpen={searchOpen}
              clusterStatus={store.clusterStatus}
              hostClusterStatus={store.hostClusterStatus}
              globalSseStatus={store.globalSseStatus}
              updateCheck={store.updateCheck}
              nodeNameById={nodeNameById}
              themePref={themePref}
              searchInputRef={searchInputRef}
              onSelectBranch={handleOpenBranch}
              onSelectCanvas={handleSelectCanvas}
              onCreateCanvas={handleCreateCanvas}
              onRenameCanvas={(cid, nextTitle) => void storeRenameCanvas(cid, nextTitle)}
              onRequestDeleteCanvas={handleRequestDeleteCanvas}
              onCreateBranchInCanvas={handleCreateBranchInCanvas}
              onNavigateRoute={(next) => navigateRoute(next)}
              onSelectExt={(m) => guardNavigation(() => setActiveExtMount(m))}
              onCreate={() => guardNavigation(() => void handleCreateBranch())}
              onRequestDeleteBranch={handleRequestDeleteBranch}
              onRenameBranch={handleRenameBranch}
              onForkBranch={handleForkBranch}
              onCompactBranch={handleCompactBranch}
              onLocateBranch={handleLocateBranchOnCanvas}
              onOpenCommandPalette={() => setPaletteOpen(true)}
              onCycleTheme={cycleTheme}
              onOpenSettingsTab={(tab) => openSettings(tab)}
              onToggleCollapse={toggleSidebarCollapse}
              onChangeWidth={handleChangeSidebarWidth}
              onSetSearchOpen={setSearchOpen}
              onClose={() => setSidebarOpen(false)}
            />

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
                    path={activeExtMount.path}
                    branchId={store.activeId}
                    theme={resolvedTheme}
                    locale={locale}
                    title={activeExtMount.label}
                    onToast={showToast}
                  />
                </div>
              ) : showWorkspace ? (
                <>
                  <TopBar
                    route={route}
                    branch={activeBranch}
                    canvasChain={canvasChain}
                    runningBranchCount={runningBranchCount}
                    runnerNodeName={
                      activeBranch?.runner_node_id
                        ? nodeNameById.get(activeBranch.runner_node_id) ||
                          activeBranch.runner_node_id
                        : null
                    }
                    sseStatus={store.sseStatus}
                    sidebarCollapsed={sidebarCollapsed}
                    rightDrawerOpen={rightDrawerOpen}
                    libraryTab={libraryTab}
                    skillsCount={skillsCount}
                    extensions={store.extensions}
                    branchActions={branchActionMounts}
                    hasHiddenError={Boolean(
                      branchErrKey && !branchErrVisible && !store.bannerErr
                    )}
                    onReopenError={() => setDismissedErrKey("")}
                    onSelectLibraryTab={(nextTab) => {
                      if (nextTab === libraryTab) return;
                      guardNavigation(() => setLibraryTab(nextTab));
                    }}
                    onSelectCanvas={(cid) => handleSelectCanvas(cid, true)}
                    onSwitchWorkspaceView={(view) => {
                      if (view === "canvas") {
                        navigateRoute("canvas");
                      } else if (activeBranch) {
                        handleOpenBranch(activeBranch.id);
                      } else {
                        const inCanvas = store.branches.find((b) => b.canvas_id === store.activeCanvasId) || store.branches[0];
                        if (inCanvas) handleOpenBranch(inCanvas.id);
                        else void handleCreateBranch({ canvas_id: store.activeCanvasId });
                      }
                    }}
                    onOpenContextXRay={() => setContextXRayOpen(true)}
                    onOpenExtensionsSettings={() => openSettings("extensions")}
                    onOpenBranchAction={(m) => setActionModalMount(m)}
                    onOpenSidebar={openSidebar}
                    onToggleRightDrawer={toggleRightDrawer}
                    onOpenCommandPalette={() => setPaletteOpen(true)}
                    onPatchBranch={patchBranch}
                    onLocateBranch={handleLocateBranchOnCanvas}
                    onForkBranch={handleForkBranch}
                    onCompactBranch={handleCompactBranch}
                    onOpenBranchUsage={openUsageForBranch}
                    onRequestDeleteBranch={handleRequestDeleteBranch}
                  />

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
                            !store.bannerErr && (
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
                              if (store.bannerErr) setBannerErr("");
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
                          canvasId={store.activeCanvasId}
                          activeBranch={activeBranch}
                          branches={store.branches}
                          hasModels={availableModelsCount > 0}
                          theme={resolvedTheme}
                          refreshNonce={
                            store.graphRefreshNonce +
                            store.contextRefreshNonce +
                            store.vfsRefreshNonce
                          }
                          focusTarget={canvasFocusTarget}
                          callsById={store.callsById}
                          activeModel={activeModel}
                          retryNotice={store.retryNotice}
                          runNode={
                            activeBranch ? store.runNodeByBid[activeBranch.id] || "" : ""
                          }
                          nodeNameById={nodeNameById}
                          multiNode={clusterNodes.length > 1}
                          onSelectBranch={selectBranch}
                          onEnterCanvas={(cid) => handleSelectCanvas(cid, true)}
                          onOpenBranchChat={handleOpenBranch}
                          onOpenDoc={(docId) => {
                            setActiveDocId(docId);
                            navigateRoute("doc");
                          }}
                          onLocateNode={handleLocateNodeOnCanvas}
                          onReferenceBlock={(blk) => {
                            handleReferenceNode({
                              id: blk.id,
                              title: blk.title || blk.kind,
                              kind: blk.kind,
                            });
                            if (activeBranch) handleOpenBranch(activeBranch.id);
                          }}
                          onCreateBranch={handleCreateBranch}
                          onOpenModels={openModelsSettings}
                          onRefreshGraph={bumpGraphRefresh}
                          onToast={showToast}
                        />
                      )}

                      {route === "doc" && activeDocId && (
                        <DocPageView
                          docId={activeDocId}
                          refreshNonce={store.graphRefreshNonce + store.vfsRefreshNonce}
                          onBackToCanvas={() => navigateRoute("canvas")}
                          onReferenceBlock={(blk) => {
                            handleReferenceNode({
                              id: blk.id,
                              title: blk.title || blk.kind,
                              kind: blk.kind,
                            });
                            if (activeBranch) handleOpenBranch(activeBranch.id);
                          }}
                          onRefreshGraph={bumpGraphRefresh}
                          onToast={showToast}
                        />
                      )}

                      {route === "library" && (
                        <LibraryView
                          tab={libraryTab}
                          selectedSkillHint={librarySkillHint}
                          vfsJumpPath={libraryVfsJumpPath}
                          skillsRefreshNonce={store.skillsRefreshNonce}
                          vfsRefreshNonce={store.vfsRefreshNonce}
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
                          models={store.models}
                          branches={store.branches}
                          nodeNameById={nodeNameById}
                          branchFilter={usageBranchFilter}
                          onChangeBranchFilter={setUsageBranchFilter}
                          onOpenBranch={handleOpenBranch}
                        />
                      )}

                      {route === "branch" && activeBranch && renderChatStage(false)}
                    </div>

                    {rightDrawerOpen && (
                      <RightDrawer
                        mode={drawerMode}
                        width={rightDrawerWidth}
                        theme={resolvedTheme}
                        activeBranch={activeBranch}
                        refreshNonce={store.graphRefreshNonce + store.vfsRefreshNonce}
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
                        onOpenWorkbench={(nid) => setDrawerWorkbenchNodeId(nid)}
                        onOpenDoc={(did) => {
                          setActiveDocId(did);
                          navigateRoute("doc");
                        }}
                        onLocateNode={handleLocateNodeOnCanvas}
                        onDeleteNode={handleRequestDeleteNodeFromDrawer}
                        chatContent={
                          drawerMode === "chat_companion" && activeBranch
                            ? renderChatStage(true)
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

            <CommandPalette
              open={paletteOpen}
              branches={store.branches}
              activeBranchId={store.activeId}
              actions={paletteActions}
              onSelectBranch={handleOpenBranch}
              onLocateNode={handleLocateNodeOnCanvas}
              onLocateCommit={(cardId, _cid, canvasId) => handleLocateCommitOnCanvas(cardId, canvasId)}
              onOpenSkill={(name) => openLibrary("skills", name)}
              onClose={() => setPaletteOpen(false)}
            />

            <Settings
              open={settingsState.open}
              providers={store.providers}
              models={store.models}
              extensions={store.extensions}
              clusterStatus={store.clusterStatus}
              hostClusterStatus={store.hostClusterStatus}
              mcpRefreshNonce={store.mcpRefreshNonce}
              themePref={themePref}
              localePref={localePref}
              systemInfo={store.systemInfo}
              updateCheck={store.updateCheck}
              updateChecking={store.updateChecking}
              updateCheckErr={store.updateCheckErr}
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
              updateCheck={store.updateCheck}
              onClose={() => setChangelogOpen(false)}
            />
            <ArtifactWorkbench
              nodeId={drawerWorkbenchNodeId}
              activeBranch={activeBranch}
              hasModels={availableModelsCount > 0}
              runNode={activeBranch ? store.runNodeByBid[activeBranch.id] || "" : ""}
              theme={resolvedTheme}
              refreshNonce={store.graphRefreshNonce + store.vfsRefreshNonce}
              onSelectBranch={selectBranch}
              onCreateBranch={handleCreateBranch}
              onOpenModels={openModelsSettings}
              onRefreshGraph={bumpGraphRefresh}
              onToast={showToast}
              onClose={() => setDrawerWorkbenchNodeId(null)}
            />
            <ModalDialog
              open={Boolean(actionModalMount) && !SAFE_MODE}
              onClose={() => setActionModalMount(null)}
              ariaLabel={
                actionModalMount?.label === "Migrate Node"
                  ? t("Migrate Node")
                  : actionModalMount?.label || t("Extension panel")
              }
              className="modal modal-compact ext-action-modal"
            >
              <div class="modal-head">
                <div class="row gap-1">
                  <Icon n="bolt" s={14} />
                  <span class="modal-title">
                    {actionModalMount?.label === "Migrate Node"
                      ? t("Migrate Node")
                      : actionModalMount?.label || t("Extension panel")}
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
                    key={`${actionModalMount.key}:${store.activeId || ""}`}
                    extId={actionModalMount.extId}
                    path={actionModalMount.path}
                    branchId={store.activeId}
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
              open={store.restartState !== "idle"}
              onClose={() => {
                if (store.restartState === "reauth") dismissRestartOverlay();
              }}
              ariaLabel={t("Restarting service")}
              className="modal modal-compact"
              closeOnBackdrop={false}
            >
              <div class="modal-head">
                <span class="modal-title">
                  {store.restartState === "reauth"
                    ? t("Service restarted")
                    : t("Restarting service")}
                </span>
              </div>
              <div class="modal-body no-scrollbar">
                {store.restartState === "restarting" ? (
                  <div class="tab-stack">
                    <div class="thinking-row" style="padding:0">
                      <span class="dots" aria-hidden="true">
                        <i />
                        <i />
                        <i />
                      </span>
                      <span>
                        {store.restartTargetVersion
                          ? `${t("Updating to")} ${store.restartTargetVersion}…`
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
            {contextXRayOpen && activeBranch && (
              <ContextXRayModal
                branchId={activeBranch.id}
                onOpenBlock={(bid) => {
                  setContextXRayOpen(false);
                  handleOpenBlockFromMarkdown(bid);
                }}
                onJumpToItem={(itemId) => {
                  setContextXRayOpen(false);
                  navigateRoute("branch", () => {
                    setHighlightItem({ id: itemId, nonce: Date.now() });
                  });
                }}
                onLocateTurn={(turnId) => {
                  setContextXRayOpen(false);
                  handleLocateCommitOnCanvas(turnId, activeBranch.canvas_id);
                }}
                onClose={() => setContextXRayOpen(false)}
              />
            )}
            <Lightbox directSrc={embedLightbox} onClose={() => setEmbedLightbox(null)} />
            <ToastHost toasts={store.toasts} />
          </div>
        </div>
      )}
      </MarkdownActionsContext.Provider>
    </I18nContext.Provider>
  );
}

const root = document.getElementById("app");
if (root) render(<App />, root);
