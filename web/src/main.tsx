import type { TargetedSubmitEvent } from "preact";
import { render } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  PROXIED_NODE_ID,
  apiFetch,
  consumeHashToken,
  copyText,
  errorMessage,
  getSessionDiagnostics,
  nodeWebuiUrl,
  setToken,
} from "./api.ts";
import {
  EMPTY_ITEMS,
  createSession as storeCreateSession,
  deleteBranch,
  deleteSession,
  dismissRestartOverlay,
  forkActiveFromItem,
  forkSession,
  initAuth,
  killTask,
  loadCatalog,
  loadMore,
  onChangeRunNode,
  onChangeText,
  onRemoveAttachment,
  onSubmitComposer,
  onToggleTasksOpen,
  onUploadFiles,
  patchSession,
  pauseSession,
  refreshClusterBadge,
  resumeSession,
  selectSession,
  setAuthed,
  setBannerErr,
  setStoreLocale,
  showToast,
  signOut,
  syncGlobal,
  useAppState,
  withdrawActiveMsg,
} from "./appStore.ts";
import { CanvasView } from "./Canvas.tsx";
import { ChangelogModal } from "./ChangelogModal.tsx";
import { Composer } from "./Composer.tsx";
import type { ClusterNodeOption } from "./Composer.tsx";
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
import { ContextView, TraceView } from "./Inspector.tsx";
import { Settings } from "./Settings.tsx";
import type { SettingsTabId } from "./Settings.tsx";
import { SIDEBAR_DEFAULT_WIDTH, Sidebar, clampSidebarWidth } from "./Sidebar.tsx";
import type { SidebarExtMount } from "./Sidebar.tsx";
import { emptyComposer } from "./state.ts";
import { Timeline } from "./Timeline.tsx";
import type { BranchDiag, ClusterStatus, MainTab, SessionInfo, SseStatus, ThemePref } from "./types.ts";
import { InlineConfirm, ModalDialog, ToastHost, parseErrorSummary, useImeGuard } from "./ui.tsx";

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

function resolveTheme(pref: ThemePref): "light" | "dark" {
  if (pref === "light" || pref === "dark") return pref;
  return matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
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
          <span class="brand-tag">Harness</span>
        </div>
        <p class="muted">{t("Enter the daemon TCP Bearer token to connect.")}</p>
        {err && <div class="err-inline">{err}</div>}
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
          {busy ? t("Verifying…") : t("Connect")}
        </button>
        <div class="muted small">
          {t("Run")} <code class="md-inline-code">mygo service status</code> {t("on the host to view the token.")}
        </div>
      </form>
    </div>
  );
}

function TopBar({
  session,
  runnerNodeName,
  nodeNameById,
  sseStatus,
  sidebarCollapsed,
  activeTab,
  itemCount,
  sessionActions,
  hasHiddenError,
  onReopenError,
  onSelectTab,
  onOpenSessionAction,
  onOpenSidebar,
  onPatchSession,
  onForkSession,
  onDeleteBranch,
}: {
  session: SessionInfo | null;
  runnerNodeName: string | null;
  nodeNameById?: Map<string, string>;
  sseStatus: SseStatus;
  sidebarCollapsed: boolean;
  activeTab: MainTab;
  itemCount: number;
  sessionActions?: SidebarExtMount[];
  hasHiddenError: boolean;
  onReopenError: () => void;
  onSelectTab: (tab: MainTab) => void;
  onOpenSessionAction?: (mount: SidebarExtMount) => void;
  onOpenSidebar: () => void;
  onPatchSession: (
    sid: string,
    patch: Partial<Pick<SessionInfo, "title" | "model_id" | "reasoning_effort" | "cache_ttl" | "active_head">>
  ) => void;
  onForkSession: (sid: string, opts?: { from_head?: string; from_item?: string }) => void;
  onDeleteBranch: (sid: string, headId: string) => void;
}) {
  const { locale, t } = useI18n();
  const [title, setTitle] = useState(session?.title || "");
  const [editingTitle, setEditingTitle] = useState(false);
  const [branchMenuOpen, setBranchMenuOpen] = useState(false);
  const [branchDiags, setBranchDiags] = useState<Map<string, BranchDiag> | null>(null);
  const [confirmDeleteHead, setConfirmDeleteHead] = useState<string | null>(null);
  const branchMenuRef = useRef<HTMLDivElement>(null);
  const titleInputRef = useRef<HTMLInputElement>(null);
  const ime = useImeGuard();

  useEffect(() => {
    setTitle(session?.title || "");
    setEditingTitle(false);
  }, [session?.id, session?.title]);

  const branches = session?.branches ?? [];
  useEffect(() => {
    setBranchMenuOpen(false);
    setBranchDiags(null);
    setConfirmDeleteHead(null);
  }, [session?.id]);
  useEffect(() => {
    if (branches.length <= 1) {
      setBranchMenuOpen(false);
      setBranchDiags(null);
      setConfirmDeleteHead(null);
    }
  }, [branches.length]);
  useEffect(() => {
    if (!branchMenuOpen || !session?.id) return;
    const ctrl = new AbortController();
    getSessionDiagnostics(session.id, ctrl.signal)
      .then((d) => {
        if (!ctrl.signal.aborted) {
          setBranchDiags(new Map(d.dag.branches.map((b) => [b.head_id, b])));
        }
      })
      .catch(() => {});
    const onDown = (e: MouseEvent) => {
      if (branchMenuRef.current && !branchMenuRef.current.contains(e.target as Node)) {
        setBranchMenuOpen(false);
        setConfirmDeleteHead(null);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setBranchMenuOpen(false);
        setConfirmDeleteHead(null);
      }
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      ctrl.abort();
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [branchMenuOpen, session?.id]);

  if (!session) return null;

  const isBusy = session.status === "running" || session.status === "pausing";

  const startEditTitle = () => {
    setTitle(session.title || "");
    setEditingTitle(true);
    requestAnimationFrame(() => {
      titleInputRef.current?.focus();
      titleInputRef.current?.select();
    });
  };

  const commitTitle = () => {
    setEditingTitle(false);
    const next = title.trim();
    if (next !== session.title) {
      onPatchSession(session.id, { title: next });
    } else {
      setTitle(session.title);
    }
  };

  const cancelTitle = () => {
    setEditingTitle(false);
    setTitle(session.title || "");
  };

  return (
    <header class="topbar-shell">
      <div class="topbar-row">
        <div class="topbar-left">
          <button
            type="button"
            class={`btn-icon ${sidebarCollapsed ? "" : "mobile-only"}`}
            title={t("Show sessions")}
            aria-label={t("Show sessions")}
            onClick={onOpenSidebar}
          >
            <Icon n="sidebar" s={16} />
          </button>

          {editingTitle ? (
            <input
              ref={titleInputRef}
              class="title-input-edit"
              placeholder={t("Untitled session")}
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
              title={t("Rename session")}
              onClick={startEditTitle}
            >
              <span class={`truncate ${!session.title ? "muted" : ""}`}>
                {session.title || t("Untitled session")}
              </span>
              <Icon n="pencil" s={12} cls="title-edit-icon" />
            </button>
          )}

          <div class="topbar-meta">
            <span class={`pill pill-${session.status}`}>
              {isBusy && <span class="pulse-dot" />}
              {statusText(session.status, locale)}
            </span>
            {runnerNodeName && (
              <span class="pill hide-mobile" title={t("Running on")}>@{runnerNodeName}</span>
            )}
            {branches.length > 1 && (
              <div class="branch-menu-wrap" ref={branchMenuRef}>
                <button
                  type="button"
                  class="branch-trigger"
                  title={t("Branches")}
                  aria-label={t("Branches")}
                  aria-expanded={branchMenuOpen}
                  onClick={() => {
                    setBranchMenuOpen((open) => !open);
                    setConfirmDeleteHead(null);
                  }}
                >
                  <Icon n="gitBranch" s={13} />
                  <span>
                    {branches.length}
                    <span class="branch-label-text"> {t("branches")}</span>
                  </span>
                  <Icon n="chevronDown" s={12} cls={`chev-flip ${branchMenuOpen ? "open" : ""}`} />
                </button>
                {branchMenuOpen && (
                  <div class="branch-popover" role="dialog" aria-label={t("Branches")}>
                    <div class="branch-popover-head">
                      <span>{t("Branch")}</span>
                      <span class="mono">{branches.length}</span>
                    </div>
                    {branches.map((b, idx) => {
                      const isActive = b.head_id === session.active_head;
                      const confirming = confirmDeleteHead === b.head_id;
                      const nodeLabel = nodeNameById?.get(b.origin_node_id) || b.origin_node_id.slice(0, 8);
                      const diag = branchDiags?.get(b.head_id);
                      return (
                        <div key={b.head_id} class={`branch-row ${isActive ? "is-active" : ""}`}>
                          <div class="branch-row-meta">
                            <div class="branch-row-primary">
                              <strong>#{idx + 1}</strong>
                              <span class="truncate">
                                {b.depth} {t("items")} @{nodeLabel}
                              </span>
                              {isActive && <span class="pill pill-running">{t("Active")}</span>}
                              {!isActive && diag && (
                                <span
                                  class="pill mono xs"
                                  title={`${t("Forked at")} #${diag.lca_depth}`}
                                >
                                  +{diag.ahead}/-{diag.behind}
                                </span>
                              )}
                            </div>
                            <span class="branch-row-sub mono truncate" title={b.head_id}>
                              {b.head_id.slice(0, 14)}
                              {!isActive && diag ? ` · ${t("Forked at")} #${diag.lca_depth}` : ""}
                            </span>
                          </div>
                          <div class="branch-row-actions">
                            {!isActive && !confirming && (
                              <button
                                type="button"
                                class="btn-ghost btn-xs"
                                disabled={isBusy}
                                onClick={() => {
                                  setBranchMenuOpen(false);
                                  setConfirmDeleteHead(null);
                                  onPatchSession(session.id, { active_head: b.head_id });
                                }}
                              >
                                {t("Switch")}
                              </button>
                            )}
                            {!confirming && (
                              <button
                                type="button"
                                class="btn-ghost btn-xs"
                                title={t("Fork from here")}
                                onClick={() => {
                                  setBranchMenuOpen(false);
                                  setConfirmDeleteHead(null);
                                  onForkSession(session.id, { from_head: b.head_id });
                                }}
                              >
                                {t("Fork")}
                              </button>
                            )}
                            {!isActive && (
                              confirming ? (
                                <InlineConfirm
                                  confirmLabel={t("Delete")}
                                  cancelLabel={t("Cancel")}
                                  disabled={isBusy}
                                  onConfirm={() => {
                                    setConfirmDeleteHead(null);
                                    onDeleteBranch(session.id, b.head_id);
                                  }}
                                  onCancel={() => setConfirmDeleteHead(null)}
                                />
                              ) : (
                                <button
                                  type="button"
                                  class="btn-icon btn-xs"
                                  title={t("Delete branch")}
                                  aria-label={t("Delete branch")}
                                  disabled={isBusy}
                                  onClick={() => setConfirmDeleteHead(b.head_id)}
                                >
                                  <Icon n="trash" s={12} />
                                </button>
                              )
                            )}
                          </div>
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            )}
            {hasHiddenError && (
              <button
                type="button"
                class="pill pill-error err-reopen-pill"
                onClick={onReopenError}
              >
                <Icon n="alert" s={11} />
                <span>{t("Show error")}</span>
              </button>
            )}
            {sseStatus === "reconnecting" && (
              <span class="pill pill-paused">{t("reconnecting")}</span>
            )}
          </div>
        </div>

        <div class="topbar-right">
          {sessionActions &&
            sessionActions.map((act) => {
              const label = act.label === "Migrate Node" ? t("Migrate Node") : act.label;
              return (
                <button
                  key={act.key}
                  type="button"
                  class="btn-ghost btn-xs"
                  title={label}
                  onClick={() => onOpenSessionAction?.(act)}
                >
                  <Icon n="bolt" s={12} />
                  <span class="hide-mobile">{label}</span>
                </button>
              );
            })}
          <button
            type="button"
            class="btn-icon"
            title={t("Fork session")}
            aria-label={t("Fork session")}
            onClick={() => onForkSession(session.id)}
          >
            <Icon n="gitBranch" s={15} />
          </button>
        </div>
      </div>

      <nav class="view-tabs">
        <button
          type="button"
          class={`view-tab ${activeTab === "chat" ? "active" : ""}`}
          onClick={() => onSelectTab("chat")}
        >
          <Icon n="chat" s={14} />
          <span>{t("Chat")}</span>
        </button>
        <button
          type="button"
          class={`view-tab ${activeTab === "canvas" ? "active" : ""}`}
          onClick={() => onSelectTab("canvas")}
        >
          <Icon n="network" s={14} />
          <span>{t("Canvas")}</span>
        </button>
        <button
          type="button"
          class={`view-tab ${activeTab === "trace" ? "active" : ""}`}
          onClick={() => onSelectTab("trace")}
        >
          <Icon n="activity" s={14} />
          <span>{t("Trace")}</span>
          {itemCount > 0 && <span class="tab-count mono">{itemCount}</span>}
        </button>
        <button
          type="button"
          class={`view-tab ${activeTab === "context" ? "active" : ""}`}
          onClick={() => onSelectTab("context")}
        >
          <Icon n="layers" s={14} />
          <span>{t("Context")}</span>
        </button>
      </nav>
    </header>
  );
}

function App() {
  const store = useAppState();
  const [themePref, setThemePrefState] = useState<ThemePref>(readThemePref);
  const [localePref, setLocalePrefState] = useState<LocalePref>(readLocalePref);
  const locale = useMemo(() => resolveLocale(localePref), [localePref]);
  const t = getTranslator(locale);

  const [activeTab, setActiveTab] = useState<MainTab>("chat");
  const [activeExtMount, setActiveExtMount] = useState<SidebarExtMount | null>(null);
  const [actionModalMount, setActionModalMount] = useState<SidebarExtMount | null>(null);
  const [sidebarOpen, setSidebarOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [sidebarWidth, setSidebarWidth] = useState<number>(readSidebarWidth);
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
    sessionFilter: string;
  }>({ open: false, tab: "models", sessionFilter: "" });
  const [changelogOpen, setChangelogOpen] = useState(false);
  const [dismissedErrKey, setDismissedErrKey] = useState("");
  const [errExpanded, setErrExpanded] = useState(false);
  const searchInputRef = useRef<HTMLInputElement>(null);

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

  const openSidebar = useCallback(() => {
    setSidebarCollapsed(false);
    try {
      localStorage.removeItem("mygo_sidebar_collapsed");
    } catch {}
    setSidebarOpen(true);
  }, []);

  const openSettings = useCallback(
    (tab: SettingsTabId, sid = "") => setSettingsState({ open: true, tab, sessionFilter: sid }),
    []
  );

  const closeSettings = useCallback(
    () => setSettingsState((s) => ({ ...s, open: false })),
    []
  );

  const openModelsSettings = useCallback(() => openSettings("models"), [openSettings]);
  const openUsageSettings = useCallback((sid: string) => openSettings("usage", String(sid)), [openSettings]);

  const handleCreateSession = useCallback(
    async (profileId?: string) => {
      const res = await storeCreateSession(profileId);
      if (res === "no_models") openSettings("models");
    },
    [openSettings]
  );

  const handleClusterChanged = useCallback(() => {
    void refreshClusterBadge();
    void loadCatalog().catch(() => {});
    syncGlobal();
  }, []);

  const handleSignOut = useCallback(() => {
    setSettingsState({ open: false, tab: "models", sessionFilter: "" });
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
        setSidebarCollapsed(false);
        try {
          localStorage.removeItem("mygo_sidebar_collapsed");
        } catch {}
        setSidebarOpen(true);
        setSearchOpen(true);
        requestAnimationFrame(() => {
          searchInputRef.current?.focus();
          searchInputRef.current?.select();
        });
      } else if (mod && e.key === ",") {
        e.preventDefault();
        setSettingsState((prev) =>
          prev.open ? { ...prev, open: false } : { open: true, tab: prev.tab || "models", sessionFilter: "" }
        );
      } else if (mod && e.key === "\\") {
        e.preventDefault();
        toggleSidebarCollapse();
      } else if (e.altKey && !mod && key === "n" && !settingsState.open) {
        e.preventDefault();
        void handleCreateSession();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [store.authed, settingsState.open, toggleSidebarCollapse, handleCreateSession]);

  const items = store.itemsState.sid === store.activeId ? store.itemsState.list : EMPTY_ITEMS;
  const resolvedTheme = resolveTheme(themePref);

  const trustedExtensions = useMemo(
    () =>
      SAFE_MODE
        ? []
        : store.extensions.filter(
            (e) =>
              e.enabled_default &&
              (e.trust_status === "builtin" ||
                e.trust_status === "trusted_gov" ||
                e.trust_status === "trusted_local") &&
              e.effective_permissions.includes("ui.panel")
          ),
    [store.extensions]
  );

  const sidebarExtMounts = useMemo<SidebarExtMount[]>(() => {
    const out: SidebarExtMount[] = [];
    for (const ext of trustedExtensions) {
      for (const m of ext.ui_mounts || []) {
        if (m.slot === "sidebar") {
          out.push({ key: `${ext.id}:${m.path}`, extId: ext.id, label: m.label || ext.name, path: m.path });
        }
      }
    }
    return out;
  }, [trustedExtensions]);

  const sessionActionMounts = useMemo<SidebarExtMount[]>(() => {
    const out: SidebarExtMount[] = [];
    for (const ext of trustedExtensions) {
      for (const m of ext.ui_mounts || []) {
        if (m.slot === "session_action") {
          out.push({ key: `${ext.id}:${m.path}`, extId: ext.id, label: m.label || ext.name, path: m.path });
        }
      }
    }
    return out;
  }, [trustedExtensions]);

  const activeSession = useMemo(
    () => store.sessions.find((s) => s.id === store.activeId) || null,
    [store.sessions, store.activeId]
  );

  const clusterNodes = useMemo<ClusterNodeOption[]>(() => {
    if (!store.clusterStatus) return [];
    return [
      { id: store.clusterStatus.self.node_id, name: store.clusterStatus.self.name, online: true, isSelf: true },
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
  const activeModel = activeSession?.model_id ? modelsById.get(activeSession.model_id) : undefined;
  const availableModelsCount = useMemo(
    () => store.models.filter((m) => !m.archived_at && !m.provider_archived_at).length,
    [store.models]
  );

  const sessionErrKey =
    activeSession && activeSession.last_error
      ? `${activeSession.id}:${activeSession.last_error}`
      : "";
  const sessionErrVisible = Boolean(sessionErrKey && dismissedErrKey !== sessionErrKey);
  const effectiveBannerErr = store.bannerErr || (sessionErrVisible ? activeSession?.last_error || "" : "");
  const parsedErr = useMemo(
    () => (effectiveBannerErr ? parseErrorSummary(effectiveBannerErr) : null),
    [effectiveBannerErr]
  );

  useEffect(() => {
    setErrExpanded(false);
  }, [activeSession?.id, effectiveBannerErr]);

  const activeIsBusy =
    activeSession?.status === "running" || activeSession?.status === "pausing";
  const isChatEmpty =
    Boolean(activeSession) &&
    items.length === 0 &&
    !store.draft &&
    !activeIsBusy &&
    !store.hasMore &&
    !store.loadingMore &&
    !store.retryNotice;

  const activeRunNodeName = useMemo(() => {
    if (!activeSession) return null;
    const chosenId = activeSession.runner_node_id || store.runNodeBySid[activeSession.id];
    if (chosenId) return nodeNameById.get(chosenId) || chosenId.slice(0, 8);
    return store.clusterStatus?.self.name || null;
  }, [activeSession, store.runNodeBySid, nodeNameById, store.clusterStatus]);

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
    if (PROXIED_NODE_ID) {
      document.title = `[${remoteViewName}] MyGo Harness`;
    } else {
      document.title = "MyGo Harness";
    }
  }, [remoteViewName]);

  return (
    <I18nContext.Provider value={locale}>
      {store.authed === null ? (
        <div class="gate-wrap"><div class="muted">{t("Connecting…")}</div></div>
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
                <span class="truncate">{t("Safe mode active — extension UI panels are disabled.")}</span>
              </div>
              <div class="row gap-1">
                <button type="button" class="btn-ghost btn-xs" onClick={() => openSettings("extensions")}>
                  {t("Manage extensions")}
                </button>
                <a class="btn-ghost btn-xs" href={safeModeUrl(false)}>
                  {t("Exit safe mode")}
                </a>
              </div>
            </div>
          )}
          {PROXIED_NODE_ID && (
            <div class={`remote-view-bar${remoteViewIssue ? " is-warn" : ""}`} role="status">
              <div class="remote-view-bar-main truncate">
                <span
                  class={`status-dot ${remoteViewIssue ? "dot-error" : "dot-remote"}`}
                  aria-hidden="true"
                />
                <strong>{t("Remote view")}</strong>
                <span class="remote-view-sep">·</span>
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
            sessions={store.sessions}
            profiles={store.profiles}
            extMounts={sidebarExtMounts}
            activeExtKey={activeExtMount?.key ?? null}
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
            onSelect={(id) => {
              setActiveExtMount(null);
              selectSession(id);
            }}
            onSelectExt={(m) => setActiveExtMount(m)}
            onCreate={(pid) => {
              setActiveExtMount(null);
              void handleCreateSession(pid);
            }}
            onDelete={deleteSession}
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
                  <div class="row gap-1 truncate">
                    <button
                      type="button"
                      class={`btn-icon ${sidebarCollapsed ? "" : "mobile-only"}`}
                      onClick={openSidebar}
                    >
                      <Icon n="sidebar" s={16} />
                    </button>
                    <Icon n="bolt" s={14} />
                    <strong>{activeExtMount.label}</strong>
                    <span class="mono xs muted">{activeExtMount.extId}</span>
                  </div>
                  <button type="button" class="btn-ghost btn-xs" onClick={() => setActiveExtMount(null)}>
                    {t("Back to session")}
                  </button>
                </header>
                <ExtFrame
                  key={activeExtMount.key}
                  extId={activeExtMount.extId}
                  path={activeExtMount.path}
                  sessionId={store.activeId}
                  theme={resolvedTheme}
                  locale={locale}
                  title={activeExtMount.label}
                  onToast={showToast}
                />
              </div>
            ) : activeSession ? (
              <>
                <TopBar
                  session={activeSession}
                  runnerNodeName={
                    activeSession.runner_node_id
                      ? nodeNameById.get(activeSession.runner_node_id) || activeSession.runner_node_id
                      : null
                  }
                  nodeNameById={nodeNameById}
                  sseStatus={store.sseStatus}
                  sidebarCollapsed={sidebarCollapsed}
                  activeTab={activeTab}
                  itemCount={items.length}
                  sessionActions={sessionActionMounts}
                  hasHiddenError={Boolean(sessionErrKey && !sessionErrVisible && !store.bannerErr)}
                  onReopenError={() => setDismissedErrKey("")}
                  onSelectTab={setActiveTab}
                  onOpenSessionAction={(m) => setActionModalMount(m)}
                  onOpenSidebar={openSidebar}
                  onPatchSession={patchSession}
                  onForkSession={(sid, opts) => void forkSession(sid, opts)}
                  onDeleteBranch={(sid, headId) => void deleteBranch(sid, headId)}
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
                        {activeSession.status === "paused" && activeSession.last_error && !store.bannerErr && (
                          <button
                            type="button"
                            class="btn-primary btn-xs"
                            onClick={() => resumeSession(activeSession.id)}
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
                            else if (sessionErrKey) setDismissedErrKey(sessionErrKey);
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

                {activeTab === "chat" && (
                  <div class={`chat-stage ${isChatEmpty ? "is-empty" : ""}`}>
                    <Timeline
                      session={activeSession}
                      items={items}
                      hasMore={store.hasMore}
                      loadingMore={store.loadingMore}
                      queuedIds={store.queuedIds}
                      draft={store.draft}
                      retryNotice={store.retryNotice}
                      callsById={store.callsById}
                      activeModel={activeModel}
                      effortLabel={activeSession.reasoning_effort}
                      runNodeName={activeRunNodeName}
                      nodeNameById={nodeNameById}
                      multiNode={clusterNodes.length > 1}
                      onLoadMore={loadMore}
                      onWithdraw={withdrawActiveMsg}
                      onOpenSettings={openModelsSettings}
                      onForkFromItem={forkActiveFromItem}
                    />
                    <Composer
                      session={activeSession}
                      providers={store.providers}
                      models={store.models}
                      draft={store.composers[activeSession.id] || emptyComposer()}
                      uploading={Boolean(store.uploadingBySid[activeSession.id])}
                      sending={Boolean(store.sendingBySid[activeSession.id])}
                      tasks={store.tasks}
                      tasksOpen={store.tasksOpen}
                      onToggleTasksOpen={onToggleTasksOpen}
                      queuedCount={store.queuedIds.size}
                      summary={store.summary}
                      clusterNodes={clusterNodes}
                      hostNodeId={PROXIED_NODE_ID ? store.hostClusterStatus?.self.node_id : undefined}
                      nodeNameById={nodeNameById}
                      runNode={store.runNodeBySid[activeSession.id] || ""}
                      onChangeRunNode={onChangeRunNode}
                      onChangeText={onChangeText}
                      onUploadFiles={onUploadFiles}
                      onRemoveAttachment={onRemoveAttachment}
                      onSubmit={onSubmitComposer}
                      onPause={(mode) => pauseSession(activeSession.id, mode)}
                      onKillTask={(tid) => killTask(activeSession.id, tid)}
                      onPatchSession={patchSession}
                      onOpenUsage={openUsageSettings}
                      onOpenModels={openModelsSettings}
                    />
                  </div>
                )}

                {activeTab === "canvas" && (
                  <CanvasView
                    key={activeSession.id}
                    session={activeSession}
                    refreshNonce={store.graphRefreshNonce + store.contextRefreshNonce}
                    callsById={store.callsById}
                    activeModel={activeModel}
                    draft={store.draft}
                    retryNotice={store.retryNotice}
                    runNode={store.runNodeBySid[activeSession.id] || ""}
                    nodeNameById={nodeNameById}
                    multiNode={clusterNodes.length > 1}
                    onPatchSession={patchSession}
                    onToast={showToast}
                    onOpenChat={() => setActiveTab("chat")}
                  />
                )}

                {activeTab === "trace" && (
                  <TraceView
                    key={activeSession.id}
                    items={items}
                    hasMore={store.hasMore}
                    loadingMore={store.loadingMore}
                    queuedIds={store.queuedIds}
                    draft={store.draft}
                    nodeNameById={nodeNameById}
                    multiNode={clusterNodes.length > 1}
                    onLoadMore={loadMore}
                    onWithdraw={withdrawActiveMsg}
                  />
                )}

                {activeTab === "context" && (
                  <ContextView
                    key={activeSession.id}
                    session={activeSession}
                    items={items}
                    summary={store.summary}
                    ctxLimit={activeModel?.context_window_tokens}
                    refreshNonce={store.contextRefreshNonce}
                    nodeNameById={nodeNameById}
                    multiNode={clusterNodes.length > 1}
                  />
                )}
              </>
            ) : (
              <div class="welcome">
                <button
                  type="button"
                  class={`btn-icon welcome-menu ${sidebarCollapsed ? "" : "mobile-only"}`}
                  aria-label={t("Show sessions")}
                  onClick={openSidebar}
                >
                  <Icon n="sidebar" s={16} />
                </button>
                <div class="welcome-card">
                  <div class="brand">
                    <BrandMark size={26} />
                    <span class="brand-name">MyGo</span>
                    <span class="brand-tag">Harness</span>
                  </div>
                  {availableModelsCount === 0 ? (
                    <>
                      <p class="muted">
                        {t("No available models configured yet — open Settings to add a provider and model.")}
                      </p>
                      <div class="row gap-1">
                        <button
                          type="button"
                          class="btn-primary"
                          onClick={openModelsSettings}
                        >
                          <Icon n="sliders" s={14} />
                          <span>{t("Configure first model")}</span>
                        </button>
                      </div>
                    </>
                  ) : (
                    <>
                      <p class="muted">{t("Select a session from the sidebar or create a new one.")}</p>
                      <div class="row gap-1">
                        <button type="button" class="btn-primary" onClick={() => void handleCreateSession()}>
                          <Icon n="plus" s={14} />
                          <span>{t("New Session")}</span>
                        </button>
                        <button type="button" class="btn-ghost" onClick={openModelsSettings}>
                          <Icon n="settings" s={14} />
                          <span>{t("Settings")}</span>
                        </button>
                      </div>
                    </>
                  )}
                </div>
              </div>
            )}
          </main>

          <Settings
            open={settingsState.open}
            providers={store.providers}
            models={store.models}
            extensions={store.extensions}
            sessions={store.sessions}
            clusterStatus={store.clusterStatus}
            hostClusterStatus={store.hostClusterStatus}
            nodeNameById={nodeNameById}
            mcpRefreshNonce={store.mcpRefreshNonce}
            themePref={themePref}
            localePref={localePref}
            systemInfo={store.systemInfo}
            updateCheck={store.updateCheck}
            updateChecking={store.updateChecking}
            updateCheckErr={store.updateCheckErr}
            initialTab={settingsState.tab}
            initialSessionFilter={settingsState.sessionFilter}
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
              <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={() => setActionModalMount(null)}>
                <Icon n="x" s={14} />
              </button>
            </div>
            <div class="modal-body ext-action-modal-body">
              {actionModalMount && (
                <ExtFrame
                  key={`${actionModalMount.key}:${store.activeId || ""}`}
                  extId={actionModalMount.extId}
                  path={actionModalMount.path}
                  sessionId={store.activeId}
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
                {store.restartState === "reauth" ? t("Service restarted") : t("Restarting service")}
              </span>
            </div>
            <div class="modal-body no-scrollbar">
              {store.restartState === "restarting" ? (
                <div class="tab-stack">
                  <div class="thinking-row" style="padding:0">
                    <span class="dots" aria-hidden="true"><i /><i /><i /></span>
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
                    {t("Remote node did not reconnect in time. Check the node or switch back to your local node.")}
                  </p>
                  <div class="row gap-1">
                    <button type="button" class="btn-primary btn-sm" onClick={() => location.reload()}>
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
                    {t("The service restarted with a new session token. Run mygo webui (or open WebUI from the tray) to sign in automatically, or enter the new token manually.")}
                  </p>
                  <div class="row gap-1">
                    <button type="button" class="btn-primary btn-sm" onClick={dismissRestartOverlay}>
                      {t("Sign in again")}
                    </button>
                  </div>
                </div>
              )}
            </div>
          </ModalDialog>
          <ToastHost toasts={store.toasts} />
          </div>
        </div>
      )}
    </I18nContext.Provider>
  );
}

const root = document.getElementById("app");
if (root) render(<App />, root);
