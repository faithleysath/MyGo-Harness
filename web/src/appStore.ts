import { uploadFile } from "./api/media.ts";
import { publishWorkspace, SSE, type WorkspaceChange } from "./eventsBus.ts";
import type {
  CommandReceipt,
  ActiveDraft,
  ActiveTask,
  BranchDeletedEvent,
  BranchInfo,
  BranchStatusEvent,
  CallsSummary,
  CanvasTreeItem,
  ClusterStatus,
  ComposerAttachment,
  ComposerDraft,
  ComposerNodeRef,
  DraftDeltaEvent,
  DraftStartedEvent,
  ExtensionSummary,
  HistoryItem,
  LlmCallInfo,
  MediaKind,
  ModelInfo,
  ProviderInfo,
  RetryNotice,
  SseStatus,
  SubmittedComposerSnapshot,
  SystemInfo,
  UpdateCheck,
  UpdateJobStatus,
} from "./types.ts";
import { useEffect, useRef, useState } from "preact/hooks";
import {
  ApiError,
  PROXIED_NODE_ID,
  connectSse,
  errorMessage,
  getToken,
  makeIdempotencyKey,
  persistHashToken,
  resolveApiPath,
  scopedStorageKey,
  setToken,
  setUnauthorizedHandler,
} from "./api.ts";
import { invalidateExtensionFrames } from "./extensionSecurity.ts";
import { tr } from "./i18n.ts";
import type { Locale, Msg } from "./i18n.ts";
import {
  applyBranchEvent,
  applyDraftDelta,
  applyDraftStarted,
  applyLocalPatch,
  buildContentBlocks,
  createBranchSync,
  createGlobalBranchSync,
  dropDraftForSaved,
  emptyComposer,
  mergeItems,
  reconcileSubmittedComposer,
} from "./state.ts";
import type { BranchSync, GlobalBranchSync } from "./state.ts";
import type { ToastItem } from "./ui.tsx";
import * as branchesApi from "./api/branches.ts";
import * as clusterApi from "./api/cluster.ts";
import * as extensionsApi from "./api/extensions.ts";
import * as modelsApi from "./api/models.ts";
import * as systemApi from "./api/system.ts";
import * as vfsApi from "./api/vfs.ts";

export const EMPTY_ITEMS: HistoryItem[] = [];
const CALL_BATCH_SIZE = 100;
const MAX_CLOSED_CALLS = 256;
const MAX_CLOSED_ITEMS = 512;

export interface AppState {
  authed: boolean | null;
  providers: ProviderInfo[];
  models: ModelInfo[];
  extensions: ExtensionSummary[];
  canvases: CanvasTreeItem[];
  activeCanvasId: string | null;
  branches: BranchInfo[];
  activeId: string | null;
  clusterStatus: ClusterStatus | null;
  hostClusterStatus: ClusterStatus | null;
  clusterError: string;
  runNodeByBid: Record<string, string>;
  mcpRefreshNonce: number;
  itemsState: { bid: string | null; list: HistoryItem[] };
  hasMore: boolean;
  loadingMore: boolean;
  queuedIds: Set<string>;
  hasDraft: boolean;
  retryNotice: RetryNotice | null;
  tasks: ActiveTask[];
  tasksOpen: boolean;
  summary: CallsSummary | null;
  callsById: Map<string, LlmCallInfo>;
  sseStatus: SseStatus;
  globalSseStatus: SseStatus;
  bannerErr: string;
  toasts: ToastItem[];
  composers: Record<string, ComposerDraft>;
  uploadingByBid: Record<string, number>;
  sendingByBid: Record<string, boolean>;
  frozenPlans: Record<string, string>;
  systemInfo: SystemInfo | null;
  updateCheck: UpdateCheck | null;
  updateChecking: boolean;
  updateCheckErr: string;
  restartState: "idle" | "restarting" | "reauth";
  restartTargetVersion: string | null;
}

function initialState(): AppState {
  return {
    authed: null,
    providers: [],
    models: [],
    extensions: [],
    canvases: [],
    activeCanvasId: null,
    branches: [],
    activeId: null,
    clusterStatus: null,
    hostClusterStatus: null,
    clusterError: "",
    runNodeByBid: {},
    mcpRefreshNonce: 0,
    itemsState: { bid: null, list: EMPTY_ITEMS },
    hasMore: false,
    loadingMore: false,
    queuedIds: new Set(),
    hasDraft: false,
    retryNotice: null,
    tasks: [],
    tasksOpen: false,
    summary: null,
    callsById: new Map(),
    sseStatus: "open",
    globalSseStatus: "open",
    bannerErr: "",
    toasts: [],
    composers: {},
    uploadingByBid: {},
    sendingByBid: {},
    frozenPlans: {},
    systemInfo: null,
    updateCheck: null,
    updateChecking: false,
    updateCheckErr: "",
    restartState: "idle",
    restartTargetVersion: null,
  };
}

let state: AppState = initialState();
const listeners = new Set<() => void>();
let currentLocale: Locale = "zh";

let globalSync: GlobalBranchSync | null = null;
let globalStop: (() => void) | null = null;
let branchSync: BranchSync | null = null;
let branchStop: (() => void) | null = null;
let branchEpoch = 0;

const inFlightCallIds = new Set<string>();
const failedCallIds = new Set<string>();

let toastSeq = 0;
const toastTimers = new Map<number, ReturnType<typeof setTimeout>>();

let taskPollTimer: ReturnType<typeof setInterval> | null = null;
let taskPollKey = "";

let draftState: ActiveDraft | null = null;
const draftListeners = new Set<() => void>();
let draftRaf = 0;

function emit(): void {
  for (const fn of listeners) fn();
}

function flushDraft(): void {
  draftRaf = 0;
  for (const fn of draftListeners) fn();
}

function setDraft(next: ActiveDraft | null, immediate = true): void {
  if (next === draftState) return;
  draftState = next;
  const has = Boolean(next?.items.length);
  if (state.hasDraft !== has) {
    patchState({ hasDraft: has });
  }
  if (immediate || typeof requestAnimationFrame !== "function") {
    if (draftRaf) {
      cancelAnimationFrame(draftRaf);
      draftRaf = 0;
    }
    flushDraft();
  } else if (!draftRaf) {
    draftRaf = requestAnimationFrame(flushDraft);
  }
}

function patchState(next: Partial<AppState> | ((cur: AppState) => Partial<AppState> | null)): void {
  const delta = typeof next === "function" ? next(state) : next;
  if (!delta) return;
  state = { ...state, ...delta };
  emit();
}

function msg(key: Msg): string {
  return tr(currentLocale, key);
}

function rememberBounded(set: Set<string>, value: string, limit: number): void {
  if (set.has(value)) return;
  set.add(value);
  if (set.size > limit) {
    const oldest = set.values().next().value;
    if (oldest !== undefined) set.delete(oldest);
  }
}

function revokeAttachments(attachments: ComposerAttachment[]): void {
  for (const a of attachments || []) {
    if (a.preview) URL.revokeObjectURL(a.preview);
  }
}

export function useDraft(enabled = true): ActiveDraft | null {
  const [snap, setSnap] = useState<ActiveDraft | null>(() => (enabled ? draftState : null));
  useEffect(() => {
    if (!enabled) {
      setSnap(null);
      return;
    }
    const onChange = () => setSnap(draftState);
    draftListeners.add(onChange);
    setSnap(draftState);
    return () => {
      draftListeners.delete(onChange);
    };
  }, [enabled]);
  return enabled ? snap : null;
}

export function useAppSelector<T>(selector: (store: AppState) => T): T {
  const read = useRef(selector);
  read.current = selector;
  const value = selector(state);
  const last = useRef(value);
  last.current = value;
  const [, refresh] = useState(0);
  useEffect(() => {
    const update = () => {
      const next = read.current(state);
      if (!Object.is(next, last.current)) {
        last.current = next;
        refresh((n) => n + 1);
      }
    };
    listeners.add(update);
    update();
    return () => { listeners.delete(update); };
  }, []);
  return value;
}

export function selectFrozenPlan(bid: string, planId: string | null): void {
  if (!state.branches.some((b) => b.id === bid)) return;
  const next = { ...state.frozenPlans };
  if (planId) next[bid] = planId;
  else delete next[bid];
  patchState({ frozenPlans: next });
}

export function setStoreLocale(locale: Locale): void {
  currentLocale = locale;
}

export function setBannerErr(text: string): void {
  if (state.bannerErr !== text) patchState({ bannerErr: text });
}

export function showToast(text: string, tone: ToastItem["tone"] = "default"): void {
  const id = ++toastSeq;
  patchState((cur) => ({ toasts: [...cur.toasts.slice(-2), { id, text, tone }] }));
  const timer = setTimeout(() => {
    toastTimers.delete(id);
    patchState((cur) => ({ toasts: cur.toasts.filter((x) => x.id !== id) }));
  }, 2600);
  toastTimers.set(id, timer);
}

function clearAllToasts(): void {
  for (const timer of toastTimers.values()) clearTimeout(timer);
  toastTimers.clear();
}

function updateComposer(sid: string, fn: (cur: ComposerDraft) => ComposerDraft): void {
  const cur = state.composers[sid] || emptyComposer();
  const next = fn(cur);
  if (next === cur) return;
  patchState({ composers: { ...state.composers, [sid]: next } });
}

function cleanupComposer(sid: string): void {
  if (state.frozenPlans[sid]) {
    const next = { ...state.frozenPlans };
    delete next[sid];
    patchState({ frozenPlans: next });
  }
  const existing = state.composers[sid];
  if (!existing) return;
  revokeAttachments(existing.attachments);
  const next = { ...state.composers };
  delete next[sid];
  patchState({ composers: next });
}

function syncTaskPolling(): void {
  const bid = state.activeId;
  const activeBranch = bid ? state.branches.find((b) => b.id === bid) : undefined;
  const shouldPoll =
    Boolean(state.authed && bid) &&
    (state.tasks.length > 0 ||
      activeBranch?.status === "running" ||
      activeBranch?.status === "pausing" ||
      Boolean(activeBranch?.runner_node_id));

  const nextKey = shouldPoll && bid ? `${bid}:${state.tasksOpen ? 1 : 0}` : "";
  if (nextKey === taskPollKey) return;
  if (taskPollTimer !== null) {
    clearInterval(taskPollTimer);
    taskPollTimer = null;
  }
  taskPollKey = nextKey;
  if (!shouldPoll || !bid) return;

  const includeOutput = state.tasksOpen;
  taskPollTimer = setInterval(() => {
    branchesApi.listBranchTasks(bid, includeOutput)
      .then((list) => {
        if (state.activeId === bid) {
          patchState({ tasks: list });
          syncTaskPolling();
        }
      })
      .catch(() => {});
  }, 2000);
}

export const selectHostCluster = (s: AppState) => PROXIED_NODE_ID ? s.hostClusterStatus : s.clusterStatus;

let clusterRead: Promise<void> | null = null;
let clusterEpoch = 0;
export function refreshClusterBadge(): Promise<void> {
  if (!clusterRead) {
    const epoch = clusterEpoch;
    clusterRead = readCluster(epoch).finally(() => {
      if (epoch === clusterEpoch) clusterRead = null;
    });
  }
  return clusterRead;
}

export async function refreshClusterAfterMutation(): Promise<void> {
  const epoch = clusterEpoch;
  if (clusterRead) await clusterRead;
  if (epoch === clusterEpoch) await refreshClusterBadge();
}

async function readCluster(epoch: number): Promise<void> {
  const [view, host] = await Promise.allSettled([
    clusterApi.clusterStatus(),
    PROXIED_NODE_ID ? clusterApi.clusterStatus({ scope: "host" }) : null,
  ]);
  if (epoch !== clusterEpoch) return;
  patchState({
    clusterError: view.status === "rejected" ? errorMessage(view.reason) : "",
    ...(view.status === "fulfilled" && { clusterStatus: view.value }),
    ...(host.status === "fulfilled" && host.value && { hostClusterStatus: host.value }),
  });
}

let restartPollTimer: ReturnType<typeof setTimeout> | null = null;
let restartPollToken = 0;

function stopRestartPolling(): void {
  restartPollToken += 1;
  if (restartPollTimer !== null) {
    clearTimeout(restartPollTimer);
    restartPollTimer = null;
  }
}

export function dismissRestartOverlay(): void {
  stopRestartPolling();
  const needReauth = state.restartState === "reauth" && !PROXIED_NODE_ID;
  patchState({ restartState: "idle", restartTargetVersion: null });
  if (needReauth) {
    setToken("");
    setAuthed(false);
  }
}

function beginRestartRecovery(targetVersion: string | null): void {
  if (state.restartState === "restarting") return;
  stopRestartPolling();
  const myToken = ++restartPollToken;
  const authToken = getToken();
  patchState({ restartState: "restarting", restartTargetVersion: targetVersion });
  let sawDisconnect = false;
  let attempts = 0;

  const poll = async () => {
    if (restartPollToken !== myToken) return;
    attempts += 1;
    try {
      const headers = new Headers();
      if (authToken) headers.set("Authorization", `Bearer ${authToken}`);
      const res = await fetch(resolveApiPath("/system/info", "view"), { headers, cache: "no-store" });
      if (restartPollToken !== myToken) return;
      if (res.status === 401) {
        stopRestartPolling();
        patchState({ restartState: "reauth" });
        return;
      }
      if (res.ok) {
        const info = (await res.json()) as SystemInfo;
        if (info.update_status.phase !== "restarting" || sawDisconnect) {
          stopRestartPolling();
          location.reload();
          return;
        }
      } else {
        sawDisconnect = true;
      }
    } catch {
      sawDisconnect = true;
    }
    if (restartPollToken !== myToken) return;
    if (attempts >= 45) {
      stopRestartPolling();
      patchState({ restartState: "reauth" });
      return;
    }
    restartPollTimer = setTimeout(() => void poll(), 1000);
  };

  restartPollTimer = setTimeout(() => void poll(), 1200);
}

export async function refreshSystemInfo(): Promise<SystemInfo | null> {
  try {
    const info = await systemApi.getSystemInfo();
    patchState({ systemInfo: info });
    return info;
  } catch {
    return null;
  }
}

export async function checkForUpdates(refresh = false, silent = false): Promise<UpdateCheck | null> {
  if (!silent) patchState({ updateChecking: true, updateCheckErr: "" });
  try {
    const data = await systemApi.checkSystemUpdates(refresh);
    patchState({ updateCheck: data, updateCheckErr: "" });
    return data;
  } catch (e) {
    if (!silent) patchState({ updateCheckErr: errorMessage(e) });
    return null;
  } finally {
    if (!silent) patchState({ updateChecking: false });
  }
}

export async function triggerSystemUpdate(): Promise<void> {
  const status = await systemApi.startSystemUpdate();
  patchState((cur) => ({
    systemInfo: cur.systemInfo ? { ...cur.systemInfo, update_status: status } : cur.systemInfo,
  }));
}

export async function triggerSystemRestart(): Promise<void> {
  const status = await systemApi.restartSystemService();
  patchState((cur) => ({
    systemInfo: cur.systemInfo ? { ...cur.systemInfo, update_status: status } : cur.systemInfo,
  }));
  beginRestartRecovery(null);
}

export function notifyServiceRestarting(): void {
  beginRestartRecovery(null);
}

export async function loadCatalog(): Promise<void> {
  const [providers, models, extensions] = await Promise.all([
    modelsApi.listProviders(true),
    modelsApi.listModels(true),
    extensionsApi.listExtensions().catch(() => [] as ExtensionSummary[]),
  ]);
  patchState({ providers, models, extensions });
}

let directoryRequest = 0;
export async function refreshCanvases(): Promise<CanvasTreeItem[]> {
  const request = ++directoryRequest;
  try {
    const list: CanvasTreeItem[] = [];
    let after: string | null = null;
    do {
      const page = await vfsApi.directoryIndex(after);
      if (request !== directoryRequest) return state.canvases;
      for (const entry of page.entries) {
        if (entry.entry_id) list.push({ id: entry.entry_id, title: entry.name, path: entry.path,
          parent_id: entry.parent_dir === "/_recovered" ? null : entry.parent_id, updated_at: entry.updated_at });
      }
      after = page.next;
    } while (after);
    list.sort((a, b) => a.path.localeCompare(b.path));
    let selected = state.activeCanvasId;
    try { selected ??= localStorage.getItem(scopedStorageKey("mygo_cid")); } catch {}
    patchState({ canvases: list, activeCanvasId: list.some((c) => c.id === selected) ? selected : null });
    return list;
  } catch (e) {
    if (request === directoryRequest) setBannerErr(errorMessage(e));
    return state.canvases;
  }
}

export function selectCanvas(canvasId: string | null): void {
  try {
    const key = scopedStorageKey("mygo_cid");
    if (canvasId) localStorage.setItem(key, canvasId);
    else localStorage.removeItem(key);
  } catch {}
  patchState({ activeCanvasId: canvasId || null });
}

function childPath(parent: string, name: string): string {
  if (!name.trim() || /[/\\]/.test(name) || name === "." || name === "..") throw new Error("Invalid directory name");
  return `${parent.replace(/\/$/, "")}/${name}`;
}

export async function createCanvas(title: string, parentId?: string | null): Promise<CanvasTreeItem | null> {
  setBannerErr("");
  try {
    const parent = parentId ? await vfsApi.getVfsEntry(parentId) : null;
    const entry = await vfsApi.makeVfsDirectory({ path: childPath(parent?.path || "/", title.trim()) });
    const list = await refreshCanvases();
    selectCanvas(entry.entry_id);
    return list.find((c) => c.id === entry.entry_id) || null;
  } catch (e) {
    setBannerErr(errorMessage(e));
    return null;
  }
}

export async function renameCanvas(canvasId: string, title: string): Promise<void> {
  const clean = title.trim();
  if (!clean) return;
  setBannerErr("");
  try {
    const current = await vfsApi.getVfsEntry(canvasId);
    await vfsApi.moveVfsTree({ from: current.path, to: childPath(current.parent_dir, clean) });
    await refreshCanvases();
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export async function deleteCanvas(canvasId: string): Promise<void> {
  setBannerErr("");
  try {
    const current = await vfsApi.getVfsEntry(canvasId);
    await vfsApi.deleteVfsEntry(current.path, true);
    await refreshCanvases();
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export function syncGlobal(): void {
  void globalSync?.sync();
}

async function fetchAllBranches(): Promise<BranchInfo[]> {
  const all: BranchInfo[] = [];
  let after = "";
  while (true) {
    const q = after ? `after=${encodeURIComponent(after)}&limit=200` : "limit=200";
    const page = await branchesApi.listBranches(q);
    all.push(...page);
    if (page.length < 200) break;
    after = page[page.length - 1].id;
  }
  return all;
}

async function syncVisibleCalls(
  bid: string,
  list: HistoryItem[],
  retryFailed = false,
  epoch = branchEpoch
): Promise<void> {
  if (branchEpoch !== epoch || state.activeId !== bid) return;
  if (retryFailed) failedCallIds.clear();

  const missing: string[] = [];
  const seen = new Set<string>();
  for (const item of list) {
    if (!item.run_id) continue;
    const callId = item.run_id;
    if (seen.has(callId)) continue;
    seen.add(callId);
    if (inFlightCallIds.has(callId)) continue;
    if (!retryFailed && failedCallIds.has(callId)) continue;
    const existing = state.callsById.get(callId);
    if (existing && existing.outcome !== "running") continue;
    missing.push(callId);
  }
  if (missing.length === 0) return;

  for (const id of missing) inFlightCallIds.add(id);
  const fetched: LlmCallInfo[] = [];
  try {
    for (let i = 0; i < missing.length; i += CALL_BATCH_SIZE) {
      if (branchEpoch !== epoch || state.activeId !== bid) return;
      const chunk = missing.slice(i, i + CALL_BATCH_SIZE);
      const params = new URLSearchParams({

        ids: chunk.join(","),
      });
      try {
        const batch = await branchesApi.listRuns(params.toString());
        if (branchEpoch !== epoch || state.activeId !== bid) return;
        const found = new Set<string>();
        for (const call of batch) {
          fetched.push(call);
          found.add(call.id);
        }
        for (const id of chunk) {
          if (!found.has(id)) failedCallIds.add(id);
        }
      } catch {
        if (branchEpoch === epoch && state.activeId === bid) {
          for (const id of chunk) failedCallIds.add(id);
        }
      }
    }
  } finally {
    if (branchEpoch === epoch && state.activeId === bid) {
      for (const id of missing) inFlightCallIds.delete(id);
    }
  }

  if (branchEpoch !== epoch || state.activeId !== bid || fetched.length === 0) return;
  const next = new Map(state.callsById);
  for (const c of fetched) next.set(c.id, c);
  patchState({ callsById: next });
}

function stopActiveBranch(): void {
  branchStop?.();
  branchStop = null;
  branchSync?.dispose();
  branchSync = null;
}

function startActiveBranch(bid: string | null): void {
  stopActiveBranch();
  const epoch = ++branchEpoch;
  inFlightCallIds.clear();
  failedCallIds.clear();

  if (!state.authed || !bid) {
    setDraft(null, true);
    patchState({
      loadingMore: false,
      tasksOpen: false,
      callsById: new Map(),
      itemsState: { bid: null, list: EMPTY_ITEMS },
      retryNotice: null,
      queuedIds: new Set(),
      tasks: [],
      summary: null,
      hasMore: false,
    });
    syncTaskPolling();
    return;
  }

  setDraft(null, true);
  patchState({
    loadingMore: false,
    tasksOpen: false,
    callsById: new Map(),
    itemsState: { bid, list: EMPTY_ITEMS },
    retryNotice: null,
    queuedIds: new Set(),
    tasks: [],
    summary: null,
    hasMore: false,
    bannerErr: "",
  });
  syncTaskPolling();

  let disposed = false;
  const ctrl = new AbortController();
  const isCurrent = () => !disposed && branchEpoch === epoch && state.activeId === bid;
  let inboxVersion = 0;
  let inboxLoading = false;
  const refreshInbox = async (): Promise<void> => {
    const version = ++inboxVersion;
    if (inboxLoading || !isCurrent()) return;
    inboxLoading = true;
    try {
      const ids = new Set<string>();
      let after: string | null = null;
      do {
        const page = await branchesApi.getQueuedInbox(bid, after, ctrl.signal);
        if (!isCurrent() || version !== inboxVersion) return;
        for (const item of page.items) ids.add(item.id);
        after = page.next;
      } while (after);
      patchState({ queuedIds: ids });
    } catch (err) {
      if (isCurrent()) setBannerErr(errorMessage(err));
    } finally {
      inboxLoading = false;
      if (isCurrent() && version !== inboxVersion) void refreshInbox();
    }
  };
  let sidecarInFlight = false;
  let sidecarAgain = false;

  const triggerSidecars = (): void => {
    if (disposed || branchEpoch !== epoch) return;
    if (sidecarInFlight) {
      sidecarAgain = true;
      return;
    }
    sidecarInFlight = true;
    void (async () => {
      try {
        const [sum, tlist] = await Promise.all([
          branchesApi.summarizeRuns(`branch_id=${encodeURIComponent(bid)}`, { signal: ctrl.signal }),
          branchesApi.listBranchTasks(bid, state.tasksOpen, { signal: ctrl.signal }),
        ]);
        if (disposed || branchEpoch !== epoch || state.activeId !== bid) return;
        patchState({ summary: sum, tasks: tlist });
        syncTaskPolling();
        const visible = state.itemsState.bid === bid ? state.itemsState.list : EMPTY_ITEMS;
        void syncVisibleCalls(bid, visible, true, epoch);
      } catch {
      } finally {
        sidecarInFlight = false;
        if (sidecarAgain && !disposed && branchEpoch === epoch) {
          sidecarAgain = false;
          triggerSidecars();
        }
      }
    })();
  };

  const closedCalls = new Set<string>();
  const closedItems = new Set<string>();
  const isCallClosed = (callId: string) => closedCalls.has(callId);

  const fetchHistoryPage = (query: string | URLSearchParams, signal = ctrl.signal) =>
    branchesApi.getBranchHistory(bid, query, signal);

  const sync = createBranchSync({
    fetchInitial: () => fetchHistoryPage("tail=true&limit=50"),
    fetchAfter: (afterId, expectedView) => {
      const params = new URLSearchParams({ limit: "200", view: expectedView });
      if (afterId) params.set("after", afterId);
      return fetchHistoryPage(params);
    },
    fetchBefore: (beforeId, expectedView, signal) => {
      const params = new URLSearchParams({ before: beforeId, limit: "50", view: expectedView });
      return fetchHistoryPage(params, signal);
    },
    onLoadingOlder: (loadingMore) => {
      if (state.activeId === bid && branchEpoch === epoch) patchState({ loadingMore });
    },
    onItems: (page, before) => {
      if (state.activeId !== bid || branchEpoch !== epoch) return;
      const curList = state.itemsState.bid === bid ? state.itemsState.list : EMPTY_ITEMS;
      const nextList = mergeItems(curList, page, before);
      patchState({ itemsState: { bid, list: nextList } });
      void syncVisibleCalls(bid, page, false, epoch);
    },
    onReplaceItems: (hist) => {
      if (state.activeId !== bid || branchEpoch !== epoch) return;
      patchState({ itemsState: { bid, list: hist } });
      void syncVisibleCalls(bid, hist, false, epoch);
    },
    onHasMore: (hasMore) => {
      if (state.activeId === bid && branchEpoch === epoch) patchState({ hasMore });
    },
    onSidecars: () => { void refreshInbox(); triggerSidecars(); },
    onError: (err) => {
      if (state.activeId === bid && branchEpoch === epoch) patchState({ bannerErr: err });
    },
  });
  branchSync = sync;
  sync.start();

  let sseView = "";
  connectSse(`/branches/${bid}/events`, {
    signal: ctrl.signal,
    onOpen: (view) => {
      sseView = view;
    },
    onStatus: (sseStatus) => {
      if (state.activeId === bid && branchEpoch === epoch) patchState({ sseStatus });
    },
    onEvent: (name, data) => {
      if (state.activeId !== bid || branchEpoch !== epoch) return;
      if (name === SSE.ready) {
        const br = data as BranchInfo;
        globalSync?.touchBranch(bid);
        setDraft(null, true);
        patchState((cur) => ({
          branches: cur.branches.map((b) => (b.id === br.id ? br : b)),
          retryNotice: null,
        }));
        syncTaskPolling();
        sync.onReady(sseView);
      } else if (name === SSE.streamSnapshot) {
        const snap = data as ActiveDraft;
        if (!isCallClosed(snap.run_id)) {
          const liveItems = Array.isArray(snap.items)
            ? snap.items.filter((d) => !closedItems.has(`${snap.run_id}:${d.output_index}`))
            : [];
          setDraft(liveItems.length ? { run_id: snap.run_id, items: liveItems } : null, true);
        }
      } else if (name === SSE.messageStarted) {
        const ev = data as DraftStartedEvent;
        if (isCallClosed(ev.run_id) || closedItems.has(`${ev.run_id}:${ev.output_index}`)) return;
        setDraft(applyDraftStarted(draftState, ev), true);
      } else if (name === SSE.messageDelta) {
        const ev = data as DraftDeltaEvent;
        if (isCallClosed(ev.run_id) || closedItems.has(`${ev.run_id}:${ev.output_index}`)) return;
        if (state.retryNotice !== null) patchState({ retryNotice: null });
        setDraft(applyDraftDelta(draftState, ev), false);
      } else if (name === SSE.streamClear) {
        const ev = data as { run_id?: string } | null;
        const clearId = ev?.run_id;
        if (clearId != null) {
          rememberBounded(closedCalls, clearId, MAX_CLOSED_CALLS);
          if (draftState && draftState.run_id === clearId) {
            setDraft(null, true);
          }
        }
      } else if (name === SSE.attemptRetry) {
        const ev = data as RetryNotice;
        if (draftState?.run_id != null) {
          rememberBounded(closedCalls, draftState.run_id, MAX_CLOSED_CALLS);
        }
        setDraft(null, true);
        patchState({ retryNotice: ev });
      } else if (name === SSE.messageSaved || name === SSE.inboxSaved) {
        const item = data as HistoryItem;
        if (item.inbox_id) {
          inboxVersion++;
          patchState({ queuedIds: new Set([...state.queuedIds, item.inbox_id]) });
        } else {
          const queued = item.consumed_inbox_id;
          if (queued) {
            sync.onWithdrawal(queued);
            inboxVersion++;
            const remaining = new Set(state.queuedIds);
            remaining.delete(queued);
            patchState({ queuedIds: remaining });
          } else if (state.queuedIds.size && ["user", "tool_result", "external_event"].includes(item.kind)) {
            void refreshInbox();
          }
        }
        sync.onLiveItem(item);
        const { next, droppedIndex } = dropDraftForSaved(draftState, item);
        if (droppedIndex !== null && item.run_id) {
          rememberBounded(closedItems, item.run_id + ":" + droppedIndex, MAX_CLOSED_ITEMS);
        }
        if (next !== draftState) setDraft(next, true);
        if (!item.inbox_id && item.run_id) triggerSidecars();
        publishWorkspace("branch.input", { branch_id: bid });
      } else if (name === SSE.inboxWithdrawn) {
        const ev = data as { id: string; inbox_id: string; view?: string };
        inboxVersion++;
        sync.onWithdrawal(ev.id, ev.view);
        const remaining = new Set(state.queuedIds);
        remaining.delete(ev.inbox_id);
        patchState({ queuedIds: remaining, itemsState: { bid, list: state.itemsState.list.filter((row) => row.id !== ev.id) } });
      } else if (name === SSE.branchStatus) {
        const ev = data as BranchStatusEvent;
        if (ev.status === "idle" || ev.status === "paused") {
          if (draftState?.run_id != null) {
            rememberBounded(closedCalls, draftState.run_id, MAX_CLOSED_CALLS);
          }
          setDraft(null, true);
        }
        globalSync?.touchBranch(bid);
        patchState((cur) => ({
          retryNotice: null,
          branches: cur.branches.map((b) =>
            b.id === bid
              ? {
                  ...b,
                  status: ev.status,
                  last_error: ev.reason || "",
                  updated_at: ev.updated_at ?? b.updated_at,
                  runner_node_id: ev.runner_node_id !== undefined ? ev.runner_node_id : b.runner_node_id,
                }
              : b
          ),
        }));
        syncTaskPolling();
        triggerSidecars();
      } else if (name === SSE.branchUpdated) {
        globalSync?.onEvent(SSE.branchUpdated, data as BranchInfo);
        syncTaskPolling();
      } else if (name === SSE.branchReset) {
        closedCalls.clear();
        closedItems.clear();
        setDraft(null, true);
        patchState({ retryNotice: null });
        void globalSync?.refreshBranch(bid);
        sync.onReset();
      } else if (name === SSE.resync) {
        patchState({ retryNotice: null });
        const evView =
          data && typeof data === "object" && typeof (data as { view?: unknown }).view === "string"
            ? (data as { view: string }).view
            : undefined;
        void globalSync?.refreshBranch(bid);
        sync.onResync(evView);
      }
    },
  });

  branchStop = () => {
    disposed = true;
    ctrl.abort();
  };
}

export function selectBranch(bid: string | null): void {
  if (bid) {
    try {
      localStorage.setItem(scopedStorageKey("mygo_bid"), String(bid));
    } catch {}
  }
  const br = bid ? state.branches.find((b) => b.id === bid) : undefined;
  const nextCanvasId = br ? br.directory_id || null : state.activeCanvasId;
  if (state.activeId === bid && state.activeCanvasId === nextCanvasId) return;
  if (nextCanvasId !== state.activeCanvasId) {
    try {
      if (nextCanvasId) localStorage.setItem(scopedStorageKey("mygo_cid"), nextCanvasId);
      else localStorage.removeItem(scopedStorageKey("mygo_cid"));
    } catch {}
  }
  patchState({ activeId: bid, activeCanvasId: nextCanvasId });
  startActiveBranch(bid);
}

function stopGlobal(): void {
  globalStop?.();
  globalStop = null;
  globalSync?.dispose();
  globalSync = null;
  stopActiveBranch();
  if (taskPollTimer !== null) {
    clearInterval(taskPollTimer);
    taskPollTimer = null;
  }
  taskPollKey = "";
  clearAllToasts();
}

function startGlobal(): void {
  stopGlobal();
  let alive = true;
  let selectedInitial = false;



  const onFocus = () => {
    if (document.visibilityState === "visible") void refreshClusterBadge();
  };
  const clusterTimer = setInterval(() => {
    if (document.visibilityState === "visible") void refreshClusterBadge();
  }, 20_000);
  window.addEventListener("focus", onFocus);
  document.addEventListener("visibilitychange", onFocus);

  const sync = createGlobalBranchSync({
    fetchBranches: fetchAllBranches,
    fetchBranch: (id) => branchesApi.getBranch(id),
    getBranch: (id) => state.branches.find((b) => b.id === id),
    onSnapshot: (merged) => {
      if (!alive) return;
      patchState({ branches: merged });
      syncTaskPolling();
      if (!selectedInitial) {
        if (state.activeId != null) {
          selectedInitial = true;
        } else {
          let saved: string | null = null;
          try {
            saved = localStorage.getItem(scopedStorageKey("mygo_bid"));
          } catch {}
          const chosen =
            merged.find((b) => b.id === saved) ||
            merged.toSorted((a, b) => b.updated_at - a.updated_at)[0];
          if (chosen) {
            selectedInitial = true;
            selectBranch(chosen.id);
          }
        }
      } else if (state.activeId != null && !merged.some((b) => b.id === state.activeId)) {
        cleanupComposer(state.activeId);
        selectBranch(null);
      }
    },
    onLocalPatchApplied: (updated) => {
      if (!alive) return;
      patchState((cur) => ({
        branches: applyLocalPatch(cur.branches, updated),
      }));
      syncTaskPolling();
    },
    onDelta: (name, data) => {
      if (!alive) return;
      patchState((cur) => ({
        branches: applyBranchEvent(cur.branches, name, data),
      }));
      syncTaskPolling();
    },
    onDeleted: (id) => {
      if (!alive) return;
      cleanupComposer(id);
      if (state.activeId === id) selectBranch(null);
    },
    onError: (err) => {
      if (alive) setBannerErr(err);
    },
  });
  globalSync = sync;
  void refreshSystemInfo().then((info) => {
    if (info?.can_update) void checkForUpdates(false, true);
  });


  const ctrl = new AbortController();
  let needsBranchList = false;
  let invalidateTimer: ReturnType<typeof setTimeout> | null = null;
  const changedBranches = new Set<string>();
  let directoryTreeChanged = false;

  const flushChanges = () => {
    invalidateTimer = null;
    const bids = [...changedBranches];

    changedBranches.clear();
    if (directoryTreeChanged) {
      directoryTreeChanged = false;
      void refreshCanvases();
    }
    if (needsBranchList) {
      needsBranchList = false;
      void sync.sync();
    } else {
      for (const id of bids) {
        void sync.refreshBranch(id).then(() => {
          if (!alive || state.activeId !== id) return;
          const branch = state.branches.find((b) => b.id === id);
          const tail = state.itemsState.list.findLast((row) => !row.inbox_id);
          if (branch && branch.head_message_id !== (tail?.id ?? null)) branchSync?.onResync();
        });
      }
    }

  };
  connectSse("/events", {
    signal: ctrl.signal,
    onStatus: (globalSseStatus) => {
      if (alive) patchState({ globalSseStatus });
    },
    onEvent: (name, data) => {
      if (!alive) return;
      if (name === SSE.ready || name === SSE.resync) {
        invalidateExtensionFrames();
        publishWorkspace(SSE.resync, data as { commit_cursor?: number });
        void sync.sync();
        void refreshCanvases();
        void refreshClusterBadge();
        void loadCatalog().catch(() => {});
      } else if (name === SSE.commandCommitted) {

        publishWorkspace(name, data as CommandReceipt);
      } else if (name === SSE.workspaceChanged) {
        const change = data as WorkspaceChange;
        publishWorkspace(name, change);
        // Structural directory changes include the directory itself and its old/new parents.
        const directories = new Set(change.directory_ids);
        if (change.entry_ids?.some((id) => directories.has(id))) directoryTreeChanged = true;
        for (const id of change.branch_ids ?? []) {
          if (state.branches.some((b) => b.id === id)) changedBranches.add(id);
          else needsBranchList = true;
        }
        if (!invalidateTimer && (changedBranches.size || directoryTreeChanged || needsBranchList)) {
          invalidateTimer = setTimeout(() => void flushChanges(), 25);
        }
      } else if (name === SSE.branchCreated || name === SSE.branchUpdated) {
        sync.onEvent(name, data as BranchInfo);
      } else if (name === SSE.branchStatus) {
        sync.onEvent(name, data as BranchStatusEvent);
      } else if (name === SSE.branchDeleted) {
        sync.onEvent(name, data as BranchDeletedEvent);
      } else if (name === SSE.skillsUpdated) {
        publishWorkspace(name, data);
      } else if (name === SSE.extensionUpdated || name === SSE.extensionDeleted) {
        invalidateExtensionFrames((data as { id?: string }).id);
        publishWorkspace(name, data);
        void loadCatalog().catch(() => {});
      } else if (name === SSE.catalogUpdated) {
        publishWorkspace(name, data);
        void loadCatalog().catch(() => {});
      } else if (name === SSE.clusterUpdated) {
        invalidateExtensionFrames();
        publishWorkspace(name, data);
        void refreshClusterBadge();
      } else if (name === SSE.mcpUpdated) {
        patchState((cur) => ({ mcpRefreshNonce: cur.mcpRefreshNonce + 1 }));
      } else if (name === SSE.systemUpdate) {
        const status = data as UpdateJobStatus;
        patchState((cur) => ({
          systemInfo: cur.systemInfo ? { ...cur.systemInfo, update_status: status } : cur.systemInfo,
        }));
        if (status.phase === "restarting") {
          beginRestartRecovery(status.target_version);
        } else if (status.phase === "updated") {
          void checkForUpdates(true, true);
        }
      }
    },
  });

  if (state.activeId) startActiveBranch(state.activeId);

  globalStop = () => {
    alive = false;
    if (invalidateTimer !== null) clearTimeout(invalidateTimer);
    clearInterval(clusterTimer);
    window.removeEventListener("focus", onFocus);
    document.removeEventListener("visibilitychange", onFocus);
    ctrl.abort();
  };
}

export function setAuthed(authed: boolean): void {
  if (state.authed === authed) return;
  patchState({ authed });
  if (authed) {
    startGlobal();
  } else {
    invalidateExtensionFrames();
    stopGlobal();
    clusterEpoch++;
    clusterRead = null;
    setDraft(null, true);
    patchState({
      clusterStatus: null, hostClusterStatus: null, clusterError: "",
      itemsState: { bid: null, list: EMPTY_ITEMS },
      retryNotice: null,
      queuedIds: new Set(),
      frozenPlans: {},
      tasks: [],
      summary: null,
      hasMore: false,
      callsById: new Map(),
    });
  }
}

export function signOut(): void {
  setToken("");
  setAuthed(false);
}

export function initAuth(): void {
  setUnauthorizedHandler(() => {
    if (state.restartState === "restarting") {
      stopRestartPolling();
      patchState({ restartState: "reauth" });
      return;
    }
    setAuthed(false);
  });
  const token = getToken();
  if (PROXIED_NODE_ID) {
    void clusterApi.clusterStatus({ token, scope: "host" })
      .then((hostStatus) => patchState({ hostClusterStatus: hostStatus }))
      .catch(() => {});
  }
  clusterApi.clusterStatus({ token })
    .then((status) => {
      persistHashToken();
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
      patchState({ clusterStatus: status });
      setAuthed(true);
    })
    .catch((e) => {
      if (e instanceof ApiError && e.status === 401) {
        setToken("");
        setAuthed(false);
      } else {
        setBannerErr(errorMessage(e));
        if (PROXIED_NODE_ID) setAuthed(true);
      }
    });
}

export function onChangeRunNode(bid: string, node: string): void {
  const next = { ...state.runNodeByBid };
  if (node) next[bid] = node;
  else delete next[bid];
  patchState({ runNodeByBid: next });
}

export function onToggleTasksOpen(open: boolean): void {
  patchState({ tasksOpen: open });
  syncTaskPolling();
  const bid = state.activeId;
  if (open && bid) {
    branchesApi.listBranchTasks(bid, true)
      .then((list) => {
        if (state.activeId === bid) {
          patchState({ tasks: list });
          syncTaskPolling();
        }
      })
      .catch(() => {});
  }
}

export interface CreateBranchOpts {
  title?: string;
  directory_id?: string | null;
  model_id?: string;
  reasoning_effort?: string | null;
  cache_ttl?: string | null;
  head_message_id?: string | null;
  from_branch_id?: string | null;
  select?: boolean;
}

export async function createBranch(
  opts?: CreateBranchOpts
): Promise<{ status: "ok"; branch: BranchInfo } | { status: "no_models" | "error" }> {
  setBannerErr("");
  try {
    const body: Parameters<typeof branchesApi.createBranch>[0] = {};
    if (opts?.title) body.title = opts.title;
    if (opts?.directory_id !== undefined) body.directory_id = opts.directory_id || "";
    else if (!opts?.from_branch_id) body.directory_id = state.activeCanvasId || "";
    if (opts?.head_message_id) body.head_message_id = opts.head_message_id;
    if (opts?.from_branch_id) body.from_branch_id = opts.from_branch_id;

    if (opts?.model_id) {
      body.model_id = opts.model_id;
      if (opts.reasoning_effort !== undefined) body.reasoning_effort = opts.reasoning_effort;
      if (opts.cache_ttl !== undefined) body.cache_ttl = opts.cache_ttl;
    } else if (!opts?.from_branch_id) {
      const available = state.models.filter((x) => !x.archived_at && !x.provider_archived_at);
      if (available.length === 0) {
        setBannerErr(msg("Add an active model before creating a branch."));
        return { status: "no_models" };
      }
      let savedModelId: string | null = null;
      let savedEffort: string | null = null;
      let savedCacheTtl: string | null = null;
      try {
        savedModelId = localStorage.getItem(scopedStorageKey("mygo_last_model_id"));
        savedEffort = localStorage.getItem(scopedStorageKey("mygo_last_reasoning_effort"));
        savedCacheTtl = localStorage.getItem(scopedStorageKey("mygo_last_cache_ttl"));
      } catch {}
      const selected =
        (savedModelId ? available.find((x) => x.id === savedModelId) : undefined) || available[0];
      body.model_id = selected.id;
      if (savedEffort && selected.reasoning_efforts.includes(savedEffort)) {
        body.reasoning_effort = savedEffort;
      }
      if (savedCacheTtl && selected.cache_ttls?.includes(savedCacheTtl)) {
        body.cache_ttl = savedCacheTtl;
      }
    }

    const br = await branchesApi.createBranch(body);
    try {
      localStorage.setItem(scopedStorageKey("mygo_last_model_id"), br.model_id);
      if (br.reasoning_effort) localStorage.setItem(scopedStorageKey("mygo_last_reasoning_effort"), br.reasoning_effort);
      if (br.cache_ttl) localStorage.setItem(scopedStorageKey("mygo_last_cache_ttl"), br.cache_ttl);
    } catch {}
    const added = globalSync
      ? globalSync.onLocalCreated(br)
      : (patchState((cur) => ({ branches: applyBranchEvent(cur.branches, SSE.branchCreated, br) })), true);
    if (added && opts?.select !== false) selectBranch(br.id);
    return { status: "ok", branch: br };
  } catch (e) {
    setBannerErr(errorMessage(e));
    return { status: "error" };
  }
}

export async function deleteBranch(bid: string): Promise<void> {
  setBannerErr("");
  try {
    await branchesApi.deleteBranch(bid);
    if (globalSync) {
      globalSync.onEvent(SSE.branchDeleted, { id: bid });
    } else {
      cleanupComposer(bid);
      patchState((cur) => ({ branches: applyBranchEvent(cur.branches, SSE.branchDeleted, { id: bid }) }));
      if (state.activeId === bid) selectBranch(null);
    }

  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export async function patchBranch(
  bid: string,
  patch: branchesApi.PatchBranchInput
): Promise<void> {
  setBannerErr("");
  const baseVersion = globalSync?.getBranchVersion(bid) ?? 0;
  try {
    const updated = await branchesApi.patchBranch(bid, patch);
    if (patch.model_id !== undefined || patch.reasoning_effort !== undefined || patch.cache_ttl !== undefined) {
      try {
        localStorage.setItem(scopedStorageKey("mygo_last_model_id"), updated.model_id);
        if (updated.reasoning_effort) {
          localStorage.setItem(scopedStorageKey("mygo_last_reasoning_effort"), updated.reasoning_effort);
        } else {
          localStorage.removeItem(scopedStorageKey("mygo_last_reasoning_effort"));
        }
        if (updated.cache_ttl) {
          localStorage.setItem(scopedStorageKey("mygo_last_cache_ttl"), updated.cache_ttl);
        } else {
          localStorage.removeItem(scopedStorageKey("mygo_last_cache_ttl"));
        }
      } catch {}
    }
    if (globalSync) globalSync.onLocalPatch(updated, baseVersion);
    else patchState((cur) => ({ branches: applyLocalPatch(cur.branches, updated) }));
    if (patch.head_message_id !== undefined && bid === state.activeId) {
      branchSync?.onReset();
    }
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export async function loadMore(): Promise<void> {
  const bid = state.activeId;
  if (bid && state.itemsState.bid === bid && state.itemsState.list.length) {
    await branchSync?.loadOlder(state.itemsState.list[0].id);
  }
}

export function withdrawActiveMsg(inboxId: string): void {
  const bid = state.activeId;
  if (!bid) return;
  void branchesApi.withdrawBranchInput(bid, inboxId)
    .then(() => showToast(msg("Message withdrawn")))
    .catch((e) => setBannerErr(errorMessage(e)));
}

export function resumeBranch(bid: string): void {
  const reviewed = state.frozenPlans[bid];
  if (reviewed) {
    void sendFrozenPlan(bid, reviewed).catch((e) => setBannerErr(errorMessage(e)));
    return;
  }
  const targetNode = state.runNodeByBid[bid];
  void branchesApi.postBranchRun(bid, targetNode ? { node: targetNode } : {}).catch((e) => setBannerErr(errorMessage(e)));
}

export function pauseBranch(bid: string, mode: "soft" | "hard"): void {
  void branchesApi.pauseBranchRun(bid, `mode=${mode}`).catch((e) =>
    setBannerErr(errorMessage(e))
  );
}

export function killTask(bid: string, tid: string): void {
  void branchesApi.stopBranchTask(bid, tid).catch((e) =>
    setBannerErr(errorMessage(e))
  );
}

export function onChangeText(bid: string, text: string): void {
  updateComposer(bid, (c) => ({
    ...c,
    text,
    version: (c.version ?? 0) + 1,
    textVersion: (c.textVersion ?? 0) + 1,
    pending: null,
    error: "",
  }));
}

export function onRemoveAttachment(bid: string, aid: string): void {
  updateComposer(bid, (c) => {
    const target = c.attachments.find((a) => a.id === aid);
    if (target?.preview) URL.revokeObjectURL(target.preview);
    return {
      ...c,
      attachments: c.attachments.filter((a) => a.id !== aid),
      version: (c.version ?? 0) + 1,
      pending: null,
      error: "",
    };
  });
}

export function onAttachNodeRef(bid: string, node: ComposerNodeRef): void {
  updateComposer(bid, (c) => {
    const prev = c.nodeRefs || [];
    if (prev.some((x) => x.id === node.id)) return c;
    return {
      ...c,
      nodeRefs: [...prev, node],
      version: (c.version ?? 0) + 1,
      pending: null,
      error: "",
    };
  });
}

export function onRemoveNodeRef(bid: string, nodeId: string): void {
  updateComposer(bid, (c) => {
    const prev = c.nodeRefs || [];
    if (!prev.some((x) => x.id === nodeId)) return c;
    return {
      ...c,
      nodeRefs: prev.filter((x) => x.id !== nodeId),
      version: (c.version ?? 0) + 1,
      pending: null,
      error: "",
    };
  });
}

export async function onUploadFiles(
  targetBid: string,
  files: FileList | File[] | null
): Promise<ComposerAttachment[]> {
  const list = Array.from(files || []).filter((f) => f && f.size > 0);
  if (!list.length) {
    updateComposer(targetBid, (c) => ({
      ...c,
      error: currentLocale === "zh" ? "请选择非空文件上传。" : "Please select a non-empty file.",
    }));
    return [];
  }
  updateComposer(targetBid, (c) => ({ ...c, error: "" }));
  patchState((cur) => ({
    uploadingByBid: { ...cur.uploadingByBid, [targetBid]: (cur.uploadingByBid[targetBid] || 0) + 1 },
  }));

  const uploadedList: ComposerAttachment[] = [];
  try {
    for (const file of list) {
      const mime = file.type || "application/octet-stream";
      const res = await uploadFile(file, mime);
      const major = (res.mime_type || mime).split("/")[0];
      const kind: MediaKind | "file" =
        major === "image" || major === "audio" || major === "video" ? (major as MediaKind) : "file";
      const preview = kind === "image" ? URL.createObjectURL(file) : null;
      if (!state.branches.some((b) => b.id === targetBid)) {
        if (preview) URL.revokeObjectURL(preview);
        return uploadedList;
      }
      const displayName = res.filename || file.name || `${kind}-${res.upload_id}`;
      const attItem: ComposerAttachment = {
        id: res.upload_id,
        kind,
        name: displayName,
        mime_type: res.mime_type || mime,

        preview,
      };
      uploadedList.push(attItem);
      updateComposer(targetBid, (draft) => ({
        ...draft,
        attachments: [...draft.attachments, attItem],
        version: draft.version + 1,
        pending: null,
      }));
    }
    return uploadedList;
  } catch (e) {
    updateComposer(targetBid, (c) => ({ ...c, error: errorMessage(e) }));
    return uploadedList;
  } finally {
    patchState((cur) => {
      const nextCount = (cur.uploadingByBid[targetBid] || 1) - 1;
      if (nextCount <= 0) {
        const copy = { ...cur.uploadingByBid };
        delete copy[targetBid];
        return { uploadingByBid: copy };
      }
      return { uploadingByBid: { ...cur.uploadingByBid, [targetBid]: nextCount } };
    });
  }
}

export async function sendFrozenPlan(bid: string, planId: string): Promise<void> {
  const node = state.runNodeByBid[bid];
  const version = globalSync?.getBranchVersion(bid) ?? 0;
  const updated = await branchesApi.postBranchRun(bid, { plan_id: planId, ...(node ? { node } : {}) });
  globalSync?.onLocalPatch(updated, version);
  if (state.frozenPlans[bid] === planId) selectFrozenPlan(bid, null);
}

export async function onSubmitComposer(bid: string, startRun: boolean): Promise<boolean> {
  if (state.sendingByBid[bid] || state.uploadingByBid[bid]) return false;
  const branch = state.branches.find((b) => b.id === bid);
  if (!branch) return false;
  const draft = state.composers[bid] || emptyComposer();
  const content = buildContentBlocks(draft);
  const entryIds = (draft.nodeRefs || []).map((n) => n.id);
  const hasInput = Boolean(content.length || entryIds.length);
  if (!hasInput && !startRun) return false;
  const reviewed = state.frozenPlans[bid];
  if (startRun && reviewed && hasInput) {
    updateComposer(bid, (c) => ({ ...c, error: currentLocale === "zh"
      ? "请在上下文透视中发送已冻结的输入，或返回实时预览后再提交新草稿。"
      : "Open Context X-Ray to send the frozen input or return to live preview before submitting this draft." }));
    return false;
  }
  const stillExists = () => state.branches.some((b) => b.id === bid);
  patchState((s) => ({ sendingByBid: { ...s.sendingByBid, [bid]: true } }));
  updateComposer(bid, (c) => ({ ...c, error: "" }));
  let queued = false;
  try {
    if (hasInput) {
      const body = { content, entry_ids: entryIds };
      const signature = JSON.stringify(body);
      const key = draft.pending?.contentJson === signature ? draft.pending.key : makeIdempotencyKey();
      const snapshot: SubmittedComposerSnapshot = {
        key, version: draft.version, textVersion: draft.textVersion,
        attachmentIds: new Set(draft.attachments.map((a) => a.id)), nodeRefIds: new Set(entryIds),
      };
      updateComposer(bid, (c) => ({ ...c, pending: { key, contentJson: signature } }));
      await branchesApi.enqueueBranchInput(bid, body, { headers: { "Idempotency-Key": key } });
      if (!stillExists()) return false;
      queued = true;
      updateComposer(bid, (c) => {
        const { next, removed } = reconcileSubmittedComposer(c, snapshot);
        revokeAttachments(removed);
        return next;
      });
    }
    if (startRun) {
      if (reviewed) await sendFrozenPlan(bid, reviewed);
      else {
        const node = state.runNodeByBid[bid];
        await branchesApi.postBranchRun(bid, node ? { node } : {});
      }
    }
    return true;
  } catch (err) {
    if (stillExists()) updateComposer(bid, (c) => ({ ...c,
      error: (queued && startRun ? msg("Message queued, but failed to start run:") + " " : "") + errorMessage(err),
    }));
    return false;
  } finally {
    patchState((s) => ({ sendingByBid: { ...s.sendingByBid, [bid]: false } }));
  }
}
