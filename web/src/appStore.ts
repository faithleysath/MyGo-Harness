import { useEffect, useState } from "preact/hooks";
import {
  ApiError,
  PROXIED_NODE_ID,
  apiFetch,
  apiFetchWithHeaders,
  connectSse,
  discardHashToken,
  errorMessage,
  getToken,
  makeIdempotencyKey,
  persistHashToken,
  resolveApiPath,
  scopedStorageKey,
  setToken,
  setUnauthorizedHandler,
} from "./api.ts";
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
import type {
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
import type { ToastItem } from "./ui.tsx";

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
  contextRefreshNonce: number;
  graphRefreshNonce: number;
  vfsRefreshNonce: number;
  skillsRefreshNonce: number;
  sseStatus: SseStatus;
  globalSseStatus: SseStatus;
  bannerErr: string;
  toasts: ToastItem[];
  composers: Record<string, ComposerDraft>;
  uploadingByBid: Record<string, number>;
  sendingByBid: Record<string, boolean>;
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
    contextRefreshNonce: 0,
    graphRefreshNonce: 0,
    vfsRefreshNonce: 0,
    skillsRefreshNonce: 0,
    sseStatus: "open",
    globalSseStatus: "open",
    bannerErr: "",
    toasts: [],
    composers: {},
    uploadingByBid: {},
    sendingByBid: {},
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

export function useAppState(): AppState {
  const [snap, setSnap] = useState<AppState>(state);
  useEffect(() => {
    const onChange = () => setSnap(state);
    listeners.add(onChange);
    if (snap !== state) setSnap(state);
    return () => {
      listeners.delete(onChange);
    };
  }, []);
  return snap;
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

  const query = state.tasksOpen ? "?include_output=true" : "";
  taskPollTimer = setInterval(() => {
    apiFetch<ActiveTask[]>(`/branches/${bid}/tasks${query}`)
      .then((list) => {
        if (state.activeId === bid) {
          patchState({ tasks: list });
          syncTaskPolling();
        }
      })
      .catch(() => {});
  }, 2000);
}

export async function refreshClusterBadge(): Promise<void> {
  if (!PROXIED_NODE_ID) {
    try {
      const status = await apiFetch<ClusterStatus>("/cluster");
      patchState({ clusterStatus: status, hostClusterStatus: status });
    } catch {}
    return;
  }
  const [viewRes, hostRes] = await Promise.allSettled([
    apiFetch<ClusterStatus>("/cluster"),
    apiFetch<ClusterStatus>("/cluster", { scope: "host" }),
  ]);
  const delta: Partial<AppState> = {};
  if (viewRes.status === "fulfilled") delta.clusterStatus = viewRes.value;
  if (hostRes.status === "fulfilled") delta.hostClusterStatus = hostRes.value;
  if (delta.clusterStatus || delta.hostClusterStatus) patchState(delta);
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
    const info = await apiFetch<SystemInfo>("/system/info");
    patchState({ systemInfo: info });
    return info;
  } catch {
    return null;
  }
}

export async function checkForUpdates(refresh = false, silent = false): Promise<UpdateCheck | null> {
  if (!silent) patchState({ updateChecking: true, updateCheckErr: "" });
  try {
    const data = await apiFetch<UpdateCheck>(`/system/updates${refresh ? "?refresh=1" : ""}`);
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
  const status = await apiFetch<UpdateJobStatus>("/system/update", { method: "POST" });
  patchState((cur) => ({
    systemInfo: cur.systemInfo ? { ...cur.systemInfo, update_status: status } : cur.systemInfo,
  }));
}

export async function triggerSystemRestart(): Promise<void> {
  const status = await apiFetch<UpdateJobStatus>("/system/restart", { method: "POST" });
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
    apiFetch<ProviderInfo[]>("/providers?include_archived=true"),
    apiFetch<ModelInfo[]>("/models?include_archived=true"),
    apiFetch<ExtensionSummary[]>("/extensions").catch(() => [] as ExtensionSummary[]),
  ]);
  patchState({ providers, models, extensions });
}

export function bumpGraphRefresh(): void {
  patchState((cur) => ({ graphRefreshNonce: cur.graphRefreshNonce + 1 }));
}

export async function refreshCanvases(): Promise<CanvasTreeItem[]> {
  try {
    const resp = await apiFetch<{ canvases: CanvasTreeItem[] }>("/blocks/canvases");
    const list = resp.canvases || [];
    patchState((cur) => {
      let nextCid = cur.activeCanvasId;
      if (nextCid && !list.some((c) => c.id === nextCid)) {
        nextCid = null;
      }
      if (!nextCid && list.length > 0) {
        let savedCid: string | null = null;
        try {
          savedCid = localStorage.getItem(scopedStorageKey("mygo_cid"));
        } catch {}
        nextCid = (savedCid && list.find((c) => c.id === savedCid)?.id) || list[0].id;
      }
      return { canvases: list, activeCanvasId: nextCid };
    });
    return list;
  } catch {
    return state.canvases;
  }
}

export function selectCanvas(canvasId: string | null): void {
  if (canvasId) {
    try {
      localStorage.setItem(scopedStorageKey("mygo_cid"), canvasId);
    } catch {}
  }
  if (state.activeCanvasId === canvasId) return;
  patchState((cur) => ({ activeCanvasId: canvasId, graphRefreshNonce: cur.graphRefreshNonce + 1 }));
}

export async function createCanvas(title: string, parentId?: string | null): Promise<CanvasTreeItem | null> {
  setBannerErr("");
  try {
    const blk = await apiFetch<{ id: string }>("/blocks", {
      method: "POST",
      body: {
        kind: "canvas",
        title: title.trim() || (currentLocale === "zh" ? "未命名画布" : "Untitled Canvas"),
        ...(parentId ? { parent_id: parentId } : {}),
      },
    });
    const list = await refreshCanvases();
    selectCanvas(blk.id);
    bumpGraphRefresh();
    return list.find((c) => c.id === blk.id) || null;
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
    await apiFetch(`/blocks/${encodeURIComponent(canvasId)}`, {
      method: "PATCH",
      body: { title: clean },
    });
    await refreshCanvases();
    bumpGraphRefresh();
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export async function deleteCanvas(canvasId: string): Promise<void> {
  setBannerErr("");
  try {
    await apiFetch(`/blocks/${encodeURIComponent(canvasId)}`, { method: "DELETE" });
    await refreshCanvases();
    bumpGraphRefresh();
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
    const page = await apiFetch<BranchInfo[]>(`/branches?${q}`);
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
    if (item.kind !== "assistant_message" || item.llm_call_id == null) continue;
    const callId = item.llm_call_id;
    if (seen.has(callId)) continue;
    seen.add(callId);
    if (inFlightCallIds.has(callId)) continue;
    if (!retryFailed && failedCallIds.has(callId)) continue;
    const existing = state.callsById.get(callId);
    if (existing && existing.status !== "in_flight") continue;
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
        branch_id: bid,
        ids: chunk.join(","),
      });
      try {
        const batch = await apiFetch<LlmCallInfo[]>(`/calls?${params.toString()}`);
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
        const [queued, sum, tlist] = await Promise.all([
          apiFetch<HistoryItem[]>(`/branches/${bid}/messages?status=queued&limit=200`),
          apiFetch<CallsSummary>(`/calls/summary?branch_id=${encodeURIComponent(bid)}`),
          apiFetch<ActiveTask[]>(`/branches/${bid}/tasks${state.tasksOpen ? "?include_output=true" : ""}`),
        ]);
        if (disposed || branchEpoch !== epoch || state.activeId !== bid) return;
        patchState((cur) => ({
          queuedIds: new Set(queued.map((m) => m.id)),
          summary: sum,
          tasks: tlist,
          contextRefreshNonce: cur.contextRefreshNonce + 1,
          graphRefreshNonce: cur.graphRefreshNonce + 1,
        }));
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

  const fetchHistoryPage = async (url: string, signal?: AbortSignal) => {
    const { data, headers } = await apiFetchWithHeaders<HistoryItem[]>(url, { signal });
    return { items: data, view: headers.get("X-History-View") || "" };
  };

  const sync = createBranchSync({
    fetchInitial: () => fetchHistoryPage(`/branches/${bid}/history?tail=true&limit=50`),
    fetchAfter: (afterId, expectedView) => {
      const params = new URLSearchParams({ limit: "200", view: expectedView });
      if (afterId) params.set("after", afterId);
      return fetchHistoryPage(`/branches/${bid}/history?${params.toString()}`);
    },
    fetchBefore: (beforeId, expectedView, signal) => {
      const params = new URLSearchParams({ before: beforeId, limit: "50", view: expectedView });
      return fetchHistoryPage(`/branches/${bid}/history?${params.toString()}`, signal);
    },
    onLoadingOlder: (loadingMore) => {
      if (state.activeId === bid && branchEpoch === epoch) patchState({ loadingMore });
    },
    onItems: (page) => {
      if (state.activeId !== bid || branchEpoch !== epoch) return;
      const curList = state.itemsState.bid === bid ? state.itemsState.list : EMPTY_ITEMS;
      const nextList = mergeItems(curList, page);
      patchState({ itemsState: { bid, list: nextList } });
      void syncVisibleCalls(bid, nextList, false, epoch);
    },
    onReplaceItems: (hist) => {
      if (state.activeId !== bid || branchEpoch !== epoch) return;
      patchState({ itemsState: { bid, list: hist } });
      void syncVisibleCalls(bid, hist, false, epoch);
    },
    onHasMore: (hasMore) => {
      if (state.activeId === bid && branchEpoch === epoch) patchState({ hasMore });
    },
    onSidecars: triggerSidecars,
    onError: (err) => {
      if (state.activeId === bid && branchEpoch === epoch) patchState({ bannerErr: err });
    },
  });
  branchSync = sync;
  sync.start();

  let sseView = "";
  const ctrl = new AbortController();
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
      if (name === "ready") {
        const br = data as BranchInfo;
        globalSync?.touchBranch(bid);
        setDraft(null, true);
        patchState((cur) => ({
          branches: cur.branches.map((b) => (b.id === br.id ? br : b)),
          retryNotice: null,
        }));
        syncTaskPolling();
        sync.onReady(sseView);
      } else if (name === "stream.snapshot") {
        const snap = data as ActiveDraft;
        if (!isCallClosed(snap.llm_call_id)) {
          const liveItems = Array.isArray(snap.items)
            ? snap.items.filter((d) => !closedItems.has(`${snap.llm_call_id}:${d.output_index}`))
            : [];
          setDraft(liveItems.length ? { llm_call_id: snap.llm_call_id, items: liveItems } : null, true);
        }
      } else if (name === "item.started") {
        const ev = data as DraftStartedEvent;
        if (isCallClosed(ev.llm_call_id) || closedItems.has(`${ev.llm_call_id}:${ev.output_index}`)) return;
        setDraft(applyDraftStarted(draftState, ev), true);
      } else if (name === "item.delta") {
        const ev = data as DraftDeltaEvent;
        if (isCallClosed(ev.llm_call_id) || closedItems.has(`${ev.llm_call_id}:${ev.output_index}`)) return;
        if (state.retryNotice !== null) patchState({ retryNotice: null });
        setDraft(applyDraftDelta(draftState, ev), false);
      } else if (name === "stream.clear") {
        const ev = data as { llm_call_id?: string } | null;
        const clearId = ev?.llm_call_id;
        if (clearId != null) {
          rememberBounded(closedCalls, clearId, MAX_CLOSED_CALLS);
          if (draftState && draftState.llm_call_id === clearId) {
            setDraft(null, true);
          }
        }
      } else if (name === "attempt.retry") {
        const ev = data as RetryNotice;
        if (draftState?.llm_call_id != null) {
          rememberBounded(closedCalls, draftState.llm_call_id, MAX_CLOSED_CALLS);
        }
        setDraft(null, true);
        patchState({ retryNotice: ev });
      } else if (name === "item.saved") {
        const item = data as HistoryItem;
        sync.onLiveItem(item);
        const { next, droppedIndex } = dropDraftForSaved(draftState, item);
        if (droppedIndex !== null && item.llm_call_id != null) {
          rememberBounded(closedItems, `${item.llm_call_id}:${droppedIndex}`, MAX_CLOSED_ITEMS);
        }
        if (next !== draftState) setDraft(next, true);
        if (item.kind === "user_message") {
          patchState((cur) => ({ queuedIds: new Set([...cur.queuedIds, item.id]) }));
        } else if (item.kind === "withdrawal" && item.target_id) {
          const targetId = item.target_id;
          patchState((cur) => {
            const q = new Set(cur.queuedIds);
            q.delete(targetId);
            return { queuedIds: q };
          });
        } else {
          triggerSidecars();
        }
      } else if (name === "branch.status") {
        const ev = data as BranchStatusEvent;
        if (ev.status === "idle" || ev.status === "paused") {
          if (draftState?.llm_call_id != null) {
            rememberBounded(closedCalls, draftState.llm_call_id, MAX_CLOSED_CALLS);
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
      } else if (name === "graph.changed") {
        patchState((cur) => ({ graphRefreshNonce: cur.graphRefreshNonce + 1 }));
      } else if (name === "branch.updated") {
        const updated = data as BranchInfo;
        globalSync?.touchBranch(bid);
        patchState((cur) => ({
          branches: cur.branches.map((b) => (b.id === updated.id ? updated : b)),
          graphRefreshNonce: cur.graphRefreshNonce + 1,
        }));
        syncTaskPolling();
      } else if (name === "branch.reset") {
        closedCalls.clear();
        closedItems.clear();
        setDraft(null, true);
        patchState((cur) => ({
          retryNotice: null,
          graphRefreshNonce: cur.graphRefreshNonce + 1,
        }));
        globalSync?.touchBranch(bid);
        apiFetch<BranchInfo>(`/branches/${bid}`)
          .then((br) => {
            if (state.activeId === bid && branchEpoch === epoch) {
              globalSync?.touchBranch(bid);
              patchState((cur) => ({
                branches: cur.branches.map((b) => (b.id === br.id ? br : b)),
              }));
              syncTaskPolling();
            }
          })
          .catch(() => {});
        sync.onReset();
      } else if (name === "resync") {
        patchState({ retryNotice: null });
        const evView =
          data && typeof data === "object" && typeof (data as { view?: unknown }).view === "string"
            ? (data as { view: string }).view
            : undefined;
        globalSync?.touchBranch(bid);
        apiFetch<BranchInfo>(`/branches/${bid}`)
          .then((br) => {
            if (state.activeId === bid && branchEpoch === epoch) {
              globalSync?.touchBranch(bid);
              patchState((cur) => ({
                branches: cur.branches.map((b) => (b.id === br.id ? br : b)),
              }));
              syncTaskPolling();
            }
          })
          .catch(() => {});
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
  const nextCanvasId = br?.canvas_id && state.canvases.some((c) => c.id === br.canvas_id) ? br.canvas_id : state.activeCanvasId;
  if (state.activeId === bid && state.activeCanvasId === nextCanvasId) return;
  if (nextCanvasId && nextCanvasId !== state.activeCanvasId) {
    try {
      localStorage.setItem(scopedStorageKey("mygo_cid"), nextCanvasId);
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

  loadCatalog().catch((e) => alive && setBannerErr(errorMessage(e)));
  void refreshCanvases();
  void refreshClusterBadge();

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
    fetchBranch: (id) => apiFetch<BranchInfo>(`/branches/${id}`),
    getBranch: (id) => state.branches.find((b) => b.id === id),
    onSnapshot: (merged) => {
      if (!alive) return;
      patchState((cur) => ({ branches: merged, graphRefreshNonce: cur.graphRefreshNonce + 1 }));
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
        graphRefreshNonce: cur.graphRefreshNonce + 1,
      }));
      syncTaskPolling();
    },
    onDelta: (name, data) => {
      if (!alive) return;
      patchState((cur) => ({
        branches: applyBranchEvent(cur.branches, name, data),
        graphRefreshNonce: cur.graphRefreshNonce + 1,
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
  void sync.sync();
  void refreshSystemInfo().then((info) => {
    if (info?.can_update) void checkForUpdates(false, true);
  });

  const ctrl = new AbortController();
  connectSse("/events", {
    signal: ctrl.signal,
    onStatus: (globalSseStatus) => {
      if (alive) patchState({ globalSseStatus });
    },
    onEvent: (name, data) => {
      if (name === "ready" || name === "resync") {
        void sync.sync();
        void refreshCanvases();
        void refreshClusterBadge();
      } else if (name === "branch.created" || name === "branch.updated") {
        sync.onEvent(name, data as BranchInfo);
        void refreshCanvases();
      } else if (name === "branch.status") {
        sync.onEvent(name, data as BranchStatusEvent);
      } else if (name === "branch.deleted") {
        sync.onEvent(name, data as BranchDeletedEvent);
        void refreshCanvases();
      } else if (
        name === "graph.changed" ||
        name === "block.created" ||
        name === "block.updated" ||
        name === "block.deleted" ||
        name === "canvas.placements_updated" ||
        name === "canvas.links_updated"
      ) {
        if (name === "block.created" || name === "block.updated" || name === "block.deleted") {
          void refreshCanvases();
        }
        patchState((cur) => ({ graphRefreshNonce: cur.graphRefreshNonce + 1 }));
      } else if (name === "vfs.updated") {
        patchState((cur) => ({
          vfsRefreshNonce: cur.vfsRefreshNonce + 1,
          graphRefreshNonce:
            data && typeof data === "object" && typeof (data as { path?: unknown }).path === "string" && (data as { path: string }).path.startsWith("/artifacts/")
              ? cur.graphRefreshNonce + 1
              : cur.graphRefreshNonce,
        }));
      } else if (name === "skills.updated") {
        patchState((cur) => ({
          skillsRefreshNonce: cur.skillsRefreshNonce + 1,
          vfsRefreshNonce: cur.vfsRefreshNonce + 1,
        }));
      } else if (
        name === "catalog.updated" ||
        name === "extension.updated" ||
        name === "extension.deleted"
      ) {
        void loadCatalog().catch(() => {});
        patchState((cur) => ({ graphRefreshNonce: cur.graphRefreshNonce + 1 }));
      } else if (name === "cluster.updated") {
        void refreshClusterBadge();
      } else if (name === "mcp.updated") {
        patchState((cur) => ({ mcpRefreshNonce: cur.mcpRefreshNonce + 1 }));
      } else if (name === "system.update") {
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
    stopGlobal();
    setDraft(null, true);
    patchState({
      itemsState: { bid: null, list: EMPTY_ITEMS },
      retryNotice: null,
      queuedIds: new Set(),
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
    void apiFetch<ClusterStatus>("/cluster", { token, scope: "host" })
      .then((hostStatus) => patchState({ hostClusterStatus: hostStatus }))
      .catch(() => {});
  }
  apiFetch<ClusterStatus>("/cluster", { token })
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
        patchState({ clusterStatus: status, hostClusterStatus: status });
      } else {
        patchState({ clusterStatus: status });
      }
      setAuthed(true);
    })
    .catch((e) => {
      if (e instanceof ApiError && e.status === 401) {
        if (!discardHashToken()) setToken("");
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
    apiFetch<ActiveTask[]>(`/branches/${bid}/tasks?include_output=true`)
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
  canvas_id?: string | null;
  model_id?: string;
  reasoning_effort?: string | null;
  cache_ttl?: string | null;
  head_commit_id?: string | null;
  from_branch_id?: string | null;
  select?: boolean;
}

export async function createBranch(
  opts?: CreateBranchOpts
): Promise<{ status: "ok"; branch: BranchInfo } | { status: "no_models" | "error" }> {
  setBannerErr("");
  try {
    const body: Record<string, unknown> = {};
    if (opts?.title) body.title = opts.title;
    const cid = opts?.canvas_id !== undefined ? opts.canvas_id : state.activeCanvasId;
    if (cid) body.canvas_id = cid;
    if (opts?.head_commit_id) body.head_commit_id = opts.head_commit_id;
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

    const br = await apiFetch<BranchInfo>("/branches", { method: "POST", body });
    try {
      localStorage.setItem(scopedStorageKey("mygo_last_model_id"), br.model_id);
      if (br.reasoning_effort) localStorage.setItem(scopedStorageKey("mygo_last_reasoning_effort"), br.reasoning_effort);
      if (br.cache_ttl) localStorage.setItem(scopedStorageKey("mygo_last_cache_ttl"), br.cache_ttl);
    } catch {}
    const added = globalSync
      ? globalSync.onLocalCreated(br)
      : (patchState((cur) => ({ branches: applyBranchEvent(cur.branches, "branch.created", br) })), true);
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
    await apiFetch(`/branches/${bid}`, { method: "DELETE" });
    if (globalSync) {
      globalSync.onEvent("branch.deleted", { id: bid });
    } else {
      cleanupComposer(bid);
      patchState((cur) => ({ branches: applyBranchEvent(cur.branches, "branch.deleted", { id: bid }) }));
      if (state.activeId === bid) selectBranch(null);
    }
    if (!state.clusterStatus || state.clusterStatus.mode === "standalone") {
      void apiFetch("/graph/gc", { method: "POST" })
        .then(() => bumpGraphRefresh())
        .catch(() => {});
    }
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export async function patchBranch(
  bid: string,
  patch: Partial<
    Pick<
      BranchInfo,
      | "title"
      | "canvas_id"
      | "model_id"
      | "reasoning_effort"
      | "cache_ttl"
      | "head_commit_id"
      | "extensions"
      | "attached_extensions"
    >
  >
): Promise<void> {
  setBannerErr("");
  const baseVersion = globalSync?.getBranchVersion(bid) ?? 0;
  try {
    const updated = await apiFetch<BranchInfo>(`/branches/${bid}`, { method: "PATCH", body: patch });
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
    if (patch.head_commit_id !== undefined && bid === state.activeId) {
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

export function withdrawActiveMsg(mid: string): void {
  const bid = state.activeId;
  if (!bid) return;
  void apiFetch(`/branches/${bid}/messages/${mid}`, { method: "DELETE" })
    .then(() => showToast(msg("Message withdrawn")))
    .catch((e) => setBannerErr(errorMessage(e)));
}

export function resumeBranch(bid: string): void {
  const targetNode = state.runNodeByBid[bid];
  void apiFetch(`/branches/${bid}/run`, {
    method: "PUT",
    ...(targetNode ? { body: { node: targetNode } } : {}),
  }).catch((e) => setBannerErr(errorMessage(e)));
}

export function pauseBranch(bid: string, mode: "soft" | "hard"): void {
  void apiFetch(`/branches/${bid}/run?mode=${mode}`, { method: "DELETE" }).catch((e) =>
    setBannerErr(errorMessage(e))
  );
}

export function killTask(bid: string, tid: string): void {
  void apiFetch(`/branches/${bid}/tasks/${tid}`, { method: "DELETE" }).catch((e) =>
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
  files: FileList | File[] | null,
  insertAt?: number,
  skipTextInsert = false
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
  let cursorPos = insertAt;
  const uploadedList: ComposerAttachment[] = [];
  try {
    for (const file of list) {
      const mime = file.type || "application/octet-stream";
      const q = new URLSearchParams({
        filename: file.name || "upload.bin",
        save_tmp: "true",
      }).toString();
      const res = await apiFetch<{
        id: string;
        mime_type: string;
        filename: string;
        byte_len: number;
        content_hash: string;
        vfs_path?: string | null;
      }>(`/attachments?${q}`, {
        method: "POST",
        headers: { "Content-Type": mime },
        body: file,
      });
      const major = (res.mime_type || mime).split("/")[0];
      const kind: MediaKind | "file" =
        major === "image" || major === "audio" || major === "video" ? (major as MediaKind) : "file";
      const preview = kind === "image" ? URL.createObjectURL(file) : null;
      if (!state.branches.some((b) => b.id === targetBid)) {
        if (preview) URL.revokeObjectURL(preview);
        return uploadedList;
      }
      const displayName = res.filename || file.name || `${kind}-${res.id}`;
      const attItem: ComposerAttachment = {
        id: res.id,
        kind,
        name: displayName,
        mime_type: res.mime_type || mime,
        vfs_path: res.vfs_path ?? null,
        blob_hash: res.content_hash ?? null,
        preview,
      };
      uploadedList.push(attItem);
      const embedSnippet =
        !skipTextInsert && res.vfs_path
          ? `![${displayName.replace(/[\[\]]/g, "")}](vfs://${res.vfs_path})`
          : "";
      updateComposer(targetBid, (c) => {
        let nextText = c.text;
        let nextTextVersion = c.textVersion ?? 0;
        if (embedSnippet) {
          if (cursorPos !== undefined && cursorPos >= 0 && cursorPos <= nextText.length) {
            const before = nextText.slice(0, cursorPos);
            const after = nextText.slice(cursorPos);
            const sepBefore = before.length > 0 && !before.endsWith("\n") && !before.endsWith(" ") ? "\n" : "";
            const sepAfter = after.length > 0 && !after.startsWith("\n") ? "\n" : "";
            const inserted = `${sepBefore}${embedSnippet}${sepAfter}`;
            nextText = `${before}${inserted}${after}`;
            cursorPos += inserted.length;
          } else {
            const sep = nextText.length > 0 && !nextText.endsWith("\n") ? "\n" : "";
            nextText = `${nextText}${sep}${embedSnippet}\n`;
          }
          nextTextVersion += 1;
        }
        return {
          ...c,
          text: nextText,
          textVersion: nextTextVersion,
          version: (c.version ?? 0) + 1,
          pending: null,
          attachments: [...c.attachments, attItem],
        };
      });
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

export async function onSubmitComposer(targetBid: string, startRun: boolean): Promise<void> {
  if (state.sendingByBid[targetBid]) return;
  const cur = state.composers[targetBid] || emptyComposer();
  const baseContent = buildContentBlocks(cur);
  const nodeRefs = cur.nodeRefs || [];

  if (baseContent.length === 0 && nodeRefs.length === 0) {
    if (!startRun) return;
    patchState((s) => ({ sendingByBid: { ...s.sendingByBid, [targetBid]: true } }));
    updateComposer(targetBid, (c) => ({ ...c, error: "" }));
    const targetNode = state.runNodeByBid[targetBid];
    try {
      await apiFetch(`/branches/${targetBid}/run`, {
        method: "PUT",
        ...(targetNode ? { body: { node: targetNode } } : {}),
      });
    } catch (e) {
      if (state.branches.some((b) => b.id === targetBid)) {
        updateComposer(targetBid, (c) => ({ ...c, error: errorMessage(e) }));
      }
    } finally {
      patchState((s) => ({ sendingByBid: { ...s.sendingByBid, [targetBid]: false } }));
    }
    return;
  }

  const branchObj = state.branches.find((b) => b.id === targetBid);
  const isRunning = branchObj?.status === "running" || branchObj?.status === "pausing";
  const hasInlineBlockLink = /block:\/\/blk_[a-z0-9]+/i.test(cur.text || "");
  const useTurnWithBlocks = (nodeRefs.length > 0 || hasInlineBlockLink) && !isRunning;
  const content =
    baseContent.length > 0
      ? baseContent
      : [
          {
            type: "text",
            text:
              currentLocale === "zh"
                ? "请结合关联的块继续。"
                : "Please review the referenced block(s).",
          },
        ];

  const finalContent =
    nodeRefs.length > 0 && isRunning
      ? [
          {
            type: "text",
            text: `[Referenced Blocks: ${nodeRefs.map((n) => `${n.title} (block://${n.id})`).join(", ")}]`,
          },
          ...content,
        ]
      : content;

  const payloadSig = JSON.stringify({ content: finalContent, blockIds: nodeRefs.map((n) => n.id) });
  const key = cur.pending?.contentJson === payloadSig ? cur.pending.key : makeIdempotencyKey();
  const submitted: SubmittedComposerSnapshot = {
    key,
    version: cur.version ?? 0,
    textVersion: cur.textVersion ?? 0,
    attachmentIds: new Set(cur.attachments.map((a) => a.id)),
    nodeRefIds: new Set(nodeRefs.map((n) => n.id)),
  };
  updateComposer(targetBid, (c) => ({ ...c, pending: { key, contentJson: payloadSig }, error: "" }));
  patchState((s) => ({ sendingByBid: { ...s.sendingByBid, [targetBid]: true } }));

  const targetNode = state.runNodeByBid[targetBid];
  try {
    try {
      if (useTurnWithBlocks) {
        await apiFetch(`/branches/${targetBid}/turns`, {
          method: "POST",
          headers: { "Idempotency-Key": key },
          body: {
            content: finalContent,
            block_ids: nodeRefs.map((n) => n.id),
            auto_run: startRun,
            ...(targetNode ? { node: targetNode } : {}),
          },
        });
      } else {
        await apiFetch(`/branches/${targetBid}/messages`, {
          method: "POST",
          headers: { "Idempotency-Key": key },
          body: { content: finalContent },
        });
      }
    } catch (e) {
      const status = e instanceof ApiError ? e.status : 0;
      const clientRejected = status >= 400 && status < 500;
      if (!state.branches.some((b) => b.id === targetBid)) return;
      updateComposer(targetBid, (c) => ({
        ...c,
        pending: clientRejected && c.pending?.key === key ? null : c.pending,
        error: errorMessage(e),
      }));
      return;
    }

    if (!state.branches.some((b) => b.id === targetBid)) return;
    updateComposer(targetBid, (c) => {
      const { next, removed } = reconcileSubmittedComposer(c, submitted);
      revokeAttachments(removed);
      return next;
    });

    if (startRun && !useTurnWithBlocks) {
      try {
        await apiFetch(`/branches/${targetBid}/run`, {
          method: "PUT",
          ...(targetNode ? { body: { node: targetNode } } : {}),
        });
      } catch (e) {
        if (!state.branches.some((b) => b.id === targetBid)) return;
        updateComposer(targetBid, (c) => ({
          ...c,
          error: `${msg("Message queued, but failed to start run:")} ${errorMessage(e)}`,
        }));
      }
    }
  } finally {
    patchState((s) => ({ sendingByBid: { ...s.sendingByBid, [targetBid]: false } }));
  }
}
