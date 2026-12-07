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
  applyDraftDelta,
  applyDraftStarted,
  applyLocalPatch,
  applySessionEvent,
  buildContentBlocks,
  createGlobalSessionSync,
  createSessionSync,
  dropDraftForSaved,
  emptyComposer,
  mergeItems,
  reconcileSubmittedComposer,
} from "./state.ts";
import type { GlobalSessionSync, SessionSync } from "./state.ts";
import type {
  ActiveDraft,
  ActiveTask,
  CallsSummary,
  ClusterStatus,
  ComposerAttachment,
  ComposerDraft,
  DraftDeltaEvent,
  DraftStartedEvent,
  ExtensionSummary,
  HistoryItem,
  LlmCallInfo,
  MediaKind,
  ModelInfo,
  ProfileInfo,
  ProviderInfo,
  RetryNotice,
  SessionDeletedEvent,
  SessionInfo,
  SessionStatusEvent,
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
  profiles: ProfileInfo[];
  extensions: ExtensionSummary[];
  sessions: SessionInfo[];
  activeId: string | null;
  clusterStatus: ClusterStatus | null;
  hostClusterStatus: ClusterStatus | null;
  runNodeBySid: Record<string, string>;
  mcpRefreshNonce: number;
  itemsState: { sid: string | null; list: HistoryItem[] };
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
  sseStatus: SseStatus;
  globalSseStatus: SseStatus;
  bannerErr: string;
  toasts: ToastItem[];
  composers: Record<string, ComposerDraft>;
  uploadingBySid: Record<string, number>;
  sendingBySid: Record<string, boolean>;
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
    profiles: [],
    extensions: [],
    sessions: [],
    activeId: null,
    clusterStatus: null,
    hostClusterStatus: null,
    runNodeBySid: {},
    mcpRefreshNonce: 0,
    itemsState: { sid: null, list: EMPTY_ITEMS },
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
    sseStatus: "open",
    globalSseStatus: "open",
    bannerErr: "",
    toasts: [],
    composers: {},
    uploadingBySid: {},
    sendingBySid: {},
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

let globalSync: GlobalSessionSync | null = null;
let globalStop: (() => void) | null = null;
let sessionSync: SessionSync | null = null;
let sessionStop: (() => void) | null = null;
let sessionEpoch = 0;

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
  const sid = state.activeId;
  const activeSession = sid ? state.sessions.find((s) => s.id === sid) : undefined;
  const shouldPoll =
    Boolean(state.authed && sid) &&
    (state.tasks.length > 0 ||
      activeSession?.status === "running" ||
      activeSession?.status === "pausing" ||
      Boolean(activeSession?.runner_node_id));

  const nextKey = shouldPoll && sid ? `${sid}:${state.tasksOpen ? 1 : 0}` : "";
  if (nextKey === taskPollKey) return;
  if (taskPollTimer !== null) {
    clearInterval(taskPollTimer);
    taskPollTimer = null;
  }
  taskPollKey = nextKey;
  if (!shouldPoll || !sid) return;

  const query = state.tasksOpen ? "?include_output=true" : "";
  taskPollTimer = setInterval(() => {
    apiFetch<ActiveTask[]>(`/sessions/${sid}/tasks${query}`)
      .then((list) => {
        if (state.activeId === sid) {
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
  const [providers, models, profiles, extensions] = await Promise.all([
    apiFetch<ProviderInfo[]>("/providers?include_archived=true"),
    apiFetch<ModelInfo[]>("/models?include_archived=true"),
    apiFetch<ProfileInfo[]>("/profiles").catch(() => [] as ProfileInfo[]),
    apiFetch<ExtensionSummary[]>("/extensions").catch(() => [] as ExtensionSummary[]),
  ]);
  patchState({ providers, models, profiles, extensions });
}

export function syncGlobal(): void {
  void globalSync?.sync();
}

async function fetchAllSessions(): Promise<SessionInfo[]> {
  const all: SessionInfo[] = [];
  let after = "";
  while (true) {
    const q = after ? `after=${encodeURIComponent(after)}&limit=200` : "limit=200";
    const page = await apiFetch<SessionInfo[]>(`/sessions?${q}`);
    all.push(...page);
    if (page.length < 200) break;
    after = page[page.length - 1].id;
  }
  return all;
}

async function syncVisibleCalls(
  sid: string,
  list: HistoryItem[],
  retryFailed = false,
  epoch = sessionEpoch
): Promise<void> {
  if (sessionEpoch !== epoch || state.activeId !== sid) return;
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
      if (sessionEpoch !== epoch || state.activeId !== sid) return;
      const chunk = missing.slice(i, i + CALL_BATCH_SIZE);
      const params = new URLSearchParams({
        session_id: sid,
        ids: chunk.join(","),
      });
      try {
        const batch = await apiFetch<LlmCallInfo[]>(`/calls?${params.toString()}`);
        if (sessionEpoch !== epoch || state.activeId !== sid) return;
        const found = new Set<string>();
        for (const call of batch) {
          fetched.push(call);
          found.add(call.id);
        }
        for (const id of chunk) {
          if (!found.has(id)) failedCallIds.add(id);
        }
      } catch {
        if (sessionEpoch === epoch && state.activeId === sid) {
          for (const id of chunk) failedCallIds.add(id);
        }
      }
    }
  } finally {
    if (sessionEpoch === epoch && state.activeId === sid) {
      for (const id of missing) inFlightCallIds.delete(id);
    }
  }

  if (sessionEpoch !== epoch || state.activeId !== sid || fetched.length === 0) return;
  const next = new Map(state.callsById);
  for (const c of fetched) next.set(c.id, c);
  patchState({ callsById: next });
}

function stopActiveSession(): void {
  sessionStop?.();
  sessionStop = null;
  sessionSync?.dispose();
  sessionSync = null;
}

function startActiveSession(sid: string | null): void {
  stopActiveSession();
  const epoch = ++sessionEpoch;
  inFlightCallIds.clear();
  failedCallIds.clear();

  if (!state.authed || !sid) {
    setDraft(null, true);
    patchState({
      loadingMore: false,
      tasksOpen: false,
      callsById: new Map(),
      itemsState: { sid: null, list: EMPTY_ITEMS },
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
    itemsState: { sid, list: EMPTY_ITEMS },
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
    if (disposed || sessionEpoch !== epoch) return;
    if (sidecarInFlight) {
      sidecarAgain = true;
      return;
    }
    sidecarInFlight = true;
    void (async () => {
      try {
        const [queued, sum, tlist] = await Promise.all([
          apiFetch<HistoryItem[]>(`/sessions/${sid}/messages?status=queued&limit=200`),
          apiFetch<CallsSummary>(`/calls/summary?session_id=${encodeURIComponent(sid)}`),
          apiFetch<ActiveTask[]>(`/sessions/${sid}/tasks${state.tasksOpen ? "?include_output=true" : ""}`),
        ]);
        if (disposed || sessionEpoch !== epoch || state.activeId !== sid) return;
        patchState((cur) => ({
          queuedIds: new Set(queued.map((m) => m.id)),
          summary: sum,
          tasks: tlist,
          contextRefreshNonce: cur.contextRefreshNonce + 1,
          graphRefreshNonce: cur.graphRefreshNonce + 1,
        }));
        syncTaskPolling();
        const visible = state.itemsState.sid === sid ? state.itemsState.list : EMPTY_ITEMS;
        void syncVisibleCalls(sid, visible, true, epoch);
      } catch {
      } finally {
        sidecarInFlight = false;
        if (sidecarAgain && !disposed && sessionEpoch === epoch) {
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

  const sync = createSessionSync({
    fetchInitial: () => fetchHistoryPage(`/sessions/${sid}/history?tail=true&limit=50`),
    fetchAfter: (afterId, expectedView) => {
      const params = new URLSearchParams({ limit: "200", view: expectedView });
      if (afterId) params.set("after", afterId);
      return fetchHistoryPage(`/sessions/${sid}/history?${params.toString()}`);
    },
    fetchBefore: (beforeId, expectedView, signal) => {
      const params = new URLSearchParams({ before: beforeId, limit: "50", view: expectedView });
      return fetchHistoryPage(`/sessions/${sid}/history?${params.toString()}`, signal);
    },
    onLoadingOlder: (loadingMore) => {
      if (state.activeId === sid && sessionEpoch === epoch) patchState({ loadingMore });
    },
    onItems: (page) => {
      if (state.activeId !== sid || sessionEpoch !== epoch) return;
      const curList = state.itemsState.sid === sid ? state.itemsState.list : EMPTY_ITEMS;
      const nextList = mergeItems(curList, page);
      patchState({ itemsState: { sid, list: nextList } });
      void syncVisibleCalls(sid, nextList, false, epoch);
    },
    onReplaceItems: (hist) => {
      if (state.activeId !== sid || sessionEpoch !== epoch) return;
      patchState({ itemsState: { sid, list: hist } });
      void syncVisibleCalls(sid, hist, false, epoch);
    },
    onHasMore: (hasMore) => {
      if (state.activeId === sid && sessionEpoch === epoch) patchState({ hasMore });
    },
    onSidecars: triggerSidecars,
    onError: (err) => {
      if (state.activeId === sid && sessionEpoch === epoch) patchState({ bannerErr: err });
    },
  });
  sessionSync = sync;
  sync.start();

  let sseView = "";
  const ctrl = new AbortController();
  connectSse(`/sessions/${sid}/events`, {
    signal: ctrl.signal,
    onOpen: (view) => {
      sseView = view;
    },
    onStatus: (sseStatus) => {
      if (state.activeId === sid && sessionEpoch === epoch) patchState({ sseStatus });
    },
    onEvent: (name, data) => {
      if (state.activeId !== sid || sessionEpoch !== epoch) return;
      if (name === "ready") {
        const sess = data as SessionInfo;
        globalSync?.touchSession(sid);
        setDraft(null, true);
        patchState((cur) => ({
          sessions: cur.sessions.map((s) => (s.id === sess.id ? sess : s)),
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
      } else if (name === "session.status") {
        const ev = data as SessionStatusEvent;
        if (ev.status === "idle" || ev.status === "paused") {
          if (draftState?.llm_call_id != null) {
            rememberBounded(closedCalls, draftState.llm_call_id, MAX_CLOSED_CALLS);
          }
          setDraft(null, true);
        }
        globalSync?.touchSession(sid);
        patchState((cur) => ({
          retryNotice: null,
          sessions: cur.sessions.map((s) =>
            s.id === sid
              ? {
                  ...s,
                  status: ev.status,
                  last_error: ev.reason || "",
                  updated_at: ev.updated_at ?? s.updated_at,
                  runner_node_id: ev.runner_node_id !== undefined ? ev.runner_node_id : s.runner_node_id,
                }
              : s
          ),
        }));
        syncTaskPolling();
        triggerSidecars();
      } else if (name === "graph.updated" || name === "graph.layout") {
        patchState((cur) => ({ graphRefreshNonce: cur.graphRefreshNonce + 1 }));
      } else if (name === "session.updated") {
        const updated = data as SessionInfo;
        globalSync?.touchSession(sid);
        patchState((cur) => ({
          sessions: cur.sessions.map((s) => (s.id === updated.id ? updated : s)),
          graphRefreshNonce: cur.graphRefreshNonce + 1,
        }));
        syncTaskPolling();
      } else if (name === "session.reset") {
        closedCalls.clear();
        closedItems.clear();
        setDraft(null, true);
        patchState((cur) => ({
          retryNotice: null,
          graphRefreshNonce: cur.graphRefreshNonce + 1,
        }));
        globalSync?.touchSession(sid);
        apiFetch<SessionInfo>(`/sessions/${sid}`)
          .then((sess) => {
            if (state.activeId === sid && sessionEpoch === epoch) {
              globalSync?.touchSession(sid);
              patchState((cur) => ({
                sessions: cur.sessions.map((s) => (s.id === sess.id ? sess : s)),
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
        globalSync?.touchSession(sid);
        apiFetch<SessionInfo>(`/sessions/${sid}`)
          .then((sess) => {
            if (state.activeId === sid && sessionEpoch === epoch) {
              globalSync?.touchSession(sid);
              patchState((cur) => ({
                sessions: cur.sessions.map((s) => (s.id === sess.id ? sess : s)),
              }));
              syncTaskPolling();
            }
          })
          .catch(() => {});
        sync.onResync(evView);
      }
    },
  });

  sessionStop = () => {
    disposed = true;
    ctrl.abort();
  };
}

export function selectSession(sid: string | null): void {
  if (sid) {
    try {
      localStorage.setItem(scopedStorageKey("mygo_sid"), String(sid));
    } catch {}
  }
  if (state.activeId === sid) return;
  patchState({ activeId: sid });
  startActiveSession(sid);
}

function stopGlobal(): void {
  globalStop?.();
  globalStop = null;
  globalSync?.dispose();
  globalSync = null;
  stopActiveSession();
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
  void refreshClusterBadge();

  const onFocus = () => {
    if (document.visibilityState === "visible") void refreshClusterBadge();
  };
  const clusterTimer = setInterval(() => {
    if (document.visibilityState === "visible") void refreshClusterBadge();
  }, 20_000);
  window.addEventListener("focus", onFocus);
  document.addEventListener("visibilitychange", onFocus);

  const sync = createGlobalSessionSync({
    fetchSessions: fetchAllSessions,
    fetchSession: (id) => apiFetch<SessionInfo>(`/sessions/${id}`),
    getSession: (id) => state.sessions.find((s) => s.id === id),
    onSnapshot: (merged) => {
      if (!alive) return;
      patchState({ sessions: merged });
      syncTaskPolling();
      if (!selectedInitial) {
        if (state.activeId != null) {
          selectedInitial = true;
        } else {
          let saved: string | null = null;
          try {
            saved = localStorage.getItem(scopedStorageKey("mygo_sid"));
          } catch {}
          const chosen =
            merged.find((s) => s.id === saved) ||
            merged.toSorted((a, b) => b.updated_at - a.updated_at)[0];
          if (chosen) {
            selectedInitial = true;
            selectSession(chosen.id);
          }
        }
      } else if (state.activeId != null && !merged.some((s) => s.id === state.activeId)) {
        cleanupComposer(state.activeId);
        selectSession(null);
      }
    },
    onLocalPatchApplied: (updated) => {
      if (!alive) return;
      patchState((cur) => ({ sessions: applyLocalPatch(cur.sessions, updated) }));
      syncTaskPolling();
    },
    onDelta: (name, data) => {
      if (!alive) return;
      patchState((cur) => ({ sessions: applySessionEvent(cur.sessions, name, data) }));
      syncTaskPolling();
    },
    onDeleted: (id) => {
      if (!alive) return;
      cleanupComposer(id);
      if (state.activeId === id) selectSession(null);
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
        void refreshClusterBadge();
      } else if (name === "session.created" || name === "session.updated") {
        sync.onEvent(name, data as SessionInfo);
      } else if (name === "session.status") {
        sync.onEvent(name, data as SessionStatusEvent);
      } else if (name === "session.deleted") {
        sync.onEvent(name, data as SessionDeletedEvent);
      } else if (
        name === "catalog.updated" ||
        name === "profile.created" ||
        name === "profile.updated" ||
        name === "profile.deleted" ||
        name === "extension.updated" ||
        name === "extension.deleted"
      ) {
        void loadCatalog().catch(() => {});
      } else if (name === "extension.approval_requested") {
        void loadCatalog().catch(() => {});
        const extId =
          data && typeof data === "object" && typeof (data as { ext_id?: unknown }).ext_id === "string"
            ? (data as { ext_id: string }).ext_id
            : "";
        showToast(`${msg("Extension awaiting approval")}${extId ? `: ${extId}` : ""}`, "default");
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

  if (state.activeId) startActiveSession(state.activeId);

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
      itemsState: { sid: null, list: EMPTY_ITEMS },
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

export function onChangeRunNode(sid: string, node: string): void {
  const next = { ...state.runNodeBySid };
  if (node) next[sid] = node;
  else delete next[sid];
  patchState({ runNodeBySid: next });
}

export function onToggleTasksOpen(open: boolean): void {
  patchState({ tasksOpen: open });
  syncTaskPolling();
  const sid = state.activeId;
  if (open && sid) {
    apiFetch<ActiveTask[]>(`/sessions/${sid}/tasks?include_output=true`)
      .then((list) => {
        if (state.activeId === sid) {
          patchState({ tasks: list });
          syncTaskPolling();
        }
      })
      .catch(() => {});
  }
}

export async function createSession(profileId?: string): Promise<"ok" | "no_models" | "error"> {
  setBannerErr("");
  try {
    const body: Record<string, unknown> = {};
    if (profileId) {
      body.profile_id = profileId;
    } else {
      const available = state.models.filter((x) => !x.archived_at && !x.provider_archived_at);
      if (available.length === 0) {
        setBannerErr(msg("Add an active model before creating a session."));
        return "no_models";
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
    const s = await apiFetch<SessionInfo>("/sessions", { method: "POST", body });
    try {
      localStorage.setItem(scopedStorageKey("mygo_last_model_id"), s.model_id);
      if (s.reasoning_effort) localStorage.setItem(scopedStorageKey("mygo_last_reasoning_effort"), s.reasoning_effort);
      if (s.cache_ttl) localStorage.setItem(scopedStorageKey("mygo_last_cache_ttl"), s.cache_ttl);
    } catch {}
    const added = globalSync
      ? globalSync.onLocalCreated(s)
      : (patchState((cur) => ({ sessions: applySessionEvent(cur.sessions, "session.created", s) })), true);
    if (added) selectSession(s.id);
    return "ok";
  } catch (e) {
    setBannerErr(errorMessage(e));
    return "error";
  }
}

export async function deleteSession(sid: string): Promise<void> {
  setBannerErr("");
  try {
    await apiFetch(`/sessions/${sid}`, { method: "DELETE" });
    if (globalSync) {
      globalSync.onEvent("session.deleted", { id: sid });
    } else {
      cleanupComposer(sid);
      patchState((cur) => ({ sessions: applySessionEvent(cur.sessions, "session.deleted", { id: sid }) }));
      if (state.activeId === sid) selectSession(null);
    }
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export async function patchSession(
  sid: string,
  patch: Partial<Pick<SessionInfo, "title" | "model_id" | "reasoning_effort" | "cache_ttl" | "active_head">>
): Promise<void> {
  setBannerErr("");
  const baseVersion = globalSync?.getSessionVersion(sid) ?? 0;
  try {
    const updated = await apiFetch<SessionInfo>(`/sessions/${sid}`, { method: "PATCH", body: patch });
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
    else patchState((cur) => ({ sessions: applyLocalPatch(cur.sessions, updated) }));
    if (patch.active_head !== undefined && sid === state.activeId) {
      sessionSync?.onReset();
    }
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export async function forkSession(sid: string, opts?: { from_head?: string; from_item?: string }): Promise<void> {
  setBannerErr("");
  try {
    const created = await apiFetch<SessionInfo>(`/sessions/${sid}/fork`, {
      method: "POST",
      body: opts ?? {},
    });
    const added = globalSync
      ? globalSync.onLocalCreated(created)
      : (patchState((cur) => ({ sessions: applySessionEvent(cur.sessions, "session.created", created) })), true);
    if (added) {
      selectSession(created.id);
      showToast(msg("Forked into new session"), "ok");
    }
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export function forkActiveFromItem(itemId: string): void {
  const sid = state.activeId;
  if (sid) void forkSession(sid, { from_item: itemId });
}

export async function deleteBranch(sid: string, headId: string): Promise<void> {
  setBannerErr("");
  const baseVersion = globalSync?.getSessionVersion(sid) ?? 0;
  try {
    const updated = await apiFetch<SessionInfo>(`/sessions/${sid}/branches/${headId}`, {
      method: "DELETE",
    });
    if (globalSync) globalSync.onLocalPatch(updated, baseVersion);
    else patchState((cur) => ({ sessions: applyLocalPatch(cur.sessions, updated) }));
    showToast(msg("Branch deleted"));
  } catch (e) {
    setBannerErr(errorMessage(e));
  }
}

export async function loadMore(): Promise<void> {
  const sid = state.activeId;
  if (sid && state.itemsState.sid === sid && state.itemsState.list.length) {
    await sessionSync?.loadOlder(state.itemsState.list[0].id);
  }
}

export function withdrawActiveMsg(mid: string): void {
  const sid = state.activeId;
  if (!sid) return;
  void apiFetch(`/sessions/${sid}/messages/${mid}`, { method: "DELETE" })
    .then(() => showToast(msg("Message withdrawn")))
    .catch((e) => setBannerErr(errorMessage(e)));
}

export function resumeSession(sid: string): void {
  const targetNode = state.runNodeBySid[sid];
  void apiFetch(`/sessions/${sid}/run`, {
    method: "PUT",
    ...(targetNode ? { body: { node: targetNode } } : {}),
  }).catch((e) => setBannerErr(errorMessage(e)));
}

export function pauseSession(sid: string, mode: "soft" | "hard"): void {
  void apiFetch(`/sessions/${sid}/run?mode=${mode}`, { method: "DELETE" }).catch((e) =>
    setBannerErr(errorMessage(e))
  );
}

export function killTask(sid: string, tid: string): void {
  void apiFetch(`/sessions/${sid}/tasks/${tid}`, { method: "DELETE" }).catch((e) =>
    setBannerErr(errorMessage(e))
  );
}

export function onChangeText(sid: string, text: string): void {
  updateComposer(sid, (c) => ({
    ...c,
    text,
    version: (c.version ?? 0) + 1,
    textVersion: (c.textVersion ?? 0) + 1,
    pending: null,
    error: "",
  }));
}

export function onRemoveAttachment(sid: string, aid: string): void {
  updateComposer(sid, (c) => {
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

export async function onUploadFiles(targetSid: string, files: FileList | null): Promise<void> {
  const list = Array.from(files || []).filter((f) => /^(image|audio|video)\//.test(f.type));
  if (!list.length) {
    updateComposer(targetSid, (c) => ({
      ...c,
      error: msg("Only image, audio, or video files are supported."),
    }));
    return;
  }
  updateComposer(targetSid, (c) => ({ ...c, error: "" }));
  patchState((cur) => ({
    uploadingBySid: { ...cur.uploadingBySid, [targetSid]: (cur.uploadingBySid[targetSid] || 0) + 1 },
  }));
  try {
    for (const file of list) {
      const res = await apiFetch<{ id: string }>("/attachments", {
        method: "POST",
        headers: { "Content-Type": file.type },
        body: file,
      });
      const kind = file.type.split("/")[0] as MediaKind;
      const preview = kind === "image" ? URL.createObjectURL(file) : null;
      if (!state.sessions.some((s) => s.id === targetSid)) {
        if (preview) URL.revokeObjectURL(preview);
        return;
      }
      updateComposer(targetSid, (c) => ({
        ...c,
        version: (c.version ?? 0) + 1,
        pending: null,
        attachments: [
          ...c.attachments,
          { id: res.id, kind, name: file.name || `${kind}-${res.id}`, preview },
        ],
      }));
    }
  } catch (e) {
    updateComposer(targetSid, (c) => ({ ...c, error: errorMessage(e) }));
  } finally {
    patchState((cur) => {
      const nextCount = (cur.uploadingBySid[targetSid] || 1) - 1;
      if (nextCount <= 0) {
        const copy = { ...cur.uploadingBySid };
        delete copy[targetSid];
        return { uploadingBySid: copy };
      }
      return { uploadingBySid: { ...cur.uploadingBySid, [targetSid]: nextCount } };
    });
  }
}

export async function onSubmitComposer(targetSid: string, startRun: boolean): Promise<void> {
  if (state.sendingBySid[targetSid]) return;
  const cur = state.composers[targetSid] || emptyComposer();
  const content = buildContentBlocks(cur);

  if (content.length === 0) {
    if (!startRun) return;
    patchState((s) => ({ sendingBySid: { ...s.sendingBySid, [targetSid]: true } }));
    updateComposer(targetSid, (c) => ({ ...c, error: "" }));
    const targetNode = state.runNodeBySid[targetSid];
    try {
      await apiFetch(`/sessions/${targetSid}/run`, {
        method: "PUT",
        ...(targetNode ? { body: { node: targetNode } } : {}),
      });
    } catch (e) {
      if (state.sessions.some((s) => s.id === targetSid)) {
        updateComposer(targetSid, (c) => ({ ...c, error: errorMessage(e) }));
      }
    } finally {
      patchState((s) => ({ sendingBySid: { ...s.sendingBySid, [targetSid]: false } }));
    }
    return;
  }

  const contentJson = JSON.stringify(content);
  const key = cur.pending?.contentJson === contentJson ? cur.pending.key : makeIdempotencyKey();
  const submitted: SubmittedComposerSnapshot = {
    key,
    version: cur.version ?? 0,
    textVersion: cur.textVersion ?? 0,
    attachmentIds: new Set(cur.attachments.map((a) => a.id)),
  };
  updateComposer(targetSid, (c) => ({ ...c, pending: { key, contentJson }, error: "" }));
  patchState((s) => ({ sendingBySid: { ...s.sendingBySid, [targetSid]: true } }));

  try {
    try {
      await apiFetch(`/sessions/${targetSid}/messages`, {
        method: "POST",
        headers: { "Idempotency-Key": key },
        body: { content },
      });
    } catch (e) {
      const status = e instanceof ApiError ? e.status : 0;
      const clientRejected = status >= 400 && status < 500;
      if (!state.sessions.some((s) => s.id === targetSid)) return;
      updateComposer(targetSid, (c) => ({
        ...c,
        pending: clientRejected && c.pending?.key === key ? null : c.pending,
        error: errorMessage(e),
      }));
      return;
    }

    if (!state.sessions.some((s) => s.id === targetSid)) return;
    updateComposer(targetSid, (c) => {
      const { next, removed } = reconcileSubmittedComposer(c, submitted);
      revokeAttachments(removed);
      return next;
    });

    if (startRun) {
      const targetNode = state.runNodeBySid[targetSid];
      try {
        await apiFetch(`/sessions/${targetSid}/run`, {
          method: "PUT",
          ...(targetNode ? { body: { node: targetNode } } : {}),
        });
      } catch (e) {
        if (!state.sessions.some((s) => s.id === targetSid)) return;
        updateComposer(targetSid, (c) => ({
          ...c,
          error: `${msg("Message queued, but failed to start run:")} ${errorMessage(e)}`,
        }));
      }
    }
  } finally {
    patchState((s) => ({ sendingBySid: { ...s.sendingBySid, [targetSid]: false } }));
  }
}
