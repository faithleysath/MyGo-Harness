import { ApiError, errorMessage } from "./api.ts";
import type {
  ActiveDraft,
  BranchDeletedEvent,
  BranchInfo,
  BranchStatusEvent,
  ComposerAttachment,
  ComposerDraft,
  ComposerInputPart,
  DraftDeltaEvent,
  DraftStartedEvent,
  HistoryItem,
  SubmittedComposerSnapshot,
} from "./types.ts";

export function emptyComposer(): ComposerDraft {
  return { text: "", attachments: [], nodeRefs: [], version: 0, textVersion: 0, pending: null, error: "" };
}

export function reconcileSubmittedComposer(
  cur: ComposerDraft,
  snapshot: SubmittedComposerSnapshot
): { next: ComposerDraft; removed: ComposerAttachment[] } {
  const removed: ComposerAttachment[] = [];
  const keptAttachments: ComposerAttachment[] = [];
  for (const a of cur.attachments || []) {
    if (snapshot.attachmentIds?.has(a.id)) removed.push(a);
    else keptAttachments.push(a);
  }
  const keptNodeRefs = (cur.nodeRefs || []).filter((n) => !snapshot.nodeRefIds?.has(n.id));
  const curVersion = cur.version ?? 0;
  const curTextVersion = cur.textVersion ?? 0;
  const clearText = curTextVersion === snapshot.textVersion;
  const nextText = clearText ? "" : cur.text;
  const nextPending = cur.pending?.key === snapshot.key ? null : cur.pending;
  const nextError = curVersion === snapshot.version ? "" : cur.error;
  return {
    next: {
      text: nextText,
      attachments: keptAttachments,
      nodeRefs: keptNodeRefs,
      version: curVersion + 1,
      textVersion: clearText ? curTextVersion + 1 : curTextVersion,
      pending: nextPending,
      error: nextError,
    },
    removed,
  };
}


export function buildContentBlocks(draft: ComposerDraft): ComposerInputPart[] {
  const parts: ComposerInputPart[] = [];
  if (draft.text.trim()) parts.push({ type: "text", text: draft.text });
  for (const file of draft.attachments) parts.push({ type: file.kind, upload_id: file.id });
  return parts;
}

export function mergeItems(prev: HistoryItem[], incoming: HistoryItem[], before = false): HistoryItem[] {
  if (!incoming.length) return prev;
  // The server orders the causal prefix, followed by the still-queued inbox. IDs are opaque.
  const byId = new Map<string, HistoryItem>();
  const add = (item: HistoryItem) => {
    const existing = byId.get(item.id);
    if (existing && !existing.inbox_id && item.inbox_id) return;
    if (existing?.inbox_id && !item.inbox_id) byId.delete(item.id);
    byId.set(item.id, item);
  };
  for (const item of before ? incoming : prev) add(item);
  for (const item of before ? prev : incoming) add(item);
  const messages: HistoryItem[] = [];
  const inbox: HistoryItem[] = [];
  const consumed = new Set<string>();
  for (const item of byId.values()) {
    (item.inbox_id ? inbox : messages).push(item);
    if (item.consumed_inbox_id) consumed.add(item.consumed_inbox_id);
  }
  return messages.concat(inbox.filter((item) => !consumed.has(item.inbox_id!)));
}

export function applyDraftStarted(prev: ActiveDraft | null, ev: DraftStartedEvent): ActiveDraft {
  const base: ActiveDraft =
    prev && prev.run_id === ev.run_id
      ? prev
      : { run_id: ev.run_id, items: [] };
  const items = base.items.filter((x) => x.output_index !== ev.output_index);
  items.push({
    output_index: ev.output_index,
    kind: ev.kind || "message",
    name: ev.name || null,
    call_id: ev.call_id || null,
    text: "",
    reasoning: "",
    arguments: "",
  });
  items.sort((a, b) => a.output_index - b.output_index);
  return { run_id: base.run_id, items };
}

export function applyDraftDelta(prev: ActiveDraft | null, ev: DraftDeltaEvent): ActiveDraft {
  const base: ActiveDraft =
    prev && prev.run_id === ev.run_id
      ? prev
      : { run_id: ev.run_id, items: [] };
  const idx = base.items.findIndex((x) => x.output_index === ev.output_index);
  const items = [...base.items];
  const field: "text" | "reasoning" | "arguments" =
    ev.field === "reasoning" || ev.field === "arguments" ? ev.field : "text";
  if (idx === -1) {
    const kind = field === "arguments" ? "function_call" : field === "reasoning" ? "reasoning" : "message";
    items.push({
      output_index: ev.output_index,
      kind,
      name: null,
      call_id: null,
      text: "",
      reasoning: "",
      arguments: "",
      [field]: ev.delta || "",
    });
    items.sort((a, b) => a.output_index - b.output_index);
  } else {
    const cur = items[idx];
    items[idx] = { ...cur, [field]: (cur[field] || "") + (ev.delta || "") };
  }
  return { run_id: base.run_id, items };
}

export function dropDraftForSaved(
  prev: ActiveDraft | null,
  item: HistoryItem
): { next: ActiveDraft | null; droppedIndex: number | null } {
  if (!prev || item.run_id !== prev.run_id) return { next: prev, droppedIndex: null };
  let droppedIndex: number | null = null;
  const items = prev.items.filter((d) => {
    if (droppedIndex !== null) return true;
    if (item.kind === "tool_call" && d.kind === "function_call" && d.call_id === item.payload?.call_id) {
      droppedIndex = d.output_index;
      return false;
    }
    if (item.kind === "assistant" && d.kind === "message") {
      droppedIndex = d.output_index;
      return false;
    }
    if (item.kind === "reasoning" && d.kind === "reasoning") {
      droppedIndex = d.output_index;
      return false;
    }
    return true;
  });
  return { next: items.length ? { ...prev, items } : null, droppedIndex };
}

export type BranchDeltaPayload = BranchInfo | BranchStatusEvent | BranchDeletedEvent;

export function applyBranchEvent(
  list: BranchInfo[],
  name: string,
  data: BranchDeltaPayload
): BranchInfo[] {
  if (name === "branch.created") {
    const created = data as BranchInfo;
    return list.some((b) => b.id === created.id) ? list : [...list, created];
  }
  if (name === "branch.updated") {
    const updated = data as BranchInfo;
    return list.map((b) => (b.id === updated.id ? updated : b));
  }
  if (name === "branch.status") {
    const st = data as BranchStatusEvent;
    return list.map((b) =>
      b.id === st.id
        ? {
            ...b,
            status: st.status,
            last_error: st.reason || "",
            updated_at: st.updated_at ?? b.updated_at,
            runner_node_id: st.runner_node_id !== undefined ? st.runner_node_id : b.runner_node_id,
          }
        : b
    );
  }
  if (name === "branch.deleted") {
    const del = data as BranchDeletedEvent;
    return list.filter((b) => b.id !== del.id);
  }
  return list;
}

export function applyLocalPatch(list: BranchInfo[], updated: BranchInfo): BranchInfo[] {
  return list.map((b) => {
    if (b.id !== updated.id) return b;
    if (
      typeof b.updated_at === "number" &&
      typeof updated.updated_at === "number" &&
      updated.updated_at < b.updated_at
    ) {
      return b;
    }
    return updated;
  });
}

function sameBranch(a: BranchInfo, b: BranchInfo): boolean {
  return (
    a.id === b.id &&
    a.directory_id === b.directory_id &&
    a.title === b.title &&
    a.status === b.status &&
    a.model_id === b.model_id &&
    a.reasoning_effort === b.reasoning_effort &&
    a.cache_ttl === b.cache_ttl &&
    a.last_error === b.last_error &&
    a.updated_at === b.updated_at &&
    a.head_message_id === b.head_message_id &&
    a.heads.length === b.heads.length && a.heads.every((head, i) => head === b.heads[i]) &&
    a.runner_node_id === b.runner_node_id &&
    JSON.stringify(a.extensions || []) === JSON.stringify(b.extensions || [])
  );
}

type TimerId = ReturnType<typeof setTimeout>;
type ScheduleFn = (fn: () => void, ms: number) => TimerId;
type CancelScheduleFn = (id: TimerId) => void;

type BufferedBranchEvent =
  | { kind: "event"; name: string; data: BranchDeltaPayload }
  | { kind: "local_patch"; data: BranchInfo };

export interface GlobalBranchSyncOptions {
  fetchBranches: () => Promise<BranchInfo[]>;
  fetchBranch?: (id: string) => Promise<BranchInfo>;
  getBranch?: (id: string) => BranchInfo | undefined;
  onSnapshot: (merged: BranchInfo[]) => void;
  onDelta: (name: string, data: BranchDeltaPayload) => void;
  onLocalPatchApplied?: (updated: BranchInfo) => void;
  onDeleted?: (id: string) => void;
  onError?: (msg: string) => void;
  schedule?: ScheduleFn;
  cancelSchedule?: CancelScheduleFn;
}

export interface GlobalBranchSync {
  sync: () => Promise<void>;
  onEvent: {
    (name: "branch.created" | "branch.updated", data: BranchInfo): void;
    (name: "branch.status", data: BranchStatusEvent): void;
    (name: "branch.deleted", data: BranchDeletedEvent): void;
    (name: string, data: BranchDeltaPayload): void;
  };
  onLocalCreated: (branch: BranchInfo) => boolean;
  onLocalPatch: (updated: BranchInfo, baseVersion: number) => boolean;
  refreshBranch: (id: string) => Promise<void>;
  getBranchVersion: (id: string) => number;
  touchBranch: (id: string | null | undefined) => void;
  dispose: () => void;
}

export function createGlobalBranchSync({
  fetchBranches,
  fetchBranch,
  getBranch,
  onSnapshot,
  onDelta,
  onLocalPatchApplied,
  onDeleted,
  onError,
  schedule = setTimeout,
  cancelSchedule = clearTimeout,
}: GlobalBranchSyncOptions): GlobalBranchSync {
  let disposed = false;
  let latestSeq = 0;
  let activeBuffer: { seq: number; events: BufferedBranchEvent[] } | null = null;
  let retryTimer: TimerId | null = null;
  let retryDelay = 1000;
  let versionCounter = 0;
  let snapshotVersion = 0;
  const branchVersions = new Map<string, number>();
  const deletedIds = new Set<string>();
  const refreshSeqById = new Map<string, number>();
  const refreshRetryTimers = new Map<string, TimerId>();
  const refreshRetryDelays = new Map<string, number>();

  const clearRefreshRetry = (id: string): void => {
    const timer = refreshRetryTimers.get(id);
    if (timer !== undefined) {
      cancelSchedule(timer);
      refreshRetryTimers.delete(id);
    }
    refreshRetryDelays.delete(id);
  };

  const clearAllRefreshRetries = (): void => {
    for (const timer of refreshRetryTimers.values()) {
      cancelSchedule(timer);
    }
    refreshRetryTimers.clear();
    refreshRetryDelays.clear();
  };

  const getBranchVersion = (id: string): number =>
    Math.max(snapshotVersion, branchVersions.get(id) || 0);

  const touchBranch = (id: string | null | undefined): void => {
    if (id != null) {
      branchVersions.set(id, ++versionCounter);
      clearRefreshRetry(id);
    }
  };

  const clearRetry = (): void => {
    if (retryTimer !== null) {
      cancelSchedule(retryTimer);
      retryTimer = null;
    }
  };

  const sync = async (): Promise<void> => {
    if (disposed) return;
    clearRetry();
    const mySeq = ++latestSeq;
    activeBuffer = { seq: mySeq, events: [] };
    try {
      const list = await fetchBranches();
      if (disposed || mySeq !== latestSeq) return;
      const buffered = activeBuffer?.seq === mySeq ? activeBuffer.events : [];
      activeBuffer = null;
      retryDelay = 1000;
      snapshotVersion = ++versionCounter;
      branchVersions.clear();
      clearAllRefreshRetries();
      let merged = list;
      for (const ev of buffered) {
        if (ev.kind === "local_patch") {
          merged = applyLocalPatch(merged, ev.data);
        } else {
          if (ev.name === "branch.deleted") deletedIds.add((ev.data as BranchDeletedEvent).id);
          merged = applyBranchEvent(merged, ev.name, ev.data);
        }
      }
      onError?.("");
      onSnapshot(merged);
    } catch (err) {
      if (disposed || mySeq !== latestSeq) return;
      activeBuffer = null;
      onError?.(errorMessage(err));
      const delay = retryDelay;
      retryDelay = Math.min(retryDelay * 2, 8000);
      retryTimer = schedule(() => {
        retryTimer = null;
        void sync();
      }, delay);
    }
  };

  const onEvent = (name: string, data: BranchDeltaPayload): void => {
    if (disposed) return;
    const id = data?.id;
    touchBranch(id);
    if (name === "branch.deleted" && id != null) {
      deletedIds.add(id);
    }
    if (activeBuffer !== null) {
      activeBuffer.events.push({ kind: "event", name, data });
    }
    if (name === "branch.deleted" && id != null) {
      onDeleted?.(id);
    }
    onDelta(name, data);
  };

  const runRefresh = async (id: string, isRetry: boolean): Promise<void> => {
    if (disposed || !fetchBranch || deletedIds.has(id)) return;
    if (getBranch && !getBranch(id)) return;
    const prevTimer = refreshRetryTimers.get(id);
    if (prevTimer !== undefined) {
      cancelSchedule(prevTimer);
      refreshRetryTimers.delete(id);
    }
    if (!isRetry) refreshRetryDelays.delete(id);
    const myRefreshSeq = (refreshSeqById.get(id) ?? 0) + 1;
    refreshSeqById.set(id, myRefreshSeq);
    const startVersion = getBranchVersion(id);
    try {
      const fresh = await fetchBranch(id);
      if (disposed || deletedIds.has(id)) return;
      if (refreshSeqById.get(id) !== myRefreshSeq) return;
      if (getBranchVersion(id) !== startVersion) return;
      if (getBranch && !getBranch(id)) return;
      touchBranch(id);
      if (activeBuffer !== null) {
        activeBuffer.events.push({ kind: "local_patch", data: fresh });
      }
      if (onLocalPatchApplied) onLocalPatchApplied(fresh);
      else onDelta("branch.updated", fresh);
    } catch (err) {
      if (disposed || refreshSeqById.get(id) !== myRefreshSeq) return;
      const status = (err as { status?: number })?.status;
      if (status === 404) {
        clearRefreshRetry(id);
        onEvent("branch.deleted", { id });
        return;
      }
      const retryable = typeof status !== "number" || status >= 500;
      if (
        !retryable ||
        deletedIds.has(id) ||
        getBranchVersion(id) !== startVersion ||
        (getBranch && !getBranch(id))
      ) {
        clearRefreshRetry(id);
        return;
      }
      const delay = refreshRetryDelays.get(id) ?? 1000;
      refreshRetryDelays.set(id, Math.min(delay * 2, 8000));
      const timer = schedule(() => {
        refreshRetryTimers.delete(id);
        if (disposed || deletedIds.has(id)) return;
        if (refreshSeqById.get(id) !== myRefreshSeq) return;
        if (getBranchVersion(id) !== startVersion) return;
        if (getBranch && !getBranch(id)) return;
        void runRefresh(id, true);
      }, delay);
      refreshRetryTimers.set(id, timer);
    }
  };

  const refreshBranch = (id: string): Promise<void> => runRefresh(id, false);

  const onLocalCreated = (branch: BranchInfo): boolean => {
    if (disposed || deletedIds.has(branch.id)) return false;
    onEvent("branch.created", branch);
    return true;
  };

  const onLocalPatch = (updated: BranchInfo, baseVersion: number): boolean => {
    if (disposed || deletedIds.has(updated.id)) return false;
    const existing = getBranch?.(updated.id);
    if (getBranch && !existing) return false;
    if (getBranchVersion(updated.id) === baseVersion) {
      touchBranch(updated.id);
      if (activeBuffer !== null) {
        activeBuffer.events.push({ kind: "local_patch", data: updated });
      }
      if (onLocalPatchApplied) onLocalPatchApplied(updated);
      else onDelta("branch.updated", updated);
      return true;
    }
    if (existing && sameBranch(existing, updated)) return false;
    void refreshBranch(updated.id);
    return false;
  };

  const dispose = (): void => {
    disposed = true;
    clearRetry();
    clearAllRefreshRetries();
    activeBuffer = null;
  };

  return {
    sync,
    onEvent,
    onLocalCreated,
    onLocalPatch,
    refreshBranch,
    getBranchVersion,
    touchBranch,
    dispose,
  };
}

export interface HistoryPageResult {
  items: HistoryItem[];
  view: string;
}

export interface BranchSyncOptions {
  fetchInitial: () => Promise<HistoryPageResult>;
  fetchAfter: (afterId: string, expectedView: string) => Promise<HistoryPageResult>;
  fetchBefore?: (beforeId: string, expectedView: string, signal: AbortSignal) => Promise<HistoryPageResult>;
  onLoadingOlder?: (loading: boolean) => void;
  onItems: (items: HistoryItem[], before?: boolean) => void;
  onReplaceItems?: (items: HistoryItem[]) => void;
  onHasMore: (hasMore: boolean) => void;
  onSidecars?: () => Promise<void> | void;
  onError?: (msg: string) => void;
  schedule?: ScheduleFn;
  cancelSchedule?: CancelScheduleFn;
}

export interface BranchSync {
  loadOlder: (beforeId: string) => Promise<void>;
  start: () => void;
  onReady: (view?: string) => void;
  onResync: (view?: string) => void;
  onReset: () => void;
  onLiveItem: (item: HistoryItem) => void;
  onWithdrawal: (id: string, view?: string) => void;
  dispose: () => void;
  getState: () => { initialLoaded: boolean; syncedThroughId: string; gapOpen: boolean; knownView: string };
}

export function createBranchSync({
  fetchInitial,
  fetchAfter,
  fetchBefore,
  onLoadingOlder,
  onItems,
  onReplaceItems,
  onHasMore,
  onSidecars,
  onError,
  schedule = setTimeout,
  cancelSchedule = clearTimeout,
}: BranchSyncOptions): BranchSync {
  let disposed = false;
  let initialLoaded = false;
  let syncedThroughId = "";
  let knownView = "";
  let gapOpen = false;
  let inFlight = false;
  let runAgain = false;
  let replaceNext = true;
  let resetGen = 0;
  let olderRequest: AbortController | null = null;
  const liveDuringFetch = new Map<string, HistoryItem | null>();
  const visiblePage = (page: HistoryItem[]) => page.filter((item) => {
    const buffered = liveDuringFetch.get(item.id);
    if (buffered === null) return false;
    if (buffered && (!item.inbox_id || buffered.inbox_id === item.inbox_id)) liveDuringFetch.delete(item.id);
    return true;
  });
  const applyBuffered = () => {
    const rows: HistoryItem[] = [];
    for (const item of liveDuringFetch.values()) {
      if (!item) continue;
      rows.push(item);
      if (!item.inbox_id && (item.parent_id ?? "") === syncedThroughId) syncedThroughId = item.id;
    }
    liveDuringFetch.clear();
    if (rows.length) onItems(rows);
  };

  const cancelOlder = (): void => {
    if (!olderRequest) return;
    olderRequest.abort();
    olderRequest = null;
    onLoadingOlder?.(false);
  };
  let retryTimer: TimerId | null = null;
  let retryDelay = 1000;

  const clearRetry = (): void => {
    if (retryTimer !== null) {
      cancelSchedule(retryTimer);
      retryTimer = null;
    }
  };

  const triggerSidecars = (): void => {
    if (!onSidecars) return;
    Promise.resolve()
      .then(() => onSidecars())
      .catch(() => {});
  };

  const prepareResetState = (): void => {
    cancelOlder();
    resetGen += 1;
    liveDuringFetch.clear();
    initialLoaded = false;
    syncedThroughId = "";
    knownView = "";
    gapOpen = true;
    replaceNext = true;
    retryDelay = 1000;
    clearRetry();
  };

  const runSync = async (): Promise<void> => {
    if (disposed) return;
    if (inFlight) {
      runAgain = true;
      return;
    }
    clearRetry();
    inFlight = true;
    const myGen = resetGen;
    let shouldScheduleRetry = false;
    try {
      if (!initialLoaded) {
        const { items: hist, view } = await fetchInitial();
        if (disposed || myGen !== resetGen) return;
        knownView = view;
        const visible = visiblePage(hist);
        if (replaceNext && onReplaceItems) {
          onReplaceItems(visible);
        } else {
          onItems(visible);
        }
        replaceNext = false;
        onHasMore(hist.length === 50);
        syncedThroughId = hist.findLast((item) => !item.inbox_id)?.id ?? "";
        applyBuffered();
        initialLoaded = true;
        if (!runAgain) gapOpen = false;
        retryDelay = 1000;
        onError?.("");
        if (!runAgain) triggerSidecars();
      } else {
        const activeView = knownView;
        if (!activeView || !syncedThroughId) {
          prepareResetState();
          runAgain = true;
          return;
        }
        let cursor = syncedThroughId;
        while (!disposed) {
          const page = await fetchAfter(cursor, activeView);
          if (disposed || myGen !== resetGen) return;
          if (!page.view || page.view !== activeView) {
            prepareResetState();
            runAgain = true;
            return;
          }
          if (page.items.length) {
            onItems(visiblePage(page.items));
            const last = page.items[page.items.length - 1].id;
            if (last === cursor) throw new Error("History cursor did not advance");
            cursor = last;
            syncedThroughId = page.items.findLast((item) => !item.inbox_id)?.id ?? syncedThroughId;
          }
          if (page.items.length < 200) break;
        }
        applyBuffered();
        if (!disposed && myGen === resetGen && !runAgain) {
          gapOpen = false;
          retryDelay = 1000;
          onError?.("");
        }
        if (!disposed && myGen === resetGen) triggerSidecars();
      }
    } catch (e) {
      if (disposed || myGen !== resetGen) return;
      if (initialLoaded && e instanceof ApiError && e.status === 409) {
        prepareResetState();
        runAgain = true;
        return;
      }
      if (initialLoaded) gapOpen = true;
      onError?.(errorMessage(e));
      shouldScheduleRetry = !runAgain;
    } finally {
      inFlight = false;
      if (runAgain && !disposed) {
        runAgain = false;
        void runSync();
      } else if (shouldScheduleRetry && !disposed) {
        const delay = retryDelay;
        retryDelay = Math.min(retryDelay * 2, 8000);
        retryTimer = schedule(() => {
          retryTimer = null;
          void runSync();
        }, delay);
      }
    }
  };

  const start = (): void => {
    if (disposed || initialLoaded || inFlight) return;
    retryDelay = 1000;
    clearRetry();
    void runSync();
  };

  const syncAfterGap = (view?: string): void => {
    if (disposed) return;
    if (initialLoaded && typeof view === "string" && knownView !== "" && view !== knownView) {
      onReset();
      return;
    }
    gapOpen = true;
    retryDelay = 1000;
    clearRetry();
    void runSync();
  };

  const onReady = (view?: string): void => syncAfterGap(view);

  const onResync = (view?: string): void => syncAfterGap(view);

  const onReset = (): void => {
    if (disposed) return;
    prepareResetState();
    if (inFlight) {
      runAgain = true;
    } else {
      void runSync();
    }
  };

  const loadOlder = async (beforeId: string): Promise<void> => {
    if (disposed || !initialLoaded || olderRequest || !fetchBefore) return;
    const activeView = knownView;
    if (!activeView) {
      onReset();
      return;
    }
    const myGen = resetGen;
    const request = new AbortController();
    olderRequest = request;
    onLoadingOlder?.(true);
    try {
      const page = await fetchBefore(beforeId, activeView, request.signal);
      if (request.signal.aborted || myGen !== resetGen) return;
      if (!page.view || page.view !== activeView) {
        onReset();
        return;
      }
      onItems(page.items, true);
      onHasMore(page.items.length === 50);
    } catch (e) {
      if (!request.signal.aborted && myGen === resetGen) {
        if (e instanceof ApiError && e.status === 409) {
          onReset();
        } else {
          onError?.(errorMessage(e));
          onResync();
        }
      }
    } finally {
      if (olderRequest === request) {
        olderRequest = null;
        onLoadingOlder?.(false);
      }
    }
  };

  const onLiveItem = (item: HistoryItem): void => {
    if (disposed) return;
    const gap = !item.inbox_id && item.id !== syncedThroughId && (item.parent_id ?? "") !== syncedThroughId;
    if (inFlight || !initialLoaded || gapOpen || gap) {
      // Preserve receipt order when a pending row becomes a durable message while a page is in flight.
      liveDuringFetch.delete(item.id);
      liveDuringFetch.set(item.id, item);
      if (liveDuringFetch.size > 256) onReset();
      else if (gap && initialLoaded && !inFlight) syncAfterGap();
      return;
    }
    if (!item.inbox_id) syncedThroughId = item.id;
    onItems([item]);
  };

  const onWithdrawal = (id: string, view?: string): void => {
    if (disposed) return;
    cancelOlder();
    if (inFlight || gapOpen) liveDuringFetch.set(id, null);
    if (view) knownView = view;
  };

  const dispose = (): void => {
    disposed = true;
    cancelOlder();
    clearRetry();
  };

  const getState = () => ({ initialLoaded, syncedThroughId, gapOpen, knownView });

  return { start, onReady, onResync, onReset, onLiveItem, onWithdrawal, loadOlder, dispose, getState };
}
