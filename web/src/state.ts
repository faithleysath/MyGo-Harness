import { ApiError, errorMessage } from "./api.ts";
import type {
  ActiveDraft,
  BranchDeletedEvent,
  BranchInfo,
  BranchStatusEvent,
  ComposerAttachment,
  ComposerDraft,
  ContentBlock,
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

function inferMediaFromFilename(name: string): { kind: "image" | "audio" | "video" | "file"; mime?: string } {
  const lower = name.toLowerCase();
  const ext = lower.includes(".") ? lower.slice(lower.lastIndexOf(".") + 1) : "";
  switch (ext) {
    case "png": return { kind: "image", mime: "image/png" };
    case "jpg":
    case "jpeg": return { kind: "image", mime: "image/jpeg" };
    case "webp": return { kind: "image", mime: "image/webp" };
    case "gif": return { kind: "image", mime: "image/gif" };
    case "avif": return { kind: "image", mime: "image/avif" };
    case "bmp": return { kind: "image", mime: "image/bmp" };
    case "svg": return { kind: "image", mime: "image/svg+xml" };
    case "mp3": return { kind: "audio", mime: "audio/mpeg" };
    case "wav": return { kind: "audio", mime: "audio/wav" };
    case "ogg": return { kind: "audio", mime: "audio/ogg" };
    case "m4a": return { kind: "audio", mime: "audio/mp4" };
    case "flac": return { kind: "audio", mime: "audio/flac" };
    case "mp4": return { kind: "video", mime: "video/mp4" };
    case "webm": return { kind: "video", mime: "video/webm" };
    case "mov": return { kind: "video", mime: "video/quicktime" };
    default: return { kind: "file" };
  }
}

export function buildContentBlocks(draft: ComposerDraft): ContentBlock[] {
  const blocks: ContentBlock[] = [];
  if (draft.text.trim()) blocks.push({ type: "text", text: draft.text });
  const seenVfs = new Set<string>();
  const seenBlob = new Set<string>();
  for (const a of draft.attachments) {
    if (a.vfs_path) seenVfs.add(a.vfs_path.startsWith("/") ? a.vfs_path : `/${a.vfs_path}`);
    if (a.blob_hash) seenBlob.add(a.blob_hash.replace(/^blake3_/, "").toLowerCase());
    blocks.push({
      type: a.kind,
      attachment_id: a.id,
      ...(a.blob_hash ? { blob_hash: a.blob_hash } : {}),
      ...(a.mime_type ? { mime_type: a.mime_type } : {}),
      ...(a.name ? { filename: a.name } : {}),
      ...(a.vfs_path ? { vfs_path: a.vfs_path } : {}),
    });
  }
  // Extract inline Markdown ![](vfs://...) and ![](blob://...) embeds (inserted via / or @) so vision models see them.
  const embedRe = /!\[([^\]]*)\]\(((?:vfs|blob):\/\/[^)\s]+)\)/g;
  let m: RegExpExecArray | null;
  while ((m = embedRe.exec(draft.text)) !== null) {
    const caption = (m[1] || "").trim();
    const uri = m[2];
    if (uri.startsWith("vfs://")) {
      const rest = uri.slice("vfs://".length);
      const hashIdx = rest.indexOf("#blob=");
      const rawPath = hashIdx >= 0 ? rest.slice(0, hashIdx) : rest;
      const hashFrag = hashIdx >= 0 ? rest.slice(hashIdx + "#blob=".length).replace(/^blake3_/, "").toLowerCase() : "";
      const normPath = rawPath.startsWith("/") ? rawPath : `/${rawPath}`;
      if (seenVfs.has(normPath) || (hashFrag && seenBlob.has(hashFrag))) continue;
      seenVfs.add(normPath);
      if (hashFrag) seenBlob.add(hashFrag);
      const fname = caption || normPath.split("/").pop() || "file";
      const guessed = inferMediaFromFilename(normPath || fname);
      const validHash = /^[0-9a-f]{64}$/.test(hashFrag) ? hashFrag : undefined;
      blocks.push({
        type: guessed.kind,
        vfs_path: normPath,
        ...(validHash ? { blob_hash: validHash } : {}),
        ...(guessed.mime ? { mime_type: guessed.mime } : {}),
        filename: fname,
      });
    } else if (uri.startsWith("blob://")) {
      const cleanHash = uri.slice("blob://".length).replace(/^blake3_/, "").toLowerCase();
      if (!/^[0-9a-f]{64}$/.test(cleanHash) || seenBlob.has(cleanHash)) continue;
      seenBlob.add(cleanHash);
      const fname = caption || `blob-${cleanHash.slice(0, 8)}`;
      const guessed = inferMediaFromFilename(fname);
      blocks.push({
        type: guessed.kind,
        blob_hash: cleanHash,
        ...(guessed.mime ? { mime_type: guessed.mime } : {}),
        filename: fname,
      });
    }
  }
  return blocks;
}

function compareIds(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

export function mergeItems(prev: HistoryItem[], incoming: HistoryItem[]): HistoryItem[] {
  if (!incoming || incoming.length === 0) return prev;
  const byId = new Map<string, HistoryItem>();
  for (const item of prev) byId.set(item.id, item);
  for (const item of incoming) byId.set(item.id, item);
  return [...byId.values()].sort((a, b) => compareIds(a.id, b.id));
}

export function applyDraftStarted(prev: ActiveDraft | null, ev: DraftStartedEvent): ActiveDraft {
  const base: ActiveDraft =
    prev && prev.llm_call_id === ev.llm_call_id
      ? prev
      : { llm_call_id: ev.llm_call_id, items: [] };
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
  return { llm_call_id: base.llm_call_id, items };
}

export function applyDraftDelta(prev: ActiveDraft | null, ev: DraftDeltaEvent): ActiveDraft {
  const base: ActiveDraft =
    prev && prev.llm_call_id === ev.llm_call_id
      ? prev
      : { llm_call_id: ev.llm_call_id, items: [] };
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
  return { llm_call_id: base.llm_call_id, items };
}

export function dropDraftForSaved(
  prev: ActiveDraft | null,
  item: HistoryItem
): { next: ActiveDraft | null; droppedIndex: number | null } {
  if (!prev) return { next: null, droppedIndex: null };
  let droppedIndex: number | null = null;
  const items = prev.items.filter((d) => {
    if (droppedIndex !== null) return true;
    if (item.kind === "function_call" && d.kind === "function_call" && d.call_id === item.payload?.call_id) {
      droppedIndex = d.output_index;
      return false;
    }
    if (item.kind === "assistant_message" && d.kind === "message") {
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
    a.canvas_id === b.canvas_id &&
    a.title === b.title &&
    a.status === b.status &&
    a.model_id === b.model_id &&
    a.reasoning_effort === b.reasoning_effort &&
    a.cache_ttl === b.cache_ttl &&
    a.last_error === b.last_error &&
    a.updated_at === b.updated_at &&
    a.head_commit_id === b.head_commit_id &&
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
  onItems: (items: HistoryItem[]) => void;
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
  let replaceNext = false;
  let resetGen = 0;
  let olderRequest: AbortController | null = null;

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
        if (replaceNext && onReplaceItems) {
          onReplaceItems(hist);
        } else {
          onItems(hist);
        }
        replaceNext = false;
        onHasMore(hist.length === 50);
        syncedThroughId = hist.length ? hist[hist.length - 1].id : "";
        initialLoaded = true;
        if (!runAgain) gapOpen = false;
        retryDelay = 1000;
        onError?.("");
        if (!runAgain) triggerSidecars();
      } else {
        const activeView = knownView;
        if (!activeView) {
          prepareResetState();
          runAgain = true;
          return;
        }
        while (!disposed) {
          const page = await fetchAfter(syncedThroughId, activeView);
          if (disposed || myGen !== resetGen) return;
          if (!page.view || page.view !== activeView) {
            prepareResetState();
            runAgain = true;
            return;
          }
          if (page.items.length) {
            onItems(page.items);
            const last = page.items[page.items.length - 1].id;
            if (last > syncedThroughId) syncedThroughId = last;
          }
          if (page.items.length < 200) break;
        }
        if (!disposed && myGen === resetGen && !runAgain) {
          gapOpen = false;
          retryDelay = 1000;
          onError?.("");
        }
        if (!disposed && myGen === resetGen) triggerSidecars();
      }
    } catch (e) {
      if (disposed || myGen !== resetGen) return;
      if (e instanceof ApiError && e.status === 409) {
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
      onItems(page.items);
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
    onItems([item]);
    if (initialLoaded && !gapOpen && typeof item?.id === "string" && item.id > syncedThroughId) {
      syncedThroughId = item.id;
    }
  };

  const dispose = (): void => {
    disposed = true;
    cancelOlder();
    clearRetry();
  };

  const getState = () => ({ initialLoaded, syncedThroughId, gapOpen, knownView });

  return { start, onReady, onResync, onReset, onLiveItem, loadOlder, dispose, getState };
}
