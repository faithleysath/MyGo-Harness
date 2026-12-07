import type { ComponentChildren } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { acquireMediaUrl, apiFetch, errorMessage, formatAbsTime, formatTokens } from "./api.ts";
import { HighlightedCode } from "./highlight.tsx";
import { formatBytes, formatShortTimeLoc, useI18n, utf8ByteLength } from "./i18n.ts";
import { useDraft } from "./appStore.ts";
import { Icon } from "./Icons.tsx";
import { ContentBlocks, CopyBtn, extractMessageText, extractReasoningText } from "./Timeline.tsx";
import { ModalDialog } from "./ui.tsx";
import type {
  CallsSummary,
  ContentBlock,
  ContextItem,
  HistoryItem,
  HistoryPayload,
  SessionInfo,
} from "./types.ts";

export function Lightbox({
  attachmentId,
  onClose,
}: {
  attachmentId: string | null;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const [url, setUrl] = useState<string | null>(null);
  const [altId, setAltId] = useState<string>("");
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  useEffect(() => {
    if (!attachmentId) return;
    let alive = true;
    let release: (() => void) | null = null;
    setAltId(attachmentId);
    acquireMediaUrl(attachmentId)
      .then((handle) => {
        if (!alive) {
          handle.release();
          return;
        }
        release = handle.release;
        setUrl(handle.url);
      })
      .catch(() => {
        if (alive) onCloseRef.current();
      });
    return () => {
      alive = false;
      release?.();
    };
  }, [attachmentId]);

  const isOpen = Boolean(attachmentId && url);

  return (
    <ModalDialog
      open={isOpen}
      onClose={onClose}
      ariaLabel={t("Close preview")}
      className="lightbox-dialog"
    >
      <div class="lightbox-frame" onClick={onClose}>
        <button type="button" class="lightbox-close" aria-label={t("Close preview")} onClick={onClose}>
          <Icon n="x" s={18} />
        </button>
        {url && <img src={url} alt={altId} onClick={(e) => e.stopPropagation()} />}
      </div>
    </ModalDialog>
  );
}

const payloadBytesCache = new WeakMap<HistoryPayload, number>();

function payloadByteSize(payload: HistoryPayload): number {
  const cached = payloadBytesCache.get(payload);
  if (cached !== undefined) return cached;
  const size = utf8ByteLength(JSON.stringify(payload));
  payloadBytesCache.set(payload, size);
  return size;
}

function mediaBlocksFromPayload(p: HistoryPayload): ContentBlock[] {
  const candidates = Array.isArray(p.content) ? p.content : Array.isArray(p.output) ? p.output : null;
  if (!candidates) return [];
  return candidates.filter(
    (b) => b && typeof b === "object" && (b.type === "image" || b.type === "audio" || b.type === "video") && b.attachment_id
  );
}

function summarizePayload(kind: string, p: HistoryPayload): string {
  if (kind === "function_call") {
    return `${p.name || "tool"} ${typeof p.arguments === "string" ? p.arguments : ""}`.replace(/\s+/g, " ").trim();
  }
  if (kind === "function_call_output") {
    const out = p.output;
    if (typeof out === "string") return out.replace(/\s+/g, " ").trim();
    const txt = extractMessageText(out).replace(/\s+/g, " ").trim();
    if (txt) return txt;
  }
  if (kind === "codemode_event") {
    const head = `${p.task_id || ""} ${p.event || ""} ${p.sequence != null ? `#${p.sequence}` : ""}`.trim();
    const txt = extractMessageText(p.content).replace(/\s+/g, " ").trim();
    if (txt) return `${head}: ${txt}`;
    const media = mediaBlocksFromPayload(p);
    return media.length ? `${head}: ${media.map((b) => `[${b.type} ${b.attachment_id}]`).join(" ")}` : head;
  }
  if (kind === "reasoning") {
    return extractReasoningText(p).replace(/\s+/g, " ").trim();
  }
  if (kind === "checkpoint") {
    const sum = (p as Record<string, unknown>).summary;
    return typeof sum === "string" ? sum.replace(/\s+/g, " ").trim() : "";
  }
  if (kind === "content_block") {
    const title = (p as Record<string, unknown>).title;
    const txt = extractMessageText(p.content).replace(/\s+/g, " ").trim();
    return title ? `[${title}] ${txt}`.trim() : txt;
  }
  if (kind === "withdrawal") return "";
  const txt = extractMessageText(p.content).replace(/\s+/g, " ").trim();
  if (txt) return txt;
  const media = mediaBlocksFromPayload(p);
  return media.length ? media.map((b) => `[${b.type} ${b.attachment_id}]`).join(" ") : "";
}

interface InspectorRowData {
  key: string | number;
  kind: string;
  payload: HistoryPayload;
  searchText?: string;
  badges: ComponentChildren;
  actions?: ComponentChildren;
}

function InspectorRow({
  row,
  defaultOpen,
  onPreviewImage,
}: {
  row: InspectorRowData;
  defaultOpen: boolean;
  onPreviewImage: (attachmentId: string) => void;
}) {
  const { t } = useI18n();
  const [open, setOpen] = useState(defaultOpen);
  const preview = useMemo(() => summarizePayload(row.kind, row.payload), [row.kind, row.payload]);
  const byteLabel = useMemo(() => formatBytes(payloadByteSize(row.payload)), [row.payload]);
  const json = useMemo(() => (open ? JSON.stringify(row.payload, null, 2) : ""), [open, row.payload]);
  const media = useMemo(() => (open ? mediaBlocksFromPayload(row.payload) : []), [open, row.payload]);

  return (
    <details
      class="card trace-row"
      open={open}
      onToggle={(e) => setOpen(e.currentTarget.open)}
    >
      <summary class="card-head">
        <Icon n="chevron" s={13} cls="chev" />
        {row.badges}
        {preview && <span class="muted truncate">{preview}</span>}
        <span class="card-spacer" />
        <span class="muted small mono">{byteLabel}</span>
      </summary>
      {open && (
        <div class="card-body">
          <div class="section-bar">
            <span class="section-label">{t("Payload JSON")}</span>
            <div class="row gap-1">
              {row.actions}
              <CopyBtn text={json} label={t("Copy")} />
            </div>
          </div>
          <pre class="code-box">
            <code><HighlightedCode code={json} lang="json" /></code>
          </pre>
          {media.length > 0 && <ContentBlocks blocks={media} onPreviewImage={onPreviewImage} />}
        </div>
      )}
    </details>
  );
}

function InspectorShell({
  rows,
  kindOrder,
  totalCount,
  searchPlaceholder,
  emptyText,
  loading,
  hasMore,
  loadingMore,
  topMeter,
  extraControls,
  topBanner,
  tail,
  onLoadMore,
}: {
  rows: InspectorRowData[];
  kindOrder?: string[];
  totalCount: number;
  searchPlaceholder: string;
  emptyText: string;
  loading?: boolean;
  hasMore: boolean;
  loadingMore: boolean;
  topMeter?: ComponentChildren;
  extraControls?: ComponentChildren;
  topBanner?: ComponentChildren;
  tail?: ComponentChildren;
  onLoadMore: () => void;
}) {
  const { t } = useI18n();
  const [kindFilter, setKindFilter] = useState("all");
  const [query, setQuery] = useState("");
  const [expandState, setExpandState] = useState({ open: false, epoch: 0 });
  const [lightboxId, setLightboxId] = useState<string | null>(null);
  const closeLightbox = useCallback(() => setLightboxId(null), []);

  const { counts, presentKinds } = useMemo(() => {
    const map = new Map<string, number>();
    for (const r of rows) map.set(r.kind, (map.get(r.kind) || 0) + 1);
    const ordered = kindOrder
      ? [...kindOrder.filter((k) => map.has(k)), ...[...map.keys()].filter((k) => !kindOrder.includes(k))]
      : [...map.keys()];
    return { counts: map, presentKinds: ordered };
  }, [rows, kindOrder]);

  const activeKind = kindFilter !== "all" && counts.has(kindFilter) ? kindFilter : "all";

  useEffect(() => {
    if (kindFilter !== "all" && !counts.has(kindFilter)) setKindFilter("all");
  }, [kindFilter, counts]);

  const q = query.trim().toLowerCase();
  const filtered = useMemo(
    () =>
      rows.filter((r) => {
        if (activeKind !== "all" && r.kind !== activeKind) return false;
        if (!q) return true;
        return (
          String(r.key).toLowerCase().includes(q) ||
          r.kind.toLowerCase().includes(q) ||
          (r.searchText ? r.searchText.toLowerCase().includes(q) : false) ||
          JSON.stringify(r.payload).toLowerCase().includes(q)
        );
      }),
    [rows, activeKind, q]
  );

  return (
    <div class="inspector-wrap">
      <div class="view-toolbar">
        {topMeter}
        <div class="view-toolbar-inner">
          <div class="filter-pills">
            <button
              type="button"
              class={`filter-pill ${activeKind === "all" ? "active" : ""}`}
              onClick={() => setKindFilter("all")}
            >
              {t("All")} <span class="mono">{totalCount}</span>
            </button>
            {presentKinds.map((k) => (
              <button
                key={k}
                type="button"
                class={`filter-pill ${activeKind === k ? "active" : ""}`}
                onClick={() => setKindFilter(activeKind === k ? "all" : k)}
              >
                <span class="mono">{k}</span> <span class="mono">{counts.get(k)}</span>
              </button>
            ))}
          </div>

          <div class="toolbar-controls">
            <div class="search-box compact">
              <Icon n="search" s={13} />
              <input
                type="text"
                value={query}
                placeholder={searchPlaceholder}
                onInput={(e) => setQuery(e.currentTarget.value)}
              />
              {query && (
                <button type="button" class="search-clear" onClick={() => setQuery("")}>
                  <Icon n="x" s={12} />
                </button>
              )}
            </div>
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => setExpandState((s) => ({ open: !s.open, epoch: s.epoch + 1 }))}
            >
              <Icon n="expand" s={12} />
              <span>{expandState.open ? t("Collapse all") : t("Expand all")}</span>
            </button>
            {extraControls}
            {hasMore && (
              <button type="button" class="btn-ghost btn-xs" disabled={loadingMore} onClick={onLoadMore}>
                {loadingMore ? t("Loading…") : t("Load earlier")}
              </button>
            )}
          </div>
        </div>
      </div>

      <div class="inspector-scroll">
        <div class="inspector-inner">
          {topBanner}
          {loading && totalCount === 0 && <div class="empty-hint">{t("Loading…")}</div>}
          {!loading && totalCount === 0 && !tail && <div class="empty-hint">{emptyText}</div>}
          {totalCount > 0 && filtered.length === 0 && (
            <div class="empty-hint">{t("No matching records")}</div>
          )}

          {filtered.map((row) => (
            <InspectorRow
              key={`${row.key}-${expandState.epoch}`}
              row={row}
              defaultOpen={expandState.open}
              onPreviewImage={setLightboxId}
            />
          ))}

          {tail}
        </div>
      </div>

      <Lightbox attachmentId={lightboxId} onClose={closeLightbox} />
    </div>
  );
}

const TRACE_KIND_ORDER = [
  "user_message",
  "assistant_message",
  "reasoning",
  "function_call",
  "function_call_output",
  "codemode_event",
  "withdrawal",
];

export function TraceView({
  items,
  hasMore,
  loadingMore,
  queuedIds,
  nodeNameById,
  multiNode,
  onLoadMore,
  onWithdraw,
}: {
  items: HistoryItem[];
  hasMore: boolean;
  loadingMore: boolean;
  queuedIds: Set<string>;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onLoadMore: () => void;
  onWithdraw: (mid: string) => void;
}) {
  const { locale, t } = useI18n();
  const draft = useDraft();
  const withdrawn = useMemo(() => {
    const s = new Set<string>();
    for (const it of items) if (it.kind === "withdrawal" && it.target_id) s.add(it.target_id);
    return s;
  }, [items]);

  const rows = useMemo<InspectorRowData[]>(
    () =>
      items.map((item) => {
        const isWithdrawn = item.kind === "user_message" && withdrawn.has(item.id);
        const isQueued = item.kind === "user_message" && !isWithdrawn && queuedIds.has(item.id);
        const tsLabel = item.created_at ? formatShortTimeLoc(item.created_at, locale) : "";
        const originLabel =
          multiNode && item.origin_node_id
            ? nodeNameById?.get(item.origin_node_id) || item.origin_node_id.slice(0, 8)
            : null;
        return {
          key: item.id,
          kind: item.kind,
          payload: item.payload || {},
          searchText: [item.id, item.target_id, item.llm_call_id, originLabel].filter(Boolean).join(" "),
          badges: (
            <>
              <span class="pill mono">{item.id}</span>
              <span class={`kind-badge kind-${item.kind} mono`}>{item.kind}</span>
              {item.target_id != null && <span class="pill mono">→ {item.target_id}</span>}
              {item.llm_call_id != null && <span class="muted small mono">call {item.llm_call_id}</span>}
              {originLabel && <span class="muted small mono">@{originLabel}</span>}
              {tsLabel && (
                <span class="muted small mono" title={formatAbsTime(item.created_at)}>
                  {tsLabel}
                </span>
              )}
              {isWithdrawn && <span class="pill">{t("withdrawn")}</span>}
              {isQueued && <span class="pill pill-queued">{t("queued")}</span>}
            </>
          ),
          actions: isQueued ? (
            <button type="button" class="btn-ghost btn-xs" onClick={() => onWithdraw(item.id)}>
              {t("Withdraw")}
            </button>
          ) : undefined,
        };
      }),
    [items, withdrawn, queuedIds, nodeNameById, multiNode, locale, t, onWithdraw]
  );

  const tail = draft?.items?.length
    ? draft.items.map((d) => (
        <details key={`live-${d.output_index}`} class="card trace-row streaming" open>
          <summary class="card-head">
            <Icon n="chevron" s={13} cls="chev" />
            <span class="pill pill-running">
              <span class="pulse-dot" />
              {t("LIVE")}
            </span>
            <span class="kind-badge mono">{d.kind}</span>
            {d.name && <span class="mono tool-name">{d.name}</span>}
            <span class="muted small mono">call {draft.llm_call_id}</span>
          </summary>
          <div class="card-body">
            <pre class="code-box">
              <code><HighlightedCode code={JSON.stringify(d, null, 2)} lang="json" /></code>
            </pre>
          </div>
        </details>
      ))
    : undefined;

  return (
    <InspectorShell
      rows={rows}
      kindOrder={TRACE_KIND_ORDER}
      totalCount={items.length}
      searchPlaceholder={t("Filter id, kind, text…")}
      emptyText={t("No items recorded in this session yet.")}
      hasMore={hasMore}
      loadingMore={loadingMore}
      tail={tail}
      onLoadMore={onLoadMore}
    />
  );
}

function inferContextKind(c: ContextItem, itemsById: Map<string, HistoryItem>): string {
  if (c.kind && c.kind !== "message_item") return c.kind;
  const known = c.item_id ? itemsById.get(c.item_id)?.kind : undefined;
  if (known) return known;
  const p = c.payload || {};
  if (p.role === "user") return "user_message";
  if (p.role === "assistant") return "assistant_message";
  if (typeof p.event === "string" && typeof p.task_id === "string") return "codemode_event";
  if (typeof p.type === "string" && p.type) return p.type;
  return "item";
}

function mergeContext(prev: ContextItem[], incoming: ContextItem[]): ContextItem[] {
  if (!incoming.length) return prev;
  const map = new Map<number, ContextItem>();
  for (const x of prev) map.set(x.position, x);
  for (const x of incoming) map.set(x.position, x);
  return [...map.values()].sort((a, b) => a.position - b.position);
}

export function ContextView({
  session,
  items,
  summary,
  ctxLimit,
  refreshNonce,
  nodeNameById,
  multiNode,
}: {
  session: SessionInfo;
  items: HistoryItem[];
  summary: CallsSummary | null;
  ctxLimit: number | null | undefined;
  refreshNonce: number;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
}) {
  const { locale, t } = useI18n();
  const [ctxItems, setCtxItems] = useState<ContextItem[]>([]);
  const [hasMore, setHasMore] = useState(false);
  const [loading, setLoading] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [err, setErr] = useState("");
  const [reloadNonce, setReloadNonce] = useState(0);

  const lastPosRef = useRef(0);
  const loadedRef = useRef(false);
  const refreshNonceRef = useRef(refreshNonce);
  refreshNonceRef.current = refreshNonce;
  const moreCtrlRef = useRef<AbortController | null>(null);
  const catchupCtrlRef = useRef<AbortController | null>(null);

  const itemsById = useMemo(() => new Map(items.map((it) => [it.id, it])), [items]);

  const catchUp = useCallback(async (sid: string) => {
    catchupCtrlRef.current?.abort();
    const ctrl = new AbortController();
    catchupCtrlRef.current = ctrl;
    try {
      while (!ctrl.signal.aborted) {
        const page = await apiFetch<ContextItem[]>(
          `/sessions/${sid}/context?after=${lastPosRef.current}&limit=200`,
          { signal: ctrl.signal }
        );
        if (ctrl.signal.aborted) return;
        if (page.length) {
          setCtxItems((prev) => mergeContext(prev, page));
          lastPosRef.current = Math.max(lastPosRef.current, page[page.length - 1].position);
        }
        if (page.length < 200) break;
      }
    } catch {}
  }, []);

  useEffect(() => {
    const ctrl = new AbortController();
    moreCtrlRef.current?.abort();
    catchupCtrlRef.current?.abort();
    loadedRef.current = false;
    lastPosRef.current = 0;
    setCtxItems([]);
    setHasMore(false);
    setLoadingMore(false);
    setLoading(true);
    setErr("");
    const startNonce = refreshNonceRef.current;
    void (async () => {
      try {
        const page = await apiFetch<ContextItem[]>(
          `/sessions/${session.id}/context?tail=true&limit=50`,
          { signal: ctrl.signal }
        );
        if (ctrl.signal.aborted) return;
        setCtxItems(page);
        setHasMore(page.length === 50);
        lastPosRef.current = page.length ? page[page.length - 1].position : 0;
        loadedRef.current = true;
        if (refreshNonceRef.current !== startNonce) {
          void catchUp(session.id);
        }
      } catch (e) {
        if (!ctrl.signal.aborted) setErr(errorMessage(e));
      } finally {
        if (!ctrl.signal.aborted) setLoading(false);
      }
    })();
    return () => {
      ctrl.abort();
      moreCtrlRef.current?.abort();
      catchupCtrlRef.current?.abort();
    };
  }, [session.id, reloadNonce]);

  useEffect(() => {
    if (!loadedRef.current) return;
    void catchUp(session.id);
    return () => catchupCtrlRef.current?.abort();
  }, [refreshNonce, session.id, catchUp]);

  const loadEarlier = useCallback(async () => {
    if (!ctxItems.length || loadingMore) return;
    moreCtrlRef.current?.abort();
    const ctrl = new AbortController();
    moreCtrlRef.current = ctrl;
    const firstPos = ctxItems[0].position;
    setLoadingMore(true);
    setErr("");
    try {
      const older = await apiFetch<ContextItem[]>(
        `/sessions/${session.id}/context?before=${firstPos}&limit=50`,
        { signal: ctrl.signal }
      );
      if (ctrl.signal.aborted) return;
      setCtxItems((prev) => mergeContext(prev, older));
      setHasMore(older.length === 50);
    } catch (e) {
      if (!ctrl.signal.aborted) setErr(errorMessage(e));
    } finally {
      if (moreCtrlRef.current === ctrl) {
        moreCtrlRef.current = null;
        setLoadingMore(false);
      }
    }
  }, [ctxItems, loadingMore, session.id]);

  const rows = useMemo<InspectorRowData[]>(
    () =>
      ctxItems.map((c) => {
        const kind = inferContextKind(c, itemsById);
        const tsLabel = c.created_at ? formatShortTimeLoc(c.created_at, locale) : "";
        const originLabel =
          multiNode && c.origin_node_id
            ? nodeNameById?.get(c.origin_node_id) || c.origin_node_id.slice(0, 8)
            : null;
        return {
          key: c.position,
          kind,
          payload: c.payload || {},
          searchText: [`pos #${c.position}`, c.item_id, c.node_id, c.llm_call_id, originLabel].filter(Boolean).join(" "),
          badges: (
            <>
              <span class="pill mono">pos #{c.position}</span>
              {c.item_id ? (
                <span class="muted small mono">item {c.item_id}</span>
              ) : c.node_id ? (
                <span class="muted small mono">node {c.node_id}</span>
              ) : null}
              <span class={`kind-badge kind-${kind} mono`}>{kind}</span>
              {c.llm_call_id != null && <span class="muted small mono">call {c.llm_call_id}</span>}
              {originLabel && <span class="muted small mono">@{originLabel}</span>}
              {tsLabel && (
                <span class="muted small mono" title={formatAbsTime(c.created_at)}>
                  {tsLabel}
                </span>
              )}
            </>
          ),
        };
      }),
    [ctxItems, itemsById, nodeNameById, multiNode, locale]
  );

  const lastIn = summary?.last_input_tokens;
  const pct =
    lastIn != null && ctxLimit ? Math.min(100, Math.round((lastIn / ctxLimit) * 100)) : null;
  const meterLevel = pct == null ? "" : pct >= 90 ? "danger" : pct >= 75 ? "warn" : "";

  return (
    <InspectorShell
      rows={rows}
      totalCount={ctxItems.length}
      searchPlaceholder={t("Filter pos, item_id, text…")}
      emptyText={t("Context window is currently empty.")}
      loading={loading}
      hasMore={hasMore}
      loadingMore={loadingMore}
      topMeter={
        lastIn != null ? (
          <div class="ctx-meter-strip">
            <span>{t("Context window")}</span>
            {pct != null && (
              <div class="ctx-meter-track" aria-hidden="true">
                <div class={`ctx-meter-fill ${meterLevel}`} style={`width:${pct}%`} />
              </div>
            )}
            <span class={`mono ctx-meter-val ${meterLevel}`}>
              {formatTokens(lastIn)}
              {ctxLimit ? ` / ${formatTokens(ctxLimit)} (${pct}%)` : " tok"}
            </span>
          </div>
        ) : undefined
      }
      extraControls={
        <button
          type="button"
          class="btn-ghost btn-xs"
          disabled={loading}
          onClick={() => setReloadNonce((n) => n + 1)}
        >
          <Icon n="refresh" s={12} />
          <span>{t("Refresh")}</span>
        </button>
      }
      topBanner={
        <>
          {err && <div class="err-inline">{err}</div>}
          {!hasMore && (
            <div class="info-strip">
              {t("Static developer instructions and tool definitions are prepended dynamically per call and not stored in context_items.")}
            </div>
          )}
        </>
      }
      onLoadMore={() => void loadEarlier()}
    />
  );
}
