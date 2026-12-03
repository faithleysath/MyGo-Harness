import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  acquireMediaUrl,
  copyText,
  errorMessage,
  formatAbsTime,
  formatDuration,
  formatTokens,
  formatTps,
  invalidateMediaUrl,
  totalCallTokens,
} from "./api.ts";
import { CallTelemetryDetail } from "./CallTelemetry.tsx";
import { HighlightedCode } from "./highlight.tsx";
import { formatShortTimeLoc, statusText, useI18n } from "./i18n.ts";
import { BrandMark, Icon } from "./Icons.tsx";
import { Lightbox } from "./Inspector.tsx";
import { Markdown } from "./markdown.tsx";
import type {
  ActiveDraft,
  ContentBlock,
  HistoryItem,
  HistoryPayload,
  LlmCallInfo,
  MediaKind,
  ModelInfo,
  RetryNotice,
  SessionInfo,
} from "./types.ts";

export function CopyBtn({ text, label }: { text: string; label?: string }) {
  const { t } = useI18n();
  const [copied, setCopied] = useState(false);
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) clearTimeout(timerRef.current);
    };
  }, []);

  const onCopy = async () => {
    if (await copyText(text)) {
      if (timerRef.current !== null) clearTimeout(timerRef.current);
      setCopied(true);
      timerRef.current = setTimeout(() => {
        setCopied(false);
        timerRef.current = null;
      }, 1400);
    }
  };

  return (
    <button
      type="button"
      class="copy-btn"
      title={copied ? t("Copied") : t("Copy")}
      aria-label={t("Copy")}
      onClick={onCopy}
    >
      <Icon n={copied ? "check" : "copy"} s={12} />
      {label && <span>{copied ? t("Copied") : label}</span>}
    </button>
  );
}

export function extractMessageText(blocks: string | ContentBlock[] | undefined): string {
  if (typeof blocks === "string") return blocks;
  if (!Array.isArray(blocks)) return "";
  const parts: string[] = [];
  for (const b of blocks) {
    if (!b || typeof b !== "object") continue;
    if (typeof b.text === "string" && b.text) parts.push(b.text);
    else if (typeof b.refusal === "string" && b.refusal) parts.push(b.refusal);
  }
  return parts.join("\n\n");
}

export function extractReasoningText(p: HistoryPayload): string {
  const parts: string[] = [];
  for (const key of ["summary", "content"] as const) {
    const chunks = p[key];
    if (Array.isArray(chunks)) {
      for (const chunk of chunks) {
        if (chunk && typeof chunk === "object" && "text" in chunk && typeof chunk.text === "string" && chunk.text) {
          parts.push(chunk.text);
        }
      }
    }
  }
  return parts.join("\n\n");
}

function AuthMedia({
  kind,
  attachmentId,
  onPreviewImage,
}: {
  kind: MediaKind;
  attachmentId: string;
  onPreviewImage?: (attachmentId: string) => void;
}) {
  const { t } = useI18n();
  const [url, setUrl] = useState<string | null>(null);
  const [err, setErr] = useState("");
  const [attempt, setAttempt] = useState(0);

  useEffect(() => {
    setAttempt(0);
  }, [attachmentId]);

  useEffect(() => {
    let alive = true;
    let release: (() => void) | null = null;
    setUrl(null);
    setErr("");
    acquireMediaUrl(attachmentId)
      .then((handle) => {
        if (!alive) {
          handle.release();
          return;
        }
        release = handle.release;
        setUrl(handle.url);
      })
      .catch((e) => {
        if (alive) setErr(errorMessage(e));
      });
    return () => {
      alive = false;
      release?.();
    };
  }, [attachmentId, attempt]);

  const handleLoadError = () => {
    if (url) invalidateMediaUrl(attachmentId, url);
    if (attempt < 1) {
      setAttempt((n) => n + 1);
    } else {
      setErr(t("Failed"));
    }
  };

  if (err) return <div class="media-err">{attachmentId}: {err}</div>;
  if (!url) return <div class="media-loading">{t("Loading")} {kind} {attachmentId}…</div>;
  if (kind === "image") {
    return (
      <img
        class="media-img"
        src={url}
        alt={attachmentId}
        title={t("Click to enlarge")}
        onClick={() => onPreviewImage?.(attachmentId)}
        onError={handleLoadError}
      />
    );
  }
  if (kind === "audio") return <audio class="media-av" controls src={url} onError={handleLoadError} />;
  if (kind === "video") return <video class="media-av" controls src={url} onError={handleLoadError} />;
  return null;
}

export function ContentBlocks({
  blocks,
  markdown = false,
  onPreviewImage,
}: {
  blocks: string | ContentBlock[] | undefined;
  markdown?: boolean;
  onPreviewImage?: (attachmentId: string) => void;
}) {
  if (typeof blocks === "string") {
    return markdown ? <Markdown text={blocks} /> : <pre class="plain-pre">{blocks}</pre>;
  }
  if (!Array.isArray(blocks)) return null;
  return (
    <div class="blocks">
      {blocks.map((b, i) => {
        if (!b || typeof b !== "object") return null;
        if (b.type === "text" || b.type === "input_text" || b.type === "output_text") {
          return markdown ? (
            <Markdown key={i} text={b.text || ""} />
          ) : (
            <div key={i} class="plain-text">{b.text || ""}</div>
          );
        }
        if (b.type === "refusal") {
          return (
            <div key={i} class="refusal-box">
              <strong>Refusal:</strong> {b.refusal || b.text || ""}
            </div>
          );
        }
        if ((b.type === "image" || b.type === "audio" || b.type === "video") && b.attachment_id) {
          return (
            <AuthMedia
              key={i}
              kind={b.type}
              attachmentId={b.attachment_id}
              onPreviewImage={onPreviewImage}
            />
          );
        }
        return <pre key={i} class="plain-pre">{JSON.stringify(b, null, 2)}</pre>;
      })}
    </div>
  );
}

function tryJson(str: unknown): Record<string, unknown> | null {
  if (typeof str !== "string") return null;
  try {
    const parsed = JSON.parse(str);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
}

const OMIT_SUMMARY_KEYS = new Set(["id", "status", "duration_ms", "error", "output"]);

function SummaryBody({
  summary,
  extraBlocks,
  rawOut,
  onPreviewImage,
}: {
  summary: Record<string, unknown> | null;
  extraBlocks: ContentBlock[] | null;
  rawOut: unknown;
  onPreviewImage?: (attachmentId: string) => void;
}) {
  const { t } = useI18n();
  let restSummary: Record<string, unknown> | null = null;
  if (summary) {
    const entries = Object.entries(summary).filter(([k]) => !OMIT_SUMMARY_KEYS.has(k));
    if (entries.length > 0) restSummary = Object.fromEntries(entries);
  }
  const restJson = restSummary ? JSON.stringify(restSummary, null, 2) : "";
  const outText = typeof summary?.output === "string" ? summary.output : "";
  const hasExtra = Boolean(extraBlocks && extraBlocks.length > 0);
  const extraText = hasExtra ? extractMessageText(extraBlocks ?? undefined) : "";
  const rawFallback =
    !summary && !hasExtra
      ? typeof rawOut === "string"
        ? rawOut
        : JSON.stringify(rawOut, null, 2)
      : "";
  const copyValue = outText || extraText || restJson || rawFallback;

  return (
    <div class="tool-out">
      <div class="section-bar">
        <span class="section-label">{t("Result")}</span>
        {copyValue ? <CopyBtn text={copyValue} label={t("Copy")} /> : null}
      </div>
      {typeof summary?.error === "string" && summary.error && (
        <div class="err-inline row gap-1">
          <Icon n="alert" s={14} />
          <span>{summary.error}</span>
        </div>
      )}
      {outText && <pre class="code-box">{outText}</pre>}
      {hasExtra && <ContentBlocks blocks={extraBlocks ?? undefined} onPreviewImage={onPreviewImage} />}
      {restJson && (
        <pre class="code-box">
          <code><HighlightedCode code={restJson} lang="json" /></code>
        </pre>
      )}
      {rawFallback && <pre class="code-box">{rawFallback}</pre>}
      {!outText && !restJson && !hasExtra && !rawFallback && !summary?.error && (
        <div class="muted small">{t("No output")}</div>
      )}
    </div>
  );
}

function ToolCard({
  callItem,
  outputItem,
  onPreviewImage,
}: {
  callItem: HistoryItem;
  outputItem?: HistoryItem;
  onPreviewImage?: (attachmentId: string) => void;
}) {
  const { locale, t } = useI18n();
  const [open, setOpen] = useState(false);
  const payload = callItem.payload || {};
  const args = useMemo(() => tryJson(payload.arguments), [payload.arguments]);
  const name = payload.name || "tool";
  const label =
    typeof args?.label === "string"
      ? args.label
      : args?.id != null
        ? String(args.id)
        : "";

  const rawOut = outputItem?.payload?.output;
  const { summary, extraBlocks } = useMemo(() => {
    let parsed: Record<string, unknown> | null = null;
    let extra: ContentBlock[] | null = null;
    if (typeof rawOut === "string") {
      parsed = tryJson(rawOut);
    } else if (Array.isArray(rawOut) && rawOut.length > 0) {
      if (rawOut[0]?.type === "text") parsed = tryJson(rawOut[0].text);
      extra = parsed ? rawOut.slice(1) : rawOut;
    }
    return { summary: parsed, extraBlocks: extra };
  }, [rawOut]);

  let status = outputItem ? "done" : "running";
  if (typeof summary?.status === "string") status = summary.status;
  else if (summary?.delivery === "background") status = "background";

  const code =
    typeof args?.code === "string"
      ? args.code
      : typeof args?.trigger_code === "string"
        ? args.trigger_code
        : null;
  const codeLabel = typeof args?.trigger_code === "string" ? t("Trigger code") : t("Code");
  const formattedArgs = useMemo(() => {
    if (!open || code) return "";
    if (args) return JSON.stringify(args, null, 2);
    return typeof payload.arguments === "string" ? payload.arguments : "";
  }, [open, code, args, payload.arguments]);
  const hasArgs = Boolean(args ? Object.keys(args).length > 0 : formattedArgs.trim());
  const dur = typeof summary?.duration_ms === "number" ? formatDuration(summary.duration_ms) : "";

  return (
    <details class="card tool-card" open={open} onToggle={(e) => setOpen(e.currentTarget.open)}>
      <summary class="card-head">
        <Icon n="chevron" s={13} cls="chev" />
        <Icon n="terminal" s={13} />
        <span class="mono tool-name">{name}</span>
        {label && <span class="muted truncate">{label}</span>}
        <span class="card-spacer" />
        {dur && <span class="muted xs mono">{dur}</span>}
        <span class={`pill pill-${status}`}>
          {status === "running" && <span class="pulse-dot" />}
          {statusText(status, locale)}
        </span>
      </summary>
      {open && (
        <div class="card-body">
          {code ? (
            <>
              <div class="section-bar">
                <div class="row gap-1">
                  <span class="section-label">{codeLabel}</span>
                  {summary?.id != null && <span class="muted xs mono">#{String(summary.id)}</span>}
                </div>
                <CopyBtn text={code} label={t("Copy")} />
              </div>
              <pre class="code-box">
                <code><HighlightedCode code={code} lang="js" /></code>
              </pre>
            </>
          ) : hasArgs ? (
            <>
              <div class="section-bar">
                <span class="section-label">{t("Arguments")}</span>
                <CopyBtn text={formattedArgs} label={t("Copy")} />
              </div>
              <pre class="code-box">
                <code><HighlightedCode code={formattedArgs} lang={args ? "json" : undefined} /></code>
              </pre>
            </>
          ) : (
            <div class="muted small">{t("No arguments")}</div>
          )}
          {outputItem && (
            <SummaryBody
              summary={summary}
              extraBlocks={extraBlocks}
              rawOut={rawOut}
              onPreviewImage={onPreviewImage}
            />
          )}
        </div>
      )}
    </details>
  );
}

function ReasoningBlock({
  item,
  streaming = false,
  text = "",
}: {
  item?: HistoryItem;
  streaming?: boolean;
  text?: string;
}) {
  const { t } = useI18n();
  const bodyRef = useRef<HTMLDivElement>(null);
  const stickRef = useRef(true);
  const [open, setOpen] = useState(streaming);

  useEffect(() => {
    if (streaming) setOpen(true);
  }, [streaming]);

  const body = useMemo(
    () => (!streaming && item ? extractReasoningText(item.payload || {}) : text),
    [streaming, item, text]
  );

  useLayoutEffect(() => {
    const el = bodyRef.current;
    if (streaming && open && el && stickRef.current) el.scrollTop = el.scrollHeight;
  }, [streaming, open, body]);

  if (!body && !streaming) return null;
  const lenHint =
    body.length > 1000 ? `${(body.length / 1000).toFixed(1)}k ${t("chars")}` : `${body.length} ${t("chars")}`;
  const onBodyScroll = () => {
    const el = bodyRef.current;
    if (!el) return;
    stickRef.current = el.scrollHeight - el.scrollTop - el.clientHeight < 36;
  };

  return (
    <details class="thought" open={open} onToggle={(e) => setOpen(e.currentTarget.open)}>
      <summary>
        <Icon n="chevron" s={13} cls="chev" />
        {streaming ? <span class="pulse-dot" /> : <Icon n="spark" s={13} />}
        <span>{streaming ? t("Thinking…") : t("Thought process")}</span>
        {!streaming && body && <span class="thought-meta">{lenHint}</span>}
      </summary>
      {open && (
        <div class="thought-body no-scrollbar" ref={bodyRef} onScroll={onBodyScroll}>
          <Markdown text={body} />
        </div>
      )}
    </details>
  );
}

function EventCard({
  item,
  onPreviewImage,
}: {
  item: HistoryItem;
  onPreviewImage?: (attachmentId: string) => void;
}) {
  const { locale } = useI18n();
  const [open, setOpen] = useState(false);
  const p = item.payload || {};
  const content = p.content;
  const { evSummary, evExtraBlocks, evPreview } = useMemo(() => {
    let summary: Record<string, unknown> | null = null;
    let extra: ContentBlock[] | null = null;
    if (p.event === "completed" && Array.isArray(content) && content.length > 0 && content[0]?.type === "text") {
      summary = tryJson(content[0].text);
      extra = summary ? content.slice(1) : content;
    }
    let preview = "";
    if (!summary) {
      if (typeof content === "string") {
        preview = content.replace(/\s+/g, " ").trim();
      } else if (Array.isArray(content)) {
        for (const b of content) {
          if (b && typeof b === "object" && typeof b.text === "string" && b.text.trim()) {
            preview = b.text.replace(/\s+/g, " ").trim();
            break;
          }
        }
      }
    }
    return { evSummary: summary, evExtraBlocks: extra, evPreview: preview };
  }, [p.event, content]);
  const evStatus = typeof evSummary?.status === "string" ? evSummary.status : "";
  const evDur = typeof evSummary?.duration_ms === "number" ? formatDuration(evSummary.duration_ms) : "";

  return (
    <details class="card event-card" open={open} onToggle={(e) => setOpen(e.currentTarget.open)}>
      <summary class="card-head">
        <Icon n="chevron" s={13} cls="chev" />
        <Icon n="bolt" s={13} />
        <span class="pill mono">{p.task_id || "task"}</span>
        <span class="mono">{p.event}</span>
        {p.sequence != null && <span class="muted small">#{p.sequence}</span>}
        {evPreview && <span class="muted truncate">{evPreview}</span>}
        <span class="card-spacer" />
        {evDur && <span class="pill mono">{evDur}</span>}
        {evStatus && <span class={`pill pill-${evStatus}`}>{statusText(evStatus, locale)}</span>}
      </summary>
      {open && (
        <div class="card-body">
          {evSummary ? (
            <SummaryBody
              summary={evSummary}
              extraBlocks={evExtraBlocks}
              rawOut={content}
              onPreviewImage={onPreviewImage}
            />
          ) : (
            <ContentBlocks blocks={content} onPreviewImage={onPreviewImage} />
          )}
        </div>
      )}
    </details>
  );
}

function AssistantMetaFooter({
  item,
  msgText,
  call,
  nodeNameById,
  multiNode,
  onForkFromItem,
}: {
  item: HistoryItem;
  msgText: string;
  call?: LlmCallInfo;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onForkFromItem?: (itemId: string) => void;
}) {
  const { locale, t } = useI18n();
  const [open, setOpen] = useState(false);
  const callTokens = call ? totalCallTokens(call) : 0;
  const ts = call ? call.finished_at || call.started_at : item.created_at;
  const callTime = ts ? formatShortTimeLoc(ts, locale) : "";
  const originLabel =
    multiNode && item.origin_node_id
      ? nodeNameById?.get(item.origin_node_id) || item.origin_node_id.slice(0, 8)
      : null;

  return (
    <>
      <div class="msg-footer-meta">
        {msgText && <CopyBtn text={msgText} />}
        {onForkFromItem && (
          <button
            type="button"
            class="copy-btn msg-action-btn"
            title={t("Fork from here")}
            aria-label={t("Fork from here")}
            onClick={() => onForkFromItem(item.id)}
          >
            <Icon n="gitBranch" s={12} />
          </button>
        )}
        {call && (
          <button
            type="button"
            class={`meta-chip meta-chip-btn ${open ? "is-open" : ""}`}
            aria-expanded={open}
            title={t("Inspect call telemetry")}
            onClick={() => setOpen((v) => !v)}
          >
            <Icon n="database" s={12} />
            <span class="mono">{formatTokens(callTokens)} tok</span>
            {call.ttft_ms != null && (
              <>
                <span class="meta-dot" aria-hidden="true">·</span>
                <span class="mono">{formatDuration(call.ttft_ms)}</span>
              </>
            )}
            {call.net_tps != null && call.net_tps > 0 && (
              <>
                <span class="meta-dot" aria-hidden="true">·</span>
                <span class="mono">{formatTps(call.net_tps)}</span>
              </>
            )}
            {(call.retry_count ?? 0) > 0 && (
              <span class="pill pill-paused xs">+{call.retry_count}</span>
            )}
          </button>
        )}
        {originLabel && <span class="meta-time mono">@{originLabel}</span>}
        {(call || originLabel) && callTime && <span class="meta-div" aria-hidden="true" />}
        {callTime && (
          <span class="meta-time" title={formatAbsTime(ts)}>
            {callTime}
          </span>
        )}
      </div>
      {open && call && (
        <div class="msg-call-panel">
          <CallTelemetryDetail call={call} nodeNameById={nodeNameById} showRawJson />
        </div>
      )}
    </>
  );
}

export interface TimelineProps {
  session: SessionInfo | null;
  items: HistoryItem[];
  hasMore: boolean;
  loadingMore: boolean;
  queuedIds: Set<string>;
  draft: ActiveDraft | null;
  retryNotice: RetryNotice | null;
  callsById: Map<string, LlmCallInfo>;
  activeModel?: ModelInfo;
  effortLabel?: string | null;
  runNodeName?: string | null;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onLoadMore: () => void;
  onWithdraw: (mid: string) => void;
  onOpenSettings?: () => void;
  onForkFromItem?: (itemId: string) => void;
}

export function Timeline({
  session,
  items,
  hasMore,
  loadingMore,
  queuedIds,
  draft,
  retryNotice,
  callsById,
  activeModel,
  effortLabel,
  runNodeName,
  nodeNameById,
  multiNode,
  onLoadMore,
  onWithdraw,
  onOpenSettings,
  onForkFromItem,
}: TimelineProps) {
  const { locale, t } = useI18n();
  const scrollRef = useRef<HTMLDivElement>(null);
  const stickRef = useRef(true);
  const rafRef = useRef(0);
  const prevSessionIdRef = useRef<string | null>(null);
  const prevFirstIdRef = useRef<string | null>(null);
  const prevScrollHeightRef = useRef<number>(0);
  const [showJump, setShowJump] = useState(false);
  const [activeTurn, setActiveTurn] = useState(0);
  const [lightboxId, setLightboxId] = useState<string | null>(null);
  const closeLightbox = useCallback(() => setLightboxId(null), []);

  useEffect(() => {
    const el = scrollRef.current;
    if (!el || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(() => {
      if (stickRef.current) el.scrollTop = el.scrollHeight;
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      if (rafRef.current) cancelAnimationFrame(rafRef.current);
    };
  }, []);

  const updateActiveTurn = () => {
    rafRef.current = 0;
    const el = scrollRef.current;
    if (!el) return;
    const nodes = el.querySelectorAll<HTMLElement>("[data-turn-idx]");
    if (!nodes.length) return;
    const rectTop = el.getBoundingClientRect().top + 80;
    let best = 0;
    for (const n of nodes) {
      const top = n.getBoundingClientRect().top;
      const idx = Number(n.dataset.turnIdx);
      if (top <= rectTop) best = idx;
      else break;
    }
    setActiveTurn(best);
  };

  const onScroll = () => {
    const el = scrollRef.current;
    if (!el) return;
    const nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 72;
    stickRef.current = nearBottom;
    setShowJump(!nearBottom);
    if (!rafRef.current) rafRef.current = requestAnimationFrame(updateActiveTurn);
  };

  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (!el) return;
    const sid = session?.id ?? null;
    const firstId = items[0]?.id ?? null;

    if (sid !== prevSessionIdRef.current) {
      prevSessionIdRef.current = sid;
      prevFirstIdRef.current = firstId;
      prevScrollHeightRef.current = 0;
      stickRef.current = true;
      setShowJump(false);
      el.scrollTop = el.scrollHeight;
      updateActiveTurn();
      return;
    }

    if (
      prevFirstIdRef.current !== null &&
      firstId !== null &&
      firstId < prevFirstIdRef.current &&
      !stickRef.current &&
      prevScrollHeightRef.current > 0
    ) {
      el.scrollTop += el.scrollHeight - prevScrollHeightRef.current;
      prevScrollHeightRef.current = 0;
    } else if (stickRef.current) {
      el.scrollTop = el.scrollHeight;
    }
    prevFirstIdRef.current = firstId;
    updateActiveTurn();
  }, [session?.id, items, draft, retryNotice]);

  const handleLoadMore = () => {
    stickRef.current = false;
    if (scrollRef.current) prevScrollHeightRef.current = scrollRef.current.scrollHeight;
    onLoadMore();
  };

  const jumpBottom = () => {
    const el = scrollRef.current;
    if (!el) return;
    stickRef.current = true;
    el.scrollTo({ top: el.scrollHeight, behavior: "smooth" });
    setShowJump(false);
  };

  const { withdrawn, callsSet, outputsByTarget, turns, turnIdxByItemId } = useMemo(() => {
    const withdrawnSet = new Set<string>();
    const calls = new Set<string>();
    const outputs = new Map<string, HistoryItem>();
    for (const item of items) {
      if (item.kind === "withdrawal" && item.target_id) withdrawnSet.add(item.target_id);
      if (item.kind === "function_call") calls.add(item.id);
      if (item.kind === "function_call_output" && item.target_id) outputs.set(item.target_id, item);
    }

    const turnList: Array<{ id: string; role: "user" | "assistant"; label: string }> = [];
    const turnIdx = new Map<string, number>();
    for (const item of items) {
      if (item.kind === "user_message" && !withdrawnSet.has(item.id)) {
        const txt = extractMessageText(item.payload?.content).replace(/\s+/g, " ").trim();
        turnIdx.set(item.id, turnList.length);
        turnList.push({ id: item.id, role: "user", label: txt.slice(0, 64) || item.id });
      } else if (item.kind === "assistant_message") {
        const txt = extractMessageText(item.payload?.content).replace(/\s+/g, " ").trim();
        if (txt) {
          turnIdx.set(item.id, turnList.length);
          turnList.push({ id: item.id, role: "assistant", label: txt.slice(0, 64) });
        }
      }
    }
    return {
      withdrawn: withdrawnSet,
      callsSet: calls,
      outputsByTarget: outputs,
      turns: turnList,
      turnIdxByItemId: turnIdx,
    };
  }, [items]);

  const historyNodes = useMemo(
    () =>
      items.map((item) => {
        if (item.kind === "withdrawal") return null;
        if (item.kind === "function_call_output" && item.target_id && callsSet.has(item.target_id)) {
          return null;
        }
        const tIdx = turnIdxByItemId.get(item.id);

        if (item.kind === "user_message") {
          const isWithdrawn = withdrawn.has(item.id);
          const isQueued = !isWithdrawn && queuedIds.has(item.id);
          const msgText = extractMessageText(item.payload?.content);
          const canFork = Boolean(onForkFromItem && !isWithdrawn && !isQueued);
          const userTime = item.created_at ? formatShortTimeLoc(item.created_at, locale) : "";
          const originLabel =
            multiNode && item.origin_node_id
              ? nodeNameById?.get(item.origin_node_id) || item.origin_node_id.slice(0, 8)
              : null;
          return (
            <div
              key={item.id}
              data-turn-idx={tIdx}
              class={`msg-row msg-user ${isWithdrawn ? "withdrawn" : ""}`}
            >
              <div class="user-bubble">
                <ContentBlocks blocks={item.payload?.content} onPreviewImage={setLightboxId} />
                {(isWithdrawn || isQueued || msgText || canFork || userTime || originLabel) && (
                  <div class="msg-foot">
                    {(msgText || canFork) && (
                      <span class="msg-copy-wrap">
                        {msgText && <CopyBtn text={msgText} />}
                        {canFork && (
                          <button
                            type="button"
                            class="copy-btn msg-action-btn"
                            title={t("Fork from here")}
                            aria-label={t("Fork from here")}
                            onClick={() => onForkFromItem?.(item.id)}
                          >
                            <Icon n="gitBranch" s={12} />
                          </button>
                        )}
                      </span>
                    )}
                    {originLabel && <span class="meta-time mono">@{originLabel}</span>}
                    {userTime && (
                      <span class="meta-time" title={formatAbsTime(item.created_at)}>
                        {userTime}
                      </span>
                    )}
                    {isWithdrawn && <span class="pill">{t("withdrawn")}</span>}
                    {isQueued && (
                      <>
                        <span class="pill pill-queued">{t("queued")}</span>
                        <button type="button" class="btn-ghost btn-xs" onClick={() => onWithdraw(item.id)}>
                          {t("Withdraw")}
                        </button>
                      </>
                    )}
                  </div>
                )}
              </div>
            </div>
          );
        }

        if (item.kind === "assistant_message") {
          const msgText = extractMessageText(item.payload?.content);
          const call = item.llm_call_id != null ? callsById.get(item.llm_call_id) : undefined;
          return (
            <div key={item.id} data-turn-idx={tIdx} class="msg-row msg-assistant">
              <ContentBlocks blocks={item.payload?.content} markdown onPreviewImage={setLightboxId} />
              {(msgText || call || onForkFromItem || item.created_at) && (
                <AssistantMetaFooter
                  item={item}
                  msgText={msgText}
                  call={call}
                  nodeNameById={nodeNameById}
                  multiNode={multiNode}
                  onForkFromItem={onForkFromItem}
                />
              )}
            </div>
          );
        }

        if (item.kind === "reasoning") return <ReasoningBlock key={item.id} item={item} />;
        if (item.kind === "function_call") {
          return (
            <ToolCard
              key={item.id}
              callItem={item}
              outputItem={outputsByTarget.get(item.id)}
              onPreviewImage={setLightboxId}
            />
          );
        }
        if (item.kind === "codemode_event") {
          return <EventCard key={item.id} item={item} onPreviewImage={setLightboxId} />;
        }
        return (
          <details key={item.id} class="card">
            <summary class="card-head">
              <Icon n="chevron" s={13} cls="chev" />
              <span class="mono">{item.kind}</span>
              <span class="muted">{item.id}</span>
            </summary>
            <div class="card-body">
              <pre class="code-box">{JSON.stringify(item.payload, null, 2)}</pre>
            </div>
          </details>
        );
      }),
    [items, withdrawn, callsSet, outputsByTarget, turnIdxByItemId, queuedIds, callsById, nodeNameById, multiNode, locale, t, onWithdraw, onForkFromItem]
  );

  const isRunning = session?.status === "running" || session?.status === "pausing";
  const showWorking = isRunning && (!draft || draft.items.length === 0) && !retryNotice;

  return (
    <div class="timeline-wrap">
      <div class="timeline no-scrollbar" ref={scrollRef} onScroll={onScroll}>
        <div class="timeline-inner">
          {hasMore && (
            <div class="load-more">
              <button type="button" class="btn-ghost btn-sm" disabled={loadingMore} onClick={handleLoadMore}>
                {loadingMore ? t("Loading…") : t("Load earlier")}
              </button>
            </div>
          )}

          {items.length === 0 && !draft && !showWorking && (
            <div class="empty-chat">
              <BrandMark size={32} />
              <h3>{session?.title || t("Untitled session")}</h3>
              <div class="empty-badges">
                {activeModel ? (
                  <>
                    <span class="pill mono">{activeModel.model_key}</span>
                    {effortLabel && <span class="pill">{effortLabel}</span>}
                    {runNodeName && <span class="pill">@{runNodeName}</span>}
                  </>
                ) : (
                  <>
                    <span class="pill pill-paused">{t("No model selected")}</span>
                    {onOpenSettings && (
                      <button type="button" class="btn-ghost btn-xs" onClick={onOpenSettings}>
                        {t("Configure model")}
                      </button>
                    )}
                  </>
                )}
              </div>
              {activeModel && (
                <div class="empty-caps">
                  {activeModel.context_window_tokens != null && (
                    <span class="mono">{formatTokens(activeModel.context_window_tokens)} {t("ctx")}</span>
                  )}
                  {activeModel.context_window_tokens != null && activeModel.input_modalities.length > 0 && (
                    <span class="meta-div" aria-hidden="true" />
                  )}
                  {activeModel.input_modalities.length > 0 && (
                    <span>
                      {t("Supports")}:{" "}
                      {activeModel.input_modalities
                        .map((m) =>
                          m === "text" || m === "image" || m === "audio" || m === "video" ? t(m) : m
                        )
                        .join(" / ")}
                    </span>
                  )}
                </div>
              )}
            </div>
          )}

          {historyNodes}

          {draft?.items?.map((d) => {
            if (d.kind === "reasoning") {
              return <ReasoningBlock key={`d-${d.output_index}`} streaming text={d.reasoning} />;
            }
            if (d.kind === "function_call") {
              return (
                <div key={`d-${d.output_index}`} class="card tool-card streaming">
                  <div class="card-head">
                    <Icon n="terminal" s={13} />
                    <span class="mono tool-name">{d.name || "tool"}</span>
                    <span class="card-spacer" />
                    <span class="pill pill-running">
                      <span class="pulse-dot" />
                      {t("streaming")}
                    </span>
                  </div>
                  {d.arguments && (
                    <div class="card-body">
                      <pre class="code-box">{d.arguments}</pre>
                    </div>
                  )}
                </div>
              );
            }
            return (
              <div key={`d-${d.output_index}`} class="msg-row msg-assistant streaming">
                {d.text ? <Markdown text={d.text} /> : <span class="cursor" />}
              </div>
            );
          })}

          {showWorking && (
            <div class="thinking-row">
              <span class="dots" aria-hidden="true">
                <i />
                <i />
                <i />
              </span>
              <span>{session?.status === "pausing" ? t("Pausing after current step…") : t("Working…")}</span>
            </div>
          )}

          {retryNotice && (
            <div class="retry-banner">
              <Icon n="alert" s={14} />
              <span>{t("Upstream retry")} #{retryNotice.attempt}: {retryNotice.reason}</span>
            </div>
          )}
        </div>
      </div>

      {turns.length >= 4 && (
        <nav class="turn-rail" aria-label={t("Conversation turns")}>
          {turns.map((turn, idx) => (
            <button
              key={turn.id}
              type="button"
              class={`turn-tick ${turn.role} ${activeTurn === idx ? "active" : ""}`}
              aria-label={turn.label}
              aria-current={activeTurn === idx ? "location" : undefined}
              onClick={() => {
                scrollRef.current
                  ?.querySelector(`[data-turn-idx="${idx}"]`)
                  ?.scrollIntoView({ behavior: "smooth", block: "start" });
              }}
            >
              <span class="turn-tick-tip" aria-hidden="true">{turn.label}</span>
            </button>
          ))}
        </nav>
      )}

      {showJump && (
        <button type="button" class="jump-btn" onClick={jumpBottom}>
          {Boolean(draft?.items?.length) && <span class="pulse-dot" />}
          <Icon n="arrowDown" s={13} />
          <span>{t("Latest")}</span>
        </button>
      )}

      <Lightbox attachmentId={lightboxId} onClose={closeLightbox} />
    </div>
  );
}
