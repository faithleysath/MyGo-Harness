import { createContext, Fragment, type VNode } from "preact";
import { useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import {

  copyText,


  formatAbsTime,
  formatDuration,
  formatTokens,
  formatTps,

  totalCallTokens,
} from "./api.ts";
import { useDraft } from "./appStore.ts";
import { BranchHistoryControls, useHeadHistory } from "./BranchHistory.tsx";
import { ContextXRayModal } from "./ContextXRay.tsx";
import { MessagePart, type ImagePreview } from "./MessagePart.tsx";
import { CallTelemetryDetail } from "./CallTelemetry.tsx";
import { HighlightedCode } from "./highlight.tsx";
import { formatShortTimeLoc, type Locale, statusText, useI18n } from "./i18n.ts";
import { BrandMark, Icon } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import { ContextMenu, CopyBtn, Lightbox, shouldAllowNativeContextMenu } from "./ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "./ui.tsx";
import type {
  BranchInfo,
  ContentBlock,

  DraftItem,
  HistoryItem,
  HistoryPayload,
  LlmCallInfo,
  ModelInfo,
  RetryNotice,
} from "./types.ts";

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

const InspectRun = createContext<((id: string) => void) | null>(null);

function RunPlanButton({ id, call }: { id: string | null; call?: LlmCallInfo }) {
  const inspect = useContext(InspectRun);
  const { locale } = useI18n();
  if (!id || !inspect) return null;
  return <button type="button" class="btn-ghost btn-xs" title={call?.plan_id || id} onClick={() => inspect(id)}>
    <Icon n="eye" s={12} /> {locale === "zh" ? "历史输入" : "Historical X-Ray"}
    {call && <span class="mono"> · #{call.attempt_no} · {call.outcome}</span>}
  </button>;
}

function ContextEnvelopePill({ text }: { text: string }) {
  const { locale } = useI18n();
  const [open, setOpen] = useState(false);
  const trimmed = text.trim();
  let label = locale === "zh" ? "上下文注入" : "Context Injection";
  let badge = "CTX";
  if (trimmed.startsWith("<skills_catalog")) {
    label = locale === "zh" ? "全局 Skills 目录" : "Global Skills Catalog";
    badge = "SKILLS";
  } else if (trimmed.startsWith("<skills_delta")) {
    label = locale === "zh" ? "Skills 目录变更" : "Skills Catalog Delta";
    badge = "SKILLS";
  } else if (trimmed.startsWith("<resource")) {
    label = locale === "zh" ? "引用的工作区条目" : "Referenced workspace entry";
    badge = "REF";
  } else if (trimmed.startsWith("<context_delta")) {
    label = locale === "zh" ? "实时上下文增量通知" : "Live Context Delta";
    badge = "DELTA";
  } else if (trimmed.startsWith("<context_checkpoint")) {
    label = locale === "zh" ? "压缩检查点摘要" : "Compaction Checkpoint";
    badge = "CHECKPOINT";
  }
  return (
    <div class="ctx-inline-pill">
      <button type="button" class="ctx-inline-pill-btn" onClick={() => setOpen((v) => !v)}>
        <Icon n={open ? "chevronDown" : "chevron"} s={12} />
        <span class="pill xs mono">{badge}</span>
        <span class="truncate">{label}</span>
      </button>
      {open && <pre class="ctx-inline-pill-pre">{trimmed}</pre>}
    </div>
  );
}

function isContextEnvelopeText(text: string): boolean {
  const t = text.trim();
  return (
    (t.startsWith("<skills_catalog") && t.endsWith("</skills_catalog>")) ||
    (t.startsWith("<skills_delta") && t.endsWith("</skills_delta>")) ||
    (t.startsWith("<resource") && t.endsWith("</resource>")) ||
    (t.startsWith("<context_delta") && t.endsWith("</context_delta>")) ||
    (t.startsWith("<context_checkpoint") && t.endsWith("</context_checkpoint>"))
  );
}

export function ContentBlocks({
  blocks,
  markdown = false,
  onPreviewImage,
}: {
  blocks: string | ContentBlock[] | undefined;
  markdown?: boolean;
  onPreviewImage?: ImagePreview;
}) {
  if (typeof blocks === "string") {
    if (isContextEnvelopeText(blocks)) return <ContextEnvelopePill text={blocks} />;
    return markdown ? <Markdown text={blocks} /> : <pre class="plain-pre">{blocks}</pre>;
  }
  if (!Array.isArray(blocks)) return null;

  return (
    <div class="blocks">
      {blocks.map((b, i) => {
        if (!b || typeof b !== "object") return null;
        if (b.type === "text" || b.type === "input_text" || b.type === "output_text") {
          const txt = b.text || "";
          if (isContextEnvelopeText(txt)) {
            return <ContextEnvelopePill key={i} text={txt} />;
          }
          return markdown ? (
            <Markdown key={i} text={txt} />
          ) : (
            <div key={i} class="plain-text">{txt}</div>
          );
        }
        if (b.type === "refusal") {
          return (
            <div key={i} class="refusal-box">
              <strong>Refusal:</strong> {b.refusal || b.text || ""}
            </div>
          );
        }
        if (b.type === "file" || b.type === "image" || b.type === "audio" || b.type === "video") {
          return <MessagePart key={i} block={b} onPreview={onPreviewImage} />;
        }
        return <pre key={i} class="plain-pre">{JSON.stringify(b, null, 2)}</pre>;
      })}
    </div>
  );
}

function MessageDetails({ item, onPreview, onFork }: { item: HistoryItem; onPreview: ImagePreview; onFork?: (id: string) => void }) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const p = item.payload;
  const inner = item.kind === "merge_import" && p.payload ? p.payload : p;
  return <>
    {p.source_head && <p class="mono small">{zh ? "来源头" : "Source head"} · {p.source_head}</p>}
    {p.source_message_id && <p class="mono small">{zh ? "原始消息" : "Original message"} · {p.source_message_id} · {p.kind}</p>}
    {item.kind === "checkpoint" && <p class="muted small">{zh ? "已压缩消息数" : "Messages summarized"} · {p.covered_count}</p>}
    {typeof inner.summary === "string" ? <Markdown text={inner.summary} />
      : inner.content != null || inner.output != null ? <ContentBlocks blocks={inner.content ?? inner.output} markdown onPreviewImage={onPreview} />
      : <pre class="code-box">{JSON.stringify(inner, null, 2)}</pre>}
    <div class="row gap-2 small"><span class="mono muted">{item.id}{item.parent_id && " ← " + item.parent_id}</span>
      {onFork && !item.inbox_id && <button class="btn-ghost btn-xs" onClick={() => onFork(item.id)}>{zh ? "从此处分叉" : "Fork from here"}</button>}
      <RunPlanButton id={item.run_id} /></div>
  </>;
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
  onPreviewImage?: ImagePreview;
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

interface ToolCallMeta {
  name: string;
  label: string;
  args: Record<string, unknown> | null;
  summary: Record<string, unknown> | null;
  extraBlocks: ContentBlock[] | null;
  rawOut: unknown;
  status: string;
  durationMs: number | null;
}

function inspectToolCall(callItem: HistoryItem, outputItem?: HistoryItem): ToolCallMeta {
  const payload = callItem.payload || {};
  const args = tryJson(payload.arguments);
  const name = payload.name || "tool";
  const label =
    typeof args?.label === "string"
      ? args.label
      : args?.id != null
        ? String(args.id)
        : "";
  const rawOut = outputItem?.payload?.output;
  let summary: Record<string, unknown> | null = null;
  let extraBlocks: ContentBlock[] | null = null;
  if (typeof rawOut === "string") {
    summary = tryJson(rawOut);
  } else if (Array.isArray(rawOut) && rawOut.length > 0) {
    if (rawOut[0]?.type === "text") summary = tryJson(rawOut[0].text);
    extraBlocks = summary ? rawOut.slice(1) : rawOut;
  }
  let status = outputItem ? "done" : "running";
  if (typeof summary?.status === "string") status = summary.status;
  else if (summary?.delivery === "background") status = "background";
  const durationMs = typeof summary?.duration_ms === "number" ? summary.duration_ms : null;
  return { name, label, args, summary, extraBlocks, rawOut, status, durationMs };
}

interface EventItemMeta {
  evSummary: Record<string, unknown> | null;
  evExtraBlocks: ContentBlock[] | null;
  evPreview: string;
  evStatus: string;
  evDurationMs: number | null;
}

function inspectEventItem(item: HistoryItem): EventItemMeta {
  const p = item.payload || {};
  const content = p.content;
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
  const evStatus = typeof summary?.status === "string" ? summary.status : "";
  const evDurationMs = typeof summary?.duration_ms === "number" ? summary.duration_ms : null;
  return { evSummary: summary, evExtraBlocks: extra, evPreview: preview, evStatus, evDurationMs };
}

function ToolCard({
  callItem,
  outputItem,
  onPreviewImage,
}: {
  callItem: HistoryItem;
  outputItem?: HistoryItem;
  onPreviewImage?: ImagePreview;
}) {
  const { locale, t } = useI18n();
  const [open, setOpen] = useState(false);
  const payload = callItem.payload || {};
  const { name, label, args, summary, extraBlocks, rawOut, status, durationMs } = useMemo(
    () => inspectToolCall(callItem, outputItem),
    [callItem, outputItem]
  );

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
  const dur = durationMs != null ? formatDuration(durationMs) : "";

  return (
    <details
      class="card tool-card"
      data-item-id={callItem.id}
      data-output-item-id={outputItem?.id}
      open={open}
      onToggle={(e) => setOpen(e.currentTarget.open)}
    >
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
          <RunPlanButton id={callItem.run_id} />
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

function StreamingToolCard({ item }: { item: DraftItem }) {
  const { t } = useI18n();
  return (
    <div class="card tool-card streaming">
      <div class="card-head">
        <Icon n="terminal" s={13} />
        <span class="mono tool-name">{item.name || "tool"}</span>
        <span class="card-spacer" />
        <span class="pill pill-running">
          <span class="pulse-dot" />
          {t("streaming")}
        </span>
      </div>
      {item.arguments && (
        <div class="card-body">
          <pre class="code-box">{item.arguments}</pre>
        </div>
      )}
    </div>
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
    <details
      class="thought"
      data-item-id={item?.id}
      open={open}
      onToggle={(e) => setOpen(e.currentTarget.open)}
    >
      <summary>
        <Icon n="chevron" s={13} cls="chev" />
        {streaming ? <span class="pulse-dot" /> : <Icon n="spark" s={13} />}
        <span>{streaming ? t("Thinking…") : t("Thought process")}</span>
        {!streaming && body && <span class="thought-meta">{lenHint}</span>}
      </summary>
      {open && (
        <div class="thought-body no-scrollbar" ref={bodyRef} onScroll={onBodyScroll}>
          <Markdown text={body} />
          {item && <RunPlanButton id={item.run_id} />}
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
  onPreviewImage?: ImagePreview;
}) {
  const { locale } = useI18n();
  const [open, setOpen] = useState(false);
  const p = item.payload || {};
  const content = p.content;
  const { evSummary, evExtraBlocks, evPreview, evStatus, evDurationMs } = useMemo(
    () => inspectEventItem(item),
    [item]
  );
  const evDur = evDurationMs != null ? formatDuration(evDurationMs) : "";

  return (
    <details
      class="card event-card"
      data-item-id={item.id}
      open={open}
      onToggle={(e) => setOpen(e.currentTarget.open)}
    >
      <summary class="card-head">
        <Icon n="chevron" s={13} cls="chev" />
        <Icon n="bolt" s={13} />
        <span class="pill mono">{p.task_id || String(p.source || "event")}</span>
        <span class="mono">{p.event || String(p.event_type || "")}</span>
        {p.sequence != null && <span class="muted small">#{p.sequence}</span>}
        {evPreview && <span class="muted truncate">{evPreview}</span>}
        <span class="card-spacer" />
        {evDur && <span class="pill mono">{evDur}</span>}
        {evStatus && <span class={`pill pill-${evStatus}`}>{statusText(evStatus, locale)}</span>}
      </summary>
      {open && (
        <div class="card-body">
          <RunPlanButton id={item.run_id} />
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

type ProcessHistoryEntry =
  | { kind: "reasoning"; item: HistoryItem }
  | { kind: "function_call"; item: HistoryItem; outputItem?: HistoryItem }
  | { kind: "codemode_event"; item: HistoryItem };

type TimelineSegment =
  | { kind: "item"; item: HistoryItem }
  | { kind: "process"; key: string; entries: ProcessHistoryEntry[] };

const FAILED_STATUSES = new Set(["failed", "error", "cancelled", "expired"]);
const WARN_STATUSES = new Set(["output_too_large", "interrupted", "background"]);

function formatStepCounts(
  reasoningCount: number,
  toolCount: number,
  eventCount: number,
  locale: Locale
): string[] {
  const parts: string[] = [];
  if (locale === "zh") {
    if (reasoningCount > 0) parts.push(`${reasoningCount} 次思考`);
    if (toolCount > 0) parts.push(`${toolCount} 次工具调用`);
    if (eventCount > 0) parts.push(`${eventCount} 条任务事件`);
  } else {
    if (reasoningCount > 0) parts.push(`${reasoningCount} ${reasoningCount === 1 ? "thought" : "thoughts"}`);
    if (toolCount > 0) parts.push(`${toolCount} ${toolCount === 1 ? "tool call" : "tool calls"}`);
    if (eventCount > 0) parts.push(`${eventCount} ${eventCount === 1 ? "event" : "events"}`);
  }
  return parts;
}

function renderProcessHistoryEntry(
  entry: ProcessHistoryEntry,
  onPreviewImage?: ImagePreview
): VNode {
  if (entry.kind === "reasoning") {
    return <ReasoningBlock key={entry.item.id} item={entry.item} />;
  }
  if (entry.kind === "function_call") {
    return (
      <ToolCard
        key={entry.item.id}
        callItem={entry.item}
        outputItem={entry.outputItem}
        onPreviewImage={onPreviewImage}
      />
    );
  }
  return <EventCard key={entry.item.id} item={entry.item} onPreviewImage={onPreviewImage} />;
}

function ProcessGroup({
  entries,
  draftSteps,
  isLive,
  onPreviewImage,

  highlightItem,
}: {
  entries: ProcessHistoryEntry[];
  draftSteps?: DraftItem[];
  isLive: boolean;
  onPreviewImage?: ImagePreview;
  highlightItem?: { id: string; nonce: number } | null;
}) {
  const { locale, t } = useI18n();
  const [open, setOpen] = useState(isLive);
  const [everOpened, setEverOpened] = useState(isLive);
  const expectedOpenRef = useRef(isLive);
  const userToggledRef = useRef(false);
  const userPinnedRef = useRef(false);
  const prevLiveRef = useRef(isLive);

  // Auto-expand when X-Ray jumps to an item inside this collapsed ProcessGroup
  useEffect(() => {
    if (!highlightItem) return;
    const hit = entries.some(
      (entry) =>
        entry.item.id === highlightItem.id ||
        (entry.kind === "function_call" && entry.outputItem?.id === highlightItem.id)
    );
    if (hit) {
      expectedOpenRef.current = true;
      setOpen(true);
      setEverOpened(true);
    }
  }, [highlightItem?.id, highlightItem?.nonce, entries]);

  useEffect(() => {
    const wasLive = prevLiveRef.current;
    prevLiveRef.current = isLive;
    if (wasLive === isLive) return;
    if (isLive) {
      if (!userToggledRef.current) {
        expectedOpenRef.current = true;
        setOpen(true);
        setEverOpened(true);
      }
    } else if (!userToggledRef.current && !userPinnedRef.current) {
      expectedOpenRef.current = false;
      setOpen(false);
    }
  }, [isLive]);

  const onToggle = (e: Event) => {
    const el = e.currentTarget as HTMLDetailsElement | null;
    if (!el || e.target !== el) return;
    const next = el.open;
    if (next !== expectedOpenRef.current) {
      userToggledRef.current = true;
      expectedOpenRef.current = next;
    }
    setOpen(next);
    if (next) setEverOpened(true);
  };

  const onBodyClick = (e: MouseEvent) => {
    if (!isLive) return;
    const target = e.target as HTMLElement | null;
    if (target?.closest("summary, button")) {
      userPinnedRef.current = true;
    }
  };

  const stats = useMemo(() => {
    let reasoningCount = 0;
    let toolCount = 0;
    let eventCount = 0;
    let totalDurationMs = 0;
    let failedCount = 0;
    let warnStatus = "";
    let hasStreamingReasoning = false;
    let hasActiveTool = false;
    const labels: string[] = [];
    const seenLabels = new Set<string>();

    const pushLabel = (raw: string) => {
      const cleaned = raw.trim();
      if (!cleaned || seenLabels.has(cleaned)) return;
      seenLabels.add(cleaned);
      labels.push(cleaned);
    };

    for (const entry of entries) {
      if (entry.kind === "reasoning") {
        reasoningCount += 1;
      } else if (entry.kind === "function_call") {
        toolCount += 1;
        const meta = inspectToolCall(entry.item, entry.outputItem);
        if (meta.label) pushLabel(meta.label);
        if (meta.durationMs != null && meta.durationMs > 0) totalDurationMs += meta.durationMs;
        if (meta.status === "running") hasActiveTool = true;
        else if (FAILED_STATUSES.has(meta.status)) failedCount += 1;
        else if (!warnStatus && WARN_STATUSES.has(meta.status)) warnStatus = meta.status;
      } else {
        eventCount += 1;
        const meta = inspectEventItem(entry.item);
        if (meta.evDurationMs != null && meta.evDurationMs > 0) totalDurationMs += meta.evDurationMs;
        if (FAILED_STATUSES.has(meta.evStatus)) failedCount += 1;
        else if (!warnStatus && WARN_STATUSES.has(meta.evStatus)) warnStatus = meta.evStatus;
      }
    }

    if (draftSteps) {
      for (const d of draftSteps) {
        if (d.kind === "reasoning") {
          reasoningCount += 1;
          hasStreamingReasoning = true;
        } else if (d.kind === "function_call") {
          toolCount += 1;
          hasActiveTool = true;
          const draftArgs = tryJson(d.arguments);
          if (typeof draftArgs?.label === "string") pushLabel(draftArgs.label);
        }
      }
    }

    let preview = "";
    if (labels.length > 0) {
      preview = labels.slice(0, 3).join(", ");
      if (labels.length > 3) preview += ` +${labels.length - 3}`;
    }

    return {
      reasoningCount,
      toolCount,
      eventCount,
      totalDurationMs,
      failedCount,
      warnStatus,
      hasStreamingReasoning,
      hasActiveTool,
      preview,
    };
  }, [entries, draftSteps]);

  const summaryParts = formatStepCounts(
    stats.reasoningCount,
    stats.toolCount,
    stats.eventCount,
    locale
  );
  const dur = stats.totalDurationMs > 0 ? formatDuration(stats.totalDurationMs) : "";

  return (
    <details class="step-group" open={open} onToggle={onToggle}>
      <summary class="step-group-head">
        <Icon n="chevron" s={13} cls="chev" />
        <Icon n="layers" s={13} cls="step-group-icon" />
        <span class="step-group-stats">
          {summaryParts.map((part, idx) => (
            <Fragment key={idx}>
              {idx > 0 && <span class="meta-div" aria-hidden="true" />}
              <span>{part}</span>
            </Fragment>
          ))}
        </span>

        {!open && stats.preview && (
          <span class="step-group-preview muted truncate">{stats.preview}</span>
        )}
        <span class="card-spacer" />
        {dur && <span class="muted xs mono">{dur}</span>}
        {isLive ? (
          <span class="pill pill-running">
            <span class="pulse-dot" />
            {stats.hasStreamingReasoning && !stats.hasActiveTool
              ? t("Thinking…")
              : statusText("running", locale)}
          </span>
        ) : stats.failedCount > 0 ? (
          <span class="pill pill-failed">
            {stats.failedCount} {statusText("failed", locale)}
          </span>
        ) : stats.warnStatus ? (
          <span class={`pill pill-${stats.warnStatus}`}>
            {statusText(stats.warnStatus, locale)}
          </span>
        ) : null}
      </summary>
      {everOpened && (
        <div class="step-group-body" onClick={onBodyClick}>
          {entries.map((entry) => renderProcessHistoryEntry(entry, onPreviewImage))}
          {draftSteps?.map((d) =>
            d.kind === "reasoning" ? (
              <ReasoningBlock key={`d-${d.output_index}`} streaming text={d.reasoning} />
            ) : (
              <StreamingToolCard key={`d-${d.output_index}`} item={d} />
            )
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
  onPinToCanvas,
}: {
  item: HistoryItem;
  msgText: string;
  call?: LlmCallInfo;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onForkFromItem?: (itemId: string) => void;
  onPinToCanvas?: (text: string) => void;
}) {
  const { locale, t } = useI18n();
  const [open, setOpen] = useState(false);
  const callTokens = call ? totalCallTokens(call) : 0;
  const ts = call ? call.finished_at || call.started_at : item.created_at;
  const callTime = ts ? formatShortTimeLoc(ts, locale) : "";
  const originLabel =
    multiNode && call?.origin_node_id
      ? nodeNameById?.get(call.origin_node_id) || call.origin_node_id.slice(0, 8)
      : null;

  return (
    <>
      <div class="msg-footer-meta">
        <span class="msg-action-cluster">
          {msgText && <CopyBtn text={msgText} />}
          {onForkFromItem && (
            <button
              type="button"
              class="copy-btn msg-action-btn"
              title={t("Fork from here")}
              aria-label={t("Fork from here")}
              onClick={() => onForkFromItem(item.id)}
            >
              <Icon n="gitBranch" s={13} />
            </button>
          )}
          {msgText && onPinToCanvas && (
            <button
              type="button"
              class="copy-btn msg-action-btn"
              title={t("Pin to Canvas")}
              aria-label={t("Pin to Canvas")}
              onClick={() => onPinToCanvas(msgText)}
            >
              <Icon n="pin" s={13} />
            </button>
          )}
        </span>
        <RunPlanButton id={item.run_id} call={call} />
        {call && (
          <button
            type="button"
            class={`meta-chip meta-chip-btn ${open ? "is-open" : ""}`}
            aria-expanded={open}
            title={t("Inspect call telemetry")}
            onClick={() => setOpen((v) => !v)}
          >
            <Icon n="database" s={12} />
            <span class="mono">{t("Usage")} {formatTokens(callTokens)} tok</span>
            {call.net_tps != null && call.net_tps > 0 && (
              <span class="mono muted hide-mobile">{formatTps(call.net_tps)}</span>
            )}
            {(call.retry_count ?? 0) > 0 && (
              <span class="pill pill-paused xs">+{call.retry_count}</span>
            )}
          </button>
        )}
        {originLabel && <span class="meta-time mono">@{originLabel}</span>}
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
  branch: BranchInfo | null;
  items: HistoryItem[];
  hasMore: boolean;
  loadingMore: boolean;
  queuedIds: Set<string>;
  liveDraft?: boolean;
  retryNotice: RetryNotice | null;
  callsById: Map<string, LlmCallInfo>;

  highlightItem?: { id: string; nonce: number } | null;
  activeModel?: ModelInfo;
  effortLabel?: string | null;
  runNodeName?: string | null;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onLoadMore: () => void;
  onWithdraw: (mid: string) => void;
  onOpenSettings?: () => void;
  onOpenContextXRay?: () => void;
  onOpenBlock?: (entryId: string) => void;
  onForkFromItem?: (itemId: string) => void;
  onPinToCanvas?: (text: string) => void;
  onToast?: (text: string, tone?: "default" | "ok" | "danger") => void;
}

export function Timeline({
  branch,
  items: projection,
  hasMore: hasEarlierProjection,
  loadingMore: loadingProjection,
  liveDraft = true,
  retryNotice,
  callsById,

  highlightItem,
  activeModel,
  effortLabel,
  runNodeName,
  nodeNameById,
  multiNode,
  onLoadMore: loadProjection,
  onWithdraw,
  onOpenSettings,
  onOpenContextXRay,
  onOpenBlock,
  onForkFromItem,
  onPinToCanvas,
  onToast,
}: TimelineProps) {
  const { locale, t } = useI18n();
  const draft = useDraft(liveDraft);
  const [chosenHead, setChosenHead] = useState("");
  const head = branch && branch.heads.length > 1 ? (branch.heads.includes(chosenHead) ? chosenHead : branch.heads[0]) : null;
  const prefix = useHeadHistory(head);
  const items = useMemo(() => head ? prefix.items.concat(projection.filter((row) => row.inbox_id)) : projection,
    [head, prefix.items, projection]);
  const hasMore = head ? prefix.hasMore : hasEarlierProjection;
  const loadingMore = head ? prefix.busy : loadingProjection;
  const onLoadMore = head ? prefix.loadMore : loadProjection;
  const [inspection, setInspection] = useState<{ bid: string; rid: string } | null>(null);
  const openRun = useCallback((id: string) => { if (branch) setInspection({ bid: branch.id, rid: id }); }, [branch?.id]);
  const scrollRef = useRef<HTMLDivElement>(null);
  const stickRef = useRef(true);
  const rafRef = useRef(0);
  const prevBranchIdRef = useRef<string | null>(null);
  const prevFirstIdRef = useRef<string | null>(null);
  const prevScrollHeightRef = useRef<number>(0);
  const [showJump, setShowJump] = useState(false);
  const [activeTurn, setActiveTurn] = useState(0);
  const [lightbox, setLightbox] = useState<{ url: string; alt: string } | null>(null);
  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const closeLightbox = useCallback(() => setLightbox(null), []);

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
    const bid = branch?.id ?? null;
    const firstId = items[0]?.id ?? null;

    if (bid !== prevBranchIdRef.current) {
      prevBranchIdRef.current = bid;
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
      firstId !== prevFirstIdRef.current && items.some((i) => i.id === prevFirstIdRef.current) &&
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
  }, [branch?.id, items, retryNotice]);

  // Pin scroll bottom during streaming deltas without triggering turn-rail layout reads.
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (el && stickRef.current && draft) {
      el.scrollTop = el.scrollHeight;
    }
  }, [draft]);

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

  const { pairedOutputs, outputsByCall, turns, turnIdxByItemId } = useMemo(() => {
    const callsByWireId = new Map<string, string>();
    const visibleCalls = new Set<string>();
    const outputsByCall = new Map<string, HistoryItem>();
    const pairedOutputs = new Set<string>();
    for (const item of items) {
      const call = item.payload.call_id;
      if (item.kind === "tool_call" && call) {
        callsByWireId.set(call, item.id);
        visibleCalls.add(item.id);
      } else if (item.kind === "tool_result" && call) {
        const target = item.payload.call_message_id || callsByWireId.get(call);
        if (target && visibleCalls.has(target) && !outputsByCall.has(target)) {
          outputsByCall.set(target, item);
          pairedOutputs.add(item.id);
        }
      }
    }

    const turnList: Array<{ id: string; role: "user" | "assistant"; label: string }> = [];
    const turnIdx = new Map<string, number>();
    for (const item of items) {
      if (item.kind === "user") {
        const txt = extractMessageText(item.payload?.content).replace(/\s+/g, " ").trim();
        turnIdx.set(item.id, turnList.length);
        turnList.push({ id: item.id, role: "user", label: txt.slice(0, 64) || item.id });
      } else if (item.kind === "assistant") {
        const txt = extractMessageText(item.payload?.content).replace(/\s+/g, " ").trim();
        if (txt) {
          turnIdx.set(item.id, turnList.length);
          turnList.push({ id: item.id, role: "assistant", label: txt.slice(0, 64) });
        }
      }
    }
    return {
      pairedOutputs, outputsByCall,
      turns: turnList,
      turnIdxByItemId: turnIdx,
    };
  }, [items]);

  const { prefixSegments, trailingProcessSegment } = useMemo(() => {
    const segments: TimelineSegment[] = [];
    let currentProcess: ProcessHistoryEntry[] = [];
    const flushProcess = () => {
      if (currentProcess.length > 0) {
        segments.push({
          kind: "process",
          key: currentProcess[0].item.id,
          entries: currentProcess,
        });
        currentProcess = [];
      }
    };

    for (const item of items) {
      if (pairedOutputs.has(item.id)) continue;
      if (item.kind === "reasoning") {
        if (!extractReasoningText(item.payload || {})) continue;
        currentProcess.push({ kind: "reasoning", item });
        continue;
      }
      if (item.kind === "tool_call") {
        currentProcess.push({
          kind: "function_call",
          item,
          outputItem: outputsByCall.get(item.id),
        });
        continue;
      }
      if (item.kind === "codemode_event" || item.kind === "external_event") {
        currentProcess.push({ kind: "codemode_event", item });
        continue;
      }
      flushProcess();
      segments.push({ kind: "item", item });
    }
    flushProcess();

    const last = segments[segments.length - 1];
    if (last && last.kind === "process") {
      return {
        prefixSegments: segments.slice(0, -1),
        trailingProcessSegment: last,
      };
    }
    return { prefixSegments: segments, trailingProcessSegment: null };
  }, [items, pairedOutputs, outputsByCall]);

  useEffect(() => {
    if (!highlightItem) return;
    const container = scrollRef.current;
    if (!container) return;
    const esc = CSS.escape(highlightItem.id);
    const selector = `[data-item-id="${esc}"], [data-output-item-id="${esc}"]`;
    let timer = 0;
    let raf = 0;
    let highlightedEl: HTMLElement | null = null;
    const apply = () => {
      const el = container.querySelector<HTMLElement>(selector);
      if (!el) return false;
      highlightedEl = el;
      stickRef.current = false;
      el.scrollIntoView({ behavior: "smooth", block: "center" });
      el.classList.add("is-jump-highlight");
      timer = window.setTimeout(() => el.classList.remove("is-jump-highlight"), 2000);
      return true;
    };
    if (!apply()) {
      // Wait one frame for collapsed ProcessGroup auto-expand to mount its children
      raf = window.requestAnimationFrame(() => {
        apply();
      });
    }
    return () => {
      if (raf) window.cancelAnimationFrame(raf);
      if (timer) window.clearTimeout(timer);
      highlightedEl?.classList.remove("is-jump-highlight");
    };
  }, [highlightItem?.id, highlightItem?.nonce]);

  const prefixNodes = useMemo(
    () =>
      prefixSegments.flatMap((seg): VNode[] => {

        if (seg.kind === "process") {
          const node =
            seg.entries.length === 1 ? (
              renderProcessHistoryEntry(seg.entries[0], setLightbox)
            ) : (
              <ProcessGroup
                key={`grp-${seg.key}`}
                entries={seg.entries}
                isLive={false}
                onPreviewImage={setLightbox}
                highlightItem={highlightItem}
              />
            );
          return [node];
        }

        const item = seg.item;
        const tIdx = turnIdxByItemId.get(item.id);
        if (item.kind === "user") {
          const isQueued = Boolean(item.inbox_id);
          const msgText = extractMessageText(item.payload?.content);
          const canFork = Boolean(onForkFromItem && !isQueued);
          const userTime = item.created_at ? formatShortTimeLoc(item.created_at, locale) : "";
          return [
            <div
              key={item.id}
              data-item-id={item.id}
              data-turn-idx={tIdx}
              class="msg-row msg-user"
              onContextMenu={(e) => {
                if (shouldAllowNativeContextMenu(e)) return;
                const menuItems: ContextMenuItem[] = [];
                if (msgText) {
                  menuItems.push({
                    key: "copy",
                    label: t("Copy text"),
                    icon: "copy",
                    onSelect: () => {
                      void copyText(msgText).then((ok) => {
                        if (ok) onToast?.(t("Copied to clipboard"), "ok");
                      });
                    },
                  });
                }
                if (canFork) {
                  menuItems.push({
                    key: "fork",
                    label: t("Fork from here"),
                    icon: "gitBranch",
                    onSelect: () => onForkFromItem?.(item.id),
                  });
                }
                if (isQueued) {
                  if (menuItems.length > 0) menuItems.push({ type: "separator", key: "sep-w" });
                  menuItems.push({
                    key: "withdraw",
                    label: t("Withdraw"),
                    icon: "trash",
                    danger: true,
                    onSelect: () => onWithdraw(item.inbox_id!),
                  });
                }
                if (menuItems.length === 0) return;
                e.preventDefault();
                e.stopPropagation();
                setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: t("Context menu"), items: menuItems });
              }}
            >
              <div class="user-bubble">
                <ContentBlocks blocks={item.payload?.content} markdown onPreviewImage={setLightbox} />
              </div>
              {(isQueued || msgText || canFork || userTime) && (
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

                  {userTime && (
                    <span class="meta-time" title={formatAbsTime(item.created_at)}>
                      {userTime}
                    </span>
                  )}

                  {isQueued && (
                    <>
                      <span class="pill pill-queued">{t("queued")}</span>
                      <button type="button" class="btn-ghost btn-xs" onClick={() => onWithdraw(item.inbox_id!)}>
                        {t("Withdraw")}
                      </button>
                    </>
                  )}
                </div>
              )}
            </div>,
          ];
        }

        if (item.kind === "assistant") {
          const msgText = extractMessageText(item.payload?.content);
          const call = item.run_id != null ? callsById.get(item.run_id) : undefined;
          return [
            <div
              key={item.id}
              data-item-id={item.id}
              data-turn-idx={tIdx}
              class="msg-row msg-assistant"
              onContextMenu={(e) => {
                if (shouldAllowNativeContextMenu(e)) return;
                const menuItems: ContextMenuItem[] = [];
                if (msgText) {
                  menuItems.push({
                    key: "copy",
                    label: t("Copy text"),
                    icon: "copy",
                    onSelect: () => {
                      void copyText(msgText).then((ok) => {
                        if (ok) onToast?.(t("Copied to clipboard"), "ok");
                      });
                    },
                  });
                }
                if (onForkFromItem) {
                  menuItems.push({
                    key: "fork",
                    label: t("Fork from here"),
                    icon: "gitBranch",
                    onSelect: () => onForkFromItem(item.id),
                  });
                }
                if (msgText && onPinToCanvas) {
                  menuItems.push({
                    key: "pin",
                    label: t("Pin to Canvas"),
                    icon: "pin",
                    onSelect: () => onPinToCanvas(msgText),
                  });
                }
                if (menuItems.length === 0) return;
                e.preventDefault();
                e.stopPropagation();
                setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: t("Context menu"), items: menuItems });
              }}
            >
              <ContentBlocks blocks={item.payload?.content} markdown onPreviewImage={setLightbox} />
              {(msgText || call || onForkFromItem || onPinToCanvas || item.created_at) && (
                <AssistantMetaFooter
                  item={item}
                  msgText={msgText}
                  call={call}
                  nodeNameById={nodeNameById}
                  multiNode={multiNode}
                  onForkFromItem={onForkFromItem}
                  onPinToCanvas={onPinToCanvas}
                />
              )}
            </div>,
          ];
        }

        return [<details key={item.id} data-item-id={item.id} class="card">
          <summary class="card-head"><Icon n="chevron" s={13} cls="chev" />
            <strong>{item.kind === "merge_import" ? (locale === "zh" ? "合流导入" : "Merge import") : item.kind === "checkpoint" ? (locale === "zh" ? "检查点" : "Checkpoint") : item.kind}</strong>
            <span class="muted mono truncate">{item.payload.source_message_id || item.payload.covered_head || item.id}</span></summary>
          <div class="card-body"><MessageDetails item={item} onPreview={setLightbox} onFork={onForkFromItem} /></div>
        </details>];
      }),
    [
      prefixSegments,

      turnIdxByItemId,

      callsById,
      nodeNameById,
      multiNode,
      locale,
      t,
      onWithdraw,
      onForkFromItem,
      onPinToCanvas,
      onToast,
      highlightItem,
    ]
  );

  const isRunning = branch?.status === "running" || branch?.status === "pausing";
  const showWorking = isRunning && (!draft || draft.items.length === 0) && !retryNotice;

  const tailNodes: VNode[] = [];
  const draftItems = draft?.items ?? [];
  let firstNonStepIdx = draftItems.length;
  for (let i = 0; i < draftItems.length; i += 1) {
    const kind = draftItems[i].kind;
    if (kind !== "reasoning" && kind !== "function_call") {
      firstNonStepIdx = i;
      break;
    }
  }
  const draftLeadingSteps = firstNonStepIdx > 0 ? draftItems.slice(0, firstNonStepIdx) : [];
  const draftAfter = firstNonStepIdx < draftItems.length ? draftItems.slice(firstNonStepIdx) : [];
  const tailHistoryEntries = trailingProcessSegment?.entries ?? [];
  const totalTailSteps = tailHistoryEntries.length + draftLeadingSteps.length;
  const hasRunningTool = tailHistoryEntries.some(
    (entry) => entry.kind === "function_call" && !entry.outputItem
  );
  const isTailLive =
    draftAfter.length === 0 && (isRunning || hasRunningTool || draftLeadingSteps.length > 0);

  if (totalTailSteps >= 2) {
    const groupKey = trailingProcessSegment
      ? `grp-${trailingProcessSegment.key}`
      : `grp-d-${draft?.run_id ?? "draft"}-${draftLeadingSteps[0].output_index}`;
    tailNodes.push(
      <ProcessGroup
        key={groupKey}
        entries={tailHistoryEntries}
        draftSteps={draftLeadingSteps.length > 0 ? draftLeadingSteps : undefined}
        isLive={isTailLive}
        onPreviewImage={setLightbox}
        highlightItem={highlightItem}
      />
    );
  } else if (tailHistoryEntries.length === 1) {
    tailNodes.push(renderProcessHistoryEntry(tailHistoryEntries[0], setLightbox));
  } else if (draftLeadingSteps.length === 1) {
    const d = draftLeadingSteps[0];
    tailNodes.push(
      d.kind === "reasoning" ? (
        <ReasoningBlock key={`d-${d.output_index}`} streaming text={d.reasoning} />
      ) : (
        <StreamingToolCard key={`d-${d.output_index}`} item={d} />
      )
    );
  }

  for (const d of draftAfter) {
    if (d.kind === "reasoning") {
      tailNodes.push(<ReasoningBlock key={`d-${d.output_index}`} streaming text={d.reasoning} />);
    } else if (d.kind === "function_call") {
      tailNodes.push(<StreamingToolCard key={`d-${d.output_index}`} item={d} />);
    } else {
      tailNodes.push(
        <div key={`d-${d.output_index}`} class="msg-row msg-assistant streaming">
          {d.text ? <Markdown text={d.text} streaming /> : <span class="cursor" />}
        </div>
      );
    }
  }

  const timelineNodes = tailNodes.length > 0 ? [...prefixNodes, ...tailNodes] : prefixNodes;

  return (
    <InspectRun.Provider value={openRun}><div class="timeline-wrap">
      <div class="timeline no-scrollbar" ref={scrollRef} onScroll={onScroll}>
        <div class="timeline-inner">
          {hasMore && (
            <div class="load-more">
              <button type="button" class="btn-ghost btn-sm" disabled={loadingMore} onClick={handleLoadMore}>
                {loadingMore ? t("Loading…") : t("Load earlier")}
              </button>
            </div>
          )}

          {branch && <BranchHistoryControls key={branch.id} branch={branch} head={head} selectHead={setChosenHead}
            fork={onForkFromItem} inspect={openRun} preview={onOpenContextXRay} />}
          {head && prefix.error && <p class="err-inline" role="alert">{prefix.error}</p>}
          {items.length === 0 && !head && !draft && !showWorking && (
            <div class="empty-chat">
              <BrandMark size={32} />
              <h3>{branch?.title || t("Untitled branch")}</h3>
              <div class="empty-badges">
                {activeModel ? (
                  <>
                    <span class="pill mono">{activeModel.model_key}</span>
                    {effortLabel && <span class="pill">{effortLabel}</span>}
                    {multiNode && runNodeName && <span class="pill">@{runNodeName}</span>}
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
              {activeModel?.context_window_tokens != null && (
                <div class="empty-caps">
                  <span class="mono">{formatTokens(activeModel.context_window_tokens)} {t("ctx")}</span>
                </div>
              )}
            </div>
          )}

          {timelineNodes}

          {showWorking && (
            <div class="thinking-row">
              <span class="dots" aria-hidden="true">
                <i />
                <i />
                <i />
              </span>
              <span>{branch?.status === "pausing" ? t("Pausing after current step…") : t("Working…")}</span>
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

      {turns.length >= 2 && (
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
        <button
          type="button"
          class={`jump-btn ${Boolean(draft?.items?.length) ? "is-streaming" : ""}`}
          title={t("Jump to latest")}
          aria-label={t("Jump to latest")}
          onClick={jumpBottom}
        >
          {Boolean(draft?.items?.length) && <span class="pulse-dot" />}
          <Icon n="chevronDown" s={15} />
        </button>
      )}

      {inspection && inspection.bid === branch?.id && <ContextXRayModal branchId={inspection.bid} runId={inspection.rid}
        onOpenBlock={onOpenBlock ? (id) => { setInspection(null); onOpenBlock(id); } : undefined} onClose={() => setInspection(null)} />}
      <Lightbox directSrc={lightbox} onClose={closeLightbox} />
      <ContextMenu menu={ctxMenu} onClose={() => setCtxMenu(null)} />
    </div></InspectRun.Provider>
  );
}
