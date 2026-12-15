import { Fragment, type VNode } from "preact";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { formatDuration } from "../shared/format.ts";
import type { ImagePreview } from "./MessagePart.tsx";
import { HighlightedCode } from "../preview/highlight.tsx";
import { type Locale, statusText, useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import { Markdown } from "../preview/markdown.tsx";
import { CopyBtn } from "../ui/ui.tsx";
import type { ContentBlock, DraftItem, HistoryItem } from "../shared/types.ts";
import { RunButton, ContentBlocks, extractMessageText, extractReasoningText } from "./TimelineMessage.tsx";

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
  itemId,
  summary,
  extraBlocks,
  rawOut,
  onPreviewImage,
}: {
  itemId?: string;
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
      {hasExtra && <ContentBlocks itemId={itemId} offset={summary ? 1 : 0} blocks={extraBlocks ?? undefined} onPreviewImage={onPreviewImage} />}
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
          <RunButton id={callItem.run_id} />
          {outputItem && (
            <SummaryBody
              itemId={outputItem?.id}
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

export function StreamingToolCard({ item }: { item: DraftItem }) {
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

export function ReasoningBlock({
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
          {item && <RunButton id={item.run_id} />}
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
          <RunButton id={item.run_id} />
          {evSummary ? (
            <SummaryBody
              itemId={item.id}
              summary={evSummary}
              extraBlocks={evExtraBlocks}
              rawOut={content}
              onPreviewImage={onPreviewImage}
            />
          ) : (
            <ContentBlocks itemId={item.id} blocks={content} onPreviewImage={onPreviewImage} />
          )}
        </div>
      )}
    </details>
  );
}

export type ProcessHistoryEntry =
  | { kind: "reasoning"; item: HistoryItem }
  | { kind: "function_call"; item: HistoryItem; outputItem?: HistoryItem }
  | { kind: "codemode_event"; item: HistoryItem };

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

export function renderProcessHistoryEntry(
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

export function ProcessGroup({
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
