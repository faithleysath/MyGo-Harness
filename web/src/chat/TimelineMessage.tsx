import { createContext } from "preact";
import { useContext, useState } from "preact/hooks";
import { formatAbsTime, formatTokens, formatTps, totalCallTokens } from "../shared/format.ts";
import { MessagePart, type ImagePreview } from "./MessagePart.tsx";
import { CallTelemetryDetail } from "./CallTelemetry.tsx";
import { formatShortTimeLoc, useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import { Markdown } from "../preview/markdown.tsx";
import { CopyBtn } from "../ui/ui.tsx";
import type { ContentBlock, HistoryItem, HistoryPayload, LlmCallInfo } from "../shared/types.ts";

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

export const InspectRun = createContext<((id: string) => void) | null>(null);

export function RunButton({ id }: { id: string | null }) {
  const inspect = useContext(InspectRun);
  const { locale } = useI18n();
  if (!id || !inspect) return null;
  return <button type="button" class="btn-ghost btn-xs" title={id} onClick={() => inspect(id)}>
    <Icon n="eye" s={12} /> {locale === "zh" ? "调用详情" : "Call details"}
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
    (t.startsWith("<context_delta") && t.endsWith("</context_delta>"))
  );
}

export function ContentBlocks({
  itemId, offset = 0,
  blocks,
  markdown = false,
  onPreviewImage,
}: {
  itemId?: string;
  offset?: number;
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
          return <MessagePart key={i} itemId={itemId} index={offset + i} block={b} onPreview={onPreviewImage} />;
        }
        return <pre key={i} class="plain-pre">{JSON.stringify(b, null, 2)}</pre>;
      })}
    </div>
  );
}

export function MessageDetails({ item, onPreview, onFork }: { item: HistoryItem; onPreview: ImagePreview; onFork?: (id: string) => void }) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const p = item.payload;
  const inner = item.kind === "merge_import" && p.payload ? p.payload : p;
  return <>
    {p.source_head && <p class="mono small">{zh ? "来源头" : "Source head"} · {p.source_head}</p>}
    {p.source_message_id && <p class="mono small">{zh ? "原始消息" : "Original message"} · {p.source_message_id} · {p.kind}</p>}
    {typeof inner.summary === "string" ? <Markdown text={inner.summary} />
      : inner.content != null || inner.output != null ? <ContentBlocks itemId={item.id} blocks={inner.content ?? inner.output} markdown onPreviewImage={onPreview} />
      : <pre class="code-box">{JSON.stringify(inner, null, 2)}</pre>}
    <div class="row gap-2 small"><span class="mono muted">{item.id}{item.parent_id && " ← " + item.parent_id}</span>
      {onFork && !item.inbox_id && <button class="btn-ghost btn-xs" onClick={() => onFork(item.id)}>{zh ? "从此处分叉" : "Fork from here"}</button>}
      <RunButton id={item.run_id} /></div>
  </>;
}

export function AssistantMetaFooter({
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
  const callTokens = call?.input_uncached_tokens != null && call.output_tokens != null ? totalCallTokens(call) : null;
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
        {!call && <RunButton id={item.run_id} />}
        {call && (
          <button
            type="button"
            class={`meta-chip meta-chip-btn ${open ? "is-open" : ""}`}
            aria-expanded={open}
            title={t("Inspect call telemetry")}
            onClick={() => setOpen((v) => !v)}
          >
            <Icon n="database" s={12} />
            <span class="mono">{t("Usage")} {callTokens == null ? "—" : formatTokens(callTokens)} tok</span>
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
