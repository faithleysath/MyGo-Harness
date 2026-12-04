import { useMemo } from "preact/hooks";
import {
  formatAbsTime,
  formatBytesCompact,
  formatCost,
  formatDuration,
  formatRate,
  formatTokens,
  formatTps,
  totalInputTokens,
} from "./api.ts";
import { useI18n } from "./i18n.ts";
import type { Msg } from "./i18n.ts";
import { CopyBtn } from "./Timeline.tsx";
import { Icon } from "./Icons.tsx";
import type { LlmCallInfo } from "./types.ts";

interface StageSeg {
  key: string;
  labelKey: Msg;
  ms: number;
  cls: string;
}

export function CallTelemetryDetail({
  call,
  nodeNameById,
  showRawJson = false,
}: {
  call: LlmCallInfo;
  nodeNameById?: Map<string, string>;
  showRawJson?: boolean;
}) {
  const { t } = useI18n();
  const m = call.metrics;
  const durMs =
    call.duration_ms ??
    (call.finished_at != null ? Math.max(0, call.finished_at - call.started_at) : null);

  const stages = useMemo<StageSeg[]>(() => {
    if (!m) return [];
    const list: StageSeg[] = [];
    const push = (key: string, labelKey: Msg, val: number | undefined, cls: string) => {
      if (typeof val === "number" && val > 0) list.push({ key, labelKey, ms: val, cls });
    };
    push("build", "Build", m.build_ms, "seg-build");
    push("upload", "Upload", m.upload_ms, "seg-upload");
    push("server", "Server wait", m.server_wait_ms, "seg-server");
    push("prefill", "Prefill", m.prefill_wait_ms, "seg-prefill");
    push("reasoning", "Reasoning", m.reasoning_ms, "seg-reasoning");
    push("answer", "Answer", m.answer_ms, "seg-answer");
    push("tool", "Tool gen", m.tool_gen_ms, "seg-tool");
    push("commit", "Commit", m.commit_ms, "seg-commit");
    return list;
  }, [m]);

  const stageTotal = useMemo(() => stages.reduce((acc, s) => acc + s.ms, 0), [stages]);
  const totalIn = totalInputTokens(call);
  const cachePct =
    call.cache_hit_ratio != null
      ? Math.round(call.cache_hit_ratio * 100)
      : totalIn > 0 && call.cache_read_tokens
        ? Math.round((call.cache_read_tokens / totalIn) * 100)
        : null;
  const originLabel = call.origin_node_id
    ? nodeNameById?.get(call.origin_node_id) || call.origin_node_id.slice(0, 12)
    : null;

  const rawJsonText = useMemo(() => {
    if (!showRawJson) return "";
    return JSON.stringify(
      {
        id: call.id,
        metrics: call.metrics ?? null,
        raw_usage: call.raw_usage ?? null,
        pricing_snapshot: call.pricing_snapshot ?? null,
      },
      null,
      2
    );
  }, [showRawJson, call]);

  const ratelimitEntries = m?.upstream?.ratelimit
    ? Object.entries(m.upstream.ratelimit)
    : [];

  return (
    <div class="call-detail small">
      {stages.length > 0 && stageTotal > 0 && (
        <div class="obs-section">
          <div class="obs-sec-head">
            <span class="muted">{t("Latency breakdown")}</span>
            {durMs != null && <span class="mono muted">{formatDuration(durMs)}</span>}
          </div>
          <div class="stage-bar" role="img" aria-label={t("Latency breakdown")}>
            {stages.map((s) => (
              <div
                key={s.key}
                class={`stage-seg ${s.cls}`}
                style={`flex:${s.ms}`}
                title={`${t(s.labelKey)}: ${formatDuration(s.ms)} (${Math.round((s.ms / stageTotal) * 100)}%)`}
              />
            ))}
          </div>
          <div class="stage-legend">
            {stages.map((s) => (
              <span key={s.key} class="stage-chip">
                <i class={`stage-dot ${s.cls}`} />
                <span class="muted">{t(s.labelKey)}</span>
                <span class="mono">{formatDuration(s.ms)}</span>
              </span>
            ))}
          </div>
        </div>
      )}

      <div class="obs-kv-grid mono">
        {call.ttfb_ms != null && (
          <div class="obs-kv">
            <span class="muted">TTFB</span>
            <span>{formatDuration(call.ttfb_ms)}</span>
          </div>
        )}
        {call.ttft_ms != null && (
          <div class="obs-kv">
            <span class="muted">TTFT</span>
            <span>{formatDuration(call.ttft_ms)}</span>
          </div>
        )}
        {call.net_tps != null && (
          <div class="obs-kv">
            <span class="muted">Net TPS</span>
            <span>{formatTps(call.net_tps)}</span>
          </div>
        )}
        {call.effective_tps != null && (
          <div class="obs-kv">
            <span class="muted">Eff TPS</span>
            <span>{formatTps(call.effective_tps)}</span>
          </div>
        )}
        {call.request_bytes != null && (
          <div class="obs-kv">
            <span class="muted">↑ Req</span>
            <span>
              {formatBytesCompact(call.request_bytes)}
              {call.tx_bytes_per_sec ? ` (${formatRate(call.tx_bytes_per_sec)})` : ""}
              {m?.request_media_bytes ? ` · ${t("media")} ${formatBytesCompact(m.request_media_bytes)}` : ""}
              {m?.streamed ? ` · ${t("streamed")}` : ""}
            </span>
          </div>
        )}
        {call.response_bytes != null && (
          <div class="obs-kv">
            <span class="muted">↓ Resp</span>
            <span>
              {formatBytesCompact(call.response_bytes)}
              {call.rx_bytes_per_sec ? ` (${formatRate(call.rx_bytes_per_sec)})` : ""}
              {m?.sse_events ? ` · ${m.sse_events} SSE` : ""}
            </span>
          </div>
        )}
        {(m?.avg_chunk_gap_ms != null || m?.max_chunk_gap_ms != null) && (
          <div class="obs-kv">
            <span class="muted">{t("ITL jitter")}</span>
            <span>
              {t("avg")} {m?.avg_chunk_gap_ms ?? 0}ms / {t("max")} {m?.max_chunk_gap_ms ?? 0}ms
            </span>
          </div>
        )}
      </div>

      <div class="meta-inline mono muted">
        <span>{t("Uncached")} {formatTokens(call.input_uncached_tokens ?? 0)}</span>
        <span>
          {t("Cache read")} {formatTokens(call.cache_read_tokens ?? 0)}
          {cachePct != null ? ` (${cachePct}%)` : ""}
        </span>
        {(call.cache_write_tokens ?? 0) > 0 && (
          <span>
            {t("Cache write")} {formatTokens(call.cache_write_tokens)}
            {(call.cache_write_1h_tokens ?? 0) > 0 ? ` (1h: ${formatTokens(call.cache_write_1h_tokens)})` : ""}
          </span>
        )}
        <span>
          {t("Output")} {formatTokens(call.output_tokens ?? 0)}
          {(call.reasoning_tokens ?? 0) > 0 ? ` (${t("reasoning")} ${formatTokens(call.reasoning_tokens)})` : ""}
        </span>
        {(call.cache_saved_nano_usd ?? 0) > 0 && (
          <span class="obs-ok-text">
            {t("saved")} {formatCost(call.cache_saved_nano_usd)}
          </span>
        )}
      </div>

      <div class="meta-inline muted">
        <span>
          ID: <span class="mono">{call.id}</span>
        </span>
        <span>
          {t("Started")}: <span class="mono">{formatAbsTime(call.started_at)}</span>
        </span>
        {call.http_status != null && (
          <span>
            HTTP: <span class="mono">{m?.http_version ? `${m.http_version} ` : ""}{call.http_status}</span>
          </span>
        )}
        {m?.protocol && <span class="mono">{m.protocol}</span>}
        {m?.remote_addr && <span class="mono">{m.remote_addr}</span>}
        {originLabel && (
          <span>
            {t("Origin node")}: <span class="mono">@{originLabel}</span>
          </span>
        )}
        {call.upstream_response_id && (
          <span class="truncate">
            Upstream: <span class="mono">{call.upstream_response_id}</span>
          </span>
        )}
        {m?.upstream?.cf_ray && (
          <span class="mono">cf-ray {m.upstream.cf_ray}</span>
        )}
        {m?.upstream?.processing_ms != null && (
          <span class="mono">server {m.upstream.processing_ms}ms</span>
        )}
        {m?.upstream?.request_id && (
          <span class="mono">req {m.upstream.request_id}</span>
        )}
      </div>

      {ratelimitEntries.length > 0 && (
        <div class="meta-inline muted mono xs">
          {ratelimitEntries.map(([k, v]) => (
            <span key={k} class="pill">{k}: {v}</span>
          ))}
        </div>
      )}

      {m?.retries && m.retries.length > 0 && (
        <div class="obs-retry-list">
          <div class="muted xs">
            {t("Retries")} ({m.retries.length}
            {m.retry_total_ms ? `, ${formatDuration(m.retry_total_ms)}` : ""})
          </div>
          {m.retries.map((r) => (
            <div key={r.attempt} class="obs-retry-row mono xs">
              <span class="pill pill-paused">#{r.attempt}</span>
              {r.http_status != null && <span>HTTP {r.http_status}</span>}
              <span>{formatDuration(r.wait_ms)}</span>
              <span class="muted truncate">{r.reason}</span>
            </div>
          ))}
        </div>
      )}

      {showRawJson && (
        <details class="obs-l3-details">
          <summary class="obs-l3-summary">
            <span class="row gap-1">
              <Icon n="chevron" s={11} cls="chev" />
              <span>{t("Raw telemetry JSON")}</span>
            </span>
            <span onClick={(e) => e.stopPropagation()}>
              <CopyBtn text={rawJsonText} label={t("Copy JSON")} />
            </span>
          </summary>
          <pre class="code-box obs-json-box">{rawJsonText}</pre>
        </details>
      )}
    </div>
  );
}
