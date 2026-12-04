import { useEffect, useMemo, useState } from "preact/hooks";
import {
  apiFetch,
  errorMessage,
  formatBytesCompact,
  formatCost,
  formatDuration,
  formatTokens,
  formatTps,
  totalInputTokens,
} from "../api.ts";
import { CallTelemetryDetail } from "../CallTelemetry.tsx";
import { formatRelTimeLoc, statusText, useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { CallsSummary, LlmCallInfo, ModelInfo, SessionInfo } from "../types.ts";
import { MenuSelect } from "../ui.tsx";
import type { MenuSelectOption } from "../ui.tsx";

type TimeRange = "all" | "today" | "7d" | "30d";

function sinceForRange(range: TimeRange): number | null {
  const now = Date.now();
  if (range === "today") {
    const d = new Date();
    return new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
  }
  if (range === "7d") return now - 7 * 86400_000;
  if (range === "30d") return now - 30 * 86400_000;
  return null;
}

export function UsageTab({
  models,
  sessions,
  nodeNameById,
  initialSessionId,
}: {
  models: ModelInfo[];
  sessions: SessionInfo[];
  nodeNameById?: Map<string, string>;
  initialSessionId?: string;
}) {
  const { locale, t } = useI18n();
  const [summary, setSummary] = useState<CallsSummary | null>(null);
  const [calls, setCalls] = useState<LlmCallInfo[]>([]);
  const [sessionId, setSessionId] = useState(initialSessionId || "");
  const [range, setRange] = useState<TimeRange>("all");
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");

  const modelsById = useMemo(() => new Map(models.map((m) => [m.id, m])), [models]);
  const sessionsById = useMemo(() => new Map(sessions.map((s) => [s.id, s])), [sessions]);

  const load = async (after = "", append = false, sidOverride?: string, rangeOverride?: TimeRange) => {
    setErr("");
    setLoading(true);
    const sid = (sidOverride !== undefined ? sidOverride : sessionId).trim();
    const activeRange = rangeOverride !== undefined ? rangeOverride : range;
    const since = sinceForRange(activeRange);

    const sumParams = new URLSearchParams();
    if (sid) sumParams.set("session_id", sid);
    if (since != null) sumParams.set("since", String(since));
    const sumQ = sumParams.toString() ? `?${sumParams.toString()}` : "";

    const params = new URLSearchParams({ limit: "50" });
    if (sid) params.set("session_id", sid);
    if (since != null) params.set("since", String(since));
    if (after) params.set("after", after);
    try {
      const [sum, list] = await Promise.all([
        apiFetch<CallsSummary>(`/calls/summary${sumQ}`),
        apiFetch<LlmCallInfo[]>(`/calls?${params.toString()}`),
      ]);
      setSummary(sum);
      setCalls((prev) => (append ? [...prev, ...list] : list));
    } catch (e) {
      setErr(errorMessage(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void load("", false, initialSessionId || "", "all");
  }, []);

  const totalInput = totalInputTokens(summary);
  const cacheRate = totalInput > 0 && summary ? Math.round((summary.cache_read_tokens / totalInput) * 100) : 0;

  const sessionOptions = useMemo<MenuSelectOption[]>(
    () => [
      { value: "", label: t("All sessions") },
      ...sessions.map((s) => ({
        value: s.id,
        label: s.title || t("Untitled session"),
        sublabel: s.id.slice(0, 14),
      })),
    ],
    [sessions, t]
  );

  return (
    <div class="tab-stack">
      {err && <div class="err-inline">{err}</div>}
      <div class="usage-toolbar">
        <MenuSelect
          className="usage-filter-select"
          placement="bottom"
          align="left"
          searchable
          allowCustomValue
          searchPlaceholder={t("Filter or paste session ID…")}
          emptyText={t("No matching sessions")}
          value={sessionId}
          fallbackLabel={sessionId || undefined}
          options={sessionOptions}
          ariaLabel={t("Sessions")}
          onChange={(val) => {
            setSessionId(val);
            void load("", false, val);
          }}
        />
        <div class="segmented">
          {(
            [
              ["today", t("Today")],
              ["7d", t("7d")],
              ["30d", t("30d")],
              ["all", t("All time")],
            ] as const
          ).map(([val, label]) => (
            <button
              key={val}
              type="button"
              class={`seg-btn ${range === val ? "active" : ""}`}
              onClick={() => {
                setRange(val);
                void load("", false, undefined, val);
              }}
            >
              {label}
            </button>
          ))}
        </div>
        <button type="button" class="btn-ghost btn-sm" disabled={loading} onClick={() => void load("", false)}>
          <Icon n="refresh" s={12} />
          <span>{loading ? t("Loading…") : t("Refresh")}</span>
        </button>
      </div>

      {summary && (
        <>
          <div class="kpi-grid">
            <div class="kpi">
              <span class="meta-inline">
                <span>{t("Total Cost")}</span>
                {(summary.cache_saved_nano_usd ?? 0) > 0 && (
                  <span class="obs-ok-text xs mono">
                    {t("saved")} {formatCost(summary.cache_saved_nano_usd)}
                  </span>
                )}
              </span>
              <strong>{formatCost(summary.cost_nano_usd)}</strong>
            </div>
            <div class="kpi">
              <span class="meta-inline">
                <span>{t("Calls")}</span>
                {summary.failed_count > 0 && (
                  <span class="err-text">{summary.failed_count} {t("err")}</span>
                )}
                {(summary.retry_total ?? 0) > 0 && (
                  <span class="muted xs">{summary.retry_total} {t("retries")}</span>
                )}
              </span>
              <strong>{summary.succeeded_count} / {summary.call_count}</strong>
            </div>
            <div class="kpi">
              <span>{t("Input")} ({cacheRate}% {t("cached")})</span>
              <strong>{formatTokens(totalInput)}</strong>
            </div>
            <div class="kpi">
              <span class="meta-inline">
                <span>{t("Output")}</span>
                {(summary.reasoning_tokens ?? 0) > 0 && (
                  <span class="muted xs mono">
                    {formatTokens(summary.reasoning_tokens)} {t("reasoning")}
                  </span>
                )}
              </span>
              <strong>{formatTokens(summary.output_tokens)}</strong>
            </div>
          </div>

          {(summary.avg_ttft_ms != null ||
            summary.avg_net_tps != null ||
            (summary.total_request_bytes ?? 0) > 0 ||
            (summary.total_response_bytes ?? 0) > 0) && (
            <div class="obs-strip mono small">
              {summary.avg_ttft_ms != null && (
                <span>
                  <span class="muted">{t("Avg TTFT")}</span> {formatDuration(summary.avg_ttft_ms)}
                </span>
              )}
              {summary.avg_net_tps != null && (
                <span>
                  <span class="muted">{t("Avg Speed")}</span> {formatTps(summary.avg_net_tps)}
                </span>
              )}
              {summary.avg_duration_ms != null && (
                <span>
                  <span class="muted">{t("Avg Duration")}</span> {formatDuration(summary.avg_duration_ms)}
                </span>
              )}
              {((summary.total_request_bytes ?? 0) > 0 || (summary.total_response_bytes ?? 0) > 0) && (
                <span>
                  <span class="muted">{t("Traffic")}</span> ↑{formatBytesCompact(summary.total_request_bytes ?? 0)} / ↓{formatBytesCompact(summary.total_response_bytes ?? 0)}
                </span>
              )}
            </div>
          )}
        </>
      )}

      <div class="item-list">
        {calls.length === 0 && !loading && (
          <div class="empty-hint small">{t("No calls recorded for this filter.")}</div>
        )}
        {calls.map((c) => {
          const model = modelsById.get(c.model_id);
          const sess = c.session_id != null ? sessionsById.get(c.session_id) : undefined;
          const durMs =
            c.duration_ms ?? (c.finished_at != null ? Math.max(0, c.finished_at - c.started_at) : null);
          const expanded = expandedId === c.id;
          return (
            <div key={c.id} class="call-row">
              <div
                class="call-head small"
                onClick={() => setExpandedId(expanded ? null : c.id)}
              >
                <div class="call-head-main">
                  <div class="row gap-1" style="flex-wrap:wrap">
                    <span class="mono">{model ? model.model_key : c.model_id}</span>
                    <span class={`pill pill-${c.status}`}>{statusText(c.status, locale)}</span>
                    {c.reasoning_effort && <span class="pill">{c.reasoning_effort}</span>}
                    {c.cache_ttl && <span class="pill">TTL {c.cache_ttl}</span>}
                    {(c.retry_count ?? 0) > 0 && (
                      <span class="pill pill-paused xs">+{c.retry_count} {t("retries")}</span>
                    )}
                  </div>
                  <div class="meta-inline muted">
                    <span class="truncate">{c.session_id != null ? (sess?.title || t("Untitled session")) : t("deleted")}</span>
                    {c.ttft_ms != null && <span class="mono">TTFT {formatDuration(c.ttft_ms)}</span>}
                    {c.net_tps != null && c.net_tps > 0 && <span class="mono">{formatTps(c.net_tps)}</span>}
                    {durMs != null && <span class="mono">{formatDuration(durMs)}</span>}
                    {(c.request_bytes != null || c.response_bytes != null) && (
                      <span class="mono">
                        ↑{formatBytesCompact(c.request_bytes ?? 0)} ↓{formatBytesCompact(c.response_bytes ?? 0)}
                      </span>
                    )}
                    <span>{formatRelTimeLoc(c.started_at, locale)}</span>
                  </div>
                  {c.error_summary && <div class="err-text truncate">{c.error_summary}</div>}
                </div>
                <div class="call-head-metrics mono">
                  <div>{formatCost(c.cost_nano_usd)}</div>
                  <div class="muted small">
                    {formatTokens(totalInputTokens(c))} → {formatTokens(c.output_tokens)}
                  </div>
                </div>
              </div>
              {expanded && <CallTelemetryDetail call={c} nodeNameById={nodeNameById} showRawJson />}
            </div>
          );
        })}
        {calls.length > 0 && calls.length % 50 === 0 && (
          <button type="button" class="btn-ghost btn-sm" onClick={() => void load(calls[calls.length - 1].id, true)}>
            {t("Load more")}
          </button>
        )}
      </div>
    </div>
  );
}
