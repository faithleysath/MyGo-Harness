import { useEffect, useMemo, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatAbsTime, formatCost, formatDuration, formatTokens, totalInputTokens } from "../api.ts";
import { formatRelTimeLoc, statusText, useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { CallsSummary, LlmCallInfo, ModelInfo, SessionInfo } from "../types.ts";
import { MenuSelect } from "../ui.tsx";
import type { MenuSelectOption } from "../ui.tsx";

export function UsageTab({
  models,
  sessions,
  initialSessionId,
}: {
  models: ModelInfo[];
  sessions: SessionInfo[];
  initialSessionId?: string;
}) {
  const { locale, t } = useI18n();
  const [summary, setSummary] = useState<CallsSummary | null>(null);
  const [calls, setCalls] = useState<LlmCallInfo[]>([]);
  const [sessionId, setSessionId] = useState(initialSessionId || "");
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");

  const modelsById = useMemo(() => new Map(models.map((m) => [m.id, m])), [models]);
  const sessionsById = useMemo(() => new Map(sessions.map((s) => [s.id, s])), [sessions]);

  const load = async (after = "", append = false, sidOverride?: string) => {
    setErr("");
    setLoading(true);
    const sid = (sidOverride !== undefined ? sidOverride : sessionId).trim();
    const sumQ = sid ? `?session_id=${encodeURIComponent(sid)}` : "";
    const params = new URLSearchParams({ limit: "50" });
    if (sid) params.set("session_id", sid);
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
    void load("", false, initialSessionId || "");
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
        <button type="button" class="btn-ghost btn-sm" disabled={loading} onClick={() => void load("", false)}>
          <Icon n="refresh" s={12} />
          <span>{loading ? t("Loading…") : t("Refresh")}</span>
        </button>
      </div>

      {summary && (
        <div class="kpi-grid">
          <div class="kpi">
            <span>{t("Total Cost")}</span>
            <strong>{formatCost(summary.cost_nano_usd)}</strong>
          </div>
          <div class="kpi">
            <span class="meta-inline">
              <span>{t("Calls")}</span>
              {summary.failed_count > 0 && (
                <span class="err-text">{summary.failed_count} {t("err")}</span>
              )}
            </span>
            <strong>{summary.succeeded_count} / {summary.call_count}</strong>
          </div>
          <div class="kpi">
            <span>{t("Input")} ({cacheRate}% {t("cached")})</span>
            <strong>{formatTokens(totalInput)}</strong>
          </div>
          <div class="kpi">
            <span>{t("Output")}</span>
            <strong>{formatTokens(summary.output_tokens)}</strong>
          </div>
        </div>
      )}

      <div class="item-list">
        {calls.length === 0 && !loading && (
          <div class="empty-hint small">{t("No calls recorded for this filter.")}</div>
        )}
        {calls.map((c) => {
          const model = modelsById.get(c.model_id);
          const sess = c.session_id != null ? sessionsById.get(c.session_id) : undefined;
          const durMs = c.finished_at != null ? Math.max(0, c.finished_at - c.started_at) : null;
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
                  </div>
                  <div class="meta-inline muted">
                    <span class="truncate">{c.session_id != null ? (sess?.title || t("Untitled session")) : t("deleted")}</span>
                    {durMs != null && <span class="mono">{formatDuration(durMs)}</span>}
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
              {expanded && (
                <div class="call-detail small">
                  <div class="meta-inline">
                    <span><span class="muted">ID:</span> <span class="mono">{c.id}</span></span>
                    <span><span class="muted">{t("Started")}:</span> <span class="mono">{formatAbsTime(c.started_at)}</span></span>
                    {c.http_status != null && (
                      <span><span class="muted">HTTP:</span> <span class="mono">{c.http_status}</span></span>
                    )}
                    {c.upstream_response_id && (
                      <span><span class="muted">Upstream:</span> <span class="mono">{c.upstream_response_id}</span></span>
                    )}
                  </div>
                  <div class="meta-inline mono muted">
                    <span>{t("Uncached")} {c.input_uncached_tokens ?? 0}</span>
                    <span>{t("Cache read")} {c.cache_read_tokens ?? 0}</span>
                    <span>{t("Cache write")} {c.cache_write_tokens ?? 0}</span>
                    <span>{t("Output")} {c.output_tokens ?? 0}</span>
                  </div>
                </div>
              )}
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
