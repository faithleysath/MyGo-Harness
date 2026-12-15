import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { ApiError } from "../../api/http.ts";
import { errorMessage } from "../../shared/errors.ts";
import { formatTokens } from "../../shared/format.ts";
import { useI18n } from "../../shared/i18n.ts";
import {
  activeModelKeys,
  deduplicateModels,
  existingModelKeys,
  modelMetadata,
  presetKey,
  uniqueBestPreset,
} from "./providerPresets.ts";
import type { ModelInfo, PresetCatalog, ProviderInfo, RemoteModel } from "../../shared/types.ts";
import * as modelsApi from "../../api/models.ts";

const PAGE_SIZE = 75;

export function ModelImport({ provider, source, models, loadPresets, onRefresh, onClose, onBusyChange, onChangeSource }: {
  provider: ProviderInfo;
  source: "remote" | "preset";
  models: ModelInfo[];
  loadPresets: () => Promise<PresetCatalog | null>;
  onRefresh: () => Promise<void>;
  onClose: () => void;
  onBusyChange: (busy: boolean) => void;
  onChangeSource?: (source: "remote" | "preset") => void;
}) {
  const { t } = useI18n();
  const [catalog, setCatalog] = useState<PresetCatalog | null>(null);
  const [remote, setRemote] = useState<RemoteModel[]>([]);
  const [preset, setPreset] = useState("");
  const [query, setQuery] = useState("");
  const [page, setPage] = useState(0);
  const [selected, setSelected] = useState<Set<string>>(new Set());
  const [completed, setCompleted] = useState<Set<string>>(new Set());
  const [errors, setErrors] = useState(new Map<string, string>());
  const [loadError, setLoadError] = useState("");
  const [refreshError, setRefreshError] = useState("");
  const [warning, setWarning] = useState("");
  const [loading, setLoading] = useState(true);
  const [importing, setImporting] = useState(false);
  const [summary, setSummary] = useState<{ imported: number; skipped: number; failed: number } | null>(null);
  const [reload, setReload] = useState(0);
  const lock = useRef(false);

  useEffect(() => {
    let current = true;
    const controller = new AbortController();
    setLoading(true);
    setLoadError("");
    setWarning("");
    const load = async () => {
      try {
        if (source === "remote") {
          const data = await modelsApi.remoteModels(provider.id, { signal: controller.signal });
          if (!current) return;
          setRemote(deduplicateModels(data.models));
          setWarning(data.warning || "");
        } else {
          const data = await loadPresets();
          if (!current) return;
          if (!data) {
            setLoadError(t("Could not load the models.dev catalog."));
            return;
          }
          setCatalog(data);
          setWarning(data.warning || "");
          const matching = uniqueBestPreset(provider, data.providers);
          setPreset(matching?.models.length ? presetKey(matching) : "");
        }
      } catch (error) {
        if (current) setLoadError(errorMessage(error));
      } finally {
        if (current) setLoading(false);
      }
    };
    void load();
    return () => { current = false; controller.abort(); };
  }, [provider.id, source, reload]);

  const presetOptions = useMemo(
    () => catalog?.providers.filter((p) => p.protocol === provider.protocol && p.models.length > 0) ?? [],
    [catalog, provider.protocol],
  );
  const candidates = useMemo(() => {
    if (source === "remote") return remote;
    const chosen = presetOptions.find((p) => presetKey(p) === preset);
    return deduplicateModels((chosen?.models ?? []).map((model) => ({ ...model, exists: false, matched: true })));
  }, [source, remote, presetOptions, preset]);
  const existing = useMemo(() => existingModelKeys(models, provider.id), [models, provider.id]);
  const unavailable = (model: RemoteModel) => model.exists || existing.has(model.model_key) || completed.has(model.model_key);
  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return candidates.filter((model) => !needle || `${model.model_key} ${model.name}`.toLowerCase().includes(needle));
  }, [candidates, query]);
  const pageCount = Math.max(1, Math.ceil(visible.length / PAGE_SIZE));
  const currentPage = Math.min(page, pageCount - 1);
  const pageModels = visible.slice(currentPage * PAGE_SIZE, (currentPage + 1) * PAGE_SIZE);
  const selectedModels = candidates.filter((model) => selected.has(model.model_key) && !unavailable(model));

  const importSelected = async () => {
    if (lock.current || selectedModels.length === 0) return;
    lock.current = true;
    onBusyChange(true);
    setImporting(true);
    setErrors(new Map());
    setRefreshError("");
    setSummary(null);
    const succeeded = new Set<string>();
    const conflicts = new Map<string, string>();
    const failures = new Map<string, string>();
    let next = 0;
    const worker = async () => {
      while (next < selectedModels.length) {
        const model = selectedModels[next++];
        try {
          await modelsApi.createModel({ provider_id: provider.id, model_key: model.model_key, ...modelMetadata(model, provider.protocol) });
          succeeded.add(model.model_key);
        } catch (error) {
          if (error instanceof ApiError && error.status === 409) conflicts.set(model.model_key, errorMessage(error));
          else failures.set(model.model_key, errorMessage(error));
        }
      }
    };
    let skipped = new Set<string>();
    try {
      await Promise.all(Array.from({ length: Math.min(4, selectedModels.length) }, worker));
      if (conflicts.size) {
        try {
          const latest = await modelsApi.listModels(true);
          const latestKeys = activeModelKeys(latest, provider.id);
          skipped = new Set([...conflicts.keys()].filter((key) => latestKeys.has(key)));
        } catch {
          // A conflict is only a duplicate if the current catalog confirms it.
        }
        for (const [key, message] of conflicts) if (!skipped.has(key)) failures.set(key, message);
      }
      setCompleted((old) => new Set([...old, ...succeeded, ...skipped]));
      setSelected(new Set(failures.keys()));
      setErrors(failures);
      setSummary({ imported: succeeded.size, skipped: skipped.size, failed: failures.size });
      if (succeeded.size || skipped.size) {
        try { await onRefresh(); } catch (error) { setRefreshError(errorMessage(error)); }
      }
    } finally {
      lock.current = false;
      onBusyChange(false);
      setImporting(false);
    }
  };

  return (
    <div class="form-box model-import" aria-busy={loading || importing}>
      <div class="model-import-heading">
        <div class="row gap-1" style="min-width:0;flex-wrap:wrap">
          <strong>{t("Import models")}</strong>
          <span class="pill">{provider.name}</span>
        </div>
        <div class="row gap-1">
          {onChangeSource && (
            <div class="segmented">
              <button
                type="button"
                class={`seg-btn ${source === "remote" ? "active" : ""}`}
                disabled={importing}
                onClick={() => source !== "remote" && onChangeSource("remote")}
              >
                {t("Remote API")}
              </button>
              <button
                type="button"
                class={`seg-btn ${source === "preset" ? "active" : ""}`}
                disabled={importing}
                onClick={() => source !== "preset" && onChangeSource("preset")}
              >
                {t("models.dev")}
              </button>
            </div>
          )}
          <button type="button" class="btn-ghost btn-xs" disabled={importing} onClick={onClose}>{t("Close")}</button>
        </div>
      </div>
      {loading && <div class="muted small" role="status">{t("Loading…")}</div>}
      {warning && <div class="model-import-warning" role="status">{t("Catalog warning:")} {warning}</div>}
      {loadError && <div class="err-inline" role="alert">{loadError} <button type="button" class="link-btn" onClick={() => setReload((n) => n + 1)}>{t("Try again")}</button></div>}
      {!loading && !loadError && source === "preset" && (
        <label class="field">
          <span>{t("Catalog provider")}</span>
          <select value={preset} disabled={importing} onChange={(event) => { setPreset(event.currentTarget.value); setPage(0); setSelected(new Set()); setErrors(new Map()); setSummary(null); }}>
            <option value="">{t("Select a matching provider")}</option>
            {presetOptions.map((p) => <option key={presetKey(p)} value={presetKey(p)}>{p.name} ({p.id})</option>)}
          </select>
          {!preset && <span>{t("No provider matched automatically. Choose one with the same protocol.")}</span>}
        </label>
      )}
      {!loading && !loadError && (source === "remote" || preset) && (
        <>
          <label class="field">
            <span>{t("Search models")}</span>
            <input type="search" value={query} onInput={(event) => { setQuery(event.currentTarget.value); setPage(0); }} placeholder={t("Model name or key…")} />
          </label>
          <div class="model-import-actions">
            <button type="button" class="btn-ghost btn-xs" disabled={importing || !pageModels.some((m) => !unavailable(m))} onClick={() => setSelected((old) => new Set([...old, ...pageModels.filter((m) => !unavailable(m)).map((m) => m.model_key)]))}>{t("Select visible")}</button>
            <button type="button" class="btn-ghost btn-xs" disabled={importing || !selected.size} onClick={() => setSelected(new Set())}>{t("Clear selection")}</button>
            <span class="muted small">{selectedModels.length} {t("selected")}</span>
          </div>
          <div class="model-import-list">
            {visible.length === 0 && <div class="empty-hint small">{t("No matching models.")}</div>}
            {pageModels.map((model) => {
              const exists = unavailable(model);
              const error = errors.get(model.model_key);
              const rates = model.pricing?.versions[0]?.default_tiers[0]?.rates;
              return (
                <div class="model-import-item" key={model.model_key}>
                  <label class="model-import-choice">
                    <input type="checkbox" disabled={exists || importing} checked={!exists && selected.has(model.model_key)} onChange={(event) => {
                      const checked = event.currentTarget.checked;
                      setSelected((old) => {
                        const next = new Set(old);
                        if (checked) next.add(model.model_key); else next.delete(model.model_key);
                        return next;
                      });
                    }} />
                    <span class="model-import-description">
                      <strong class="mono">{model.model_key}</strong>
                      {model.name && model.name !== model.model_key && <span>{model.name}</span>}
                      <span class="meta-inline muted small">
                        <span>{t("Context Window")}: {model.context_window_tokens == null ? "—" : formatTokens(model.context_window_tokens)}</span>
                        <span>{t("Max output tokens")}: {model.max_output_tokens == null ? "—" : formatTokens(model.max_output_tokens)}</span>
                      </span>
                      <span class="meta-inline muted small">
                        <span>{t("Price / 1M tokens")}:</span>
                        {rates ? (
                          <>
                            <span class="mono">{t("Input")} {rates.input == null ? "—" : "$" + rates.input}</span>
                            <span class="mono">{t("Output")} {rates.output == null ? "—" : "$" + rates.output}</span>
                          </>
                        ) : (
                          <span>—</span>
                        )}
                      </span>
                    </span>
                    {exists ? <span class="pill">{t("Already added")}</span> : source === "remote" && model.matched ? <span class="pill pill-succeeded">{t("Matched")}</span> : null}
                  </label>
                  {error && <div class="err-inline" role="alert">{error}</div>}
                </div>
              );
            })}
          </div>
          {pageCount > 1 && <div class="model-import-actions">
            <button type="button" class="btn-ghost btn-xs" disabled={currentPage === 0} onClick={() => setPage(currentPage - 1)}>{t("Previous")}</button>
            <span class="meta-inline muted small">
              <span class="mono">{currentPage + 1} / {pageCount}</span>
              <span>{visible.length} {t("models")}</span>
            </span>
            <button type="button" class="btn-ghost btn-xs" disabled={currentPage + 1 >= pageCount} onClick={() => setPage(currentPage + 1)}>{t("Next")}</button>
          </div>}
          {summary && (
            <div class="meta-inline small" role="status">
              <span>{t("Imported")}: <strong class="mono">{summary.imported}</strong></span>
              <span>{t("Skipped")}: <strong class="mono">{summary.skipped}</strong></span>
              <span>{t("Failed")}: <strong class="mono">{summary.failed}</strong></span>
            </div>
          )}
          {refreshError && <div class="err-inline" role="alert">{t("Could not refresh the model list:")} {refreshError}</div>}
          <div class="row gap-1">
            <button type="button" class="btn-primary btn-xs" disabled={importing || !selectedModels.length} onClick={() => void importSelected()}>{importing ? t("Importing…") : `${t("Import selected")} (${selectedModels.length})`}</button>
          </div>
        </>
      )}
    </div>
  );
}
