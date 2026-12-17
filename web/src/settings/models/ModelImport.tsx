import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { ApiError } from "../../api/http.ts";
import { errorMessage } from "../../shared/errors.ts";
import { useI18n } from "../../shared/i18n.ts";
import type { ModelInfo, ProviderInfo, RemoteModel } from "../../shared/types.ts";
import * as modelsApi from "../../api/models.ts";

function existingModelKeys(models: ModelInfo[], providerId: string): Set<string> {
  return new Set(models.filter((model) => model.provider_id === providerId).map((model) => model.model_key));
}

function activeModelKeys(models: ModelInfo[], providerId: string): Set<string> {
  return new Set(models.filter((model) => model.provider_id === providerId && !model.archived_at).map((model) => model.model_key));
}

const PAGE_SIZE = 75;

export function ModelImport({ provider, models, onRefresh, onClose, onBusyChange }: {
  provider: ProviderInfo;
  models: ModelInfo[];
  onRefresh: () => Promise<void>;
  onClose: () => void;
  onBusyChange: (busy: boolean) => void;
}) {
  const { t } = useI18n();
  const [candidates, setRemote] = useState<RemoteModel[]>([]);
  const [query, setQuery] = useState("");
  const [page, setPage] = useState(0);
  const [selected, setSelected] = useState<Set<string>>(new Set());
  const [completed, setCompleted] = useState<Set<string>>(new Set());
  const [errors, setErrors] = useState(new Map<string, string>());
  const [loadError, setLoadError] = useState("");
  const [refreshError, setRefreshError] = useState("");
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
    const load = async () => {
      try {
        const data = await modelsApi.remoteModels(provider.id, { signal: controller.signal });
        if (!current) return;
        setRemote(data.models);
      } catch (error) {
        if (current) setLoadError(errorMessage(error));
      } finally {
        if (current) setLoading(false);
      }
    };
    void load();
    return () => { current = false; controller.abort(); };
  }, [provider.id, reload]);

  const existing = useMemo(() => existingModelKeys(models, provider.id), [models, provider.id]);
  const unavailable = (model: RemoteModel) => model.exists || existing.has(model.model_key) || completed.has(model.model_key);
  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return candidates.filter((model) => !needle || model.model_key.toLowerCase().includes(needle));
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
          await modelsApi.createModel({ provider_id: provider.id, model_key: model.model_key, input_modalities: ["text"] });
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
          <button type="button" class="btn-ghost btn-xs" disabled={importing} onClick={onClose}>{t("Close")}</button>
        </div>
      </div>
      {loading && <div class="muted small" role="status">{t("Loading…")}</div>}
      {loadError && <div class="err-inline" role="alert">{loadError} <button type="button" class="link-btn" onClick={() => setReload((n) => n + 1)}>{t("Try again")}</button></div>}
      {!loading && !loadError && (
        <>
          <label class="field">
            <span>{t("Search models")}</span>
            <input type="search" value={query} onInput={(event) => { setQuery(event.currentTarget.value); setPage(0); }} placeholder={t("Model key…")} />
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
                    </span>
                    {exists ? <span class="pill">{t("Already added")}</span> : null}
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
