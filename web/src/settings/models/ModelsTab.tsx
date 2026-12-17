import type { TargetedSubmitEvent } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { errorMessage } from "../../shared/errors.ts";
import { formatTokens } from "../../shared/format.ts";
import { useI18n } from "../../shared/i18n.ts";
import { ModelImport } from "./ModelImport.tsx";
import type { ModelInfo, ProviderInfo, ProviderProtocol } from "../../shared/types.ts";
import { ActionMenu } from "../../ui/ui.tsx";
import type { ToastItem } from "../../ui/ui.tsx";
import * as modelsApi from "../../api/models.ts";

const protocols: Record<ProviderProtocol, { name: string; modalities: string[] }> = {
  "openai-responses": { name: "OpenAI Responses", modalities: ["text", "image", "audio", "video"] },
  "openai-chat": { name: "OpenAI Chat Completions", modalities: ["text", "image", "audio"] },
  "anthropic-messages": { name: "Anthropic Messages", modalities: ["text", "image"] },
};

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

function sameOrigin(a: string, b: string) {
  try { return new URL(a).origin === new URL(b).origin; } catch { return false; }
}

interface ProviderFormState {
  original?: ProviderInfo;
  name: string;
  protocol: ProviderProtocol;
  base_url: string;
  api_key: string;
  clearKey: boolean;
}

interface ModelFormState {
  instance: number;
  id: string | null;
  original?: ModelInfo;
  provider_id: string;
  model_key: string;
  context_window_tokens: number | string;
  max_output_tokens: number | string;
  input_modalities: string[];
  reasoning_efforts: string;
  cache_ttls: string[];
}

export function ModelsTab({
  providers,
  models,
  onRefresh,
  onToast,
  onEditingChange,
}: {
  providers: ProviderInfo[];
  models: ModelInfo[];
  onRefresh: () => Promise<void>;
  onToast?: ToastFn;
  onEditingChange?: (editing: boolean) => void;
}) {
  const { t } = useI18n();
  const [showArchived, setShowArchived] = useState(false);
  const [err, setErr] = useState("");
  const [provForm, setProvForm] = useState<ProviderFormState | null>(null);
  const [provSaving, setProvSaving] = useState(false);
  const [modelForm, setModelForm] = useState<ModelFormState | null>(null);
  const [modelSaving, setModelSaving] = useState(false);
  const [importView, setImportView] = useState<{ providerId: string; instance: number } | null>(null);
  const [importing, setImporting] = useState(false);
  const formSequence = useRef(0);
  const importSequence = useRef(0);
  const importBusy = useRef(false);
  const provSaveLock = useRef(false);
  const modelSaveLock = useRef(false);

  useEffect(() => {
    onEditingChange?.(Boolean(provForm || modelForm || importView));
    return () => onEditingChange?.(false);
  }, [provForm, modelForm, importView, onEditingChange]);

  const providersById = useMemo(() => new Map(providers.map((p) => [p.id, p])), [providers]);
  const visibleProviders = showArchived ? providers : providers.filter((p) => !p.archived_at);
  const visibleModels = showArchived ? models : models.filter((m) => !m.archived_at && !m.provider_archived_at);
  const modelProvider = modelForm && providersById.get(modelForm.provider_id);
  const importProvider = importView && providersById.get(importView.providerId);
  const openModelForm = (form: Omit<ModelFormState, "instance">) => {
    setErr("");
    setModelForm({ ...form, instance: ++formSequence.current });
  };
  const closeModelForm = () => {
    formSequence.current++;
    setModelForm(null);
  };

  const run = async (fn: () => Promise<void>) => {
    setErr("");
    try {
      await fn();
      await onRefresh();
    } catch (e) {
      setErr(errorMessage(e));
    }
  };

  const saveProvider = (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const f = provForm;
    if (!f || provSaveLock.current) return;
    const body: Parameters<typeof modelsApi.patchProvider>[1] = {};
    if (f.name !== f.original?.name) body.name = f.name;
    if (f.protocol !== f.original?.protocol) body.protocol = f.protocol;
    // Bind a replacement key to the endpoint shown in the form.
    if (f.base_url !== f.original?.base_url || f.api_key !== "") body.base_url = f.base_url;
    if (f.api_key !== "") body.api_key = f.api_key;
    else if (f.clearKey) body.api_key = null;
    provSaveLock.current = true;
    setProvSaving(true);
    void run(async () => {
      try {
        if (!f.original) await modelsApi.createProvider({ ...body, base_url: f.base_url, name: f.name });
        else if (Object.keys(body).length) await modelsApi.patchProvider(f.original.id, body);
        setProvForm(null);
        onToast?.(t("Provider saved"), "ok");
      } finally {
        provSaveLock.current = false;
        setProvSaving(false);
      }
    });
  };

  const saveModel = (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const f = modelForm;
    if (!f || modelSaveLock.current) return;
    const body = {
      provider_id: f.provider_id,
      model_key: f.model_key,
      context_window_tokens: f.context_window_tokens ? Number(f.context_window_tokens) : null,
      max_output_tokens: f.max_output_tokens ? Number(f.max_output_tokens) : null,
      input_modalities: f.input_modalities,
      reasoning_efforts: f.reasoning_efforts
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean),
      cache_ttls: modelProvider?.protocol === "anthropic-messages" ? f.cache_ttls : [],
    };
    const original = f.original && {
      provider_id: f.original.provider_id,
      model_key: f.original.model_key,
      context_window_tokens: f.original.context_window_tokens,
      max_output_tokens: f.original.max_output_tokens,
      input_modalities: f.original.input_modalities,
      reasoning_efforts: f.original.reasoning_efforts,
      cache_ttls: f.original.cache_ttls ?? [],
    };
    const patch = original && Object.fromEntries(Object.entries(body).filter(([key, value]) =>
      JSON.stringify(value) !== JSON.stringify(original[key as keyof typeof original]),
    ));
    if (f.id && patch && Object.keys(patch).length === 0) { closeModelForm(); return; }
    modelSaveLock.current = true;
    setModelSaving(true);
    void run(async () => {
      try {
        if (f.id) await modelsApi.patchModel(f.id, patch || body);
        else await modelsApi.createModel(body);
        if (formSequence.current === f.instance) closeModelForm();
        onToast?.(t("Model saved"), "ok");
      } finally {
        modelSaveLock.current = false;
        setModelSaving(false);
      }
    });
  };

  return (
    <div class="tab-stack">
      {err && <div class="err-inline" role="alert">{err}</div>}

      <section class="panel">
        <div class="panel-head">
          <h4>{t("Providers")}</h4>
          <div class="row gap-2">
            <label class="check-row">
              <input type="checkbox" checked={showArchived} onChange={(e) => setShowArchived(e.currentTarget.checked)} />
              {t("Show archived")}
            </label>
            <button
              type="button"
              class={visibleProviders.length === 0 ? "btn-primary btn-xs" : "btn-ghost btn-xs"}
              onClick={() => { setProvForm({ name: "", protocol: "openai-responses", base_url: "", api_key: "", clearKey: false }); }}
            >
              {t("+ Provider")}
            </button>
          </div>
        </div>
        {provForm && (
          <form class="form-box" onSubmit={saveProvider}>
            <div class="grid-2">
              <label class="field">
                <span>{t("Name")}</span>
                <input required value={provForm.name} onInput={(e) => setProvForm({ ...provForm, name: e.currentTarget.value })} />
              </label>
              <label class="field">
                <span>{t("Protocol")}</span>
                <select value={provForm.protocol} onChange={(e) => setProvForm({ ...provForm, protocol: e.currentTarget.value as ProviderProtocol })}>
                  {Object.entries(protocols).map(([value, { name }]) => <option key={value} value={value}>{name}</option>)}
                </select>
              </label>
              <label class="field">
                <span>{t("Base URL")}</span>
                {provForm.original && !sameOrigin(provForm.base_url, provForm.original.base_url) && (
                  <span class="small muted">{t("Changing the origin may require a new API key or an explicit clear.")}</span>
                )}
                <input required value={provForm.base_url} onInput={(e) => setProvForm({ ...provForm, base_url: e.currentTarget.value })} />
              </label>
              <label class="field">
                <span>{t("API Key")} {provForm.original ? t("(leave blank to keep)") : ""}</span>
                <input type="password" value={provForm.api_key} onInput={(e) => setProvForm({ ...provForm, api_key: e.currentTarget.value })} />
              </label>
            </div>
            {provForm.original && (
              <label class="check-row">
                <input type="checkbox" checked={provForm.clearKey} onChange={(e) => setProvForm({ ...provForm, clearKey: e.currentTarget.checked })} />
                {t("Clear stored key")}
              </label>
            )}
            <div class="sticky-form-actions">
              <button type="submit" class="btn-primary btn-xs" disabled={provSaving}>{provSaving ? t("Saving…") : t("Save")}</button>
              <button type="button" class="btn-ghost btn-xs" disabled={provSaving} onClick={() => setProvForm(null)}>{t("Cancel")}</button>
            </div>
          </form>
        )}
        <div class="item-list">
          {visibleProviders.length === 0 && (
            <div class="empty-hint small">{t("No providers configured yet.")}</div>
          )}
          {visibleProviders.map((p) => (
            <div key={p.id} class="list-row model-provider-row">
              <div style="min-width:0">
                <div class="row gap-1" style="flex-wrap:wrap">
                  <strong>{p.name}</strong>
                  {p.archived_at && <span class="pill">{t("archived")}</span>}
                </div>
                <div class="meta-inline muted small">
                  <span>{protocols[p.protocol].name}</span>
                  <span class="mono">{p.base_url}</span>
                  <span>{p.has_api_key ? t("key set") : t("no local key")}</span>
                </div>
              </div>
              <div class="model-provider-actions">
                {!p.archived_at && (
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    disabled={importing}
                    onClick={() => {
                      if (!importBusy.current) {
                        setImportView({ providerId: p.id, instance: ++importSequence.current });
                      }
                    }}
                  >
                    {t("Import models")}
                  </button>
                )}
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() => setProvForm({ original: p, name: p.name, protocol: p.protocol, base_url: p.base_url, api_key: "", clearKey: false })}
                >
                  {t("Edit")}
                </button>
                <ActionMenu
                  ariaLabel={t("More actions")}
                  items={[
                    p.archived_at
                      ? {
                          label: t("Restore"),
                          onClick: () => void run(() => modelsApi.restoreProvider(p.id).then(() => undefined)),
                        }
                      : {
                          label: t("Archive"),
                          danger: true,
                          onClick: () => void run(() => modelsApi.archiveProvider(p.id).then(() => undefined)),
                        },
                  ]}
                />
              </div>
            </div>
          ))}
        </div>
        {importView && importProvider && (
          <ModelImport
            key={importView.instance}
            provider={importProvider}
            models={models}
            onRefresh={onRefresh}
            onClose={() => setImportView(null)}
            onBusyChange={(busy) => { importBusy.current = busy; setImporting(busy); }}
          />
        )}
      </section>

      <section class="panel">
        <div class="panel-head">
          <h4>{t("Models")}</h4>
          <button
            type="button"
            class="btn-ghost btn-xs"
            disabled={visibleProviders.filter((p) => !p.archived_at).length === 0}
            onClick={() => {
              const firstProv = visibleProviders.find((p) => !p.archived_at);
              openModelForm({
                id: null,
                provider_id: firstProv?.id || "",
                model_key: "",
                context_window_tokens: "",
                max_output_tokens: "",
                input_modalities: ["text"],
                reasoning_efforts: "low, medium, high",
                cache_ttls: firstProv?.protocol === "anthropic-messages" ? ["5m", "1h"] : [],
              });
            }}
          >
            {t("+ Model")}
          </button>
        </div>
        {modelForm && (
          <form class="form-box" onSubmit={saveModel}>
            <div class="grid-2">
              <label class="field">
                <span>{t("Provider")}</span>
                <select value={modelForm.provider_id} onChange={(e) => { setModelForm({ ...modelForm, provider_id: e.currentTarget.value }); }}>
                  {visibleProviders.filter((p) => !p.archived_at).map((p) => (
                    <option key={p.id} value={p.id}>{p.name}</option>
                  ))}
                </select>
              </label>
              <label class="field">
                <span>{t("Model Key")}</span>
                <input required value={modelForm.model_key} onInput={(e) => setModelForm({ ...modelForm, model_key: e.currentTarget.value })} />
              </label>
              <label class="field">
                <span>{t("Context Window")}</span>
                <input type="number" min="1" placeholder={t("optional")} value={modelForm.context_window_tokens} onInput={(e) => setModelForm({ ...modelForm, context_window_tokens: e.currentTarget.value })} />
              </label>
              <label class="field">
                <span>{t("Max output tokens")}</span>
                <input type="number" min="1" step="1" placeholder={t("optional")} value={modelForm.max_output_tokens} onInput={(e) => setModelForm({ ...modelForm, max_output_tokens: e.currentTarget.value })} />
              </label>
              <label class="field">
                <span>{t("Efforts (comma-separated)")}</span>
                <input value={modelForm.reasoning_efforts} onInput={(e) => setModelForm({ ...modelForm, reasoning_efforts: e.currentTarget.value })} />
              </label>
            </div>
            <div class="row gap-2">
              {["text", "image", "audio", "video"].map((mod) => (
                <label key={mod} class="check-row">
                  <input
                    type="checkbox"
                    checked={modelForm.input_modalities.includes(mod)}
                    disabled={!!modelProvider && !protocols[modelProvider.protocol].modalities.includes(mod) && !modelForm.input_modalities.includes(mod)}
                    onChange={(e) => {
                      const next = e.currentTarget.checked
                        ? [...modelForm.input_modalities, mod]
                        : modelForm.input_modalities.filter((x) => x !== mod);
                      setModelForm({ ...modelForm, input_modalities: next });
                    }}
                  />
                  {mod}
                </label>
              ))}
            </div>
            {modelProvider?.protocol === "anthropic-messages" && (
              <div class="row gap-2">
                <span class="muted small">{t("Cache TTL")}:</span>
                {(["5m", "1h"] as const).map((ttl) => (
                  <label key={ttl} class="check-row">
                    <input
                      type="checkbox"
                      checked={modelForm.cache_ttls.includes(ttl)}
                      onChange={(e) => {
                        const next = e.currentTarget.checked
                          ? [...new Set([...modelForm.cache_ttls, ttl])]
                          : modelForm.cache_ttls.filter((x) => x !== ttl);
                        setModelForm({ ...modelForm, cache_ttls: next });
                      }}
                    />
                    {ttl}
                  </label>
                ))}
              </div>
            )}
            {err && <div class="err-inline" role="alert">{err}</div>}
            <div class="sticky-form-actions">
              <button type="submit" class="btn-primary btn-xs" disabled={modelSaving}>{t("Save")}</button>
              <button type="button" class="btn-ghost btn-xs" onClick={closeModelForm}>{t("Cancel")}</button>
            </div>
          </form>
        )}
        <div class="item-list">
          {visibleModels.length === 0 && (
            <div class="empty-hint small">{t("No models configured yet.")}</div>
          )}
          {visibleModels.map((m) => {
            const prov = providersById.get(m.provider_id);
            return (
              <div key={m.id} class="list-row">
                <div style="min-width:0">
                  <div class="row gap-1" style="flex-wrap:wrap">
                    <strong class="mono">{m.model_key}</strong>
                    {prov && <span class="pill">{prov.name}</span>}
                    {(m.archived_at || m.provider_archived_at) && <span class="pill">{t("archived")}</span>}
                  </div>
                  <div class="meta-inline muted small">
                    <span>{m.input_modalities.join(", ")}</span>
                    <span class="mono">{t("ctx")} {m.context_window_tokens ? formatTokens(m.context_window_tokens) : "—"}</span>
                    <span>{t("efforts")} [{m.reasoning_efforts.join(", ") || t("None")}]</span>
                    {(m.cache_ttls?.length ?? 0) > 0 && (
                      <span>{t("Cache TTL")} [{m.cache_ttls!.join(", ")}]</span>
                    )}
                  </div>
                </div>
                <div class="row gap-1" style="flex-shrink:0">
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    onClick={() =>
                      openModelForm({
                        id: m.id,
                        original: m,
                        provider_id: m.provider_id,
                        model_key: m.model_key,
                        context_window_tokens: m.context_window_tokens ?? "",
                        max_output_tokens: m.max_output_tokens ?? "",
                        input_modalities: m.input_modalities,
                        reasoning_efforts: m.reasoning_efforts.join(", "),
                        cache_ttls: m.cache_ttls ?? [],
                      })
                    }
                  >
                    {t("Edit")}
                  </button>
                  <ActionMenu
                    ariaLabel={t("More actions")}
                    items={[
                      m.archived_at
                        ? {
                            label: t("Restore"),
                            onClick: () => void run(() => modelsApi.restoreModel(m.id).then(() => undefined)),
                          }
                        : {
                            label: t("Archive"),
                            danger: true,
                            onClick: () => void run(() => modelsApi.archiveModel(m.id).then(() => undefined)),
                          },
                    ]}
                  />
                </div>
              </div>
            );
          })}
        </div>
      </section>
    </div>
  );
}
