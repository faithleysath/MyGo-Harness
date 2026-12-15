import type { TargetedSubmitEvent } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { errorMessage } from "../../shared/errors.ts";
import { formatTokens } from "../../shared/format.ts";
import { useI18n } from "../../shared/i18n.ts";
import { ModelImport } from "./ModelImport.tsx";
import { PricingEditor } from "./PricingEditor.tsx";
import {
  matchingPresets,
  modelMetadata,
  presetKey,
  protocols,
  providerPresets,
  uniqueBestPreset,
} from "./providerPresets.ts";
import type { PriceBook, ModelInfo, PresetCatalog, PresetProvider, ProviderInfo, ProviderProtocol } from "../../shared/types.ts";
import { ActionMenu, MenuSelect } from "../../ui/ui.tsx";
import type { MenuSelectOption, ToastItem } from "../../ui/ui.tsx";
import * as modelsApi from "../../api/models.ts";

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
  pricingRevision: number;
  id: string | null;
  original?: ModelInfo;
  provider_id: string;
  model_key: string;
  context_window_tokens: number | string;
  max_output_tokens: number | string;
  input_modalities: string[];
  reasoning_efforts: string;
  cache_ttls: string[];
  pricing: PriceBook | null;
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
  const [catalog, setCatalog] = useState<PresetCatalog | null>(null);
  const [catalogWarning, setCatalogWarning] = useState("");
  const [catalogLoading, setCatalogLoading] = useState(false);
  const [selectedPresetKey, setSelectedPresetKey] = useState("");
  const [presetKeyCleared, setPresetKeyCleared] = useState(false);
  const [matchNotice, setMatchNotice] = useState("");
  const [matchChoices, setMatchChoices] = useState<PresetProvider[]>([]);
  const [matchChoice, setMatchChoice] = useState("");
  const [matching, setMatching] = useState(false);
  const [modelSaving, setModelSaving] = useState(false);
  const [importView, setImportView] = useState<{ providerId: string; source: "remote" | "preset"; instance: number } | null>(null);
  const [importing, setImporting] = useState(false);
  const catalogCache = useRef<PresetCatalog | null>(null);
  const catalogRequest = useRef<Promise<PresetCatalog | null> | null>(null);
  const formSequence = useRef(0);
  const importSequence = useRef(0);
  const importBusy = useRef(false);
  const matchingLock = useRef(false);
  const provSaveLock = useRef(false);
  const modelSaveLock = useRef(false);
  const modelFormRef = useRef(modelForm);
  modelFormRef.current = modelForm;

  useEffect(() => {
    onEditingChange?.(Boolean(provForm || modelForm || importView));
    return () => onEditingChange?.(false);
  }, [provForm, modelForm, importView, onEditingChange]);

  const providersById = useMemo(() => new Map(providers.map((p) => [p.id, p])), [providers]);
  const visibleProviders = showArchived ? providers : providers.filter((p) => !p.archived_at);
  const visibleModels = showArchived ? models : models.filter((m) => !m.archived_at && !m.provider_archived_at);
  const modelProvider = modelForm && providersById.get(modelForm.provider_id);
  const importProvider = importView && providersById.get(importView.providerId);
  const presets = useMemo(() => providerPresets(catalog), [catalog]);
  const presetSelectOptions = useMemo<MenuSelectOption[]>(
    () => [
      { value: "__custom__", label: t("Custom provider"), sublabel: t("Enter endpoint details manually") },
      ...presets.map((preset) => ({
        value: presetKey(preset),
        label: preset.name,
        sublabel: `${protocols[preset.protocol].name} (${preset.id})`,
      })),
    ],
    [presets, t]
  );

  const loadPresets = (refresh = false): Promise<PresetCatalog | null> => {
    if (catalogRequest.current) return catalogRequest.current;
    if (!refresh && catalogCache.current) return Promise.resolve(catalogCache.current);
    setCatalogLoading(true);
    const request = modelsApi.catalogPresets(refresh)
      .then((data) => {
        catalogCache.current = data;
        setCatalog(data);
        setCatalogWarning(data.warning || "");
        return data;
      })
      .catch((error) => {
        setCatalogWarning(`${t("Catalog unavailable; built-in presets are available.")} ${errorMessage(error)}`);
        return null;
      })
      .finally(() => { catalogRequest.current = null; setCatalogLoading(false); });
    catalogRequest.current = request;
    return request;
  };

  const openModelForm = (form: Omit<ModelFormState, "instance" | "pricingRevision">) => {
    setMatchNotice("");
    setMatchChoices([]);
    setMatchChoice("");
    setErr("");
    setModelForm({ ...form, instance: ++formSequence.current, pricingRevision: 0 });
  };
  const closeModelForm = () => {
    formSequence.current++;
    setModelForm(null);
    setMatchNotice("");
  };

  const matchModel = async () => {
    const form = modelForm;
    const provider = form && providersById.get(form.provider_id);
    if (!form || !provider || matchingLock.current) return;
    if (!form.model_key.trim()) { setMatchNotice(t("Enter a model key first.")); return; }
    matchingLock.current = true;
    setMatching(true);
    setMatchNotice("");
    try {
      const data = await loadPresets();
      const current = modelFormRef.current;
      if (!current || current.instance !== form.instance || current.provider_id !== form.provider_id || current.model_key !== form.model_key) return;
      if (!data) { setMatchNotice(t("Could not load the models.dev catalog.")); return; }
      const choices = matchingPresets(provider, data.providers).map(({ preset }) => preset);
      const chosen = choices.find((preset) => presetKey(preset) === matchChoice) || uniqueBestPreset(provider, data.providers);
      if (!chosen && choices.length > 1) {
        setMatchChoices(choices);
        setMatchNotice(t("Several providers match. Select one before matching."));
        return;
      }
      const match = chosen?.models.find((model) => model.model_key === form.model_key);
      if (!match) { setMatchNotice(t("No matching model was found in models.dev.")); return; }
      const metadata = modelMetadata(match, provider.protocol);
      setModelForm((previous) => previous && previous.instance === form.instance && previous.provider_id === form.provider_id && previous.model_key === form.model_key ? {
        ...previous,
        context_window_tokens: metadata.context_window_tokens ?? previous.context_window_tokens,
        max_output_tokens: metadata.max_output_tokens ?? previous.max_output_tokens,
        input_modalities: metadata.input_modalities,
        reasoning_efforts: metadata.reasoning_efforts.join(", "),
        cache_ttls: metadata.cache_ttls,
        pricing: metadata.pricing ?? previous.pricing,
        pricingRevision: previous.pricingRevision + 1,
      } : previous);
      setMatchNotice(t("Model details filled from models.dev."));
    } finally {
      matchingLock.current = false;
      setMatching(false);
    }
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
      pricing: f.pricing,
    };
    const original = f.original && {
      provider_id: f.original.provider_id,
      model_key: f.original.model_key,
      context_window_tokens: f.original.context_window_tokens,
      max_output_tokens: f.original.max_output_tokens,
      input_modalities: f.original.input_modalities,
      reasoning_efforts: f.original.reasoning_efforts,
      cache_ttls: f.original.cache_ttls ?? [],
      pricing: f.original.pricing,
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
              onClick={() => { setSelectedPresetKey(""); setPresetKeyCleared(false); setProvForm({ name: "", protocol: "openai-responses", base_url: "", api_key: "", clearKey: false }); void loadPresets(); }}
            >
              {t("+ Provider")}
            </button>
          </div>
        </div>
        {provForm && (
          <form class="form-box" onSubmit={saveProvider}>
            {!provForm.original && (
              <div class="field">
                <span>{t("Provider preset")}</span>
                <MenuSelect
                  className="full-width-select"
                  value={selectedPresetKey}
                  options={presetSelectOptions}
                  placeholder={t("Choose a preset or enter details below")}
                  searchable
                  searchPlaceholder={t("Search provider presets…")}
                  emptyText={t("No matching presets")}
                  ariaLabel={t("Provider preset")}
                  onChange={(val) => {
                    setSelectedPresetKey(val);
                    if (val === "__custom__") {
                      setPresetKeyCleared(!!provForm.api_key);
                      setProvForm({ ...provForm, name: "", protocol: "openai-responses", base_url: "", api_key: "" });
                      return;
                    }
                    const preset = presets.find((p) => presetKey(p) === val);
                    if (preset) {
                      const cleared = !!provForm.api_key && !sameOrigin(provForm.base_url, preset.base_url);
                      setPresetKeyCleared(cleared);
                      setProvForm({ ...provForm, name: preset.name, protocol: preset.protocol, base_url: preset.base_url, api_key: cleared ? "" : provForm.api_key });
                    }
                  }}
                />
              </div>
            )}
            {!provForm.original && presetKeyCleared && <div class="model-import-warning" role="status">{t("API key cleared because the provider endpoint changed.")}</div>}
            {!provForm.original && catalogLoading && <div class="muted small" role="status">{t("Loading…")}</div>}
            {!provForm.original && catalogWarning && <div class="model-import-warning" role="status">{catalogWarning} <button type="button" class="link-btn" onClick={() => void loadPresets(true)}>{t("Try again")}</button></div>}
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
                <input required placeholder={protocols[provForm.protocol].baseUrl} value={provForm.base_url} onInput={(e) => setProvForm({ ...provForm, base_url: e.currentTarget.value })} />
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
                        setImportView({ providerId: p.id, source: "remote", instance: ++importSequence.current });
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
                    ...(!p.archived_at
                      ? [
                          {
                            label: t("Fetch Models"),
                            disabled: importing,
                            onClick: () => {
                              if (!importBusy.current) {
                                setImportView({ providerId: p.id, source: "remote", instance: ++importSequence.current });
                              }
                            },
                          },
                          {
                            label: t("Import from models.dev"),
                            disabled: importing,
                            onClick: () => {
                              if (!importBusy.current) {
                                setImportView({ providerId: p.id, source: "preset", instance: ++importSequence.current });
                              }
                            },
                          },
                        ]
                      : []),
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
            source={importView.source}
            models={models}
            loadPresets={loadPresets}
            onRefresh={onRefresh}
            onClose={() => setImportView(null)}
            onBusyChange={(busy) => { importBusy.current = busy; setImporting(busy); }}
            onChangeSource={(source) => {
              if (!importBusy.current) {
                setImportView({ providerId: importProvider.id, source, instance: ++importSequence.current });
              }
            }}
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
                pricing: null,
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
                <select value={modelForm.provider_id} onChange={(e) => { setMatchChoices([]); setMatchChoice(""); setMatchNotice(""); setModelForm({ ...modelForm, provider_id: e.currentTarget.value }); }}>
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
            <div class="row gap-1">
              <button type="button" class="btn-ghost btn-xs" disabled={matching} onClick={() => void matchModel()}>{matching ? t("Matching…") : t("Match from models.dev")}</button>
              {matchNotice && <span class="muted small" role="status">{matchNotice}</span>}
            </div>
            {matchChoices.length > 1 && <label class="field">
              <span>{t("Catalog provider")}</span>
              <select value={matchChoice} onChange={(event) => { setMatchChoice(event.currentTarget.value); setMatchNotice(""); }}>
                <option value="">{t("Select a matching provider")}</option>
                {matchChoices.map((preset) => <option key={presetKey(preset)} value={presetKey(preset)}>{preset.name} ({preset.id})</option>)}
              </select>
            </label>}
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
            <PricingEditor key={`${modelForm.instance}:${modelForm.pricingRevision}`} value={modelForm.pricing} onChange={(pricing) => setModelForm((previous) => previous && previous.instance === modelForm.instance ? { ...previous, pricing } : previous)} />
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
                    {m.pricing && <span class="pill pill-succeeded">{t("priced")}</span>}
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
                        pricing: m.pricing,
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
