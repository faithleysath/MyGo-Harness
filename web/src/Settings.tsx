import type { TargetedSubmitEvent } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { ApiError, apiFetch, errorMessage, formatAbsTime, formatCost, formatDuration, formatTokens, totalInputTokens } from "./api.ts";
import { formatRelTimeLoc, statusText, useI18n } from "./i18n.ts";
import type { LocalePref } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { ModelImport } from "./ModelImport.tsx";
import { PricingEditor } from "./PricingEditor.tsx";
import type { PriceBook } from "./PricingEditor.tsx";
import { matchingPresets, modelMetadata, presetKey, protocols, providerPresets, uniqueBestPreset } from "./providerPresets.ts";
import { buildMcpPayload, createMcpForm } from "./state.ts";
import { CopyBtn } from "./Timeline.tsx";
import type {
  CallsSummary,
  ClusterStatus,
  ClusterSyncSummary,
  LlmCallInfo,
  McpFormState,
  McpOAuthAction,
  McpOAuthLoginInfo,
  McpOAuthStatusResponse,
  McpProbeResult,
  McpSecretAction,
  McpServerInfo,
  McpToolPolicy,
  McpTransport,
  ModelInfo,
  PresetCatalog,
  PresetProvider,
  ProviderInfo,
  ProviderProtocol,
  SessionInfo,
  ThemePref,
} from "./types.ts";
import { ActionMenu, InlineConfirm, MenuSelect } from "./ui.tsx";
import type { MenuSelectOption, ToastItem } from "./ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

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
  pricing: PriceBook | null;
}

function ModelsTab({
  providers,
  models,
  onRefresh,
  onToast,
}: {
  providers: ProviderInfo[];
  models: ModelInfo[];
  onRefresh: () => Promise<void>;
  onToast?: ToastFn;
}) {
  const { t } = useI18n();
  const [showArchived, setShowArchived] = useState(false);
  const [err, setErr] = useState("");
  const [provForm, setProvForm] = useState<ProviderFormState | null>(null);
  const [modelForm, setModelForm] = useState<ModelFormState | null>(null);
  const [catalog, setCatalog] = useState<PresetCatalog | null>(null);
  const [catalogWarning, setCatalogWarning] = useState("");
  const [catalogLoading, setCatalogLoading] = useState(false);
  const [presetQuery, setPresetQuery] = useState("");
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
  const modelSaveLock = useRef(false);
  const modelFormRef = useRef(modelForm);
  modelFormRef.current = modelForm;

  const providersById = useMemo(() => new Map(providers.map((p) => [p.id, p])), [providers]);
  const visibleProviders = showArchived ? providers : providers.filter((p) => !p.archived_at);
  const visibleModels = showArchived ? models : models.filter((m) => !m.archived_at && !m.provider_archived_at);
  const modelProvider = modelForm && providersById.get(modelForm.provider_id);
  const importProvider = importView && providersById.get(importView.providerId);
  const presets = useMemo(() => providerPresets(catalog), [catalog]);
  const filteredPresets = useMemo(() => {
    const query = presetQuery.trim().toLowerCase();
    return presets.filter((p) => !query || `${p.name} ${p.id} ${p.base_url} ${p.protocol}`.toLowerCase().includes(query));
  }, [presets, presetQuery]);

  const loadPresets = (refresh = false): Promise<PresetCatalog | null> => {
    if (catalogRequest.current) return catalogRequest.current;
    if (!refresh && catalogCache.current) return Promise.resolve(catalogCache.current);
    setCatalogLoading(true);
    const request = apiFetch<PresetCatalog>(`/catalog/presets${refresh ? "?refresh=1" : ""}`)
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
    if (!f) return;
    const body: Record<string, unknown> = {};
    if (f.name !== f.original?.name) body.name = f.name;
    if (f.protocol !== f.original?.protocol) body.protocol = f.protocol;
    // Bind a replacement key to the endpoint shown in the form.
    if (f.base_url !== f.original?.base_url || f.api_key !== "") body.base_url = f.base_url;
    if (f.api_key !== "") body.api_key = f.api_key;
    else if (f.clearKey) body.api_key = null;
    void run(async () => {
      if (!f.original) await apiFetch("/providers", { method: "POST", body });
      else if (Object.keys(body).length) await apiFetch(`/providers/${f.original.id}`, { method: "PATCH", body });
      setProvForm(null);
      onToast?.(t("Provider saved"), "ok");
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
      pricing: f.pricing,
    };
    const original = f.original && {
      provider_id: f.original.provider_id,
      model_key: f.original.model_key,
      context_window_tokens: f.original.context_window_tokens,
      max_output_tokens: f.original.max_output_tokens,
      input_modalities: f.original.input_modalities,
      reasoning_efforts: f.original.reasoning_efforts,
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
        if (f.id) await apiFetch(`/models/${f.id}`, { method: "PATCH", body: patch || body });
        else await apiFetch("/models", { method: "POST", body });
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
      {err && <div class="err-inline">{err}</div>}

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
              onClick={() => { setPresetQuery(""); setPresetKeyCleared(false); setProvForm({ name: "", protocol: "openai-responses", base_url: "", api_key: "", clearKey: false }); void loadPresets(); }}
            >
              {t("+ Provider")}
            </button>
          </div>
        </div>
        {provForm && (
          <form class="form-box" onSubmit={saveProvider}>
            {!provForm.original && (
              <div class="grid-2">
                <label class="field">
                  <span>{t("Search providers")}</span>
                  <input type="search" value={presetQuery} onInput={(event) => setPresetQuery(event.currentTarget.value)} placeholder={t("Provider name or ID…")} />
                </label>
                <label class="field">
                  <span>{t("Provider preset")}</span>
                  <select value="" onChange={(event) => {
                    if (event.currentTarget.value === "__custom__") {
                      setPresetKeyCleared(!!provForm.api_key);
                      setProvForm({ ...provForm, name: "", protocol: "openai-responses", base_url: "", api_key: "" });
                      return;
                    }
                    const preset = presets.find((p) => presetKey(p) === event.currentTarget.value);
                    if (preset) {
                      let sameOrigin = false;
                      try { sameOrigin = new URL(provForm.base_url).origin === new URL(preset.base_url).origin; } catch {}
                      const cleared = !!provForm.api_key && !sameOrigin;
                      setPresetKeyCleared(cleared);
                      setProvForm({ ...provForm, name: preset.name, protocol: preset.protocol, base_url: preset.base_url, api_key: cleared ? "" : provForm.api_key });
                    }
                  }}>
                    <option value="">{t("Choose a preset or enter details below")}</option>
                    <option value="__custom__">{t("Custom provider")}</option>
                    {filteredPresets.map((preset) => <option key={presetKey(preset)} value={presetKey(preset)}>{preset.name} · {protocols[preset.protocol].name}</option>)}
                  </select>
                </label>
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
              <button type="submit" class="btn-primary btn-xs">{t("Save")}</button>
              <button type="button" class="btn-ghost btn-xs" onClick={() => setProvForm(null)}>{t("Cancel")}</button>
            </div>
          </form>
        )}
        <div class="item-list">
          {visibleProviders.length === 0 && (
            <div class="empty-hint small">{t("No providers configured yet.")}</div>
          )}
          {visibleProviders.map((p) => (
            <div key={p.id} class="list-row model-provider-row">
              <div>
                <strong>{p.name}</strong>{" "}
                {p.archived_at && <span class="pill">{t("archived")}</span>}
                <div class="muted small">{protocols[p.protocol].name} · {p.base_url} · {p.has_api_key ? t("key set") : t("no key")}</div>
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
                          onClick: () => void run(() => apiFetch(`/providers/${p.id}/restore`, { method: "POST" }).then(() => undefined)),
                        }
                      : {
                          label: t("Archive"),
                          danger: true,
                          onClick: () => void run(() => apiFetch(`/providers/${p.id}`, { method: "DELETE" }).then(() => undefined)),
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
            onClick={() =>
              openModelForm({
                id: null,
                provider_id: visibleProviders.find((p) => !p.archived_at)?.id || "",
                model_key: "",
                context_window_tokens: "",
                max_output_tokens: "",
                input_modalities: ["text"],
                reasoning_efforts: "low, medium, high",
                pricing: null,
              })
            }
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
            <PricingEditor key={`${modelForm.instance}:${modelForm.pricingRevision}`} value={modelForm.pricing} onChange={(pricing) => setModelForm((previous) => previous && previous.instance === modelForm.instance ? { ...previous, pricing } : previous)} />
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
                  <div class="muted small">
                    {m.input_modalities.join(", ")} · {t("ctx")} {m.context_window_tokens ? formatTokens(m.context_window_tokens) : "—"} · {t("efforts")} [{m.reasoning_efforts.join(", ") || t("None")}]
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
                            onClick: () => void run(() => apiFetch(`/models/${m.id}/restore`, { method: "POST" }).then(() => undefined)),
                          }
                        : {
                            label: t("Archive"),
                            danger: true,
                            onClick: () => void run(() => apiFetch(`/models/${m.id}`, { method: "DELETE" }).then(() => undefined)),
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

function McpTab({ refreshNonce, onToast }: { refreshNonce: number; onToast?: ToastFn }) {
  const { t } = useI18n();
  const [servers, setServers] = useState<McpServerInfo[]>([]);
  const [oauth, setOauth] = useState<Record<string, string>>({});
  const [probe, setProbe] = useState<Record<string, McpProbeResult>>({});
  const [busyTestId, setBusyTestId] = useState<string | null>(null);
  const [confirmDelId, setConfirmDelId] = useState<string | null>(null);
  const [loginInfo, setLoginInfo] = useState<Record<string, McpOAuthLoginInfo | null>>({});
  const [callbackUrl, setCallbackUrl] = useState<Record<string, string>>({});
  const [form, setForm] = useState<McpFormState | null>(null);
  const [err, setErr] = useState("");

  const load = async () => {
    const list = await apiFetch<McpServerInfo[]>("/mcp/servers");
    setServers(list);
    const entries = await Promise.all(
      list
        .filter((s) => s.has_oauth)
        .map(async (s) => {
          const info = await apiFetch<McpOAuthStatusResponse>(`/mcp/servers/${s.id}/oauth`);
          return [s.id, info.status] as const;
        })
    );
    setOauth(Object.fromEntries(entries));
  };

  useEffect(() => {
    load().catch((e) => setErr(errorMessage(e)));
  }, [refreshNonce]);

  const run = async (fn: () => Promise<void>) => {
    setErr("");
    try {
      await fn();
      await load();
    } catch (e) {
      setErr(errorMessage(e));
    }
  };

  const save = (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!form) return;
    let body: Record<string, unknown>;
    try {
      body = buildMcpPayload(form);
    } catch (ex) {
      setErr(errorMessage(ex));
      return;
    }
    if (form.id && Object.keys(body).length === 0) {
      setForm(null);
      return;
    }
    const targetId = form.id;
    void run(async () => {
      if (targetId) await apiFetch(`/mcp/servers/${targetId}`, { method: "PATCH", body });
      else await apiFetch("/mcp/servers", { method: "POST", body });
      setForm(null);
      onToast?.(t("MCP server saved"), "ok");
    });
  };

  const editingSameTransport = Boolean(form?.id && form.transport === form.orig?.transport);

  const addAllowedTool = () => {
    if (!form) return;
    const name = form.newAllowedTool.trim();
    if (!name) return;
    setForm({
      ...form,
      allowedTools: form.allowedTools.includes(name) ? form.allowedTools : [...form.allowedTools, name],
      newAllowedTool: "",
    });
  };

  const removeAllowedTool = (name: string) => {
    if (!form) return;
    setForm({
      ...form,
      allowedTools: form.allowedTools.filter((x) => x !== name),
    });
  };

  return (
    <div class="tab-stack">
      {err && <div class="err-inline">{err}</div>}
      <div class="panel-head">
        <h4>{t("MCP Servers")}</h4>
        <button
          type="button"
          class={servers.length === 0 ? "btn-primary btn-xs" : "btn-ghost btn-xs"}
          onClick={() => setForm(createMcpForm())}
        >
          {t("+ Server")}
        </button>
      </div>

      {form && (
        <form class="form-box" onSubmit={save}>
          <div class="grid-2">
            <label class="field">
              <span>{t("Name")} {form.id ? t("(immutable)") : ""}</span>
              <input required disabled={Boolean(form.id)} value={form.name} onInput={(e) => setForm({ ...form, name: e.currentTarget.value })} />
            </label>
            <label class="field">
              <span>{t("Transport")}</span>
              <select
                value={form.transport}
                onChange={(e) => {
                  const next = e.currentTarget.value as McpTransport;
                  setForm({
                    ...form,
                    transport: next,
                    argsAction: form.id && next === form.orig?.transport ? "keep" : "replace",
                  });
                }}
              >
                <option value="streamable-http">streamable-http</option>
                <option value="stdio">stdio</option>
              </select>
            </label>
            <label class="field">
              <span>{t("Description")}</span>
              <input value={form.description} onInput={(e) => setForm({ ...form, description: e.currentTarget.value })} />
            </label>
            <label class="field">
              <span>{t("Timeout (ms)")}</span>
              <input type="number" min="1" value={form.timeout_ms} onInput={(e) => setForm({ ...form, timeout_ms: e.currentTarget.value })} />
            </label>
          </div>

          {form.transport === "streamable-http" ? (
            <>
              {editingSameTransport && form.orig?.has_url_query && !form.replaceUrl ? (
                <div class="field">
                  <span>{t("URL (query parameters hidden)")}</span>
                  <div class="row gap-2">
                    <span class="mono small truncate">{form.orig.url}?…</span>
                    <label class="check-row">
                      <input type="checkbox" checked={form.replaceUrl} onChange={(e) => setForm({ ...form, replaceUrl: e.currentTarget.checked })} />
                      {t("Replace URL")}
                    </label>
                  </div>
                </div>
              ) : (
                <label class="field">
                  <span>{t("URL")}</span>
                  <div class="row gap-2">
                    <input required value={form.url} onInput={(e) => setForm({ ...form, url: e.currentTarget.value })} style="flex:1" />
                    {editingSameTransport && form.orig?.has_url_query && (
                      <label class="check-row">
                        <input
                          type="checkbox"
                          checked={form.replaceUrl}
                          onChange={(e) =>
                            setForm({
                              ...form,
                              replaceUrl: e.currentTarget.checked,
                              url: form.orig?.url || "",
                            })
                          }
                        />
                        {t("Replace URL")}
                      </label>
                    )}
                  </div>
                </label>
              )}

              {form.id ? (
                <div class="grid-2">
                  <label class="field">
                    <span>{t("Headers")}</span>
                    <select value={form.headersAction} onChange={(e) => setForm({ ...form, headersAction: e.currentTarget.value as McpSecretAction })}>
                      <option value="keep">{form.orig?.has_headers ? t("Keep existing headers") : t("None (unchanged)")}</option>
                      <option value="replace">{t("Replace headers (JSON)")}</option>
                      <option value="clear">{t("Clear headers")}</option>
                    </select>
                  </label>
                  <label class="field">
                    <span>{t("OAuth 2.1")}</span>
                    <select value={form.oauthAction} onChange={(e) => setForm({ ...form, oauthAction: e.currentTarget.value as McpOAuthAction })}>
                      <option value="keep">{form.orig?.has_oauth ? t("Keep existing OAuth config") : t("Disabled (unchanged)")}</option>
                      <option value="replace">{t("Replace / enable OAuth config")}</option>
                      {form.orig?.has_oauth && <option value="disable">{t("Disable OAuth")}</option>}
                    </select>
                  </label>
                </div>
              ) : (
                <label class="check-row">
                  <input
                    type="checkbox"
                    checked={form.oauthAction === "replace"}
                    onChange={(e) => setForm({ ...form, oauthAction: e.currentTarget.checked ? "replace" : "keep" })}
                  />
                  {t("Enable OAuth 2.1")}
                </label>
              )}

              {(!form.id || form.headersAction === "replace") && (
                <label class="field">
                  <span>{t("Headers JSON")} {form.id ? "" : `(${t("optional")})`}</span>
                  <textarea rows={2} placeholder='{"Authorization":"Bearer ..."}' value={form.headersJson} onInput={(e) => setForm({ ...form, headersJson: e.currentTarget.value })} />
                </label>
              )}
              {form.oauthAction === "replace" && (
                <label class="field">
                  <span>{t("OAuth Config JSON (optional)")}</span>
                  <textarea rows={2} placeholder="{}" value={form.oauthJson} onInput={(e) => setForm({ ...form, oauthJson: e.currentTarget.value })} />
                </label>
              )}
            </>
          ) : (
            <>
              <div class="grid-2">
                <label class="field">
                  <span>{t("Command")}</span>
                  <input required value={form.command} onInput={(e) => setForm({ ...form, command: e.currentTarget.value })} />
                </label>
                <label class="field">
                  <span>{t("Working Dir (optional)")}</span>
                  <input value={form.cwd} onInput={(e) => setForm({ ...form, cwd: e.currentTarget.value })} />
                </label>
              </div>
              {form.id ? (
                <div class="grid-2">
                  <label class="field">
                    <span>{t("Args")}</span>
                    <select value={form.argsAction} onChange={(e) => setForm({ ...form, argsAction: e.currentTarget.value as McpSecretAction })}>
                      <option value="keep">{t("Keep existing")} ({form.orig?.arg_count || 0})</option>
                      <option value="replace">{t("Replace args")}</option>
                      <option value="clear">{t("Clear args")}</option>
                    </select>
                  </label>
                  <label class="field">
                    <span>{t("Env")}</span>
                    <select value={form.envAction} onChange={(e) => setForm({ ...form, envAction: e.currentTarget.value as McpSecretAction })}>
                      <option value="keep">{form.orig?.has_env ? t("Keep existing env") : t("None (unchanged)")}</option>
                      <option value="replace">{t("Replace env (JSON)")}</option>
                      <option value="clear">{t("Clear env")}</option>
                    </select>
                  </label>
                </div>
              ) : null}
              {(!form.id || form.argsAction === "replace") && (
                <label class="field">
                  <span>{t("Args (one per line)")}</span>
                  <textarea rows={2} value={form.argsText} onInput={(e) => setForm({ ...form, argsText: e.currentTarget.value })} />
                </label>
              )}
              {(!form.id || form.envAction === "replace") && (
                <label class="field">
                  <span>{t("Env JSON")} {form.id ? "" : `(${t("optional")})`}</span>
                  <textarea rows={2} value={form.envJson} onInput={(e) => setForm({ ...form, envJson: e.currentTarget.value })} />
                </label>
              )}
            </>
          )}

          <label class="field">
            <span>{t("Tool Policy")}</span>
            <select value={form.toolPolicy} onChange={(e) => setForm({ ...form, toolPolicy: e.currentTarget.value as McpToolPolicy })}>
              <option value="all">{t("Allow all tools")}</option>
              <option value="none">{t("Deny all tools")}</option>
              <option value="allowlist">{t("Allow listed tools only")}</option>
            </select>
          </label>
          {form.toolPolicy === "allowlist" && (
            <div class="field">
              <span>{t("Allowed Tools (exact names)")}</span>
              {form.allowedTools.length > 0 && (
                <div class="attach-strip">
                  {form.allowedTools.map((name) => (
                    <div key={name} class="attach-chip tool-chip">
                      <span class="mono">{name}</span>
                      <button type="button" onClick={() => removeAllowedTool(name)}>×</button>
                    </div>
                  ))}
                </div>
              )}
              <div class="row gap-1">
                <input
                  placeholder={t("Exact tool name…")}
                  value={form.newAllowedTool}
                  onInput={(e) => setForm({ ...form, newAllowedTool: e.currentTarget.value })}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && !e.isComposing) {
                      e.preventDefault();
                      addAllowedTool();
                    }
                  }}
                  style="flex:1"
                />
                <button type="button" class="btn-ghost btn-xs" onClick={addAllowedTool}>
                  {t("+ Add")}
                </button>
              </div>
            </div>
          )}

          <div class="row gap-2">
            <label class="check-row">
              <input type="checkbox" checked={form.enabled} onChange={(e) => setForm({ ...form, enabled: e.currentTarget.checked })} />
              {t("Enabled")}
            </label>
            <label class="check-row">
              <input type="checkbox" checked={form.shared} onChange={(e) => setForm({ ...form, shared: e.currentTarget.checked })} />
              {t("Sync across cluster")}
            </label>
          </div>
          {form.orig?.shared && !form.shared && (
            <div class="muted small">
              {t("Disabling cluster sync detaches this server into a new local copy and removes the old shared server from other nodes.")}
            </div>
          )}
          <div class="sticky-form-actions">
            <button type="submit" class="btn-primary btn-xs">{t("Save")}</button>
            <button type="button" class="btn-ghost btn-xs" onClick={() => setForm(null)}>{t("Cancel")}</button>
          </div>
        </form>
      )}

      <div class="item-list" style="gap:10px">
        {servers.length === 0 && !form && (
          <div class="empty-hint small">{t("No MCP servers configured yet.")}</div>
        )}
        {servers.map((s) => {
          const testing = busyTestId === s.id;
          const confirmingDel = confirmDelId === s.id;
          const pr = probe[s.id];
          const oauthState = oauth[s.id];
          const isAuthorized = oauthState === "authorized";
          const oauthLabel =
            oauthState === "authorized"
              ? t("authorized")
              : oauthState === "unauthorized"
                ? t("unauthorized")
                : oauthState || "?";
          return (
            <div key={s.id} class="panel">
              <div class="list-row">
                <div style="min-width:0">
                  <div class="row gap-1" style="flex-wrap:wrap">
                    <strong>{s.name}</strong>
                    <span class="pill">{s.transport}</span>
                    {s.shared && <span class="pill pill-succeeded">{t("shared")}</span>}
                    {!s.enabled && <span class="pill">{t("disabled")}</span>}
                    {s.allowed_tools !== null && (
                      <span class="pill">
                        {s.allowed_tools.length === 0
                          ? t("tools: none")
                          : `${t("Tools")}: ${s.allowed_tools.length}`}
                      </span>
                    )}
                    {s.has_oauth && (
                      <span class={`pill ${isAuthorized ? "pill-succeeded" : ""}`}>
                        OAuth: {oauthLabel}
                      </span>
                    )}
                  </div>
                  <div class="muted small">{s.description || s.url || s.command}</div>
                </div>
                <div class="row gap-1" style="flex-shrink:0">
                  {confirmingDel ? (
                    <InlineConfirm
                      confirmLabel={t("Delete")}
                      cancelLabel={t("Cancel")}
                      onConfirm={() => {
                        setConfirmDelId(null);
                        void run(() => apiFetch(`/mcp/servers/${s.id}`, { method: "DELETE" }).then(() => undefined));
                      }}
                      onCancel={() => setConfirmDelId(null)}
                    />
                  ) : (
                    <>
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        disabled={testing}
                        onClick={() => {
                          setBusyTestId(s.id);
                          void run(async () => {
                            try {
                              const res = await apiFetch<McpProbeResult>(`/mcp/servers/${s.id}/test`, { method: "POST" });
                              setProbe((p) => ({ ...p, [s.id]: res }));
                            } finally {
                              setBusyTestId(null);
                            }
                          });
                        }}
                      >
                        {testing ? t("Testing…") : t("Test")}
                      </button>
                      {s.has_oauth && !isAuthorized && (
                        <button
                          type="button"
                          class="btn-ghost btn-xs"
                          onClick={() =>
                            void run(async () => {
                              const res = await apiFetch<McpOAuthLoginInfo>(`/mcp/servers/${s.id}/oauth/login`, {
                                method: "POST",
                              });
                              setLoginInfo((l) => ({ ...l, [s.id]: res }));
                            })
                          }
                        >
                          {t("Login")}
                        </button>
                      )}
                      <button type="button" class="btn-ghost btn-xs" onClick={() => setForm(createMcpForm(s))}>
                        {t("Edit")}
                      </button>
                      <ActionMenu
                        ariaLabel={t("More actions")}
                        items={[
                          ...(s.has_oauth && isAuthorized
                            ? [
                                {
                                  label: t("Logout"),
                                  onClick: () =>
                                    void run(() => apiFetch(`/mcp/servers/${s.id}/oauth`, { method: "DELETE" }).then(() => undefined)),
                                },
                              ]
                            : []),
                          {
                            label: t("Delete"),
                            danger: true,
                            onClick: () => setConfirmDelId(s.id),
                          },
                        ]}
                      />
                    </>
                  )}
                </div>
              </div>

              {pr && (
                <div class={`probe-box ${pr.ok ? "probe-ok" : "probe-err"}`}>
                  {pr.ok ? (
                    <div class="row gap-1" style="flex-wrap:wrap">
                      <span class="pill pill-succeeded">OK</span>
                      <span class="mono small">{pr.elapsed_ms}ms</span>
                      <span class="mono small">v={pr.protocol_version || "?"}</span>
                      {pr.lists.map((l) => (
                        <span key={l.operation} class="pill mono">
                          {l.operation}: {l.count}{l.has_more ? "+" : ""}
                        </span>
                      ))}
                    </div>
                  ) : (
                    <div class="small">
                      <strong>{t("FAILED at")}</strong> <span class="mono">{pr.stage}</span>: {pr.error}
                    </div>
                  )}
                </div>
              )}

              {loginInfo[s.id] && (
                <div class="form-box">
                  <div class="small">
                    {t("Authorize here:")}{" "}
                    <a href={loginInfo[s.id]?.authorization_url} target="_blank" rel="noopener noreferrer">
                      {t("Open OAuth Login")}
                    </a>
                  </div>
                  <div class="row gap-1">
                    <input
                      placeholder={t("Paste redirect URL if remote…")}
                      value={callbackUrl[s.id] || ""}
                      onInput={(e) => setCallbackUrl((c) => ({ ...c, [s.id]: e.currentTarget.value }))}
                    />
                    <button
                      type="button"
                      class="btn-primary btn-xs"
                      onClick={() =>
                        void run(async () => {
                          await apiFetch(`/mcp/servers/${s.id}/oauth/callback`, {
                            method: "POST",
                            body: { url: callbackUrl[s.id] || "" },
                          });
                          setLoginInfo((l) => ({ ...l, [s.id]: null }));
                        })
                      }
                    >
                      {t("Submit Callback")}
                    </button>
                  </div>
                </div>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}

function UsageTab({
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
            <span>
              {t("Calls")}
              {summary.failed_count > 0 && (
                <span class="err-text"> · {summary.failed_count} {t("err")}</span>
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
                  <div class="muted truncate">
                    {c.session_id != null ? (sess?.title || t("Untitled session")) : t("deleted")}
                    {durMs != null ? ` · ${formatDuration(durMs)}` : ""}
                    {` · ${formatRelTimeLoc(c.started_at, locale)}`}
                  </div>
                  {c.error_summary && <div class="err-text truncate">{c.error_summary}</div>}
                </div>
                <div class="call-head-metrics mono">
                  <div>{formatCost(c.cost_nano_usd)}</div>
                  <div class="muted xs">
                    {formatTokens(totalInputTokens(c))} → {formatTokens(c.output_tokens)}
                  </div>
                </div>
              </div>
              {expanded && (
                <div class="call-detail small">
                  <div class="row gap-1" style="flex-wrap:wrap">
                    <span class="muted">ID:</span> <span class="mono">{c.id}</span>
                    <span>·</span>
                    <span class="muted">{t("Started")}:</span> <span class="mono">{formatAbsTime(c.started_at)}</span>
                    {c.http_status != null && (
                      <> · <span class="muted">HTTP:</span> <span class="mono">{c.http_status}</span></>
                    )}
                    {c.upstream_response_id && (
                      <> · <span class="muted">Upstream:</span> <span class="mono">{c.upstream_response_id}</span></>
                    )}
                  </div>
                  <div class="mono muted xs">
                    {t("Uncached")} {c.input_uncached_tokens ?? 0} · {t("Cache read")} {c.cache_read_tokens ?? 0} · {t("Cache write")} {c.cache_write_tokens ?? 0} · {t("Output")} {c.output_tokens ?? 0}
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

function ClusterTab({ onClusterChanged, onToast }: { onClusterChanged: () => void; onToast?: ToastFn }) {
  const { locale, t } = useI18n();
  const [status, setStatus] = useState<ClusterStatus | null>(null);
  const [selfName, setSelfName] = useState("");
  const [selfDesc, setSelfDesc] = useState("");
  const [inviteCode, setInviteCode] = useState("");
  const [joinInvite, setJoinInvite] = useState("");
  const [pendingForceInvite, setPendingForceInvite] = useState("");
  const [busySync, setBusySync] = useState(false);
  const [busyJoin, setBusyJoin] = useState(false);
  const [busyLeave, setBusyLeave] = useState(false);
  const [confirmPeerId, setConfirmPeerId] = useState<string | null>(null);
  const [confirmLeave, setConfirmLeave] = useState(false);
  const [notice, setNotice] = useState("");
  const [err, setErr] = useState("");

  const load = async () => {
    const st = await apiFetch<ClusterStatus>("/cluster");
    setStatus(st);
    setSelfName(st.self.name);
    setSelfDesc(st.self.description);
  };

  useEffect(() => {
    load().catch((e) => setErr(errorMessage(e)));
  }, []);

  const selfDirty = Boolean(
    status && (selfName !== status.self.name || selfDesc !== status.self.description)
  );

  const saveSelf = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!selfDirty) return;
    setErr("");
    setNotice("");
    try {
      await apiFetch("/cluster/self", {
        method: "PATCH",
        body: { name: selfName, description: selfDesc },
      });
      await load();
      onClusterChanged();
      onToast?.(t("Node info saved"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    }
  };

  const triggerSync = async () => {
    setErr("");
    setNotice("");
    setBusySync(true);
    try {
      const res = await apiFetch<ClusterSyncSummary>("/cluster/sync", { method: "POST", body: {} });
      setNotice(
        `${t("Synced:")} ${res.peers_queried} ${t("peers queried")}, ${res.catalog_rows_updated} ${t("catalog updated")}, ${res.sessions_updated} ${t("sessions updated")}`
      );
      await load();
      onClusterChanged();
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusySync(false);
    }
  };

  const generateInvite = async () => {
    setErr("");
    try {
      const res = await apiFetch<{ invite: string }>("/cluster/invite", { method: "POST" });
      setInviteCode(res.invite);
    } catch (ex) {
      setErr(errorMessage(ex));
    }
  };

  const joinWithInvite = async (inv: string, force: boolean) => {
    setErr("");
    setNotice("");
    setBusyJoin(true);
    try {
      const res = await apiFetch<{ joined: boolean; peer: { name: string; node_id: string } }>("/cluster/join", {
        method: "POST",
        body: force ? { invite: inv, force: true } : { invite: inv },
      });
      setJoinInvite("");
      setPendingForceInvite("");
      setNotice(`${t("Joined cluster via")} ${res.peer.name || res.peer.node_id}`);
      await load();
      onClusterChanged();
    } catch (ex) {
      if (ex instanceof ApiError && ex.status === 409 && !force) {
        setPendingForceInvite(inv);
      }
      setErr(errorMessage(ex));
    } finally {
      setBusyJoin(false);
    }
  };

  const submitJoin = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const inv = joinInvite.trim();
    if (!inv) return;
    await joinWithInvite(inv, false);
  };

  const removePeer = async (nodeId: string) => {
    setErr("");
    try {
      await apiFetch(`/cluster/peers/${encodeURIComponent(nodeId)}`, { method: "DELETE" });
      await load();
      onClusterChanged();
    } catch (ex) {
      setErr(errorMessage(ex));
    }
  };

  const leaveCluster = async () => {
    setErr("");
    setNotice("");
    setBusyLeave(true);
    try {
      const st = await apiFetch<ClusterStatus>("/cluster/leave", { method: "POST" });
      setStatus(st);
      setSelfName(st.self.name);
      setSelfDesc(st.self.description);
      setInviteCode("");
      setPendingForceInvite("");
      setConfirmLeave(false);
      setNotice(t("Cluster secret rotated and peers cleared."));
      onClusterChanged();
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyLeave(false);
    }
  };

  return (
    <div class="tab-stack">
      {err && <div class="err-inline">{err}</div>}
      {notice && <div class="probe-box probe-ok small">{notice}</div>}

      <section class="panel">
        <div class="panel-head">
          <div class="row gap-1">
            <h4>{t("This Node")}</h4>
            {status?.self.local_only && <span class="pill">{t("Local-only")}</span>}
          </div>
          <div class="row gap-1">
            <button type="button" class="btn-ghost btn-xs" disabled={busySync} onClick={triggerSync}>
              <Icon n="refresh" s={12} />
              <span>{busySync ? t("Syncing…") : t("Sync Now")}</span>
            </button>
          </div>
        </div>
        {status && (
          <>
            <div class="row gap-1 small" style="min-width:0">
              <span class="muted" style="flex-shrink:0;white-space:nowrap">{t("Node ID")}:</span>
              <code class="md-inline-code mono truncate" style="min-width:0;flex:1">{status.self.node_id}</code>
              <CopyBtn text={status.self.node_id} />
              <span class="pill mono">{status.self.os}/{status.self.arch}</span>
            </div>
            <form class="form-box" onSubmit={saveSelf}>
              <div class="grid-2">
                <label class="field">
                  <span>{t("Name")}</span>
                  <input value={selfName} onInput={(e) => setSelfName(e.currentTarget.value)} />
                </label>
                <label class="field">
                  <span>{t("Description")}</span>
                  <input value={selfDesc} onInput={(e) => setSelfDesc(e.currentTarget.value)} />
                </label>
              </div>
              <div class="row gap-1">
                <button type="submit" class="btn-primary btn-xs" disabled={!selfDirty}>{t("Save")}</button>
              </div>
            </form>
          </>
        )}
      </section>

      <section class="panel">
        <div class="panel-head">
          <h4>{t("Peers & Join")}</h4>
          <div class="row gap-1">
            <button type="button" class="btn-ghost btn-xs" onClick={generateInvite}>
              {t("Generate Invite")}
            </button>
            {confirmLeave ? (
              <InlineConfirm
                confirmLabel={busyLeave ? t("Rotating…") : t("Confirm?")}
                cancelLabel={t("Cancel")}
                disabled={busyLeave}
                onConfirm={() => void leaveCluster()}
                onCancel={() => setConfirmLeave(false)}
              />
            ) : (
              <button
                type="button"
                class="btn-danger-muted btn-xs"
                disabled={busyLeave}
                onClick={() => setConfirmLeave(true)}
              >
                {(status?.peers.length || 0) > 0 ? t("Leave Cluster") : t("Rotate Secret")}
              </button>
            )}
          </div>
        </div>
        {inviteCode && (
          <div class="form-box">
            <div class="row gap-1" style="justify-content:space-between">
              <span class="small muted">{t("Invite code")}</span>
              <CopyBtn text={inviteCode} label={t("Copy")} />
            </div>
            <textarea rows={2} readOnly class="mono small" value={inviteCode} />
          </div>
        )}
        <form class="row gap-1" onSubmit={submitJoin}>
          <input
            style="flex:1"
            placeholder={t("Paste invite code…")}
            value={joinInvite}
            onInput={(e) => {
              setJoinInvite(e.currentTarget.value);
              if (pendingForceInvite) setPendingForceInvite("");
            }}
          />
          <button type="submit" class="btn-primary btn-xs" disabled={busyJoin || !joinInvite.trim()}>
            {busyJoin ? t("Joining…") : t("Join")}
          </button>
        </form>
        {pendingForceInvite && (
          <div class="form-box">
            <div class="small muted">
              {t("This node already has cluster peers. Switching cluster keeps local data and replaces peer membership.")}
            </div>
            <div class="row gap-1">
              <button
                type="button"
                class="btn-danger btn-xs"
                disabled={busyJoin}
                onClick={() => void joinWithInvite(pendingForceInvite, true)}
              >
                {busyJoin ? t("Joining…") : t("Force Switch Cluster")}
              </button>
              <button
                type="button"
                class="btn-ghost btn-xs"
                disabled={busyJoin}
                onClick={() => setPendingForceInvite("")}
              >
                {t("Cancel")}
              </button>
            </div>
          </div>
        )}
        <div class="item-list">
          {(!status || status.peers.length === 0) && (
            <div class="empty-hint small">
              {t("No peers registered yet. Generate an invite or join an existing cluster.")}
            </div>
          )}
          {(status?.peers || []).map((p) => {
            const confirming = confirmPeerId === p.node_id;
            return (
              <div key={p.node_id} class="list-row">
                <div style="min-width:0">
                  <div class="row gap-1" style="flex-wrap:wrap">
                    <strong>{p.name || p.node_id.slice(0, 12)}</strong>
                    <span class={`pill ${p.online ? "pill-succeeded" : ""}`}>
                      {p.online ? t("online") : t("offline")}
                    </span>
                    <span class="pill mono">{p.os}/{p.arch}</span>
                  </div>
                  <div class="row gap-1 muted small">
                    <span class="mono">{p.node_id.slice(0, 16)}…</span>
                    <CopyBtn text={p.node_id} />
                    {p.description && <span>· {p.description}</span>}
                    {p.last_seen_at > 0 && <span>· {formatRelTimeLoc(p.last_seen_at, locale)}</span>}
                  </div>
                </div>
                {confirming ? (
                  <InlineConfirm
                    confirmLabel={t("Remove")}
                    cancelLabel={t("Cancel")}
                    onConfirm={() => {
                      setConfirmPeerId(null);
                      void removePeer(p.node_id);
                    }}
                    onCancel={() => setConfirmPeerId(null)}
                  />
                ) : (
                  <button
                    type="button"
                    class="btn-danger-muted btn-xs"
                    onClick={() => setConfirmPeerId(p.node_id)}
                  >
                    {t("Remove")}
                  </button>
                )}
              </div>
            );
          })}
        </div>
      </section>
    </div>
  );
}

interface ReleaseSettings {
  release_channel: "stable" | "prerelease";
  release_source: string;
}

function ReleaseSettingsPanel({ onToast }: { onToast?: ToastFn }) {
  const { t } = useI18n();
  const [settings, setSettings] = useState<ReleaseSettings | null>(null);
  const [savedSnapshot, setSavedSnapshot] = useState<ReleaseSettings | null>(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);

  const load = async () => {
    setLoading(true);
    setError("");
    try {
      const data = await apiFetch<ReleaseSettings>("/settings/release");
      setSettings(data);
      setSavedSnapshot(data);
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => { void load(); }, []);

  const isDirty = Boolean(
    settings &&
      savedSnapshot &&
      (settings.release_channel !== savedSnapshot.release_channel ||
        settings.release_source.trim() !== savedSnapshot.release_source.trim())
  );

  const save = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!settings || saving || !isDirty) return;
    setSaving(true);
    setError("");
    try {
      const updated = await apiFetch<ReleaseSettings>("/settings/release", {
        method: "PUT",
        body: { ...settings, release_source: settings.release_source.trim() },
      });
      setSettings(updated);
      setSavedSnapshot(updated);
      onToast?.(t("Release settings saved"), "ok");
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setSaving(false);
    }
  };

  return (
    <section class="panel">
      <div class="panel-head"><h4>{t("Software updates")}</h4></div>
      <p class="muted small" style="margin:0">{t("These settings apply only to this node. Command-line options and environment variables take precedence.")}</p>
      {error && <div class="err-inline" role="alert">{error}</div>}
      {loading && <div class="muted small" role="status">{t("Loading…")}</div>}
      {!loading && !settings && <button type="button" class="btn-ghost btn-xs" onClick={() => void load()}>{t("Try again")}</button>}
      {settings && (
        <form class="form-box" onSubmit={save}>
          <label class="field">
            <span>{t("Release channel")}</span>
            <select value={settings.release_channel} disabled={saving} onChange={(e) => {
              setSettings({ ...settings, release_channel: e.currentTarget.value as ReleaseSettings["release_channel"] });
            }}>
              <option value="stable">{t("Stable releases")}</option>
              <option value="prerelease">{t("Include prereleases")}</option>
            </select>
          </label>
          <label class="field">
            <span>{t("Release source")}</span>
            <input value={settings.release_source} disabled={saving} autoComplete="off" placeholder="owner/repository or https://…" onInput={(e) => {
              setSettings({ ...settings, release_source: e.currentTarget.value });
            }} />
            <span class="muted small">{t("Leave blank to use the built-in default source.")}</span>
          </label>
          <div class="row gap-1">
            <button type="submit" class="btn-primary btn-xs" disabled={saving || !isDirty}>{saving ? t("Saving…") : t("Save")}</button>
          </div>
        </form>
      )}
    </section>
  );
}

export type SettingsTabId = "models" | "mcp" | "cluster" | "usage" | "general";

export interface SettingsProps {
  providers: ProviderInfo[];
  models: ModelInfo[];
  sessions: SessionInfo[];
  mcpRefreshNonce: number;
  themePref: ThemePref;
  localePref: LocalePref;
  initialTab?: SettingsTabId;
  initialSessionFilter?: string;
  onSetThemePref: (pref: ThemePref) => void;
  onSetLocalePref: (pref: LocalePref) => void;
  onRefreshCatalog: () => Promise<void>;
  onClusterChanged: () => void;
  onToast?: ToastFn;
  onSignOut: () => void;
  onClose: () => void;
}

export function Settings({
  providers,
  models,
  sessions,
  mcpRefreshNonce,
  themePref,
  localePref,
  initialTab,
  initialSessionFilter,
  onSetThemePref,
  onSetLocalePref,
  onRefreshCatalog,
  onClusterChanged,
  onToast,
  onSignOut,
  onClose,
}: SettingsProps) {
  const { t } = useI18n();
  const [tab, setTab] = useState<SettingsTabId>(initialTab || "models");

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  const tabs = [
    { id: "models" as const, label: t("Models & Providers"), icon: "sliders" as const },
    { id: "mcp" as const, label: t("MCP Servers"), icon: "plug" as const },
    { id: "cluster" as const, label: t("Cluster"), icon: "globe" as const },
    { id: "usage" as const, label: t("Usage & Cost"), icon: "chart" as const },
    { id: "general" as const, label: t("General"), icon: "settings" as const },
  ];

  return (
    <div class="modal-backdrop" onClick={onClose}>
      <div class="modal" role="dialog" aria-modal="true" aria-label={t("Settings")} onClick={(e) => e.stopPropagation()}>
        <div class="modal-head">
          <span class="modal-title">{t("Settings")}</span>
          <button type="button" class="btn-icon" aria-label={t("Close settings")} onClick={onClose}>
            <Icon n="x" s={16} />
          </button>
        </div>
        <div class="settings-shell">
          <nav class="settings-nav" aria-label={t("Settings")}>
            {tabs.map((tb) => (
              <button
                key={tb.id}
                type="button"
                class={`tab-btn ${tab === tb.id ? "active" : ""}`}
                aria-current={tab === tb.id ? "page" : undefined}
                onClick={() => setTab(tb.id)}
              >
                <Icon n={tb.icon} s={14} />
                <span class="truncate">{tb.label}</span>
              </button>
            ))}
          </nav>
          <div class="modal-body">
            {tab === "models" && (
              <ModelsTab providers={providers} models={models} onRefresh={onRefreshCatalog} onToast={onToast} />
            )}
            {tab === "mcp" && <McpTab refreshNonce={mcpRefreshNonce} onToast={onToast} />}
            {tab === "cluster" && <ClusterTab onClusterChanged={onClusterChanged} onToast={onToast} />}
            {tab === "usage" && (
              <UsageTab models={models} sessions={sessions} initialSessionId={initialSessionFilter} />
            )}
            {tab === "general" && (
              <div class="tab-stack">
                <ReleaseSettingsPanel onToast={onToast} />
                <div class="setting-row">
                  <div>
                    <strong>{t("Language")}</strong>
                    <div class="muted small">{t("Interface display language")}</div>
                  </div>
                  <div class="segmented">
                    {(
                      [
                        ["auto", t("Auto"), true],
                        ["zh", "中文", false],
                        ["en", "English", false],
                      ] as const
                    ).map(([val, label, hasIcon]) => (
                      <button
                        key={val}
                        type="button"
                        class={`seg-btn ${localePref === val ? "active" : ""}`}
                        onClick={() => onSetLocalePref(val)}
                      >
                        {hasIcon && <Icon n="globe" s={13} />}
                        <span>{label}</span>
                      </button>
                    ))}
                  </div>
                </div>
                <div class="setting-row">
                  <div>
                    <strong>{t("Appearance")}</strong>
                    <div class="muted small">{t("Theme preference across sessions")}</div>
                  </div>
                  <div class="segmented">
                    {(
                      [
                        ["system", t("System"), "monitor"],
                        ["light", t("Light"), "sun"],
                        ["dark", t("Dark"), "moon"],
                      ] as const
                    ).map(([val, label, icon]) => (
                      <button
                        key={val}
                        type="button"
                        class={`seg-btn ${themePref === val ? "active" : ""}`}
                        onClick={() => onSetThemePref(val)}
                      >
                        <Icon n={icon} s={13} />
                        <span>{label}</span>
                      </button>
                    ))}
                  </div>
                </div>
                <div class="setting-row">
                  <div>
                    <strong>{t("API Documentation")}</strong>
                    <div class="muted small">{t("Scalar interactive reference & OpenAPI schema (loopback only)")}</div>
                  </div>
                  <div class="row gap-1">
                    <a class="btn-ghost btn-sm row gap-1" href="/docs" target="_blank" rel="noopener noreferrer">
                      <span>/docs</span>
                      <Icon n="external" s={12} />
                    </a>
                    <a class="btn-ghost btn-sm row gap-1" href="/openapi.json" target="_blank" rel="noopener noreferrer">
                      <span>/openapi.json</span>
                      <Icon n="external" s={12} />
                    </a>
                  </div>
                </div>
                <div class="setting-row">
                  <div>
                    <strong>{t("Authentication")}</strong>
                    <div class="muted small">{t("Clear stored Bearer token from this browser")}</div>
                  </div>
                  <button type="button" class="btn-danger-muted btn-sm" onClick={onSignOut}>
                    <Icon n="key" s={13} />
                    <span>{t("Sign out")}</span>
                  </button>
                </div>
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
