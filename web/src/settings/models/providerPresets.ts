import type { CatalogModel, ModelInfo, PresetCatalog, PresetProvider, ProviderInfo, ProviderProtocol, RemoteModel } from "../../shared/types.ts";

export const protocols: Record<ProviderProtocol, { name: string; baseUrl: string; modalities: string[] }> = {
  "openai-responses": { name: "OpenAI Responses", baseUrl: "https://api.openai.com/v1", modalities: ["text", "image", "audio", "video"] },
  "openai-chat": { name: "OpenAI Chat Completions", baseUrl: "https://api.openai.com/v1", modalities: ["text", "image", "audio"] },
  "anthropic-messages": { name: "Anthropic Messages", baseUrl: "https://api.anthropic.com", modalities: ["text", "image"] },
};

const fallbackPresets: PresetProvider[] = [
  { id: "openai", name: "OpenAI", protocol: "openai-responses", base_url: "https://api.openai.com/v1", models: [] },
  { id: "anthropic", name: "Anthropic", protocol: "anthropic-messages", base_url: "https://api.anthropic.com", models: [] },
  { id: "deepseek", name: "DeepSeek", protocol: "openai-chat", base_url: "https://api.deepseek.com/v1", models: [] },
  { id: "openrouter", name: "OpenRouter", protocol: "openai-chat", base_url: "https://openrouter.ai/api/v1", models: [] },
  { id: "ollama", name: "Ollama", protocol: "openai-chat", base_url: "http://localhost:11434/v1", models: [] },
];

export function providerPresets(catalog: PresetCatalog | null): PresetProvider[] {
  const online = catalog?.providers ?? [];
  const keys = new Set(online.map((p) => `${p.id}\0${p.protocol}`));
  return [...fallbackPresets.filter((p) => !keys.has(`${p.id}\0${p.protocol}`)), ...online];
}

export function presetKey(preset: PresetProvider): string {
  return JSON.stringify([preset.id, preset.protocol, preset.base_url]);
}

function normalizedUrl(value: string, protocol: ProviderProtocol): string {
  const path = (text: string) => {
    const stripped = text.replace(/\/+$/, "");
    return protocol === "anthropic-messages" ? stripped.replace(/\/v1$/, "") : stripped;
  };
  try {
    const url = new URL(value.trim());
    return `${url.origin}${path(url.pathname)}`;
  } catch {
    return path(value.trim());
  }
}

function normalizedName(value: string): string {
  return value.trim().toLowerCase().replace(/[\s_-]+/g, "");
}

export function matchingPresets(provider: ProviderInfo, presets: PresetProvider[]): { preset: PresetProvider; score: number }[] {
  const name = normalizedName(provider.name);
  const id = normalizedName(provider.id);
  const url = normalizedUrl(provider.base_url, provider.protocol);
  return presets
    .filter((preset) => preset.protocol === provider.protocol)
    .map((preset) => {
      const sameUrl = Boolean(url && normalizedUrl(preset.base_url, preset.protocol) === url);
      const sameName = [preset.name, preset.id].some((s) => {
        const normalized = normalizedName(s);
        return Boolean(normalized && (normalized === name || normalized === id));
      });
      return { preset, score: (sameUrl ? 2 : 0) + (sameName ? 1 : 0) };
    })
    .filter(({ score }) => score > 0)
    .sort((a, b) => b.score - a.score);
}

export function uniqueBestPreset(provider: ProviderInfo, presets: PresetProvider[]): PresetProvider | null {
  const matches = matchingPresets(provider, presets);
  return matches.length && (matches.length === 1 || matches[0].score > matches[1].score) ? matches[0].preset : null;
}

export function deduplicateModels(models: RemoteModel[]): RemoteModel[] {
  const unique = new Map<string, RemoteModel>();
  for (const model of models) {
    if (!model.model_key) continue;
    const previous = unique.get(model.model_key);
    if (!previous) unique.set(model.model_key, model);
    else {
      const preferred = model.matched && !previous.matched ? model : previous;
      unique.set(model.model_key, { ...preferred, exists: previous.exists || model.exists });
    }
  }
  return [...unique.values()];
}

export function modelMetadata(model: CatalogModel, protocol: ProviderProtocol) {
  const allowed = protocols[protocol].modalities;
  const modalities = [...new Set(model.input_modalities.filter((m) => allowed.includes(m)))];
  return {
    context_window_tokens: model.context_window_tokens,
    max_output_tokens: model.max_output_tokens,
    input_modalities: modalities.length ? modalities : ["text"],
    reasoning_efforts: [...new Set(model.reasoning_efforts.filter((effort) => protocol !== "anthropic-messages" || ["none", "low", "medium", "high"].includes(effort)))],
    cache_ttls: protocol === "anthropic-messages"
      ? [...new Set((model.cache_ttls ?? ["5m", "1h"]).filter((ttl) => ttl === "5m" || ttl === "1h"))]
      : [],
    pricing: model.pricing,
  };
}

export function existingModelKeys(models: ModelInfo[], providerId: string): Set<string> {
  return new Set(models.filter((model) => model.provider_id === providerId).map((model) => model.model_key));
}

export function activeModelKeys(models: ModelInfo[], providerId: string): Set<string> {
  return new Set(models.filter((model) => model.provider_id === providerId && !model.archived_at).map((model) => model.model_key));
}
