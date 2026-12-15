import type {
  ModelInfo,
  PresetCatalog,
  PriceBook,
  ProviderInfo,
  ProviderProtocol,
  RemoteModels,
} from "../shared/types.ts";
import type { RequestOptions } from "./http.ts";
import { apiFetch } from "./http.ts";

export function remoteModels(id: string, options: RequestOptions = {}) {
  return apiFetch<RemoteModels>(`/providers/${encodeURIComponent(id)}/remote-models`, options);
}

type CreateModelInput = {
  max_output_tokens?: number | null;
  context_window_tokens?: number | null;
  input_modalities: Array<string>;
  model_key: string;
  pricing?: PriceBook | null;
  provider_id: string;
  reasoning_efforts?: Array<string>;
  cache_ttls?: Array<string>;
};

export function createModel(body: CreateModelInput) {
  return apiFetch<ModelInfo>("/models", { method: "POST", body });
}

export function listModels(includeArchived = false) {
  return apiFetch<ModelInfo[]>(`/models${includeArchived ? "?include_archived=true" : ""}`);
}

export function listProviders(includeArchived = false) {
  return apiFetch<ProviderInfo[]>(`/providers${includeArchived ? "?include_archived=true" : ""}`);
}

export function catalogPresets(refresh = false) {
  return apiFetch<PresetCatalog>(`/catalog/presets${refresh ? "?refresh=1" : ""}`);
}

export function createProvider(body: {
  api_key?: string | null;
  base_url: string;
  name: string;
  protocol?: ProviderProtocol;
}) {
  return apiFetch<ProviderInfo>("/providers", { method: "POST", body });
}

export function patchProvider(
  id: string,
  body: { api_key?: string | null; base_url?: string; name?: string; protocol?: ProviderProtocol },
) {
  return apiFetch<ProviderInfo>(`/providers/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

type PatchModelInput = {
  max_output_tokens?: number | null;
  context_window_tokens?: number | null;
  input_modalities?: Array<string>;
  model_key?: string;
  pricing?: PriceBook | null;
  provider_id?: string;
  reasoning_efforts?: Array<string>;
  cache_ttls?: Array<string>;
};

export function patchModel(id: string, body: PatchModelInput) {
  return apiFetch<ModelInfo>(`/models/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function restoreProvider(id: string) {
  return apiFetch<void>(`/providers/${encodeURIComponent(id)}/restore`, { method: "POST" });
}

export function archiveProvider(id: string) {
  return apiFetch<void>(`/providers/${encodeURIComponent(id)}`, { method: "DELETE" });
}

export function restoreModel(id: string) {
  return apiFetch<void>(`/models/${encodeURIComponent(id)}/restore`, { method: "POST" });
}

export function archiveModel(id: string) {
  return apiFetch<void>(`/models/${encodeURIComponent(id)}`, { method: "DELETE" });
}
