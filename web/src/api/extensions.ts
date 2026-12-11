import type { ExtensionFilesResp, ExtensionSummary } from "../types.ts";
import { apiFetch } from "./http.ts";

export function listExtensions() {
  return apiFetch<ExtensionSummary[]>("/extensions");
}

export function getExtensionFiles(id: string) {
  return apiFetch<ExtensionFilesResp>(`/extensions/${encodeURIComponent(id)}/files`);
}

export type ExtensionManifest = {
  id: string;
  version?: string;
  name?: string;
  description?: string;
  enabled?: boolean;
  auto_attach?: boolean;
  static_system_prompt?: string | null;
  entry?: {
    tools?: string | null;
    hooks?: string | null;
    routes?: string | null;
    ui?: string | null;
    nodes?: string | null;
  };
  permissions?: Array<string>;
  config_schema?: unknown;
  services?: Array<{ name: string; description?: string; default_pin_node?: string | null }>;
  crons?: Array<{ name: string; interval_secs?: number }>;
  ui_mounts?: Array<{
    slot: ExtensionSummary["ui_mounts"][number]["slot"];
    label: string;
    path: string;
    icon?: string | null;
  }>;
  node_kinds?: Array<{
    kind: string;
    label: string;
    icon?: string | null;
    color?: string | null;
    card_ui?: string | null;
    default_w?: number | null;
    default_h?: number | null;
    schema?: unknown;
  }>;
};

type PutExtensionFilesInput = {
  manifest?: ExtensionManifest | null;
  files: Record<string, string | { base64: string }>;
};

export function putExtensionFiles(id: string, body: PutExtensionFilesInput) {
  return apiFetch<ExtensionSummary>(`/extensions/${encodeURIComponent(id)}/files`, { method: "PUT", body });
}

export function disableExtension(
  id: string,
  body: { revoke_cluster?: boolean; reason?: string; admin_passphrase?: string | null },
) {
  return apiFetch<ExtensionSummary>(`/extensions/${encodeURIComponent(id)}/disable`, {
    method: "POST",
    body,
  });
}

export function enableExtension(
  id: string,
  body: {
    mode?: unknown | null;
    content_hash?: string | null;
    permissions?: Array<string> | null;
    admin_passphrase?: string | null;
  },
) {
  return apiFetch<ExtensionSummary>(`/extensions/${encodeURIComponent(id)}/enable`, { method: "POST", body });
}

type InstallExtensionInput = {
  manifest: ExtensionManifest;
  files?: Record<string, string | { base64: string }>;
  scope?: "local" | "cluster";
  enabled?: boolean | null;
  auto_attach?: boolean | null;
  pin_node_id?: string | null;
  config?: unknown;
};

export function installExtension(body: InstallExtensionInput) {
  return apiFetch<ExtensionSummary>("/extensions", { method: "POST", body });
}

export function resetExtension(id: string) {
  return apiFetch<ExtensionSummary>(`/extensions/${encodeURIComponent(id)}/reset`, { method: "POST" });
}

export function deleteExtension(id: string, query: string | URLSearchParams) {
  return apiFetch<void>(`/extensions/${encodeURIComponent(id)}${query ? `?${query}` : ""}`, {
    method: "DELETE",
  });
}

export function patchExtension(
  id: string,
  body: {
    enabled?: boolean | null;
    auto_attach?: boolean | null;
    pin_node_id?: string | null;
    config?: Record<string, unknown> | null;
  },
) {
  return apiFetch<ExtensionSummary>(`/extensions/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function pinExtension(id: string, body: { pin_node_id: string }) {
  return apiFetch<ExtensionSummary>(`/extensions/${encodeURIComponent(id)}/pin`, { method: "POST", body });
}
