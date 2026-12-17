import type {
  McpOAuthLoginInfo,
  McpOAuthStatusResponse,
  McpProbeResult,
  McpServerInfo,
  McpTransport,
} from "../shared/types.ts";
import { apiFetch } from "./http.ts";

export function listServers() {
  return apiFetch<McpServerInfo[]>("/mcp/servers");
}

export function status(id: string) {
  return apiFetch<McpOAuthStatusResponse>(`/mcp/servers/${encodeURIComponent(id)}/oauth`);
}

export function patchServer(id: string, body: Partial<CreateServerInput>) {
  return apiFetch<McpServerInfo>(`/mcp/servers/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export type CreateServerInput = {
  allowed_tools?: Array<string> | null;
  args?: Array<string>;
  command?: string | null;
  cwd?: string | null;
  description?: string;
  enabled?: boolean;
  env?: Record<string, string>;
  headers?: Record<string, string>;
  name: string;
  oauth?: {
    client_id?: string | null;
    client_secret?: string | null;
    redirect_uri?: string | null;
    scopes?: Array<string>;
  } | null;
  timeout_ms?: number;
  transport?: McpTransport;
  url?: string | null;
  shared?: boolean;
};

export function createServer(body: CreateServerInput) {
  return apiFetch<McpServerInfo>("/mcp/servers", { method: "POST", body });
}

export function deleteServer(id: string) {
  return apiFetch<void>(`/mcp/servers/${encodeURIComponent(id)}`, { method: "DELETE" });
}

export function testServer(id: string) {
  return apiFetch<McpProbeResult>(`/mcp/servers/${encodeURIComponent(id)}/test`, { method: "POST" });
}

export function login(id: string) {
  return apiFetch<McpOAuthLoginInfo>(`/mcp/servers/${encodeURIComponent(id)}/oauth/login`, {
    method: "POST",
  });
}

export function logout(id: string, generation: string, hostTarget?: string | null) {
  const path = `/mcp/servers/${encodeURIComponent(id)}/oauth?generation=${encodeURIComponent(generation)}`;
  if (hostTarget === undefined) return apiFetch<void>(path, { method: "DELETE" });
  const prefix = hostTarget ? `/nodes/${encodeURIComponent(hostTarget)}/api` : "";
  return apiFetch<void>(prefix + path, { method: "DELETE", scope: "host" });
}

export function callback(id: string, body: { url: string }) {
  return apiFetch<void>(`/mcp/servers/${encodeURIComponent(id)}/oauth/callback`, { method: "POST", body });
}
