import type { HeadChange } from "../types.ts";
import type {
  ComposerInputPart,
  ActiveTask,
  BranchExtensionEntry,
  BranchInfo,
  CallsSummary,
  ContextPreviewResp,
  HistoryItem,
  LlmCallInfo,
  BranchDiagnostics,
} from "../types.ts";
import type { RequestOptions } from "./http.ts";
import { apiFetch, apiFetchWithHeaders } from "./http.ts";

export function getBranchDiagnostics(bid: string, signal?: AbortSignal): Promise<BranchDiagnostics> {
  return apiFetch<BranchDiagnostics>(`/branches/${encodeURIComponent(bid)}/diagnostics`, { signal });
}

export function getMessage(id: string, options: RequestOptions = {}) {
  return apiFetch<HistoryItem>(`/messages/${encodeURIComponent(id)}`, options);
}

export function mergeBranch(bid: string, body: { source_head: string; target_head?: string | null }) {
  return apiFetch<HeadChange>(`/branches/${encodeURIComponent(bid)}/merge`, { method: "POST", body });
}

export function getRunPlan(rid: string, options: RequestOptions = {}) {
  return apiFetch<ContextPreviewResp>(`/runs/${encodeURIComponent(rid)}/plan`, options);
}

export function stageBranchPlan(
  bid: string,
  body: { preview_fingerprint?: string | null },
  options: RequestOptions = {},
) {
  return apiFetch<ContextPreviewResp>(`/branches/${encodeURIComponent(bid)}/plans`, {
    ...options,
    method: "POST",
    body,
  });
}

export function summarizeRuns(query: string | URLSearchParams, options: RequestOptions = {}) {
  return apiFetch<CallsSummary>(`/runs/summary${query ? `?${query}` : ""}`, options);
}

export function listRuns(query: string | URLSearchParams, options: RequestOptions = {}) {
  return apiFetch<LlmCallInfo[]>(`/runs${query ? `?${query}` : ""}`, options);
}

export function listBranchTasks(bid: string, includeOutput: boolean, options: RequestOptions = {}) {
  return apiFetch<ActiveTask[]>(
    `/branches/${encodeURIComponent(bid)}/tasks${includeOutput ? "?include_output=true" : ""}`,
    options,
  );
}

export function listBranches(query: string | URLSearchParams) {
  return apiFetch<BranchInfo[]>(`/branches${query ? `?${query}` : ""}`);
}

export function getBranch(bid: string) {
  return apiFetch<BranchInfo>(`/branches/${encodeURIComponent(bid)}`);
}

type CreateBranchInput = {
  title?: string;
  model_id?: string;
  reasoning_effort?: string | null;
  cache_ttl?: string | null;
  directory_id?: string | null;
  extensions?: Array<BranchExtensionEntry>;
  attached_extensions?: Array<BranchExtensionEntry>;
  from_branch_id?: string | null;
  head_message_id?: string | null;
};

export function createBranch(body: CreateBranchInput) {
  return apiFetch<BranchInfo>("/branches", { method: "POST", body });
}

export function deleteBranch(bid: string) {
  return apiFetch<void>(`/branches/${encodeURIComponent(bid)}`, { method: "DELETE" });
}

export type PatchBranchInput = {
  title?: string;
  model_id?: string;
  reasoning_effort?: string | null;
  cache_ttl?: string | null;
  directory_id?: string | null;
  extensions?: Array<BranchExtensionEntry>;
  attached_extensions?: Array<BranchExtensionEntry>;
  head_message_id?: string;
};

export function patchBranch(bid: string, body: PatchBranchInput) {
  return apiFetch<BranchInfo>(`/branches/${encodeURIComponent(bid)}`, { method: "PATCH", body });
}

export function withdrawBranchInput(bid: string, iid: string) {
  return apiFetch<void>(`/branches/${encodeURIComponent(bid)}/inbox/${encodeURIComponent(iid)}`, {
    method: "DELETE",
  });
}

export function postBranchRun(
  bid: string,
  body: { node?: string | null; plan_id?: string | null; preview_fingerprint?: string | null },
  options: RequestOptions = {},
) {
  return apiFetch<BranchInfo>(`/branches/${encodeURIComponent(bid)}/run`, {
    ...options,
    method: "POST",
    body,
  });
}

export function pauseBranchRun(bid: string, query: string | URLSearchParams) {
  return apiFetch<BranchInfo>(`/branches/${encodeURIComponent(bid)}/run${query ? `?${query}` : ""}`, {
    method: "DELETE",
  });
}

export function stopBranchTask(bid: string, tid: string) {
  return apiFetch<{ id: string; status: string }>(`/branches/${encodeURIComponent(bid)}/tasks/${encodeURIComponent(tid)}`, {
    method: "DELETE",
  });
}

type InboxInput = { content: string | ComposerInputPart[]; entry_ids?: string[] };

export function enqueueBranchInput(bid: string, body: InboxInput, options: RequestOptions = {}) {
  return apiFetch<{ inbox_id: string }>(`/branches/${encodeURIComponent(bid)}/inbox`, {
    ...options,
    method: "POST",
    body,
  });
}

export function checkpointBranch(bid: string, body: { summary: string; keep_recent_turns?: number | null }) {
  return apiFetch<HeadChange>(`/branches/${encodeURIComponent(bid)}/checkpoint`, { method: "POST", body });
}

export function getPlan(id: string, options: RequestOptions = {}) {
  return apiFetch<ContextPreviewResp>(`/plans/${encodeURIComponent(id)}`, options);
}

export function previewBranchContext(bid: string, options: RequestOptions = {}) {
  return apiFetch<ContextPreviewResp>(`/branches/${encodeURIComponent(bid)}/context-preview`, options);
}

export function getQueuedInbox(bid: string, after: string | null, signal: AbortSignal) {
  const q = new URLSearchParams({ status: "queued", limit: "200" });
  if (after) q.set("after", after);
  return apiFetch<{ items: { id: string }[]; next: string | null }>(
    `/branches/${encodeURIComponent(bid)}/inbox?${q}`,
    { signal },
  );
}

export async function getBranchHistory(bid: string, query: string | URLSearchParams, signal: AbortSignal) {
  const { data, headers } = await apiFetchWithHeaders<HistoryItem[]>(
    `/branches/${encodeURIComponent(bid)}/history?${query}`,
    { signal },
  );
  return { items: data, view: headers.get("X-History-View") || "" };
}
