import type { ClusterGrant, ClusterTicket } from "../types.ts";
import type {
  ClusterJoinResult,
  ClusterStatus,
  ClusterSyncSummary,
  SelfNodeStatus,
} from "../types.ts";
import type { RequestOptions } from "./http.ts";
import { apiFetch } from "./http.ts";

export function clusterStatus(options: RequestOptions = {}) {
  return apiFetch<ClusterStatus>("/cluster", options);
}

export function patchClusterSelf(body: {
  name?: string;
  description?: string;
  domain?: string;
  eager_seed?: boolean;
}) {
  return apiFetch<SelfNodeStatus>("/cluster/self", { method: "PATCH", body });
}

export function clusterIdentity() {
  return apiFetch<{ node_id: string; iroh_endpoint_id: string; name: string; identity: string }>("/cluster/identity");
}

export function clusterSync(body: { branch_id?: string | null }) {
  return apiFetch<ClusterSyncSummary>("/cluster/sync", { method: "POST", body });
}

export function leaveCluster() {
  return apiFetch<ClusterStatus>("/cluster/leave", { method: "POST" });
}

export function joinCluster(body: { token: string; force?: boolean }) {
  return apiFetch<ClusterJoinResult>("/cluster/join", { method: "POST", body });
}

export function initCluster() {
  return apiFetch<{ cluster_id: string; owner_key: string }>("/cluster/init", {
    method: "POST",
  });
}

export function createClusterTicket(body: {
  owner_key: string;
  target_identity: string;
  ticket_ttl_secs?: number | null;
}) {
  return apiFetch<ClusterTicket>("/cluster/tickets", { method: "POST", body });
}

export function createClusterGrant(body: {
  owner_key: string;
  target_identity: string;
}) {
  return apiFetch<ClusterGrant>("/cluster/grants", { method: "POST", body });
}

export function resolveMembership(owner_key: string) {
  return apiFetch<void>("/cluster/resolve", { method: "POST", body: { owner_key } });
}

export function revokeClusterNode(nodeId: string, body: { owner_key: string }) {
  return apiFetch<void>(`/cluster/nodes/${encodeURIComponent(nodeId)}`, { method: "DELETE", body });
}
