import type { ClusterGrant, ClusterTicket } from "../shared/types.ts";
import type {
  ClusterJoinResult,
  ClusterStatus,
  ClusterWorker,
  ClusterSyncSummary,
  SelfNodeStatus,
} from "../shared/types.ts";
import type { RequestOptions } from "./http.ts";
import { apiFetch } from "./http.ts";

export function clusterStatus(options: RequestOptions = {}) {
  return apiFetch<ClusterStatus>("/cluster", options);
}

export function patchClusterSelf(body: {
  name?: string;
  description?: string;
  eager_seed?: boolean;
}) {
  return apiFetch<SelfNodeStatus>("/cluster/self", { method: "PATCH", body });
}

export function clusterIdentity() {
  return apiFetch<{ node_id: string; name: string; identity: string }>("/cluster/identity");
}

export function clusterSync(body: { branch_id?: string | null }) {
  return apiFetch<ClusterSyncSummary>("/cluster/sync", { method: "POST", body });
}

export function leaveCluster(destroy_owner_key = false) {
  return apiFetch<ClusterStatus>("/cluster/leave", { method: "POST", body: { destroy_owner_key } });
}

export function joinCluster(body: { token: string; force?: boolean; destroy_owner_key?: boolean }) {
  return apiFetch<ClusterJoinResult>("/cluster/join", { method: "POST", body });
}

export function initCluster(password: string) {
  return apiFetch<{ cluster_id: string }>("/cluster/init", {
    method: "POST", body: { password },
  });
}

export function createClusterTicket(body: {
  password: string;
  target_identity: string;
  ticket_ttl_secs?: number | null;
}) {
  return apiFetch<ClusterTicket>("/cluster/tickets", { method: "POST", body });
}

export function createClusterGrant(body: {
  password: string;
  target_identity: string;
}) {
  return apiFetch<ClusterGrant>("/cluster/grants", { method: "POST", body });
}

export function exportVault(password: string) {
  return apiFetch<{ vault: string }>("/cluster/owner/export", { method: "POST", body: { password } });
}

export function manageOwner(body: { password: string } & (
  { vault: string } | { new_password: string } | { node_id: string }
)) {
  const action = "vault" in body ? "import" : "new_password" in body ? "password" : "transfer";
  return apiFetch<void>(`/cluster/owner/${action}`, { method: "POST", body });
}

export function setWorker(password: string, worker: ClusterWorker) {
  return apiFetch<void>("/cluster/workers", { method: "POST", body: { password, worker } });
}

export function removeWorker(password: string, id: string) {
  return apiFetch<void>(`/cluster/workers/${encodeURIComponent(id)}`, { method: "DELETE", body: { password } });
}

export function resolveMembership(password: string) {
  return apiFetch<void>("/cluster/resolve", { method: "POST", body: { password } });
}

export function revokeClusterNode(nodeId: string, body: { password: string }) {
  return apiFetch<void>(`/cluster/nodes/${encodeURIComponent(nodeId)}`, { method: "DELETE", body });
}
