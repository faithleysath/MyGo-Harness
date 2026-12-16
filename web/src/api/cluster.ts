import type { ClusterGrant } from "../shared/types.ts";
import type {
  ClusterJoinResult,
  ClusterStatus,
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

export function leaveCluster() {
  return apiFetch<ClusterStatus>("/cluster/leave", { method: "POST" });
}

export function joinCluster(body: { token: string; force?: boolean }) {
  return apiFetch<ClusterJoinResult>("/cluster/join", { method: "POST", body });
}

export function initCluster(password: string) {
  return apiFetch<{ cluster_id: string }>("/cluster/init", {
    method: "POST", body: { password },
  });
}

export function createClusterGrant(body: {
  password: string;
  target_identity: string;
}) {
  return apiFetch<ClusterGrant>("/cluster/grants", { method: "POST", body });
}

export function exportVault() {
  return apiFetch<{ vault: string }>("/cluster/owner/export", { method: "POST" });
}

export function manageOwner(body: { vault: string } | { password: string; new_password: string }) {
  const action = "vault" in body ? "import" : "password";
  return apiFetch<void>(`/cluster/owner/${action}`, { method: "POST", body });
}

export function revokeClusterNode(nodeId: string, body: { password: string }) {
  return apiFetch<void>(`/cluster/nodes/${encodeURIComponent(nodeId)}`, { method: "DELETE", body });
}
