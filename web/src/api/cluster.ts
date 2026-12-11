import type { ClusterInitRequest, ClusterGrant, ClusterTicket } from "../types.ts";
import type {
  AclPreset,
  ClusterJoinResult,
  ClusterStatus,
  ClusterSyncSummary,
  NodeAcl,
  PrepareAdminRequest,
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

export function joinCluster(body: { token: string; import_existing?: boolean; force?: boolean }) {
  return apiFetch<ClusterJoinResult>("/cluster/join", { method: "POST", body });
}

export function initCluster(body: ClusterInitRequest) {
  return apiFetch<{ cluster_id: string; admin_key_id: string; mnemonic: string }>("/cluster/init", {
    method: "POST",
    body,
  });
}

export function createClusterTicket(body: {
  admin_passphrase: string;
  preset?: AclPreset;
  acl?: NodeAcl;
  node_expires_in_secs?: number | null;
  ticket_ttl_secs?: number | null;
}) {
  return apiFetch<ClusterTicket>("/cluster/tickets", { method: "POST", body });
}

export function createClusterGrant(body: {
  admin_passphrase: string;
  target_identity: string;
  preset?: AclPreset;
  acl?: NodeAcl;
  node_expires_in_secs?: number | null;
}) {
  return apiFetch<ClusterGrant>("/cluster/grants", { method: "POST", body });
}

export function prepareClusterAdmin(body: PrepareAdminRequest) {
  return apiFetch<{ cluster_id: string; admin_key_id: string; admin_request: string }>(
    "/cluster/admin/prepare",
    { method: "POST", body },
  );
}

export function rootGrantClusterAdmin(body: {
  mnemonic: string;
  admin_request: string;
  expires_in_secs?: number | null;
}) {
  return apiFetch<{ admin_key_id: string; bound_node_id: string; node_admitted: boolean }>("/cluster/root/grant-admin", { method: "POST", body });
}

export function rootRevokeClusterAdmin(body: {
  mnemonic: string;
  admin_key_id: string;
  valid_through_seq?: number | null;
  reason?: string;
  also_revoke_node?: boolean;
}) {
  return apiFetch<{ ok: boolean }>("/cluster/root/revoke-admin", { method: "POST", body });
}

export function rootOverrideClusterNode(body: {
  mnemonic: string;
  node_id: string;
  action: string;
  preset?: AclPreset;
  acl?: NodeAcl;
  expires_at?: number | null;
  expires_in_secs?: number | null;
  reason?: string;
}) {
  return apiFetch<{ ok: boolean }>("/cluster/root/override-node", { method: "POST", body });
}

export function updateClusterNodeAcl(
  nodeId: string,
  body: {
    admin_passphrase: string;
    preset: AclPreset;
    acl?: NodeAcl;
    expires_at?: number | null;
    expires_in_secs?: number | null;
  },
) {
  return apiFetch<{ ok: boolean }>(`/cluster/nodes/${encodeURIComponent(nodeId)}/acl`, { method: "PATCH", body });
}

export function revokeClusterNode(nodeId: string, body: { admin_passphrase: string; reason?: string }) {
  return apiFetch<void>(`/cluster/nodes/${encodeURIComponent(nodeId)}`, { method: "DELETE", body });
}
