import type { TargetedSubmitEvent } from "preact";
import { useEffect, useState } from "preact/hooks";
import { ApiError, apiFetch, errorMessage, formatBytesCompact, formatDuration, formatRate } from "../api.ts";
import { formatRelTimeLoc, formatShortTimeLoc, useI18n } from "../i18n.ts";
import type { Msg } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import { CopyBtn } from "../Timeline.tsx";
import type {
  AclPreset,
  CapPrimitives,
  ClusterPeerView,
  ClusterStatus,
  ClusterSyncSummary,
  NodeAcl,
} from "../types.ts";
import { InlineConfirm } from "../ui.tsx";
import type { ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

function natLabelKey(nat?: string): Msg {
  if (nat === "cone") return "Cone NAT";
  if (nat === "symmetric") return "Symmetric NAT";
  return "NAT unknown";
}

function shortRelayHost(url: string | null | undefined): string {
  if (!url) return "";
  try {
    return new URL(url).host;
  } catch {
    return url;
  }
}

function formatMs(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  return ms < 10 ? `${ms.toFixed(1)}ms` : `${Math.round(ms)}ms`;
}

function defaultAclForPreset(preset: AclPreset): NodeAcl {
  if (preset === "admin" || preset === "member") {
    return {
      data: {
        catalog_read: true,
        catalog_write: true,
        secrets_read: true,
        secrets_write: true,
        sessions_read: true,
        sessions_write: true,
      },
      exec: { control: true, run: true },
      cap: {
        invoke_targets: { mode: "any" },
        invoke_primitives: { fs: true, http: true, proc: true, mcp: true, mygo_api: true },
        provide_callers: { mode: "any" },
        provide_primitives: { fs: true, http: true, proc: true, mcp: true, mygo_api: true },
      },
      allow_relay: true,
    };
  }
  if (preset === "observer") {
    return {
      data: {
        catalog_read: true,
        catalog_write: false,
        secrets_read: false,
        secrets_write: false,
        sessions_read: true,
        sessions_write: false,
      },
      exec: { control: false, run: false },
      cap: {
        invoke_targets: { mode: "none" },
        invoke_primitives: { fs: false, http: false, proc: false, mcp: false, mygo_api: false },
        provide_callers: { mode: "none" },
        provide_primitives: { fs: false, http: false, proc: false, mcp: false, mygo_api: false },
      },
      allow_relay: false,
    };
  }
  return {
    data: {
      catalog_read: false,
      catalog_write: false,
      secrets_read: false,
      secrets_write: false,
      sessions_read: false,
      sessions_write: false,
    },
    exec: { control: false, run: false },
    cap: {
      invoke_targets: { mode: "none" },
      invoke_primitives: { fs: false, http: false, proc: false, mcp: false, mygo_api: false },
      provide_callers: { mode: "any" },
      provide_primitives: { fs: true, http: true, proc: true, mcp: true, mygo_api: false },
    },
    allow_relay: false,
  };
}

function presetLabelKey(preset: AclPreset): Msg {
  switch (preset) {
    case "admin":
      return "Admin";
    case "member":
      return "Member";
    case "worker":
      return "Worker";
    case "observer":
      return "Observer";
    default:
      return "Custom";
  }
}

function presetPillCls(preset: AclPreset, isAdmin?: boolean): string {
  if (isAdmin || preset === "admin") return "pill-succeeded";
  if (preset === "worker") return "pill-paused";
  return "";
}

function summarizeProvidedCaps(p: CapPrimitives): string[] {
  const out: string[] = [];
  if (p.fs) out.push("fs");
  if (p.http) out.push("http");
  if (p.proc) out.push("proc");
  if (p.mcp) out.push("mcp");
  if (p.mygo_api) out.push("mygo_api");
  return out;
}

const PRIM_KEYS: Array<keyof CapPrimitives> = ["fs", "http", "proc", "mcp", "mygo_api"];

function parseExpirySecs(choice: string): number | null {
  switch (choice) {
    case "1h":
      return 3600;
    case "24h":
      return 86400;
    case "7d":
      return 7 * 86400;
    case "30d":
      return 30 * 86400;
    default:
      return null;
  }
}

export function ClusterTab({ onClusterChanged, onToast }: { onClusterChanged: () => void; onToast?: ToastFn }) {
  const { locale, t } = useI18n();
  const [status, setStatus] = useState<ClusterStatus | null>(null);
  const [selfName, setSelfName] = useState("");
  const [selfDesc, setSelfDesc] = useState("");
  const [selfDomain, setSelfDomain] = useState("");
  const [selfIdentity, setSelfIdentity] = useState("");

  // Standalone create cluster
  const [initPassphrase, setInitPassphrase] = useState("");
  const [initLabel, setInitLabel] = useState("");
  const [busyInit, setBusyInit] = useState(false);
  const [createdMnemonic, setCreatedMnemonic] = useState("");

  // Join token
  const [joinToken, setJoinToken] = useState("");
  const [pendingForceToken, setPendingForceToken] = useState("");
  const [busyJoin, setBusyJoin] = useState(false);

  // Issue ticket / offline grant
  const [enrollMode, setEnrollMode] = useState<"none" | "ticket" | "grant">("none");
  const [enrollPreset, setEnrollPreset] = useState<AclPreset>("worker");
  const [enrollAcl, setEnrollAcl] = useState<NodeAcl>(() => defaultAclForPreset("worker"));
  const [enrollExpiry, setEnrollExpiry] = useState("never");
  const [ticketTtlSecs, setTicketTtlSecs] = useState(600);
  const [grantTargetIdentity, setGrantTargetIdentity] = useState("");
  const [enrollPassphrase, setEnrollPassphrase] = useState("");
  const [busyEnroll, setBusyEnroll] = useState(false);
  const [issuedToken, setIssuedToken] = useState("");
  const [issuedKind, setIssuedKind] = useState<"ticket" | "grant" | null>(null);

  // Per-peer ACL edit / revoke
  const [editingPeerId, setEditingPeerId] = useState<string | null>(null);
  const [editPreset, setEditPreset] = useState<AclPreset>("worker");
  const [editAcl, setEditAcl] = useState<NodeAcl>(() => defaultAclForPreset("worker"));
  const [editExpiry, setEditExpiry] = useState("keep");
  const [editPassphrase, setEditPassphrase] = useState("");
  const [busyAcl, setBusyAcl] = useState(false);

  const [revokingPeerId, setRevokingPeerId] = useState<string | null>(null);
  const [revokeReason, setRevokeReason] = useState("");
  const [revokePassphrase, setRevokePassphrase] = useState("");
  const [busyRevoke, setBusyRevoke] = useState(false);

  // Admin & Root Governance
  const [prepPassphrase, setPrepPassphrase] = useState("");
  const [prepLabel, setPrepLabel] = useState("");
  const [busyPrep, setBusyPrep] = useState(false);
  const [preparedRequest, setPreparedRequest] = useState("");

  const [grantAdminReq, setGrantAdminReq] = useState("");
  const [grantAdminMnemonic, setGrantAdminMnemonic] = useState("");
  const [busyGrantAdmin, setBusyGrantAdmin] = useState(false);

  const [revokeAdminId, setRevokeAdminId] = useState("");
  const [revokeAdminSeq, setRevokeAdminSeq] = useState("");
  const [revokeAdminReason, setRevokeAdminReason] = useState("");
  const [revokeAdminAlsoNode, setRevokeAdminAlsoNode] = useState(true);
  const [revokeAdminMnemonic, setRevokeAdminMnemonic] = useState("");
  const [busyRevokeAdmin, setBusyRevokeAdmin] = useState(false);

  const [overrideNodeId, setOverrideNodeId] = useState("");
  const [overrideAction, setOverrideAction] = useState<"revoke" | "set_acl">("revoke");
  const [overridePreset, setOverridePreset] = useState<AclPreset>("worker");
  const [overrideReason, setOverrideReason] = useState("");
  const [overrideMnemonic, setOverrideMnemonic] = useState("");
  const [busyOverride, setBusyOverride] = useState(false);

  const [busySync, setBusySync] = useState(false);
  const [busySave, setBusySave] = useState(false);
  const [busyLeave, setBusyLeave] = useState(false);
  const [confirmLeave, setConfirmLeave] = useState(false);
  const [notice, setNotice] = useState("");
  const [err, setErr] = useState("");

  const load = async () => {
    const st = await apiFetch<ClusterStatus>("/cluster");
    setStatus(st);
    setSelfName(st.self.name);
    setSelfDesc(st.self.description);
    setSelfDomain(st.self.domain || "");
  };

  useEffect(() => {
    load().catch((e) => setErr(errorMessage(e)));
  }, []);

  const selfDirty = Boolean(
    status &&
      (selfName !== status.self.name ||
        selfDesc !== status.self.description ||
        selfDomain.trim() !== (status.self.domain || ""))
  );

  const saveSelf = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!selfDirty || busySave) return;
    setErr("");
    setNotice("");
    setBusySave(true);
    try {
      await apiFetch("/cluster/self", {
        method: "PATCH",
        body: { name: selfName, description: selfDesc, domain: selfDomain.trim() },
      });
      await load();
      onClusterChanged();
      onToast?.(t("Node info saved"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusySave(false);
    }
  };

  const toggleIdentity = async () => {
    if (selfIdentity) {
      setSelfIdentity("");
      return;
    }
    setErr("");
    try {
      const res = await apiFetch<{ identity: string }>("/cluster/identity");
      setSelfIdentity(res.identity);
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

  const handleInitCluster = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!initPassphrase || busyInit) return;
    setErr("");
    setNotice("");
    setBusyInit(true);
    try {
      const res = await apiFetch<{ cluster_id: string; admin_key_id: string; mnemonic: string }>("/cluster/init", {
        method: "POST",
        body: {
          admin_passphrase: initPassphrase,
          label: initLabel.trim() || null,
        },
      });
      setInitPassphrase("");
      setInitLabel("");
      setCreatedMnemonic(res.mnemonic);
      await load();
      onClusterChanged();
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyInit(false);
    }
  };

  const onSelectEnrollPreset = (p: AclPreset) => {
    setEnrollPreset(p);
    setEnrollAcl(defaultAclForPreset(p));
  };

  const handleEnrollSubmit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!enrollPassphrase || busyEnroll) return;
    setErr("");
    setNotice("");
    setBusyEnroll(true);
    try {
      const expSecs = parseExpirySecs(enrollExpiry);
      if (enrollMode === "ticket") {
        const res = await apiFetch<{ ticket: string }>("/cluster/tickets", {
          method: "POST",
          body: {
            admin_passphrase: enrollPassphrase,
            preset: enrollPreset,
            acl: enrollAcl,
            node_expires_in_secs: expSecs,
            ticket_ttl_secs: ticketTtlSecs,
          },
        });
        setIssuedToken(res.ticket);
        setIssuedKind("ticket");
      } else if (enrollMode === "grant") {
        const res = await apiFetch<{ grant: string }>("/cluster/grants", {
          method: "POST",
          body: {
            admin_passphrase: enrollPassphrase,
            target_identity: grantTargetIdentity.trim(),
            preset: enrollPreset,
            acl: enrollAcl,
            node_expires_in_secs: expSecs,
          },
        });
        setIssuedToken(res.grant);
        setIssuedKind("grant");
        setGrantTargetIdentity("");
      }
      setEnrollPassphrase("");
      await load();
      onClusterChanged();
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyEnroll(false);
    }
  };

  const joinWithToken = async (tok: string, force: boolean) => {
    setErr("");
    setNotice("");
    setBusyJoin(true);
    try {
      const res = await apiFetch<{
        joined: boolean;
        cluster_id: string;
        preset: AclPreset;
        peer: { name: string; node_id: string };
        renamed?: {
          node: { from: string; to: string } | null;
          providers: Array<{ id: string; from: string; to: string }>;
          mcp_servers: Array<{ id: string; from: string; to: string }>;
        };
      }>("/cluster/join", {
        method: "POST",
        body: force ? { token: tok, force: true } : { token: tok },
      });
      setJoinToken("");
      setPendingForceToken("");
      const renamedParts: string[] = [];
      if (res.renamed?.node) {
        renamedParts.push(`${t("Node")} ${res.renamed.node.from} → ${res.renamed.node.to}`);
      }
      for (const p of res.renamed?.providers ?? []) {
        renamedParts.push(`${t("Provider")} ${p.from} → ${p.to}`);
      }
      for (const m of res.renamed?.mcp_servers ?? []) {
        renamedParts.push(`${t("MCP")} ${m.from} → ${m.to}`);
      }
      const baseNotice = `${t("Joined cluster via")} ${res.peer.name || res.peer.node_id} (${t(presetLabelKey(res.preset))})`;
      setNotice(
        renamedParts.length > 0
          ? `${baseNotice} · ${t("Auto-renamed due to name conflicts:")} ${renamedParts.join(", ")}`
          : baseNotice
      );
      await load();
      onClusterChanged();
    } catch (ex) {
      if (ex instanceof ApiError && ex.status === 409 && !force) {
        setPendingForceToken(tok);
      }
      setErr(errorMessage(ex));
    } finally {
      setBusyJoin(false);
    }
  };

  const submitJoin = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const tok = joinToken.trim();
    if (!tok) return;
    await joinWithToken(tok, false);
  };

  const startEditPeer = (p: ClusterPeerView) => {
    setRevokingPeerId(null);
    setEditingPeerId(p.node_id);
    setEditPreset(p.preset);
    setEditAcl(JSON.parse(JSON.stringify(p.acl)) as NodeAcl);
    setEditExpiry("keep");
    setEditPassphrase("");
  };

  const submitEditAcl = async (e: TargetedSubmitEvent<HTMLFormElement>, p: ClusterPeerView) => {
    e.preventDefault();
    if (!editPassphrase || busyAcl) return;
    setErr("");
    setNotice("");
    setBusyAcl(true);
    try {
      const body: Record<string, unknown> = {
        admin_passphrase: editPassphrase,
        preset: editPreset,
        acl: editAcl,
      };
      if (editExpiry === "keep") {
        body.expires_at = p.expires_at;
      } else if (editExpiry === "never") {
        body.expires_at = null;
      } else {
        body.expires_in_secs = parseExpirySecs(editExpiry);
      }
      await apiFetch(`/cluster/nodes/${encodeURIComponent(p.node_id)}/acl`, {
        method: "PATCH",
        body,
      });
      setEditingPeerId(null);
      setEditPassphrase("");
      await load();
      onClusterChanged();
      onToast?.(t("ACL updated"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyAcl(false);
    }
  };

  const submitRevokePeer = async (e: TargetedSubmitEvent<HTMLFormElement>, nodeId: string) => {
    e.preventDefault();
    if (!revokePassphrase || busyRevoke) return;
    setErr("");
    setNotice("");
    setBusyRevoke(true);
    try {
      await apiFetch(`/cluster/nodes/${encodeURIComponent(nodeId)}`, {
        method: "DELETE",
        body: { admin_passphrase: revokePassphrase, reason: revokeReason.trim() },
      });
      setRevokingPeerId(null);
      setRevokePassphrase("");
      setRevokeReason("");
      await load();
      onClusterChanged();
      onToast?.(t("Node revoked"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyRevoke(false);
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
      setSelfDomain(st.self.domain || "");
      setIssuedToken("");
      setIssuedKind(null);
      setEnrollMode("none");
      setPendingForceToken("");
      setPreparedRequest("");
      setConfirmLeave(false);
      setNotice(t("Left cluster and returned to standalone mode."));
      onClusterChanged();
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyLeave(false);
    }
  };

  const handlePrepareAdmin = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!prepPassphrase || busyPrep) return;
    setErr("");
    setNotice("");
    setBusyPrep(true);
    try {
      const res = await apiFetch<{ admin_request: string }>("/cluster/admin/prepare", {
        method: "POST",
        body: {
          admin_passphrase: prepPassphrase,
          label: prepLabel.trim() || null,
        },
      });
      setPrepPassphrase("");
      setPrepLabel("");
      setPreparedRequest(res.admin_request);
      await load();
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyPrep(false);
    }
  };

  const handleRootGrantAdmin = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!grantAdminReq.trim() || !grantAdminMnemonic.trim() || busyGrantAdmin) return;
    setErr("");
    setNotice("");
    setBusyGrantAdmin(true);
    try {
      await apiFetch("/cluster/root/grant-admin", {
        method: "POST",
        body: {
          mnemonic: grantAdminMnemonic.trim(),
          admin_request: grantAdminReq.trim(),
        },
      });
      setGrantAdminReq("");
      setGrantAdminMnemonic("");
      await load();
      onClusterChanged();
      onToast?.(t("Admin granted"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyGrantAdmin(false);
    }
  };

  const handleRootRevokeAdmin = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!revokeAdminId || !revokeAdminMnemonic.trim() || busyRevokeAdmin) return;
    setErr("");
    setNotice("");
    setBusyRevokeAdmin(true);
    try {
      const trimmedSeq = revokeAdminSeq.trim();
      const seqNum = trimmedSeq === "" ? null : Number(trimmedSeq);
      await apiFetch("/cluster/root/revoke-admin", {
        method: "POST",
        body: {
          mnemonic: revokeAdminMnemonic.trim(),
          admin_key_id: revokeAdminId,
          valid_through_seq: seqNum != null && Number.isFinite(seqNum) ? seqNum : null,
          reason: revokeAdminReason.trim(),
          also_revoke_node: revokeAdminAlsoNode,
        },
      });
      setRevokeAdminMnemonic("");
      setRevokeAdminReason("");
      setRevokeAdminSeq("");
      await load();
      onClusterChanged();
      onToast?.(t("Admin revoked"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyRevokeAdmin(false);
    }
  };

  const handleRootOverride = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!overrideNodeId || !overrideMnemonic.trim() || busyOverride) return;
    setErr("");
    setNotice("");
    setBusyOverride(true);
    try {
      await apiFetch("/cluster/root/override-node", {
        method: "POST",
        body: {
          mnemonic: overrideMnemonic.trim(),
          node_id: overrideNodeId,
          action: overrideAction,
          preset: overrideAction === "set_acl" ? overridePreset : null,
          reason: overrideReason.trim(),
        },
      });
      setOverrideMnemonic("");
      setOverrideReason("");
      await load();
      onClusterChanged();
      onToast?.(t("Root override applied"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyOverride(false);
    }
  };

  const isClustered = status?.mode === "cluster";
  const activeAdmins = (status?.admins || []).filter((a) => !a.revoked);

  return (
    <div class="tab-stack">
      {err && <div class="err-inline">{err}</div>}
      {notice && <div class="probe-box probe-ok small">{notice}</div>}

      {createdMnemonic && (
        <section class="panel" style="border-color: var(--warn, #d97706)">
          <div class="panel-head">
            <h4>{t("Root Recovery Mnemonic (shown once)")}</h4>
            <CopyBtn text={createdMnemonic} label={t("Copy")} />
          </div>
          <div class="small muted">
            {t("Write down these 24 words offline. They derive the post-quantum Root key (SLH-DSA) and are never stored on disk.")}
          </div>
          <textarea rows={3} readOnly class="mono small" value={createdMnemonic} />
          <div class="row gap-1">
            <button
              type="button"
              class="btn-primary btn-xs"
              onClick={() => setCreatedMnemonic("")}
            >
              {t("I have backed up the 24-word mnemonic")}
            </button>
          </div>
        </section>
      )}

      {status?.self.revoked && (
        <div class="err-inline">
          {t("This node has been revoked from the cluster. Leave cluster to return to standalone mode.")}
        </div>
      )}

      <section class="panel">
        <div class="panel-head">
          <div class="row gap-1" style="flex-wrap:wrap">
            <h4>{t("This Node")}</h4>
            {status && (
              <span class={`pill ${isClustered ? "pill-succeeded" : ""}`}>
                {isClustered ? t("Clustered") : t("Standalone")}
              </span>
            )}
            {status && isClustered && (
              <span class={`pill ${presetPillCls(status.self.preset, status.self.is_active_admin)}`}>
                {t(presetLabelKey(status.self.preset))}
              </span>
            )}
            {status?.self.is_active_admin && (
              <span class="pill pill-succeeded">{t("Active Admin")}</span>
            )}
            {status?.self.cap_ceiling.worker_mode && (
              <span class="pill pill-paused">{t("Worker Ceiling")}</span>
            )}
            {status?.self.local_only && <span class="pill">{t("Local-only")}</span>}
          </div>
          <div class="row gap-1">
            <button type="button" class="btn-ghost btn-xs" onClick={toggleIdentity}>
              {selfIdentity ? t("Hide Identity") : t("Show Identity")}
            </button>
            {isClustered && (
              <button type="button" class="btn-ghost btn-xs" disabled={busySync} onClick={triggerSync}>
                <Icon n="refresh" s={12} />
                <span>{busySync ? t("Syncing…") : t("Sync Now")}</span>
              </button>
            )}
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
            {isClustered && (
              <div class="row gap-1 small" style="min-width:0">
                <span class="muted" style="flex-shrink:0;white-space:nowrap">{t("Cluster ID")}:</span>
                <code class="md-inline-code mono truncate" style="min-width:0;flex:1">{status.cluster_id}</code>
                <CopyBtn text={status.cluster_id} />
                <span class="pill mono">{t("Gov rev")} #{status.gov_rev}</span>
                {status.active_ticket_count > 0 && (
                  <span class="pill mono">{t("Pending tickets")}: {status.active_ticket_count}</span>
                )}
              </div>
            )}
            {selfIdentity && (
              <div class="form-box">
                <div class="row gap-1" style="justify-content:space-between">
                  <span class="small muted">{t("Node Identity")} (mygo-identity-v1)</span>
                  <CopyBtn text={selfIdentity} label={t("Copy")} />
                </div>
                <textarea rows={2} readOnly class="mono small" value={selfIdentity} />
              </div>
            )}
            <div class="meta-inline small">
              <span class={`pill mono ${status.self.p2p_port != null ? "pill-succeeded" : ""}`}>
                {status.self.p2p_port != null
                  ? `P2P UDP :${status.self.p2p_port}`
                  : `P2P ${t("standby")} · UDP :${status.self.default_p2p_port}`}
              </span>
              {status.self.domain && <span class="pill mono">{status.self.domain}</span>}
              {status.self.net && (
                <>
                  <span class={`pill ${status.self.net.nat_v4 === "symmetric" ? "pill-paused" : ""}`}>
                    IPv4: {t(natLabelKey(status.self.net.nat_v4))}
                  </span>
                  {status.self.net.udp_v4 && <span class="pill mono">UDPv4</span>}
                  {status.self.net.udp_v6 && <span class="pill mono">UDPv6</span>}
                  {status.self.net.preferred_relay && (
                    <span class="pill mono" title={status.self.net.preferred_relay}>
                      {t("Relay")}: {shortRelayHost(status.self.net.preferred_relay)}
                      {(() => {
                        const hit = status.self.net?.relay_latencies.find(
                          (r) => r.url === status.self.net?.preferred_relay
                        );
                        return hit ? ` ${formatMs(hit.rtt_ms)}` : "";
                      })()}
                    </span>
                  )}
                  {status.self.net.captive_portal && (
                    <span class="pill pill-failed">{t("Captive portal detected")}</span>
                  )}
                </>
              )}
              {status.self.hlc_drift_ms != null && (
                <span
                  class={`pill mono ${Math.abs(status.self.hlc_drift_ms) > 100 ? "pill-paused" : ""}`}
                  title={t("HLC drift")}
                >
                  {t("HLC drift")}: {status.self.hlc_drift_ms >= 0 ? "+" : ""}{status.self.hlc_drift_ms}ms
                </span>
              )}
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
              <label class="field">
                <span>{t("Domain (optional)")}</span>
                <input
                  value={selfDomain}
                  placeholder="home.example.com"
                  onInput={(e) => setSelfDomain(e.currentTarget.value)}
                />
                <span class="muted xs">
                  {t("Dynamic public hostname; resolves _mygo._udp.<domain> SRV then A/AAAA")}
                </span>
              </label>
              <div class="row gap-1">
                <button type="submit" class="btn-primary btn-xs" disabled={!selfDirty || busySave}>
                  {busySave ? t("Saving…") : t("Save")}
                </button>
              </div>
            </form>
            <details class="release-settings-details">
              <summary class="release-settings-summary">
                <Icon n="chevron" s={12} cls="chev" />
                <span>{t("Network & NAT")}</span>
                <span style="margin-left:auto" onClick={(e) => e.stopPropagation()}>
                  <CopyBtn text={JSON.stringify(status, null, 2)} label={t("Copy JSON")} />
                </span>
              </summary>
              <div class="obs-detail-stack small" style="padding-top:8px">
                <div class="obs-kv-grid mono xs">
                  <div class="obs-kv">
                    <span class="muted">{t("P2P port")}</span>
                    <span>
                      {status.self.p2p_port != null
                        ? `udp :${status.self.p2p_port}`
                        : `${t("standby")} (default udp :${status.self.default_p2p_port})`}
                    </span>
                  </div>
                  <div class="obs-kv">
                    <span class="muted">iroh ID</span>
                    <span class="truncate">{status.self.iroh_endpoint_id}</span>
                  </div>
                  {status.self.bound_addrs.length > 0 && (
                    <div class="obs-kv">
                      <span class="muted">{t("Bound UDP")}</span>
                      <span>{status.self.bound_addrs.join(", ")}</span>
                    </div>
                  )}
                  {status.self.public_addrs.length > 0 && (
                    <div class="obs-kv">
                      <span class="muted">{t("Public addrs")}</span>
                      <span>{status.self.public_addrs.join(", ")}</span>
                    </div>
                  )}
                  {status.self.net && (
                    <>
                      <div class="obs-kv">
                        <span class="muted">NATv4 / NATv6</span>
                        <span>{status.self.net.nat_v4} / {status.self.net.nat_v6}</span>
                      </div>
                      {status.self.net.global_v4 && (
                        <div class="obs-kv">
                          <span class="muted">Global v4</span>
                          <span>{status.self.net.global_v4}</span>
                        </div>
                      )}
                      {status.self.net.global_v6 && (
                        <div class="obs-kv">
                          <span class="muted">Global v6</span>
                          <span>{status.self.net.global_v6}</span>
                        </div>
                      )}
                    </>
                  )}
                </div>
                {status.self.net && status.self.net.relay_latencies.length > 0 && (
                  <div class="obs-section">
                    <div class="muted xs">{t("Relay latencies")}</div>
                    <div class="meta-inline mono xs">
                      {status.self.net.relay_latencies.map((r) => (
                        <span
                          key={r.url}
                          class={`pill ${r.url === status.self.net?.preferred_relay ? "pill-succeeded" : ""}`}
                          title={r.url}
                        >
                          {shortRelayHost(r.url)} {formatMs(r.rtt_ms)}
                        </span>
                      ))}
                    </div>
                  </div>
                )}
                {status.self.iroh_metrics && (
                  <details class="obs-l3-details">
                    <summary class="obs-l3-summary xs" style="justify-content:flex-start">
                      <Icon n="chevron" s={11} cls="chev" />
                      <span>{t("iroh lifetime metrics")}</span>
                    </summary>
                    <div class="obs-kv-grid mono xs" style="padding-top:6px">
                      <div class="obs-kv">
                        <span class="muted">Holepunch</span>
                        <span>{status.self.iroh_metrics.holepunch_attempts}</span>
                      </div>
                      <div class="obs-kv">
                        <span class="muted">Conns (dir/open/close)</span>
                        <span>
                          {status.self.iroh_metrics.num_conns_direct} / {status.self.iroh_metrics.num_conns_opened} / {status.self.iroh_metrics.num_conns_closed}
                        </span>
                      </div>
                      <div class="obs-kv">
                        <span class="muted">IPv4 TX / RX</span>
                        <span>
                          {formatBytesCompact(status.self.iroh_metrics.send_ipv4)} / {formatBytesCompact(status.self.iroh_metrics.recv_data_ipv4)}
                        </span>
                      </div>
                      <div class="obs-kv">
                        <span class="muted">IPv6 TX / RX</span>
                        <span>
                          {formatBytesCompact(status.self.iroh_metrics.send_ipv6)} / {formatBytesCompact(status.self.iroh_metrics.recv_data_ipv6)}
                        </span>
                      </div>
                      <div class="obs-kv">
                        <span class="muted">Relay TX / RX</span>
                        <span>
                          {formatBytesCompact(status.self.iroh_metrics.send_relay)} / {formatBytesCompact(status.self.iroh_metrics.recv_data_relay)}
                        </span>
                      </div>
                    </div>
                  </details>
                )}
              </div>
            </details>
          </>
        )}
      </section>

      {status && !isClustered && (
        <section class="panel">
          <div class="panel-head">
            <h4>{t("Create Private Cluster")}</h4>
          </div>
          <div class="small muted">
            {t("Create a private post-quantum cluster or join one with a ticket / offline grant.")}
          </div>
          <form class="form-box" onSubmit={handleInitCluster}>
            <div class="grid-2">
              <label class="field">
                <span>{t("Admin passphrase (min 8 chars)")}</span>
                <input
                  type="password"
                  autocomplete="new-password"
                  value={initPassphrase}
                  onInput={(e) => setInitPassphrase(e.currentTarget.value)}
                />
              </label>
              <label class="field">
                <span>{t("Admin label (optional)")}</span>
                <input
                  value={initLabel}
                  placeholder={status.self.name}
                  onInput={(e) => setInitLabel(e.currentTarget.value)}
                />
              </label>
            </div>
            <div class="row gap-1">
              <button
                type="submit"
                class="btn-primary btn-xs"
                disabled={busyInit || initPassphrase.length < 8}
              >
                {busyInit ? t("Creating…") : t("Create Cluster")}
              </button>
            </div>
          </form>

          <form class="row gap-1" onSubmit={submitJoin}>
            <input
              style="flex:1"
              placeholder={t("Paste ticket or offline grant…")}
              value={joinToken}
              onInput={(e) => {
                setJoinToken(e.currentTarget.value);
                if (pendingForceToken) setPendingForceToken("");
              }}
            />
            <button type="submit" class="btn-primary btn-xs" disabled={busyJoin || !joinToken.trim()}>
              {busyJoin ? t("Joining…") : t("Join")}
            </button>
          </form>
        </section>
      )}

      {status && isClustered && (
        <>
          <section class="panel">
            <div class="panel-head">
              <h4>{t("Peers & Join")}</h4>
              <div class="row gap-1" style="flex-wrap:wrap">
                {status.self.is_active_admin && (
                  <>
                    <button
                      type="button"
                      class={enrollMode === "ticket" ? "btn-primary btn-xs" : "btn-ghost btn-xs"}
                      onClick={() => setEnrollMode(enrollMode === "ticket" ? "none" : "ticket")}
                    >
                      {t("Issue Ticket")}
                    </button>
                    <button
                      type="button"
                      class={enrollMode === "grant" ? "btn-primary btn-xs" : "btn-ghost btn-xs"}
                      onClick={() => setEnrollMode(enrollMode === "grant" ? "none" : "grant")}
                    >
                      {t("Offline Grant")}
                    </button>
                  </>
                )}
                {confirmLeave ? (
                  <InlineConfirm
                    confirmLabel={busyLeave ? t("Leaving…") : t("Confirm?")}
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
                    {t("Leave Cluster")}
                  </button>
                )}
              </div>
            </div>

            {status.self.is_active_admin && enrollMode !== "none" && (
              <form class="form-box" onSubmit={handleEnrollSubmit}>
                {enrollMode === "grant" && (
                  <label class="field">
                    <span>{t("Target node identity (mygo-identity-v1:...)")}</span>
                    <input
                      value={grantTargetIdentity}
                      placeholder="mygo-identity-v1:..."
                      onInput={(e) => setGrantTargetIdentity(e.currentTarget.value)}
                    />
                  </label>
                )}
                <div class="grid-2">
                  <label class="field">
                    <span>{t("Role Preset")}</span>
                    <select
                      value={enrollPreset}
                      onChange={(e) => onSelectEnrollPreset(e.currentTarget.value as AclPreset)}
                    >
                      <option value="worker">{t("Worker")}</option>
                      <option value="member">{t("Member")}</option>
                      <option value="observer">{t("Observer")}</option>
                      <option value="custom">{t("Custom")}</option>
                    </select>
                  </label>
                  <label class="field">
                    <span>{t("Node Expiry")}</span>
                    <select value={enrollExpiry} onChange={(e) => setEnrollExpiry(e.currentTarget.value)}>
                      <option value="never">{t("Never")}</option>
                      <option value="1h">{t("1 hour")}</option>
                      <option value="24h">{t("24 hours")}</option>
                      <option value="7d">{t("7 days")}</option>
                      <option value="30d">{t("30 days")}</option>
                    </select>
                  </label>
                </div>

                <div class="field">
                  <span>{t("Remote Capabilities Provided")}</span>
                  <div class="row gap-1" style="flex-wrap:wrap">
                    {PRIM_KEYS.map((k) => (
                      <label key={k} class="row gap-1 small mono">
                        <input
                          type="checkbox"
                          checked={enrollAcl.cap.provide_primitives[k]}
                          onChange={(e) =>
                            setEnrollAcl({
                              ...enrollAcl,
                              cap: {
                                ...enrollAcl.cap,
                                provide_callers:
                                  e.currentTarget.checked && enrollAcl.cap.provide_callers.mode === "none"
                                    ? { mode: "any" }
                                    : enrollAcl.cap.provide_callers,
                                provide_primitives: {
                                  ...enrollAcl.cap.provide_primitives,
                                  [k]: e.currentTarget.checked,
                                },
                              },
                            })
                          }
                        />
                        <span>{k}</span>
                      </label>
                    ))}
                  </div>
                </div>

                {enrollPreset === "custom" && (
                  <div class="field">
                    <span>{t("Data Sync Scopes")} / {t("Session Execution")}</span>
                    <div class="row gap-1" style="flex-wrap:wrap">
                      {(
                        [
                          ["catalog_read", t("Catalog R")],
                          ["catalog_write", t("Catalog W")],
                          ["secrets_read", t("Secrets R")],
                          ["secrets_write", t("Secrets W")],
                          ["sessions_read", t("Sessions R")],
                          ["sessions_write", t("Sessions W")],
                        ] as const
                      ).map(([field, label]) => (
                        <label key={field} class="row gap-1 small">
                          <input
                            type="checkbox"
                            checked={enrollAcl.data[field]}
                            onChange={(e) =>
                              setEnrollAcl({
                                ...enrollAcl,
                                data: { ...enrollAcl.data, [field]: e.currentTarget.checked },
                              })
                            }
                          />
                          <span>{label}</span>
                        </label>
                      ))}
                      <label class="row gap-1 small">
                        <input
                          type="checkbox"
                          checked={enrollAcl.exec.control}
                          onChange={(e) =>
                            setEnrollAcl({
                              ...enrollAcl,
                              exec: { ...enrollAcl.exec, control: e.currentTarget.checked },
                            })
                          }
                        />
                        <span>{t("Control")}</span>
                      </label>
                      <label class="row gap-1 small">
                        <input
                          type="checkbox"
                          checked={enrollAcl.exec.run}
                          onChange={(e) =>
                            setEnrollAcl({
                              ...enrollAcl,
                              exec: { ...enrollAcl.exec, run: e.currentTarget.checked },
                            })
                          }
                        />
                        <span>{t("Run")}</span>
                      </label>
                      <label class="row gap-1 small">
                        <input
                          type="checkbox"
                          checked={enrollAcl.cap.invoke_targets.mode === "any"}
                          onChange={(e) =>
                            setEnrollAcl({
                              ...enrollAcl,
                              cap: {
                                ...enrollAcl.cap,
                                invoke_targets: e.currentTarget.checked ? { mode: "any" } : { mode: "none" },
                                invoke_primitives: e.currentTarget.checked
                                  ? { fs: true, http: true, proc: true, mcp: true, mygo_api: true }
                                  : { fs: false, http: false, proc: false, mcp: false, mygo_api: false },
                              },
                            })
                          }
                        />
                        <span>{t("Invoke caps")}</span>
                      </label>
                      <label class="row gap-1 small">
                        <input
                          type="checkbox"
                          checked={enrollAcl.allow_relay}
                          onChange={(e) =>
                            setEnrollAcl({ ...enrollAcl, allow_relay: e.currentTarget.checked })
                          }
                        />
                        <span>{t("Allow relay")}</span>
                      </label>
                    </div>
                  </div>
                )}

                <div class="grid-2">
                  <label class="field">
                    <span>{t("Admin passphrase")}</span>
                    <input
                      type="password"
                      autocomplete="current-password"
                      value={enrollPassphrase}
                      onInput={(e) => setEnrollPassphrase(e.currentTarget.value)}
                    />
                  </label>
                  {enrollMode === "ticket" && (
                    <label class="field">
                      <span>{t("Ticket TTL")}</span>
                      <select
                        value={String(ticketTtlSecs)}
                        onChange={(e) => setTicketTtlSecs(Number(e.currentTarget.value))}
                      >
                        <option value="600">{t("10 min")}</option>
                        <option value="1800">{t("30 min")}</option>
                        <option value="3600">{t("60 min")}</option>
                      </select>
                    </label>
                  )}
                </div>

                <div class="row gap-1">
                  <button
                    type="submit"
                    class="btn-primary btn-xs"
                    disabled={
                      busyEnroll ||
                      !enrollPassphrase ||
                      (enrollMode === "grant" && !grantTargetIdentity.trim())
                    }
                  >
                    {busyEnroll
                      ? t("Issuing…")
                      : enrollMode === "ticket"
                        ? t("Issue Ticket")
                        : t("Offline Grant")}
                  </button>
                  <button type="button" class="btn-ghost btn-xs" onClick={() => setEnrollMode("none")}>
                    {t("Cancel")}
                  </button>
                </div>
              </form>
            )}

            {issuedToken && (
              <div class="form-box">
                <div class="row gap-1" style="justify-content:space-between">
                  <span class="small muted">
                    {issuedKind === "grant" ? t("Offline grant token") : t("One-time enrollment ticket")}
                  </span>
                  <div class="row gap-1">
                    <CopyBtn text={issuedToken} label={t("Copy")} />
                    <button type="button" class="btn-ghost btn-xs" onClick={() => setIssuedToken("")}>
                      ×
                    </button>
                  </div>
                </div>
                <textarea rows={2} readOnly class="mono small" value={issuedToken} />
              </div>
            )}

            <form class="row gap-1" onSubmit={submitJoin}>
              <input
                style="flex:1"
                placeholder={t("Paste ticket or offline grant…")}
                value={joinToken}
                onInput={(e) => {
                  setJoinToken(e.currentTarget.value);
                  if (pendingForceToken) setPendingForceToken("");
                }}
              />
              <button type="submit" class="btn-primary btn-xs" disabled={busyJoin || !joinToken.trim()}>
                {busyJoin ? t("Joining…") : t("Join")}
              </button>
            </form>

            {pendingForceToken && (
              <div class="form-box">
                <div class="small muted">
                  {t("This node already has cluster peers. Switching cluster keeps local data and replaces peer membership.")}
                </div>
                <div class="row gap-1">
                  <button
                    type="button"
                    class="btn-danger btn-xs"
                    disabled={busyJoin}
                    onClick={() => void joinWithToken(pendingForceToken, true)}
                  >
                    {busyJoin ? t("Joining…") : t("Force Switch Cluster")}
                  </button>
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    disabled={busyJoin}
                    onClick={() => setPendingForceToken("")}
                  >
                    {t("Cancel")}
                  </button>
                </div>
              </div>
            )}

            <div class="item-list">
              {status.peers.length === 0 && (
                <div class="empty-hint small">{t("No other nodes in this cluster yet.")}</div>
              )}
              {status.peers.map((p) => {
                const conn = p.connection;
                const pathPillCls =
                  conn?.path_type === "direct"
                    ? "pill-succeeded"
                    : conn?.path_type === "relay" || conn?.path_type === "peer_relay"
                      ? "pill-paused"
                      : "";
                const pathLabel =
                  conn?.path_type === "direct"
                    ? t("Direct")
                    : conn?.path_type === "relay"
                      ? t("Relay")
                      : conn?.path_type === "peer_relay"
                        ? t("Peer relay")
                        : conn?.path_type === "mixed"
                          ? t("Mixed")
                          : conn?.path_type || "";
                const providedCaps = summarizeProvidedCaps(p.acl.cap.provide_primitives);
                const noData =
                  !p.acl.data.catalog_read && !p.acl.data.secrets_read && !p.acl.data.sessions_read;
                const canAdminManage = status.self.is_active_admin && !p.is_admin && !p.revoked;
                const hasDetail = Boolean(conn || p.net || p.sync?.last_sync_at || p.sync?.last_sync_error);

                return (
                  <div key={p.node_id} class="peer-row-wrap" style={p.revoked ? "opacity:0.65" : undefined}>
                    <div class="list-row">
                      <div style="min-width:0;flex:1">
                        <div class="row gap-1" style="flex-wrap:wrap">
                          <strong>{p.name || p.node_id.slice(0, 12)}</strong>
                          {p.revoked ? (
                            <span class="pill pill-failed">{t("Revoked")}</span>
                          ) : p.expired ? (
                            <span class="pill pill-failed">{t("Expired")}</span>
                          ) : (
                            <span class={`pill ${p.online ? "pill-succeeded" : ""}`}>
                              {p.online ? t("online") : t("offline")}
                            </span>
                          )}
                          <span class={`pill ${presetPillCls(p.preset, p.is_admin)}`}>
                            {p.is_admin ? t("Admin") : t(presetLabelKey(p.preset))}
                          </span>
                          {noData && !p.revoked && <span class="pill">{t("No data sync")}</span>}
                          {!p.revoked && providedCaps.length > 0 && (
                            <span class="pill mono">{providedCaps.join("·")}</span>
                          )}
                          {p.expires_at != null && !p.revoked && (
                            <span class="pill mono">
                              {t("Expires")}: {formatShortTimeLoc(p.expires_at, locale)}
                            </span>
                          )}
                          {p.online && conn && pathLabel && (
                            <span class={`pill mono ${pathPillCls}`}>
                              {pathLabel}
                              {conn.rtt_ms != null ? ` ${formatMs(conn.rtt_ms)}` : ""}
                            </span>
                          )}
                          {p.workload && (p.workload.active_sessions > 0 || p.workload.active_tasks > 0) && (
                            <span class="pill mono">
                              {p.workload.active_sessions} {t("sessions")} · {p.workload.active_tasks} {t("tasks")}
                            </span>
                          )}
                          {p.os && <span class="pill mono">{p.os}/{p.arch}</span>}
                          {p.domain && <span class="pill mono">{p.domain}</span>}
                        </div>
                        <div class="meta-inline muted small">
                          <span class="row gap-1">
                            <span class="mono">{p.node_id.slice(0, 16)}…</span>
                            <CopyBtn text={p.node_id} />
                          </span>
                          {p.description && <span class="wrap-anywhere">{p.description}</span>}
                          {p.last_seen_at > 0 && <span>{formatRelTimeLoc(p.last_seen_at, locale)}</span>}
                        </div>
                      </div>
                      {canAdminManage && (
                        <div class="row gap-1">
                          <button
                            type="button"
                            class="btn-ghost btn-xs"
                            onClick={() =>
                              editingPeerId === p.node_id ? setEditingPeerId(null) : startEditPeer(p)
                            }
                          >
                            {t("Edit ACL")}
                          </button>
                          <button
                            type="button"
                            class="btn-danger-muted btn-xs"
                            onClick={() => {
                              setEditingPeerId(null);
                              setRevokingPeerId(revokingPeerId === p.node_id ? null : p.node_id);
                              setRevokePassphrase("");
                              setRevokeReason("");
                            }}
                          >
                            {t("Revoke")}
                          </button>
                        </div>
                      )}
                    </div>

                    {editingPeerId === p.node_id && (
                      <form class="form-box" style="margin:6px 0" onSubmit={(e) => void submitEditAcl(e, p)}>
                        <div class="grid-2">
                          <label class="field">
                            <span>{t("Role Preset")}</span>
                            <select
                              value={editPreset}
                              onChange={(e) => {
                                const next = e.currentTarget.value as AclPreset;
                                setEditPreset(next);
                                if (next !== "custom") setEditAcl(defaultAclForPreset(next));
                              }}
                            >
                              <option value="worker">{t("Worker")}</option>
                              <option value="member">{t("Member")}</option>
                              <option value="observer">{t("Observer")}</option>
                              <option value="custom">{t("Custom")}</option>
                            </select>
                          </label>
                          <label class="field">
                            <span>{t("Node Expiry")}</span>
                            <select value={editExpiry} onChange={(e) => setEditExpiry(e.currentTarget.value)}>
                              <option value="keep">—</option>
                              <option value="never">{t("Never")}</option>
                              <option value="1h">{t("1 hour")}</option>
                              <option value="24h">{t("24 hours")}</option>
                              <option value="7d">{t("7 days")}</option>
                              <option value="30d">{t("30 days")}</option>
                            </select>
                          </label>
                        </div>
                        <div class="field">
                          <span>{t("Remote Capabilities Provided")}</span>
                          <div class="row gap-1" style="flex-wrap:wrap">
                            {PRIM_KEYS.map((k) => (
                              <label key={k} class="row gap-1 small mono">
                                <input
                                  type="checkbox"
                                  checked={editAcl.cap.provide_primitives[k]}
                                  onChange={(e) =>
                                    setEditAcl({
                                      ...editAcl,
                                      cap: {
                                        ...editAcl.cap,
                                        provide_callers:
                                          e.currentTarget.checked && editAcl.cap.provide_callers.mode === "none"
                                            ? { mode: "any" }
                                            : editAcl.cap.provide_callers,
                                        provide_primitives: {
                                          ...editAcl.cap.provide_primitives,
                                          [k]: e.currentTarget.checked,
                                        },
                                      },
                                    })
                                  }
                                />
                                <span>{k}</span>
                              </label>
                            ))}
                          </div>
                        </div>
                        <div class="row gap-1">
                          <input
                            type="password"
                            autocomplete="current-password"
                            style="flex:1"
                            placeholder={t("Admin passphrase")}
                            value={editPassphrase}
                            onInput={(e) => setEditPassphrase(e.currentTarget.value)}
                          />
                          <button type="submit" class="btn-primary btn-xs" disabled={busyAcl || !editPassphrase}>
                            {busyAcl ? t("Saving…") : t("Save ACL")}
                          </button>
                          <button type="button" class="btn-ghost btn-xs" onClick={() => setEditingPeerId(null)}>
                            {t("Cancel")}
                          </button>
                        </div>
                      </form>
                    )}

                    {revokingPeerId === p.node_id && (
                      <form
                        class="form-box"
                        style="margin:6px 0"
                        onSubmit={(e) => void submitRevokePeer(e, p.node_id)}
                      >
                        <div class="grid-2">
                          <input
                            type="password"
                            autocomplete="current-password"
                            placeholder={t("Admin passphrase")}
                            value={revokePassphrase}
                            onInput={(e) => setRevokePassphrase(e.currentTarget.value)}
                          />
                          <input
                            placeholder={t("Reason (optional)")}
                            value={revokeReason}
                            onInput={(e) => setRevokeReason(e.currentTarget.value)}
                          />
                        </div>
                        <div class="row gap-1">
                          <button
                            type="submit"
                            class="btn-danger btn-xs"
                            disabled={busyRevoke || !revokePassphrase}
                          >
                            {busyRevoke ? t("Revoking…") : t("Revoke")}
                          </button>
                          <button type="button" class="btn-ghost btn-xs" onClick={() => setRevokingPeerId(null)}>
                            {t("Cancel")}
                          </button>
                        </div>
                      </form>
                    )}

                    {hasDetail && (
                      <details class="peer-details">
                        <summary class="obs-l3-summary xs">
                          <Icon n="chevron" s={11} cls="chev" />
                          <span>{t("Connection & Paths")}</span>
                          {conn?.selected_addr && (
                            <span class="mono muted truncate">{conn.selected_addr}</span>
                          )}
                          {p.sync?.last_sync_error && (
                            <span class="err-text truncate">{p.sync.last_sync_error}</span>
                          )}
                        </summary>
                        <div class="call-detail small" style="margin:6px 0 8px">
                          {(status.self.net || p.net) && (
                            <div class="meta-inline xs mono">
                              <span class="muted">{t("Dual NAT")}:</span>
                              <span>
                                {t("This node")} ({status.self.net?.nat_v4 ?? "?"}/{status.self.net?.nat_v6 ?? "?"})
                                {" ↔ "}
                                {p.name || p.node_id.slice(0, 8)} ({p.net?.nat_v4 ?? "?"}/{p.net?.nat_v6 ?? "?"})
                              </span>
                            </div>
                          )}
                          {conn && (
                            <div class="obs-kv-grid mono xs">
                              <div class="obs-kv">
                                <span class="muted">Path</span>
                                <span>{conn.selected_addr || "—"}</span>
                              </div>
                              <div class="obs-kv">
                                <span class="muted">RTT / MTU</span>
                                <span>{formatMs(conn.rtt_ms)} / {conn.mtu ?? "—"}</span>
                              </div>
                              <div class="obs-kv">
                                <span class="muted">CWND / BW</span>
                                <span>
                                  {conn.cwnd_bytes != null ? formatBytesCompact(conn.cwnd_bytes) : "—"} / {formatRate(conn.bandwidth_bps)}
                                </span>
                              </div>
                              <div class="obs-kv">
                                <span class="muted">TX / RX</span>
                                <span>
                                  {formatBytesCompact(conn.tx_bytes)} / {formatBytesCompact(conn.rx_bytes)}
                                </span>
                              </div>
                            </div>
                          )}
                          {p.sync && (
                            <div class="meta-inline xs mono muted">
                              <span>{t("Sync status")}:</span>
                              {p.sync.last_sync_at != null && (
                                <span>{formatRelTimeLoc(p.sync.last_sync_at, locale)}</span>
                              )}
                              {p.sync.last_sync_duration_ms != null && (
                                <span>{formatDuration(p.sync.last_sync_duration_ms)}</span>
                              )}
                              {p.sync.catalog_rev_cursor != null && (
                                <span>rev #{p.sync.catalog_rev_cursor}</span>
                              )}
                              {p.sync.last_sync_error && (
                                <span class="err-text">{p.sync.last_sync_error}</span>
                              )}
                            </div>
                          )}
                        </div>
                      </details>
                    )}
                  </div>
                );
              })}
            </div>
          </section>

          <section class="panel">
            <details class="release-settings-details">
              <summary class="release-settings-summary">
                <Icon n="chevron" s={12} cls="chev" />
                <span>{t("Admins & Root Governance")}</span>
                <span class="pill mono" style="margin-left:auto">
                  {activeAdmins.length} {t("Admin")}
                </span>
              </summary>

              <div class="tab-stack" style="padding-top:10px">
                <div class="item-list">
                  {status.admins.length === 0 && (
                    <div class="empty-hint small">{t("No active admins found.")}</div>
                  )}
                  {status.admins.map((a) => (
                    <div key={a.admin_key_id} class="list-row">
                      <div style="min-width:0;flex:1">
                        <div class="row gap-1" style="flex-wrap:wrap">
                          <strong>{a.label || a.admin_key_id.slice(0, 12)}</strong>
                          <span class={`pill ${a.revoked ? "pill-failed" : "pill-succeeded"}`}>
                            {a.revoked ? t("Revoked") : t("Active")}
                          </span>
                          {a.bound_node_id === status.self.node_id && (
                            <span class="pill">{t("This node")}</span>
                          )}
                          <span class="pill mono">root #{a.granted_root_seq}</span>
                        </div>
                        <div class="meta-inline muted xs mono">
                          <span>{a.admin_key_id.slice(0, 18)}…</span>
                          <CopyBtn text={a.admin_key_id} />
                          <span>→ {a.bound_node_id.slice(0, 14)}…</span>
                        </div>
                      </div>
                    </div>
                  ))}
                </div>

                {!status.self.is_active_admin && !status.self.revoked && (
                  <form class="form-box" onSubmit={handlePrepareAdmin}>
                    <div class="small"><strong>{t("Prepare Admin Key on This Node")}</strong></div>
                    <div class="grid-2">
                      <input
                        type="password"
                        autocomplete="new-password"
                        placeholder={t("Admin passphrase (min 8 chars)")}
                        value={prepPassphrase}
                        onInput={(e) => setPrepPassphrase(e.currentTarget.value)}
                      />
                      <input
                        placeholder={t("Admin label (optional)")}
                        value={prepLabel}
                        onInput={(e) => setPrepLabel(e.currentTarget.value)}
                      />
                    </div>
                    <div class="row gap-1">
                      <button
                        type="submit"
                        class="btn-ghost btn-xs"
                        disabled={busyPrep || prepPassphrase.length < 8}
                      >
                        {busyPrep ? t("Preparing…") : t("Prepare Admin Key on This Node")}
                      </button>
                    </div>
                    {preparedRequest && (
                      <div class="field">
                        <div class="row gap-1" style="justify-content:space-between">
                          <span class="xs muted">{t("Admin request (copy to Root machine)")}</span>
                          <CopyBtn text={preparedRequest} label={t("Copy")} />
                        </div>
                        <textarea rows={2} readOnly class="mono xs" value={preparedRequest} />
                      </div>
                    )}
                  </form>
                )}

                <form class="form-box" onSubmit={handleRootGrantAdmin}>
                  <div class="small"><strong>{t("Root: Grant Admin")}</strong></div>
                  <input
                    placeholder={t("Paste mygo-admin-req-v1:...")}
                    value={grantAdminReq}
                    onInput={(e) => setGrantAdminReq(e.currentTarget.value)}
                  />
                  <input
                    type="password"
                    autocomplete="off"
                    placeholder={t("24-word Root recovery mnemonic")}
                    value={grantAdminMnemonic}
                    onInput={(e) => setGrantAdminMnemonic(e.currentTarget.value)}
                  />
                  <div class="row gap-1">
                    <button
                      type="submit"
                      class="btn-primary btn-xs"
                      disabled={busyGrantAdmin || !grantAdminReq.trim() || !grantAdminMnemonic.trim()}
                    >
                      {busyGrantAdmin ? t("Granting…") : t("Grant Admin")}
                    </button>
                  </div>
                </form>

                {activeAdmins.length > 0 && (
                  <form class="form-box" onSubmit={handleRootRevokeAdmin}>
                    <div class="small"><strong>{t("Root: Revoke Admin")}</strong></div>
                    <div class="grid-2">
                      <label class="field">
                        <span>{t("Target Admin")}</span>
                        <select
                          value={revokeAdminId}
                          onChange={(e) => setRevokeAdminId(e.currentTarget.value)}
                        >
                          <option value="">—</option>
                          {activeAdmins.map((a) => (
                            <option key={a.admin_key_id} value={a.admin_key_id}>
                              {a.label || a.admin_key_id.slice(0, 14)} ({a.admin_key_id.slice(0, 12)}…)
                            </option>
                          ))}
                        </select>
                      </label>
                      <label class="field">
                        <span>{t("Reason (optional)")}</span>
                        <input
                          value={revokeAdminReason}
                          onInput={(e) => setRevokeAdminReason(e.currentTarget.value)}
                        />
                      </label>
                    </div>
                    <input
                      placeholder={t("Valid through seq (blank = keep history, 0 = invalidate all)")}
                      value={revokeAdminSeq}
                      onInput={(e) => setRevokeAdminSeq(e.currentTarget.value)}
                    />
                    <label class="row gap-1 small">
                      <input
                        type="checkbox"
                        checked={revokeAdminAlsoNode}
                        onChange={(e) => setRevokeAdminAlsoNode(e.currentTarget.checked)}
                      />
                      <span>{t("Also revoke bound node")}</span>
                    </label>
                    <input
                      type="password"
                      autocomplete="off"
                      placeholder={t("24-word Root recovery mnemonic")}
                      value={revokeAdminMnemonic}
                      onInput={(e) => setRevokeAdminMnemonic(e.currentTarget.value)}
                    />
                    <div class="row gap-1">
                      <button
                        type="submit"
                        class="btn-danger btn-xs"
                        disabled={busyRevokeAdmin || !revokeAdminId || !revokeAdminMnemonic.trim()}
                      >
                        {busyRevokeAdmin ? t("Revoking…") : t("Revoke Admin")}
                      </button>
                    </div>
                  </form>
                )}

                {status.peers.length > 0 && (
                  <form class="form-box" onSubmit={handleRootOverride}>
                    <div class="small"><strong>{t("Root: Override Node")}</strong></div>
                    <div class="grid-2">
                      <label class="field">
                        <span>{t("Target Node")}</span>
                        <select
                          value={overrideNodeId}
                          onChange={(e) => setOverrideNodeId(e.currentTarget.value)}
                        >
                          <option value="">—</option>
                          {status.peers.map((p) => (
                            <option key={p.node_id} value={p.node_id}>
                              {p.name || p.node_id.slice(0, 12)} ({p.revoked ? t("Revoked") : t(presetLabelKey(p.preset))})
                            </option>
                          ))}
                        </select>
                      </label>
                      <label class="field">
                        <span>{t("Action")}</span>
                        <select
                          value={overrideAction}
                          onChange={(e) => setOverrideAction(e.currentTarget.value as "revoke" | "set_acl")}
                        >
                          <option value="revoke">{t("Force Revoke")}</option>
                          <option value="set_acl">{t("Force Set ACL")}</option>
                        </select>
                      </label>
                    </div>
                    {overrideAction === "set_acl" ? (
                      <label class="field">
                        <span>{t("Role Preset")}</span>
                        <select
                          value={overridePreset}
                          onChange={(e) => setOverridePreset(e.currentTarget.value as AclPreset)}
                        >
                          <option value="member">{t("Member")}</option>
                          <option value="worker">{t("Worker")}</option>
                          <option value="observer">{t("Observer")}</option>
                        </select>
                      </label>
                    ) : (
                      <input
                        placeholder={t("Reason (optional)")}
                        value={overrideReason}
                        onInput={(e) => setOverrideReason(e.currentTarget.value)}
                      />
                    )}
                    <input
                      type="password"
                      autocomplete="off"
                      placeholder={t("24-word Root recovery mnemonic")}
                      value={overrideMnemonic}
                      onInput={(e) => setOverrideMnemonic(e.currentTarget.value)}
                    />
                    <div class="row gap-1">
                      <button
                        type="submit"
                        class="btn-danger btn-xs"
                        disabled={busyOverride || !overrideNodeId || !overrideMnemonic.trim()}
                      >
                        {busyOverride ? t("Applying…") : t("Apply Root Override")}
                      </button>
                    </div>
                  </form>
                )}
              </div>
            </details>
          </section>
        </>
      )}
    </div>
  );
}
