import type { TargetedSubmitEvent } from "preact";
import { useEffect, useState } from "preact/hooks";
import {
  ApiError,
  PROXIED_NODE_ID,
  apiFetch,
  errorMessage,
  formatBytesCompact,
  formatDuration,
  formatRate,
  nodeWebuiUrl,
} from "../api.ts";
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

function HelpTip({ text, align = "left" }: { text: string; align?: "left" | "right" }) {
  return (
    <span
      class={`help-tip${align === "right" ? " align-right" : ""}`}
      tabIndex={0}
      aria-label={text}
    >
      ?
      <span class="help-tip-pop" role="tooltip">{text}</span>
    </span>
  );
}

function LabelWithTip({ label, tip, align = "left" }: { label: string; tip?: string; align?: "left" | "right" }) {
  return (
    <span class="field-label-row">
      <span>{label}</span>
      {tip && <HelpTip text={tip} align={align} />}
    </span>
  );
}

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
        invoke_primitives: { fs: true, http: true, proc: true, mcp: true, mygo_api: true, ext: true },
        provide_callers: { mode: "any" },
        provide_primitives: { fs: true, http: true, proc: true, mcp: true, mygo_api: true, ext: true },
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
        invoke_primitives: { fs: false, http: false, proc: false, mcp: false, mygo_api: false, ext: false },
        provide_callers: { mode: "none" },
        provide_primitives: { fs: false, http: false, proc: false, mcp: false, mygo_api: false, ext: false },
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
      invoke_primitives: { fs: false, http: false, proc: false, mcp: false, mygo_api: false, ext: false },
      provide_callers: { mode: "any" },
      provide_primitives: { fs: true, http: true, proc: true, mcp: true, mygo_api: false, ext: true },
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

const PRIM_META: Array<{ key: keyof CapPrimitives; label: Msg }> = [
  { key: "fs", label: "Files" },
  { key: "proc", label: "Shell / Exec" },
  { key: "http", label: "HTTP" },
  { key: "mcp", label: "MCP" },
  { key: "ext", label: "Extensions" },
  { key: "mygo_api", label: "API" },
];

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

function AclPermissionGroups({
  preset,
  acl,
  onChange,
}: {
  preset: AclPreset;
  acl: NodeAcl;
  onChange: (next: NodeAcl) => void;
}) {
  const { t } = useI18n();
  const showTools = preset === "worker" || preset === "custom";
  const showAll = preset === "custom";
  if (!showTools) return null;

  const invokeEnabled = acl.cap.invoke_targets.mode !== "none";
  const restrictedElsewhere =
    !acl.data.sessions_read || !acl.data.secrets_read || !acl.exec.control;
  const warnBypass =
    showAll && invokeEnabled && acl.cap.invoke_primitives.mygo_api && restrictedElsewhere;
  const warnRunnerMissingDeps =
    showAll &&
    acl.exec.run &&
    (!acl.data.sessions_read || !acl.data.catalog_read || !acl.data.secrets_read);
  const warnExposeApi =
    acl.cap.provide_primitives.mygo_api && (preset === "worker" || restrictedElsewhere);

  return (
    <div class="acl-groups">
      {/* Group 1: Others -> This device */}
      <div class="acl-group">
        <span class="xs muted">
          <LabelWithTip
            label={t("Allowed tools")}
            tip={t("Choose which remote capabilities other devices may invoke on this machine.")}
          />
        </span>
        <div class="cap-chips">
          {PRIM_META.map(({ key, label }) => {
            const checked = acl.cap.provide_primitives[key];
            return (
              <label key={key} class={`cap-chip${checked ? " on" : ""}`}>
                <input
                  type="checkbox"
                  checked={checked}
                  onChange={(e) => {
                    const nextPrims = {
                      ...acl.cap.provide_primitives,
                      [key]: e.currentTarget.checked,
                    };
                    const anyOn = Object.values(nextPrims).some(Boolean);
                    onChange({
                      ...acl,
                      cap: {
                        ...acl.cap,
                        provide_callers: anyOn
                          ? acl.cap.provide_callers.mode === "none"
                            ? { mode: "any" }
                            : acl.cap.provide_callers
                          : { mode: "none" },
                        provide_primitives: nextPrims,
                      },
                    });
                  }}
                />
                <span>{t(label)}</span>
              </label>
            );
          })}
        </div>
        {warnExposeApi && (
          <div class="acl-warn">
            {t("Opening \"API\" lets remote callers inspect or restart this device's daemon. Leave it off for worker machines unless needed.")}
          </div>
        )}
      </div>

      {/* Group 2: Cluster data <-> This device */}
      {showAll && (
        <div class="acl-group">
          <span class="xs muted">
            <LabelWithTip
              label={t("Data synced to this device")}
              tip={t("Control which cluster data this device can read or modify. Without \"Read API keys\", plain API keys and shared MCP credentials are never synced.")}
            />
          </span>
          <div class="cap-chips">
            {(
              [
                ["catalog_read", "Read catalog"],
                ["catalog_write", "Write catalog"],
                ["secrets_read", "Read API keys"],
                ["secrets_write", "Write API keys"],
                ["sessions_read", "Read chats"],
                ["sessions_write", "Write chats"],
              ] as const
            ).map(([field, label]) => {
              const on = acl.data[field];
              return (
                <label key={field} class={`cap-chip${on ? " on" : ""}`}>
                  <input
                    type="checkbox"
                    checked={on}
                    onChange={(e) =>
                      onChange({
                        ...acl,
                        data: { ...acl.data, [field]: e.currentTarget.checked },
                      })
                    }
                  />
                  <span>{t(label)}</span>
                </label>
              );
            })}
          </div>
        </div>
      )}

      {/* Group 3: This device -> Cluster */}
      {showAll && (
        <div class="acl-group">
          <span class="xs muted">
            <LabelWithTip
              label={t("What this device can do to the cluster")}
              tip={t("Control what this device can actively do to the rest of the cluster: steer sessions, act as a runner, invoke remote tools, or relay encrypted NAT traffic.")}
            />
          </span>
          <div class="cap-chips">
            <label class={`cap-chip${acl.exec.control ? " on" : ""}`}>
              <input
                type="checkbox"
                checked={acl.exec.control}
                onChange={(e) =>
                  onChange({
                    ...acl,
                    exec: { ...acl.exec, control: e.currentTarget.checked },
                  })
                }
              />
              <span>{t("Control chats")}</span>
            </label>
            <label class={`cap-chip${acl.exec.run ? " on" : ""}`}>
              <input
                type="checkbox"
                checked={acl.exec.run}
                onChange={(e) =>
                  onChange({
                    ...acl,
                    exec: { ...acl.exec, run: e.currentTarget.checked },
                  })
                }
              />
              <span>{t("Run chats")}</span>
            </label>
            <label class={`cap-chip${invokeEnabled ? " on" : ""}`}>
              <input
                type="checkbox"
                checked={invokeEnabled}
                onChange={(e) =>
                  onChange({
                    ...acl,
                    cap: {
                      ...acl.cap,
                      invoke_targets: e.currentTarget.checked ? { mode: "any" } : { mode: "none" },
                      invoke_primitives: e.currentTarget.checked
                        ? { fs: true, http: true, proc: true, mcp: true, mygo_api: false, ext: true }
                        : { fs: false, http: false, proc: false, mcp: false, mygo_api: false, ext: false },
                    },
                  })
                }
              />
              <span>{t("Call other devices")}</span>
            </label>
            <label class={`cap-chip${acl.allow_relay ? " on" : ""}`}>
              <input
                type="checkbox"
                checked={acl.allow_relay}
                onChange={(e) =>
                  onChange({ ...acl, allow_relay: e.currentTarget.checked })
                }
              />
              <span>{t("Help relay")}</span>
            </label>
          </div>

          {invokeEnabled && (
            <div class="acl-sub-chips">
              <span class="xs muted">{t("Tools it may call on other devices")}</span>
              <div class="cap-chips">
                {PRIM_META.map(({ key, label }) => {
                  const checked = acl.cap.invoke_primitives[key];
                  return (
                    <label key={`inv-${key}`} class={`cap-chip${checked ? " on" : ""}`}>
                      <input
                        type="checkbox"
                        checked={checked}
                        onChange={(e) =>
                          onChange({
                            ...acl,
                            cap: {
                              ...acl.cap,
                              invoke_primitives: {
                                ...acl.cap.invoke_primitives,
                                [key]: e.currentTarget.checked,
                              },
                            },
                          })
                        }
                      />
                      <span>{t(label)}</span>
                    </label>
                  );
                })}
              </div>
            </div>
          )}

          {warnBypass && (
            <div class="acl-warn">
              {t("Allowing \"API\" on other devices can bypass data and chat restrictions on target machines. Only enable for trusted devices.")}
            </div>
          )}
          {warnRunnerMissingDeps && (
            <div class="acl-warn">
              {t("\"Run chats\" normally requires Read chats, Read catalog, and Read API keys so this device has history and credentials to run sessions.")}
            </div>
          )}
        </div>
      )}
    </div>
  );
}

export function ClusterTab({
  hostClusterStatus,
  onClusterChanged,
  onToast,
}: {
  hostClusterStatus?: ClusterStatus | null;
  onClusterChanged: () => void;
  onToast?: ToastFn;
}) {
  const { locale, t } = useI18n();
  const [status, setStatus] = useState<ClusterStatus | null>(null);

  // Self edit drawer (collapsed by default!)
  const [editingSelf, setEditingSelf] = useState(false);
  const [selfName, setSelfName] = useState("");
  const [selfDesc, setSelfDesc] = useState("");
  const [selfDomain, setSelfDomain] = useState("");
  const [busySave, setBusySave] = useState(false);

  // Standalone mode tabs: Create vs Join
  const [standaloneTab, setStandaloneTab] = useState<"create" | "join">("create");
  const [initPassphrase, setInitPassphrase] = useState("");
  const [initLabel, setInitLabel] = useState("");
  const [busyInit, setBusyInit] = useState(false);
  const [createdMnemonic, setCreatedMnemonic] = useState("");

  // Join / switch cluster
  const [showSwitchBox, setShowSwitchBox] = useState(false);
  const [joinToken, setJoinToken] = useState("");
  const [pendingForceToken, setPendingForceToken] = useState("");
  const [busyJoin, setBusyJoin] = useState(false);

  // Add device drawer (collapsed by default!)
  const [showAddDevice, setShowAddDevice] = useState(false);
  const [enrollKind, setEnrollKind] = useState<"ticket" | "grant">("ticket");
  const [enrollPreset, setEnrollPreset] = useState<AclPreset>("worker");
  const [lastEnrollBase, setLastEnrollBase] = useState<"worker" | "member" | "observer">("worker");
  const [enrollAcl, setEnrollAcl] = useState<NodeAcl>(() => defaultAclForPreset("worker"));
  const [enrollExpiry, setEnrollExpiry] = useState("never");
  const [ticketTtlSecs, setTicketTtlSecs] = useState(600);
  const [grantTargetIdentity, setGrantTargetIdentity] = useState("");
  const [enrollPassphrase, setEnrollPassphrase] = useState("");
  const [busyEnroll, setBusyEnroll] = useState(false);
  const [issuedToken, setIssuedToken] = useState("");
  const [issuedKind, setIssuedKind] = useState<"ticket" | "grant" | null>(null);
  const [issuedTtlMin, setIssuedTtlMin] = useState(10);

  // Per-peer inline ACL edit / remove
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

  // Advanced Admin & Recovery Key (1 action tab visible at a time)
  const [govAction, setGovAction] = useState<"prepare" | "approve" | "disable" | "override">("approve");
  const [prepPassphrase, setPrepPassphrase] = useState("");
  const [prepLabel, setPrepLabel] = useState("");
  const [busyPrep, setBusyPrep] = useState(false);
  const [preparedRequest, setPreparedRequest] = useState("");

  const [grantAdminReq, setGrantAdminReq] = useState("");
  const [grantAdminMnemonic, setGrantAdminMnemonic] = useState("");
  const [busyGrantAdmin, setBusyGrantAdmin] = useState(false);

  const [revokeAdminId, setRevokeAdminId] = useState("");
  const [revokeAdminScope, setRevokeAdminScope] = useState<"future" | "all">("future");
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
    if (!st.self.is_active_admin && !st.self.revoked) {
      setGovAction((cur) => (cur === "approve" ? "prepare" : cur));
    }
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

  const copyMyIdentity = async () => {
    setErr("");
    try {
      const res = await apiFetch<{ identity: string }>("/cluster/identity");
      await navigator.clipboard.writeText(res.identity);
      onToast?.(t("Copied device ID code"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    }
  };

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
      setEditingSelf(false);
      onClusterChanged();
      onToast?.(t("Node info saved"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusySave(false);
    }
  };

  const triggerSync = async () => {
    setErr("");
    setNotice("");
    setBusySync(true);
    try {
      const res = await apiFetch<ClusterSyncSummary>("/cluster/sync", { method: "POST", body: {} });
      onToast?.(
        `${t("Synced:")} ${res.peers_queried} ${t("peers queried")}, ${res.catalog_rows_updated} ${t("catalog updated")}, ${res.sessions_updated} ${t("sessions updated")}`,
        "ok"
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
    if (p !== "custom") {
      if (p === "worker" || p === "member" || p === "observer") {
        setLastEnrollBase(p);
      }
      setEnrollAcl(defaultAclForPreset(p));
    }
  };

  const handleEnrollSubmit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!enrollPassphrase || busyEnroll) return;
    setErr("");
    setNotice("");
    setBusyEnroll(true);
    try {
      const expSecs = parseExpirySecs(enrollExpiry);
      if (enrollKind === "ticket") {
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
        setIssuedTtlMin(Math.round(ticketTtlSecs / 60));
      } else {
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
      setShowSwitchBox(false);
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
    setEditAcl(structuredClone(p.acl));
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
      onToast?.(t("Permissions updated"), "ok");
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
      onToast?.(t("Device removed"), "ok");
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
      setShowAddDevice(false);
      setShowSwitchBox(false);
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
      onToast?.(t("Admin approved"), "ok");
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
      await apiFetch("/cluster/root/revoke-admin", {
        method: "POST",
        body: {
          mnemonic: revokeAdminMnemonic.trim(),
          admin_key_id: revokeAdminId,
          valid_through_seq: revokeAdminScope === "all" ? 0 : null,
          reason: revokeAdminReason.trim(),
          also_revoke_node: revokeAdminAlsoNode,
        },
      });
      setRevokeAdminMnemonic("");
      setRevokeAdminReason("");
      setRevokeAdminId("");
      await load();
      onClusterChanged();
      onToast?.(t("Admin disabled"), "ok");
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
      onToast?.(t("Override applied"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyOverride(false);
    }
  };

  const isClustered = status?.mode === "cluster";
  const activePeers = (status?.peers || []).filter((p) => !p.revoked);
  const revokedPeers = (status?.peers || []).filter((p) => p.revoked);
  const onlineCount = activePeers.filter((p) => p.online && !p.expired).length;
  const activeAdmins = (status?.admins || []).filter((a) => !a.revoked);
  const mnemonicWords = createdMnemonic ? createdMnemonic.trim().split(/\s+/) : [];

  return (
    <div class="tab-stack">
      {err && <div class="err-inline">{err}</div>}
      {notice && <div class="probe-box probe-ok small">{notice}</div>}

      {createdMnemonic && (
        <section class="panel mnemonic-panel">
          <div class="panel-head">
            <div class="row gap-1">
              <h4>{t("Recovery phrase (24 words)")}</h4>
              <HelpTip text={t("Master key for the cluster — never stored on disk. Only needed to add/disable admins or force-remove a device.")} />
            </div>
            <CopyBtn text={createdMnemonic} label={t("Copy all")} />
          </div>
          <div class="small muted">
            {t("Shown once. Save these 24 words offline — they are never stored on disk.")}
          </div>
          <div class="mnemonic-grid">
            {mnemonicWords.map((w, idx) => (
              <div key={`${idx}-${w}`} class="mnemonic-word">
                <span class="mnemonic-idx">{idx + 1}.</span>
                <span>{w}</span>
              </div>
            ))}
          </div>
          <div class="row gap-1">
            <button type="button" class="btn-primary btn-xs" onClick={() => setCreatedMnemonic("")}>
              {t("Saved, hide this")}
            </button>
          </div>
        </section>
      )}

      {status?.self.revoked && (
        <div class="err-inline">
          {t("This device was removed from the cluster. Leave cluster to switch back to standalone mode.")}
        </div>
      )}

      {/* Compact This Device Card */}
      {status && (
        <section class="panel">
          <div class="panel-head">
            <div class="row gap-1" style="flex-wrap:wrap">
              <h4>{status.self.name || t("This Node")}</h4>
              {isClustered ? (
                <span class={`pill ${presetPillCls(status.self.preset, status.self.is_active_admin)}`}>
                  {status.self.is_active_admin ? t("Admin") : t(presetLabelKey(status.self.preset))}
                </span>
              ) : (
                <span class="pill">{t("Standalone")}</span>
              )}
              {status.self.cap_ceiling.worker_mode && (
                <span class="pill pill-paused">{t("Worker Ceiling")}</span>
              )}
              {status.self.local_only && <span class="pill">{t("Local-only")}</span>}
            </div>
            <div class="row gap-1">
              {isClustered && (
                <button type="button" class="btn-ghost btn-xs" disabled={busySync} onClick={triggerSync}>
                  <Icon n="refresh" s={12} />
                  <span>{busySync ? t("Syncing") : t("Sync Now")}</span>
                </button>
              )}
              <button
                type="button"
                class={editingSelf ? "btn-primary btn-xs" : "btn-ghost btn-xs"}
                onClick={() => setEditingSelf(!editingSelf)}
              >
                {editingSelf ? t("Cancel") : t("Edit")}
              </button>
            </div>
          </div>

          <div class="meta-inline xs muted">
            <span class="mono">{status.self.os}/{status.self.arch}</span>
            <span>·</span>
            <span class="mono">
              {status.self.p2p_port != null
                ? `UDP :${status.self.p2p_port}`
                : `${t("standby")} (:${status.self.default_p2p_port})`}
            </span>
            {status.self.description && (
              <>
                <span>·</span>
                <span class="truncate">{status.self.description}</span>
              </>
            )}
            {status.self.domain && (
              <>
                <span>·</span>
                <span class="mono">{status.self.domain}</span>
              </>
            )}
            {isClustered && (
              <>
                <span>·</span>
                <span class="row gap-1">
                  <span class="mono">{status.cluster_id.slice(0, 12)}…</span>
                  <CopyBtn text={status.cluster_id} />
                </span>
              </>
            )}
          </div>

          {editingSelf && (
            <form class="form-box" onSubmit={saveSelf}>
              <div class="grid-2">
                <label class="field">
                  <span>{t("Name")}</span>
                  <input value={selfName} onInput={(e) => setSelfName(e.currentTarget.value)} />
                </label>
                <label class="field">
                  <span>{t("Description")}</span>
                  <input
                    value={selfDesc}
                    placeholder={t("Optional, e.g. My Mac")}
                    onInput={(e) => setSelfDesc(e.currentTarget.value)}
                  />
                </label>
              </div>
              <label class="field">
                <LabelWithTip
                  label={t("Domain (optional)")}
                  tip={t("Optional dynamic DNS hostname. Resolves _mygo._udp.<domain> SRV first, then A/AAAA.")}
                />
                <input
                  value={selfDomain}
                  placeholder="home.example.com"
                  onInput={(e) => setSelfDomain(e.currentTarget.value)}
                />
              </label>
              <div class="row gap-1">
                <button type="submit" class="btn-primary btn-xs" disabled={!selfDirty || busySave}>
                  {busySave ? t("Saving…") : t("Save")}
                </button>
                <button type="button" class="btn-ghost btn-xs" onClick={() => setEditingSelf(false)}>
                  {t("Cancel")}
                </button>
              </div>
            </form>
          )}

          <details class="release-settings-details">
            <summary class="release-settings-summary">
              <Icon n="chevron" s={12} cls="chev" />
              <span>{t("Network & IDs")}</span>
              <span style="margin-left:auto" class="row gap-1" onClick={(e) => e.stopPropagation()}>
                <button type="button" class="btn-ghost btn-xs" onClick={() => void copyMyIdentity()}>
                  {t("Copy this device's ID code")}
                </button>
              </span>
            </summary>
            <div class="obs-detail-stack small" style="padding-top:8px">
              <div class="obs-kv-grid mono xs">
                <div class="obs-kv">
                  <span class="muted">{t("Node ID")}</span>
                  <span class="row gap-1" style="min-width:0">
                    <span class="truncate">{status.self.node_id}</span>
                    <CopyBtn text={status.self.node_id} />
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
                      <span>
                        {t(natLabelKey(status.self.net.nat_v4))} / {status.self.net.nat_v6}
                      </span>
                    </div>
                    {status.self.net.preferred_relay && (
                      <div class="obs-kv">
                        <span class="muted">{t("Relay")}</span>
                        <span>{shortRelayHost(status.self.net.preferred_relay)}</span>
                      </div>
                    )}
                  </>
                )}
                {status.self.hlc_drift_ms != null && (
                  <div class="obs-kv">
                    <span class="muted">{t("HLC drift")}</span>
                    <span>{status.self.hlc_drift_ms >= 0 ? "+" : ""}{status.self.hlc_drift_ms}ms</span>
                  </div>
                )}
              </div>
              {status.self.iroh_metrics && (
                <div class="row gap-1" style="justify-content:flex-end">
                  <CopyBtn text={JSON.stringify(status, null, 2)} label={t("Copy JSON")} />
                </div>
              )}
            </div>
          </details>
        </section>
      )}

      {/* Standalone Mode: Clean 2-tab Create or Join */}
      {status && !isClustered && (
        <section class="panel">
          <div class="panel-head">
            <div class="seg-bar">
              <button
                type="button"
                class={`seg-btn${standaloneTab === "create" ? " active" : ""}`}
                onClick={() => setStandaloneTab("create")}
              >
                {t("Create cluster")}
              </button>
              <button
                type="button"
                class={`seg-btn${standaloneTab === "join" ? " active" : ""}`}
                onClick={() => setStandaloneTab("join")}
              >
                {t("Join cluster")}
              </button>
            </div>
          </div>

          {standaloneTab === "create" ? (
            <form class="form-box" onSubmit={handleInitCluster}>
              <div class="grid-2">
                <label class="field">
                  <LabelWithTip
                    label={t("Admin password")}
                    tip={t("Stored locally to lock this device's admin key. Required when inviting, editing, or removing devices.")}
                  />
                  <input
                    type="password"
                    autocomplete="new-password"
                    placeholder={t("At least 8 characters")}
                    value={initPassphrase}
                    onInput={(e) => setInitPassphrase(e.currentTarget.value)}
                  />
                </label>
                <label class="field">
                  <LabelWithTip
                    label={t("Device label")}
                    tip={t("Helps you tell admin devices apart (e.g. Work Mac, Home PC). Defaults to this device's name.")}
                  />
                  <input
                    placeholder={t("Optional, e.g. My Mac")}
                    value={initLabel}
                    onInput={(e) => setInitLabel(e.currentTarget.value)}
                  />
                </label>
              </div>
              <div class="row gap-1" style="flex-wrap:wrap;justify-content:space-between">
                <span class="xs muted">{t("Creates a 24-word recovery phrase shown once.")}</span>
                <button
                  type="submit"
                  class="btn-primary btn-xs"
                  disabled={busyInit || initPassphrase.length < 8}
                >
                  {busyInit ? t("Creating…") : t("Create cluster")}
                </button>
              </div>
            </form>
          ) : (
            <form class="form-box" onSubmit={submitJoin}>
              <label class="field">
                <LabelWithTip
                  label={t("Join code")}
                  tip={t("Paste a one-time invite code or an offline authorization code from an admin.")}
                />
                <div class="row gap-1">
                  <input
                    style="flex:1"
                    placeholder={t("Paste invite or offline code")}
                    value={joinToken}
                    onInput={(e) => {
                      setJoinToken(e.currentTarget.value);
                      if (pendingForceToken) setPendingForceToken("");
                    }}
                  />
                  <button type="submit" class="btn-primary btn-xs" disabled={busyJoin || !joinToken.trim()}>
                    {busyJoin ? t("Joining…") : t("Join")}
                  </button>
                </div>
              </label>
              <div class="row gap-1 xs muted">
                <span>{t("Need offline authorization?")}</span>
                <button type="button" class="link-btn" onClick={() => void copyMyIdentity()}>
                  {t("Copy this device's ID code")}
                </button>
              </div>
            </form>
          )}
        </section>
      )}

      {/* Clustered Mode */}
      {status && isClustered && (
        <>
          <section class="panel">
            <div class="panel-head">
              <div class="row gap-1">
                <h4>{t("Cluster devices")}</h4>
                <span class="pill mono">{onlineCount + 1}/{activePeers.length + 1} {t("online")}</span>
              </div>
              <div class="row gap-1" style="flex-wrap:wrap">
                {status.self.is_active_admin && (
                  <button
                    type="button"
                    class={showAddDevice ? "btn-ghost btn-xs" : "btn-primary btn-xs"}
                    onClick={() => {
                      setShowAddDevice(!showAddDevice);
                      setShowSwitchBox(false);
                    }}
                  >
                    {showAddDevice ? t("Cancel") : `+ ${t("Add device")}`}
                  </button>
                )}
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() => {
                    setShowSwitchBox(!showSwitchBox);
                    setShowAddDevice(false);
                  }}
                >
                  {t("Switch cluster")}
                </button>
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

            {/* Add Device Drawer */}
            {status.self.is_active_admin && showAddDevice && (
              <form class="form-box" onSubmit={handleEnrollSubmit}>
                <div class="row gap-1">
                  <div class="seg-bar">
                    <button
                      type="button"
                      class={`seg-btn${enrollKind === "ticket" ? " active" : ""}`}
                      onClick={() => setEnrollKind("ticket")}
                    >
                      {t("Online invite")}
                    </button>
                    <button
                      type="button"
                      class={`seg-btn${enrollKind === "grant" ? " active" : ""}`}
                      onClick={() => setEnrollKind("grant")}
                    >
                      {t("Offline grant")}
                    </button>
                  </div>
                  <HelpTip text={t("Online invite: the other device pastes it to join directly (single-use). Offline grant: paste the other device's ID code to authorize it ahead of time.")} />
                </div>

                {enrollKind === "grant" && (
                  <label class="field">
                    <LabelWithTip
                      label={t("Device ID code")}
                      tip={t("Click \"Copy this device's ID code\" on the target machine, then paste it here.")}
                    />
                    <input
                      placeholder={t("Paste device ID code")}
                      value={grantTargetIdentity}
                      onInput={(e) => setGrantTargetIdentity(e.currentTarget.value)}
                    />
                  </label>
                )}

                <div class="field">
                  <div class="row gap-1" style="justify-content:space-between">
                    <LabelWithTip
                      label={t("Device role")}
                      tip={t("Worker only is safest for temporary machines: runs tools without syncing chats or API keys. Full member syncs everything for your own devices.")}
                    />
                    <button
                      type="button"
                      class="link-btn"
                      onClick={() =>
                        onSelectEnrollPreset(enrollPreset === "custom" ? lastEnrollBase : "custom")
                      }
                    >
                      {enrollPreset === "custom"
                        ? t(presetLabelKey(lastEnrollBase))
                        : t("Custom permissions")}
                    </button>
                  </div>
                  <div class="role-grid">
                    {(
                      [
                        ["worker", "Worker only", "Tools only, no data synced"],
                        ["member", "Full member", "Syncs chats & API keys"],
                        ["observer", "Read-only", "Views chats, no API keys"],
                      ] as const
                    ).map(([presetKey, titleKey, subKey]) => (
                      <button
                        key={presetKey}
                        type="button"
                        class={`role-card${enrollPreset === presetKey ? " active" : ""}`}
                        onClick={() => onSelectEnrollPreset(presetKey)}
                      >
                        <span class="role-card-title">{t(titleKey)}</span>
                        <span class="role-card-sub">{t(subKey)}</span>
                      </button>
                    ))}
                  </div>
                </div>

                <AclPermissionGroups
                  preset={enrollPreset}
                  acl={enrollAcl}
                  onChange={setEnrollAcl}
                />

                <div class="grid-2">
                  <label class="field">
                    <LabelWithTip
                      label={t("Access duration")}
                      tip={t("Optional auto-expiry for temporary devices. Access stops automatically when expired.")}
                    />
                    <select value={enrollExpiry} onChange={(e) => setEnrollExpiry(e.currentTarget.value)}>
                      <option value="never">{t("Forever")}</option>
                      <option value="1h">{t("1 hour")}</option>
                      <option value="24h">{t("24 hours")}</option>
                      <option value="7d">{t("7 days")}</option>
                      <option value="30d">{t("30 days")}</option>
                    </select>
                  </label>
                  {enrollKind === "ticket" ? (
                    <label class="field">
                      <span>{t("Invite expires")}</span>
                      <select
                        value={String(ticketTtlSecs)}
                        onChange={(e) => setTicketTtlSecs(Number(e.currentTarget.value))}
                      >
                        <option value="600">{t("10 min")}</option>
                        <option value="1800">{t("30 min")}</option>
                        <option value="3600">{t("60 min")}</option>
                      </select>
                    </label>
                  ) : (
                    <div />
                  )}
                </div>

                {PROXIED_NODE_ID && (
                  <div class="remote-hint xs">
                    {t("In remote view, this password is encrypted and forwarded through the host node.")}
                  </div>
                )}
                <div class="row gap-1">
                  <input
                    type="password"
                    autocomplete="current-password"
                    style="flex:1"
                    placeholder={t("Enter local admin password")}
                    value={enrollPassphrase}
                    onInput={(e) => setEnrollPassphrase(e.currentTarget.value)}
                  />
                  <button
                    type="submit"
                    class="btn-primary btn-xs"
                    disabled={
                      busyEnroll ||
                      !enrollPassphrase ||
                      (enrollKind === "grant" && !grantTargetIdentity.trim())
                    }
                  >
                    {busyEnroll ? t("Generating…") : t("Generate code")}
                  </button>
                </div>
              </form>
            )}

            {/* Issued Token Result */}
            {issuedToken && (
              <div class="form-box">
                <div class="row gap-1" style="justify-content:space-between">
                  <span class="small">
                    <strong>
                      {issuedKind === "grant" ? t("Offline authorization code") : t("One-time invite code")}
                    </strong>
                    {issuedKind === "ticket" && (
                      <span class="muted xs" style="margin-left:8px">
                        {t("Single-use, expires in")} {issuedTtlMin}m
                      </span>
                    )}
                  </span>
                  <div class="row gap-1">
                    <CopyBtn text={issuedToken} label={t("Copy")} />
                    <button type="button" class="btn-ghost btn-xs" onClick={() => setIssuedToken("")}>
                      ×
                    </button>
                  </div>
                </div>
                <textarea rows={2} readOnly class="mono xs" value={issuedToken} />
              </div>
            )}

            {/* Switch Cluster Drawer */}
            {showSwitchBox && (
              <form class="form-box" onSubmit={submitJoin}>
                <div class="row gap-1">
                  <input
                    style="flex:1"
                    placeholder={t("Paste invite or offline code")}
                    value={joinToken}
                    onInput={(e) => {
                      setJoinToken(e.currentTarget.value);
                      if (pendingForceToken) setPendingForceToken("");
                    }}
                  />
                  <button type="submit" class="btn-primary btn-xs" disabled={busyJoin || !joinToken.trim()}>
                    {busyJoin ? t("Joining…") : t("Join")}
                  </button>
                </div>
                {pendingForceToken && (
                  <div class="row gap-1" style="justify-content:space-between;flex-wrap:wrap">
                    <span class="xs muted">
                      {t("This node already has cluster peers. Switching cluster keeps local data and replaces peer membership.")}
                    </span>
                    <div class="row gap-1">
                      <button
                        type="button"
                        class="btn-danger btn-xs"
                        disabled={busyJoin}
                        onClick={() => void joinWithToken(pendingForceToken, true)}
                      >
                        {t("Force Switch Cluster")}
                      </button>
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        onClick={() => setPendingForceToken("")}
                      >
                        {t("Cancel")}
                      </button>
                    </div>
                  </div>
                )}
              </form>
            )}

            {/* Active Device List */}
            <div class="item-list">
              {activePeers.length === 0 && (
                <div class="empty-hint small">
                  {t("No other devices yet. Click \"Add device\" to invite one.")}
                </div>
              )}
              {activePeers.map((p) => {
                const conn = p.connection;
                const pathLabel =
                  conn?.path_type === "direct"
                    ? t("Direct")
                    : conn?.path_type === "relay"
                      ? t("Relay")
                      : conn?.path_type === "peer_relay"
                        ? t("Peer relay")
                        : conn?.path_type || "";
                const noData =
                  !p.acl.data.catalog_read && !p.acl.data.secrets_read && !p.acl.data.sessions_read;
                const canAdminManage = status.self.is_active_admin && !p.is_admin;
                const hasDetail = Boolean(conn || p.net || p.sync?.last_sync_at || p.sync?.last_sync_error);
                const isHostPeer = Boolean(PROXIED_NODE_ID && hostClusterStatus?.self.node_id === p.node_id);
                const canOpenWebui = !PROXIED_NODE_ID
                  ? p.online && !p.expired && Boolean(p.can_proxy_api)
                  : !isHostPeer &&
                    Boolean(
                      hostClusterStatus?.peers.some(
                        (hp) => hp.node_id === p.node_id && hp.online && !hp.expired && hp.can_proxy_api
                      )
                    );

                return (
                  <div key={p.node_id} class="peer-row-wrap">
                    <div class="list-row">
                      <div style="min-width:0;flex:1">
                        <div class="row gap-1" style="flex-wrap:wrap">
                          <span
                            class={`status-dot ${p.online && !p.expired ? "dot-online" : ""}`}
                            aria-hidden="true"
                          />
                          <strong>{p.name || p.node_id.slice(0, 12)}</strong>
                          <span class={`pill ${presetPillCls(p.preset, p.is_admin)}`}>
                            {p.is_admin ? t("Admin") : t(presetLabelKey(p.preset))}
                          </span>
                          {p.expired && <span class="pill pill-failed">{t("Expired")}</span>}
                          {noData && <span class="pill">{t("No data sync")}</span>}
                          {p.expires_at != null && !p.expired && (
                            <span class="pill mono">
                              {t("Valid until")} {formatShortTimeLoc(p.expires_at, locale)}
                            </span>
                          )}
                          {p.online && conn && pathLabel && (
                            <span class="muted xs mono">
                              {pathLabel}{conn.rtt_ms != null ? ` ${formatMs(conn.rtt_ms)}` : ""}
                            </span>
                          )}
                        </div>
                        <div class="meta-inline muted xs">
                          {p.os && <span class="mono">{p.os}/{p.arch}</span>}
                          {p.description && <span class="truncate">{p.description}</span>}
                          {p.last_seen_at > 0 && !p.online && (
                            <span>{formatRelTimeLoc(p.last_seen_at, locale)}</span>
                          )}
                        </div>
                      </div>
                      {(isHostPeer || canOpenWebui || canAdminManage) && (
                        <div class="row gap-1">
                          {isHostPeer && (
                            <a class="btn-ghost btn-xs" href={nodeWebuiUrl(null)}>
                              {t("Back to local")}
                            </a>
                          )}
                          {canOpenWebui && (
                            <a
                              class="btn-ghost btn-xs"
                              href={nodeWebuiUrl(p.node_id)}
                              target="_blank"
                              rel="noopener"
                              title={t("Open in new tab")}
                            >
                              <span>{t("Open WebUI")}</span>
                              <Icon n="external" s={11} />
                            </a>
                          )}
                          {canAdminManage && (
                            <>
                              <button
                                type="button"
                                class="btn-ghost btn-xs"
                                onClick={() =>
                                  editingPeerId === p.node_id ? setEditingPeerId(null) : startEditPeer(p)
                                }
                              >
                                {t("Permissions")}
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
                                {t("Remove")}
                              </button>
                            </>
                          )}
                        </div>
                      )}
                    </div>

                    {editingPeerId === p.node_id && (
                      <form class="form-box" style="margin:6px 0" onSubmit={(e) => void submitEditAcl(e, p)}>
                        <div class="grid-2">
                          <label class="field">
                            <span>{t("Device role")}</span>
                            <select
                              value={editPreset}
                              onChange={(e) => {
                                const next = e.currentTarget.value as AclPreset;
                                setEditPreset(next);
                                if (next !== "custom") setEditAcl(defaultAclForPreset(next));
                              }}
                            >
                              <option value="worker">{t("Worker only")}</option>
                              <option value="member">{t("Full member")}</option>
                              <option value="observer">{t("Read-only")}</option>
                              <option value="custom">{t("Custom")}</option>
                            </select>
                          </label>
                          <label class="field">
                            <span>{t("Access duration")}</span>
                            <select value={editExpiry} onChange={(e) => setEditExpiry(e.currentTarget.value)}>
                              <option value="keep">{t("Keep current")}</option>
                              <option value="never">{t("Forever")}</option>
                              <option value="1h">{t("1 hour")}</option>
                              <option value="24h">{t("24 hours")}</option>
                              <option value="7d">{t("7 days")}</option>
                              <option value="30d">{t("30 days")}</option>
                            </select>
                          </label>
                        </div>
                        <AclPermissionGroups
                          preset={editPreset}
                          acl={editAcl}
                          onChange={setEditAcl}
                        />
                        {PROXIED_NODE_ID && (
                          <div class="remote-hint xs">
                            {t("In remote view, this password is encrypted and forwarded through the host node.")}
                          </div>
                        )}
                        <div class="row gap-1">
                          <input
                            type="password"
                            autocomplete="current-password"
                            style="flex:1"
                            placeholder={t("Enter local admin password")}
                            value={editPassphrase}
                            onInput={(e) => setEditPassphrase(e.currentTarget.value)}
                          />
                          <button type="submit" class="btn-primary btn-xs" disabled={busyAcl || !editPassphrase}>
                            {busyAcl ? t("Saving…") : t("Save changes")}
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
                        {PROXIED_NODE_ID && (
                          <div class="remote-hint xs">
                            {t("In remote view, this password is encrypted and forwarded through the host node.")}
                          </div>
                        )}
                        <div class="grid-2">
                          <input
                            type="password"
                            autocomplete="current-password"
                            placeholder={t("Enter local admin password")}
                            value={revokePassphrase}
                            onInput={(e) => setRevokePassphrase(e.currentTarget.value)}
                          />
                          <input
                            placeholder={t("Optional note")}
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
                            {busyRevoke ? t("Removing…") : t("Remove")}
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
                          {p.sync?.last_sync_error && (
                            <span class="err-text truncate">{p.sync.last_sync_error}</span>
                          )}
                        </summary>
                        <div class="call-detail small" style="margin:6px 0 8px">
                          <div class="obs-kv-grid mono xs">
                            <div class="obs-kv">
                              <span class="muted">{t("Node ID")}</span>
                              <span class="row gap-1" style="min-width:0">
                                <span class="truncate">{p.node_id}</span>
                                <CopyBtn text={p.node_id} />
                              </span>
                            </div>
                            {conn && (
                              <>
                                <div class="obs-kv">
                                  <span class="muted">Path</span>
                                  <span>{conn.selected_addr || "—"}</span>
                                </div>
                                <div class="obs-kv">
                                  <span class="muted">RTT / MTU</span>
                                  <span>{formatMs(conn.rtt_ms)} / {conn.mtu ?? "—"}</span>
                                </div>
                                <div class="obs-kv">
                                  <span class="muted">TX / RX</span>
                                  <span>
                                    {formatBytesCompact(conn.tx_bytes)} / {formatBytesCompact(conn.rx_bytes)}
                                  </span>
                                </div>
                                <div class="obs-kv">
                                  <span class="muted">BW</span>
                                  <span>{formatRate(conn.bandwidth_bps)}</span>
                                </div>
                              </>
                            )}
                            {p.sync?.last_sync_at != null && (
                              <div class="obs-kv">
                                <span class="muted">{t("Sync status")}</span>
                                <span>
                                  {formatRelTimeLoc(p.sync.last_sync_at, locale)}
                                  {p.sync.last_sync_duration_ms != null
                                    ? ` · ${formatDuration(p.sync.last_sync_duration_ms)}`
                                    : ""}
                                </span>
                              </div>
                            )}
                          </div>
                        </div>
                      </details>
                    )}
                  </div>
                );
              })}
            </div>

            {/* Collapsed Revoked History */}
            {revokedPeers.length > 0 && (
              <details class="release-settings-details">
                <summary class="release-settings-summary xs muted">
                  <Icon n="chevron" s={11} cls="chev" />
                  <span>{t("Removed devices")} ({revokedPeers.length})</span>
                </summary>
                <div class="item-list" style="padding-top:6px">
                  {revokedPeers.map((p) => (
                    <div key={p.node_id} class="list-row" style="opacity:0.65">
                      <div class="row gap-1" style="min-width:0">
                        <span class="small">{p.name || p.node_id.slice(0, 12)}</span>
                        <span class="pill pill-failed">{t("Revoked")}</span>
                        <span class="mono xs muted">{p.node_id.slice(0, 14)}…</span>
                      </div>
                      <CopyBtn text={p.node_id} />
                    </div>
                  ))}
                </div>
              </details>
            )}
          </section>

          {/* Collapsed Advanced: Admins & Recovery Key */}
          <section class="panel">
            <details class="release-settings-details">
              <summary class="release-settings-summary">
                <Icon n="chevron" s={12} cls="chev" />
                <span>{t("Admins & Recovery Key")}</span>
                <span class="pill mono" style="margin-left:auto">
                  {activeAdmins.length} {t("Admin")}
                </span>
              </summary>

              <div class="tab-stack" style="padding-top:10px">
                <div class="item-list">
                  {status.admins.map((a) => (
                    <div key={a.admin_key_id} class="list-row">
                      <div class="row gap-1" style="flex-wrap:wrap;min-width:0">
                        <strong class="small">{a.label || a.admin_key_id.slice(0, 12)}</strong>
                        <span class={`pill ${a.revoked ? "pill-failed" : "pill-succeeded"}`}>
                          {a.revoked ? t("Revoked") : t("Active")}
                        </span>
                        {a.bound_node_id === status.self.node_id && (
                          <span class="pill">{t("This node")}</span>
                        )}
                      </div>
                      <span class="mono xs muted">{a.admin_key_id.slice(0, 14)}…</span>
                    </div>
                  ))}
                </div>

                <div class="seg-bar">
                  {!status.self.is_active_admin && !status.self.revoked && (
                    <button
                      type="button"
                      class={`seg-btn${govAction === "prepare" ? " active" : ""}`}
                      onClick={() => setGovAction("prepare")}
                    >
                      {t("Make this device an admin")}
                    </button>
                  )}
                  <button
                    type="button"
                    class={`seg-btn${govAction === "approve" ? " active" : ""}`}
                    onClick={() => setGovAction("approve")}
                  >
                    {t("Approve new admin")}
                  </button>
                  {activeAdmins.length > 0 && (
                    <button
                      type="button"
                      class={`seg-btn${govAction === "disable" ? " active" : ""}`}
                      onClick={() => setGovAction("disable")}
                    >
                      {t("Disable admin")}
                    </button>
                  )}
                  {status.peers.length > 0 && (
                    <button
                      type="button"
                      class={`seg-btn${govAction === "override" ? " active" : ""}`}
                      onClick={() => setGovAction("override")}
                    >
                      {t("Emergency override")}
                    </button>
                  )}
                </div>

                {govAction === "prepare" && !status.self.is_active_admin && !status.self.revoked && (
                  <form class="form-box" onSubmit={handlePrepareAdmin}>
                    <div class="row gap-1 small">
                      <strong>{t("Make this device an admin")}</strong>
                      <HelpTip text={t("Gives this device its own password-locked admin key, then outputs a request code to approve with your 24-word recovery phrase.")} />
                    </div>
                    {PROXIED_NODE_ID && (
                      <div class="remote-hint xs">
                        {t("In remote view, this password is encrypted and forwarded through the host node.")}
                      </div>
                    )}
                    <div class="grid-2">
                      <label class="field">
                        <span>{t("Admin password")}</span>
                        <input
                          type="password"
                          autocomplete="new-password"
                          placeholder={t("At least 8 characters")}
                          value={prepPassphrase}
                          onInput={(e) => setPrepPassphrase(e.currentTarget.value)}
                        />
                      </label>
                      <label class="field">
                        <span>{t("Device label")}</span>
                        <input
                          placeholder={t("Optional, e.g. My Mac")}
                          value={prepLabel}
                          onInput={(e) => setPrepLabel(e.currentTarget.value)}
                        />
                      </label>
                    </div>
                    <div class="row gap-1">
                      <button
                        type="submit"
                        class="btn-primary btn-xs"
                        disabled={busyPrep || prepPassphrase.length < 8}
                      >
                        {busyPrep ? t("Preparing…") : t("Generate request")}
                      </button>
                    </div>
                    {preparedRequest && (
                      <div class="field">
                        <div class="row gap-1" style="justify-content:space-between">
                          <span class="xs muted">{t("Admin request code")}</span>
                          <CopyBtn text={preparedRequest} label={t("Copy")} />
                        </div>
                        <textarea rows={2} readOnly class="mono xs" value={preparedRequest} />
                      </div>
                    )}
                  </form>
                )}

                {PROXIED_NODE_ID && (govAction === "approve" || govAction === "disable" || govAction === "override") && (
                  <div class="form-box">
                    <div class="small muted">
                      {t("Root recovery operations are disabled in remote view. Switch back to your local node to run Root actions.")}
                    </div>
                    <div class="row gap-1">
                      <a class="btn-primary btn-xs" href={nodeWebuiUrl(null)}>
                        {t("Back to local")}
                      </a>
                    </div>
                  </div>
                )}

                {!PROXIED_NODE_ID && govAction === "approve" && (
                  <form class="form-box" onSubmit={handleRootGrantAdmin}>
                    <div class="row gap-1 small">
                      <strong>{t("Approve new admin")}</strong>
                      <HelpTip text={t("Paste a request code generated on the target device and approve it with your 24-word recovery phrase.")} />
                    </div>
                    <label class="field">
                      <span>{t("Admin request code")}</span>
                      <input
                        placeholder={t("Paste request code")}
                        value={grantAdminReq}
                        onInput={(e) => setGrantAdminReq(e.currentTarget.value)}
                      />
                    </label>
                    <label class="field">
                      <LabelWithTip
                        label={t("Recovery phrase")}
                        tip={t("Master key for the cluster — never stored on disk. Only needed to add/disable admins or force-remove a device.")}
                      />
                      <input
                        type="password"
                        autocomplete="off"
                        placeholder={t("Enter 24-word recovery phrase")}
                        value={grantAdminMnemonic}
                        onInput={(e) => setGrantAdminMnemonic(e.currentTarget.value)}
                      />
                    </label>
                    <div class="row gap-1">
                      <button
                        type="submit"
                        class="btn-primary btn-xs"
                        disabled={busyGrantAdmin || !grantAdminReq.trim() || !grantAdminMnemonic.trim()}
                      >
                        {busyGrantAdmin ? t("Approving…") : t("Approve")}
                      </button>
                    </div>
                  </form>
                )}

                {!PROXIED_NODE_ID && govAction === "disable" && activeAdmins.length > 0 && (
                  <form class="form-box" onSubmit={handleRootRevokeAdmin}>
                    <div class="grid-2">
                      <label class="field">
                        <span>{t("Select admin")}</span>
                        <select
                          value={revokeAdminId}
                          onChange={(e) => setRevokeAdminId(e.currentTarget.value)}
                        >
                          <option value="">—</option>
                          {activeAdmins.map((a) => (
                            <option key={a.admin_key_id} value={a.admin_key_id}>
                              {a.label || a.admin_key_id.slice(0, 14)}
                            </option>
                          ))}
                        </select>
                      </label>
                      <label class="field">
                        <LabelWithTip
                          label={t("Revocation scope")}
                          tip={t("Choose \"Block future actions\" for retired devices, or \"Invalidate all\" if the device may have been compromised.")}
                        />
                        <select
                          value={revokeAdminScope}
                          onChange={(e) => setRevokeAdminScope(e.currentTarget.value as "future" | "all")}
                        >
                          <option value="future">{t("Block future actions only")}</option>
                          <option value="all">{t("Invalidate all past actions too")}</option>
                        </select>
                      </label>
                    </div>
                    <label class="row gap-1 small">
                      <input
                        type="checkbox"
                        checked={revokeAdminAlsoNode}
                        onChange={(e) => setRevokeAdminAlsoNode(e.currentTarget.checked)}
                      />
                      <span>{t("Also remove this device from cluster")}</span>
                    </label>
                    <div class="grid-2">
                      <input
                        type="password"
                        autocomplete="off"
                        placeholder={t("Enter 24-word recovery phrase")}
                        value={revokeAdminMnemonic}
                        onInput={(e) => setRevokeAdminMnemonic(e.currentTarget.value)}
                      />
                      <input
                        placeholder={t("Optional note")}
                        value={revokeAdminReason}
                        onInput={(e) => setRevokeAdminReason(e.currentTarget.value)}
                      />
                    </div>
                    <div class="row gap-1">
                      <button
                        type="submit"
                        class="btn-danger btn-xs"
                        disabled={busyRevokeAdmin || !revokeAdminId || !revokeAdminMnemonic.trim()}
                      >
                        {busyRevokeAdmin ? t("Disabling…") : t("Disable")}
                      </button>
                    </div>
                  </form>
                )}

                {!PROXIED_NODE_ID && govAction === "override" && status.peers.length > 0 && (
                  <form class="form-box" onSubmit={handleRootOverride}>
                    <div class="row gap-1 small">
                      <strong>{t("Emergency override")}</strong>
                      <HelpTip text={t("Force-remove or reset any device using your 24-word recovery phrase, overriding any admin change.")} />
                    </div>
                    <div class="grid-2">
                      <label class="field">
                        <span>{t("Select device")}</span>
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
                          <option value="revoke">{t("Remove from cluster")}</option>
                          <option value="set_acl">{t("Reset permissions")}</option>
                        </select>
                      </label>
                    </div>
                    {overrideAction === "set_acl" ? (
                      <label class="field">
                        <span>{t("Device role")}</span>
                        <select
                          value={overridePreset}
                          onChange={(e) => setOverridePreset(e.currentTarget.value as AclPreset)}
                        >
                          <option value="worker">{t("Worker only")}</option>
                          <option value="member">{t("Full member")}</option>
                          <option value="observer">{t("Read-only")}</option>
                        </select>
                      </label>
                    ) : (
                      <input
                        placeholder={t("Optional note")}
                        value={overrideReason}
                        onInput={(e) => setOverrideReason(e.currentTarget.value)}
                      />
                    )}
                    <input
                      type="password"
                      autocomplete="off"
                      placeholder={t("Enter 24-word recovery phrase")}
                      value={overrideMnemonic}
                      onInput={(e) => setOverrideMnemonic(e.currentTarget.value)}
                    />
                    <div class="row gap-1">
                      <button
                        type="submit"
                        class="btn-danger btn-xs"
                        disabled={busyOverride || !overrideNodeId || !overrideMnemonic.trim()}
                      >
                        {busyOverride ? t("Applying…") : t("Apply")}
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
