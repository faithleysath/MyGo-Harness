import type { TargetedSubmitEvent } from "preact";
import { useEffect, useState } from "preact/hooks";
import { PROXIED_NODE_ID, apiFetch, nodeWebuiUrl } from "../../api.ts";
import { useI18n } from "../../i18n.ts";
import { Icon } from "../../Icons.tsx";
import type { AclPreset, ClusterPeerView, ClusterStatus } from "../../types.ts";
import { CopyBtn } from "../../ui.tsx";
import {
  HelpTip,
  LabelWithTip,
  SegBar,
  presetLabelKey,
  type RunBusyFn,
} from "./shared.tsx";

function PrepareAdminForm({ busy, runBusy }: { busy: boolean; runBusy: RunBusyFn }) {
  const { t } = useI18n();
  const [passphrase, setPassphrase] = useState("");
  const [label, setLabel] = useState("");
  const [force, setForce] = useState(false);
  const [preparedRequest, setPreparedRequest] = useState("");

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!passphrase) return;
    await runBusy(
      "prep",
      async () => {
        const res = await apiFetch<{ admin_request: string }>("/cluster/admin/prepare", {
          method: "POST",
          body: { admin_passphrase: passphrase, label: label.trim() || null, force },
        });
        setPassphrase("");
        setLabel("");
        setForce(false);
        setPreparedRequest(res.admin_request);
      },
      { notifyCluster: false }
    );
  };

  return (
    <form class="form-box" onSubmit={submit}>
      <div class="row gap-1 small">
        <strong>{t("Make this device an admin")}</strong>
        <HelpTip text={t("Gives this device its own password-locked admin key, then outputs a request code to approve with your 24-word recovery phrase.")} />
      </div>
      <div class="grid-2">
        <label class="field">
          <span>{t("Admin password")}</span>
          <input
            type="password"
            autocomplete="new-password"
            placeholder={t("At least 8 characters")}
            value={passphrase}
            onInput={(e) => setPassphrase(e.currentTarget.value)}
          />
        </label>
        <label class="field">
          <span>{t("Device label")}</span>
          <input
            placeholder={t("Optional, e.g. My Mac")}
            value={label}
            onInput={(e) => setLabel(e.currentTarget.value)}
          />
        </label>
      </div>
      <label><input type="checkbox" checked={force} onChange={e => setForce(e.currentTarget.checked)} /> {t("Replace the existing admin key for this cluster")}</label>
      <div class="row gap-1">
        <button type="submit" class="btn-primary btn-xs" disabled={busy || passphrase.length < 8}>
          {busy ? t("Preparing…") : t("Generate request")}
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
  );
}

function RootGrantAdminForm({ busy, runBusy }: { busy: boolean; runBusy: RunBusyFn }) {
  const { t } = useI18n();
  const [adminReq, setAdminReq] = useState("");
  const [mnemonic, setMnemonic] = useState("");

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!adminReq.trim() || !mnemonic.trim()) return;
    await runBusy(
      "grantAdmin",
      async () => {
        await apiFetch("/cluster/root/grant-admin", {
          method: "POST",
          body: { mnemonic: mnemonic.trim(), admin_request: adminReq.trim() },
        });
        setAdminReq("");
        setMnemonic("");
      },
      { toast: "Admin approved" }
    );
  };

  return (
    <form class="form-box" onSubmit={submit}>
      <div class="row gap-1 small">
        <strong>{t("Approve new admin")}</strong>
        <HelpTip text={t("Paste a request code generated on the target device and approve it with your 24-word recovery phrase.")} />
      </div>
      <label class="field">
        <span>{t("Admin request code")}</span>
        <input
          placeholder={t("Paste request code")}
          value={adminReq}
          onInput={(e) => setAdminReq(e.currentTarget.value)}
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
          value={mnemonic}
          onInput={(e) => setMnemonic(e.currentTarget.value)}
        />
      </label>
      <div class="row gap-1">
        <button
          type="submit"
          class="btn-primary btn-xs"
          disabled={busy || !adminReq.trim() || !mnemonic.trim()}
        >
          {busy ? t("Approving…") : t("Approve")}
        </button>
      </div>
    </form>
  );
}

function RootRevokeAdminForm({
  activeAdmins,
  busy,
  runBusy,
}: {
  activeAdmins: ClusterStatus["admins"];
  busy: boolean;
  runBusy: RunBusyFn;
}) {
  const { t } = useI18n();
  const [adminId, setAdminId] = useState("");
  const [scope, setScope] = useState<"future" | "all">("future");
  const [reason, setReason] = useState("");
  const [alsoNode, setAlsoNode] = useState(true);
  const [mnemonic, setMnemonic] = useState("");

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!adminId || !mnemonic.trim()) return;
    await runBusy(
      "revokeAdmin",
      async () => {
        await apiFetch("/cluster/root/revoke-admin", {
          method: "POST",
          body: {
            mnemonic: mnemonic.trim(),
            admin_key_id: adminId,
            valid_through_seq: scope === "all" ? 0 : null,
            reason: reason.trim(),
            also_revoke_node: alsoNode,
          },
        });
        setMnemonic("");
        setReason("");
        setAdminId("");
      },
      { toast: "Admin disabled" }
    );
  };

  return (
    <form class="form-box" onSubmit={submit}>
      <div class="grid-2">
        <label class="field">
          <span>{t("Select admin")}</span>
          <select value={adminId} onChange={(e) => setAdminId(e.currentTarget.value)}>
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
          <select value={scope} onChange={(e) => setScope(e.currentTarget.value as "future" | "all")}>
            <option value="future">{t("Block future actions only")}</option>
            <option value="all">{t("Invalidate all past actions too")}</option>
          </select>
        </label>
      </div>
      <label class="row gap-1 small">
        <input
          type="checkbox"
          checked={alsoNode}
          onChange={(e) => setAlsoNode(e.currentTarget.checked)}
        />
        <span>{t("Also remove this device from cluster")}</span>
      </label>
      <div class="grid-2">
        <input
          type="password"
          autocomplete="off"
          placeholder={t("Enter 24-word recovery phrase")}
          value={mnemonic}
          onInput={(e) => setMnemonic(e.currentTarget.value)}
        />
        <input
          placeholder={t("Optional note")}
          value={reason}
          onInput={(e) => setReason(e.currentTarget.value)}
        />
      </div>
      <div class="row gap-1">
        <button
          type="submit"
          class="btn-danger btn-xs"
          disabled={busy || !adminId || !mnemonic.trim()}
        >
          {busy ? t("Disabling…") : t("Disable")}
        </button>
      </div>
    </form>
  );
}

function RootOverrideForm({
  peers,
  busy,
  runBusy,
}: {
  peers: ClusterPeerView[];
  busy: boolean;
  runBusy: RunBusyFn;
}) {
  const { t } = useI18n();
  const [nodeId, setNodeId] = useState("");
  const [action, setAction] = useState<"revoke" | "set_acl">("revoke");
  const [preset, setPreset] = useState<AclPreset>("worker");
  const [reason, setReason] = useState("");
  const [mnemonic, setMnemonic] = useState("");

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!nodeId || !mnemonic.trim()) return;
    await runBusy(
      "override",
      async () => {
        await apiFetch("/cluster/root/override-node", {
          method: "POST",
          body: {
            mnemonic: mnemonic.trim(),
            node_id: nodeId,
            action,
            preset: action === "set_acl" ? preset : null,
            reason: reason.trim(),
          },
        });
        setMnemonic("");
        setReason("");
      },
      { toast: "Override applied" }
    );
  };

  return (
    <form class="form-box" onSubmit={submit}>
      <div class="row gap-1 small">
        <strong>{t("Emergency override")}</strong>
        <HelpTip text={t("Force-remove or reset any device using your 24-word recovery phrase, overriding any admin change.")} />
      </div>
      <div class="grid-2">
        <label class="field">
          <span>{t("Select device")}</span>
          <select value={nodeId} onChange={(e) => setNodeId(e.currentTarget.value)}>
            <option value="">—</option>
            {peers.map((p) => (
              <option key={p.node_id} value={p.node_id}>
                {p.name || p.node_id.slice(0, 12)} ({p.revoked ? t("Revoked") : t(presetLabelKey(p.preset))})
              </option>
            ))}
          </select>
        </label>
        <label class="field">
          <span>{t("Action")}</span>
          <select
            value={action}
            onChange={(e) => setAction(e.currentTarget.value as "revoke" | "set_acl")}
          >
            <option value="revoke">{t("Remove from cluster")}</option>
            <option value="set_acl">{t("Reset permissions")}</option>
          </select>
        </label>
      </div>
      {action === "set_acl" ? (
        <label class="field">
          <span>{t("Device role")}</span>
          <select value={preset} onChange={(e) => setPreset(e.currentTarget.value as AclPreset)}>
            <option value="worker">{t("Worker only")}</option>
            <option value="member">{t("Full member")}</option>
            <option value="observer">{t("Read-only")}</option>
          </select>
        </label>
      ) : (
        <input
          placeholder={t("Optional note")}
          value={reason}
          onInput={(e) => setReason(e.currentTarget.value)}
        />
      )}
      <input
        type="password"
        autocomplete="off"
        placeholder={t("Enter 24-word recovery phrase")}
        value={mnemonic}
        onInput={(e) => setMnemonic(e.currentTarget.value)}
      />
      <div class="row gap-1">
        <button
          type="submit"
          class="btn-danger btn-xs"
          disabled={busy || !nodeId || !mnemonic.trim()}
        >
          {busy ? t("Applying…") : t("Apply")}
        </button>
      </div>
    </form>
  );
}

export function ClusterGovernancePanel({
  status,
  busyKey,
  runBusy,
}: {
  status: ClusterStatus;
  busyKey: string | null;
  runBusy: RunBusyFn;
}) {
  const { t } = useI18n();
  const canPrepare = !PROXIED_NODE_ID && !status.self.is_active_admin && !status.self.revoked;
  const activeAdmins = status.admins.filter((a) => !a.revoked);
  const [action, setAction] = useState<"prepare" | "approve" | "disable" | "override">(() =>
    canPrepare ? "prepare" : "approve"
  );

  useEffect(() => {
    if (!canPrepare && action === "prepare") setAction("approve");
  }, [canPrepare, action]);

  return (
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

          <SegBar
            value={action}
            onChange={setAction}
            options={[
              { value: "prepare", label: t("Make this device an admin"), show: canPrepare },
              { value: "approve", label: t("Approve new admin") },
              { value: "disable", label: t("Disable admin"), show: activeAdmins.length > 0 },
              { value: "override", label: t("Emergency override"), show: status.peers.length > 0 },
            ]}
          />

          {action === "prepare" && canPrepare && (
            <PrepareAdminForm busy={busyKey === "prep"} runBusy={runBusy} />
          )}

          {PROXIED_NODE_ID &&
            (action === "approve" || action === "disable" || action === "override") && (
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

          {!PROXIED_NODE_ID && action === "approve" && (
            <RootGrantAdminForm busy={busyKey === "grantAdmin"} runBusy={runBusy} />
          )}

          {!PROXIED_NODE_ID && action === "disable" && activeAdmins.length > 0 && (
            <RootRevokeAdminForm
              activeAdmins={activeAdmins}
              busy={busyKey === "revokeAdmin"}
              runBusy={runBusy}
            />
          )}

          {!PROXIED_NODE_ID && action === "override" && status.peers.length > 0 && (
            <RootOverrideForm
              peers={status.peers}
              busy={busyKey === "override"}
              runBusy={runBusy}
            />
          )}
        </div>
      </details>
    </section>
  );
}
