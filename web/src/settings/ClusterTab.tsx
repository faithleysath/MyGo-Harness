import type { TargetedSubmitEvent } from "preact";
import { useRef, useState } from "preact/hooks";
import { PROXIED_NODE_ID, errorMessage, formatBytesCompact } from "../api.ts";
import { useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { ClusterStatus } from "../types.ts";
import { CopyBtn, InlineConfirm } from "../ui.tsx";
import {
  AddDeviceDrawer,
  IssuedTokenBox,
  JoinClusterForm,
  StandalonePanel,
  type IssuedTokenInfo,
} from "./cluster/EnrollAndJoin.tsx";
import { ClusterPeerRow } from "./cluster/PeerRow.tsx";
import { refreshClusterAfterMutation, refreshClusterBadge, useAppSelector } from "../appStore.ts";
import {
  HelpTip,
  Kv,
  LabelWithTip,
  formatMs,
  formatPortMap,
  natFilterLabelKey,
  natLabelKey,
  shortRelayHost,
  type RunBusyFn,
  type ToastFn,
} from "./cluster/shared.tsx";
import * as clusterApi from "../api/cluster.ts";

function SelfEditForm({
  self,
  busy,
  runBusy,
  onClose,
}: {
  self: ClusterStatus["self"];
  busy: boolean;
  runBusy: RunBusyFn;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const original = useRef(self).current;
  const [name, setName] = useState(original.name);
  const [desc, setDesc] = useState(original.description);
  const [domain, setDomain] = useState(original.domain || "");
  const [eagerSeed, setEagerSeed] = useState(original.eager_seed);
  const patch = {
    ...(name !== original.name && { name }),
    ...(desc !== original.description && { description: desc }),
    ...(domain.trim() !== (original.domain || "") && { domain: domain.trim() }),
    ...(!PROXIED_NODE_ID && eagerSeed !== original.eager_seed && { eager_seed: eagerSeed }),
  };
  const dirty = Object.keys(patch).length > 0;

  const saveSelf = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!dirty) return;
    await runBusy(
      "save",
      async () => {
        await clusterApi.patchClusterSelf(patch);
        onClose();
      },
      { toast: "Node info saved" }
    );
  };

  return (
    <form class="form-box" onSubmit={saveSelf}>
      <div class="grid-2">
        <label class="field">
          <span>{t("Name")}</span>
          <input value={name} onInput={(e) => setName(e.currentTarget.value)} />
        </label>
        <label class="field">
          <span>{t("Description")}</span>
          <input
            value={desc}
            placeholder={t("Optional, e.g. My Mac")}
            onInput={(e) => setDesc(e.currentTarget.value)}
          />
        </label>
      </div>
      <label class="field">
        <LabelWithTip
          label={t("Domain (optional)")}
          tip={t("Optional dynamic DNS hostname. Resolves _mygo._udp.<domain> SRV first, then A/AAAA.")}
        />
        <input
          value={domain}
          placeholder="home.example.com"
          onInput={(e) => setDomain(e.currentTarget.value)}
        />
      </label>
      {!PROXIED_NODE_ID && (
        <label class="row gap-1">
          <input type="checkbox" checked={eagerSeed} disabled={busy}
            onChange={(e) => setEagerSeed(e.currentTarget.checked)} />
          <span>{t("Automatically download missing content from cluster peers")}</span>
        </label>
      )}
      <div class="row gap-1">
        <button type="submit" class="btn-primary btn-xs" disabled={!dirty || busy}>
          {busy ? t("Saving…") : t("Save")}
        </button>
        <button type="button" class="btn-ghost btn-xs" onClick={onClose}>
          {t("Cancel")}
        </button>
      </div>
    </form>
  );
}

function SelfDevicePanel({
  status,
  isClustered,
  busyKey,
  runBusy,
  onSync,
  onCopyMyIdentity,
}: {
  status: ClusterStatus;
  isClustered: boolean;
  busyKey: string | null;
  runBusy: RunBusyFn;
  onSync: () => void;
  onCopyMyIdentity: () => void;
}) {
  const { t } = useI18n();
  const [editingSelf, setEditingSelf] = useState(false);
  const busySync = busyKey === "sync";

  return (
    <section class="panel">
      <div class="panel-head">
        <div class="row gap-1" style="flex-wrap:wrap">
          <h4>{status.self.name || t("This Node")}</h4>
          {isClustered ? (
            <span class="pill pill-succeeded">{t("Member")}</span>
          ) : (
            <span class="pill">{t("Standalone")}</span>
          )}
          {status.self.local_only && <span class="pill">{t("Local-only")}</span>}
        </div>
        <div class="row gap-1">
          {isClustered && (
            <button type="button" class="btn-ghost btn-xs" disabled={busySync} onClick={onSync}>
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
        <span class="meta-div" aria-hidden="true" />
        <span class="mono">
          {status.self.p2p_port != null
            ? `UDP :${status.self.p2p_port}`
            : `${t("standby")} (:${status.self.default_p2p_port})`}
        </span>
        {status.self.description && (
          <>
            <span class="meta-div" aria-hidden="true" />
            <span class="truncate">{status.self.description}</span>
          </>
        )}
        {status.self.domain && (
          <>
            <span class="meta-div" aria-hidden="true" />
            <span class="mono">{status.self.domain}</span>
          </>
        )}
        {isClustered && (
          <>
            <span class="meta-div" aria-hidden="true" />
            <span class="row gap-1">
              <span class="mono">{status.cluster_id.slice(0, 12)}…</span>
              <CopyBtn text={status.cluster_id} />
            </span>
          </>
        )}
      </div>

      <div class="meta-inline xs muted">
        <span>{status.self.eager_seed ? t("Automatic downloads") : t("On-demand downloads")}</span>
        <span class="meta-div" aria-hidden="true" />
        <span>{t("Missing content")} · {status.self.missing_blobs} {t("blobs")} ({formatBytesCompact(status.self.missing_bytes)})</span>
      </div>

      {editingSelf && (
        <SelfEditForm
          self={status.self}
          busy={busyKey === "save"}
          runBusy={runBusy}
          onClose={() => setEditingSelf(false)}
        />
      )}

      <details class="release-settings-details">
        <summary class="release-settings-summary">
          <Icon n="chevron" s={12} cls="chev" />
          <span>{t("Network & IDs")}</span>
          <span style="margin-left:auto" class="row gap-1" onClick={(e) => e.stopPropagation()}>
            <button type="button" class="btn-ghost btn-xs" onClick={onCopyMyIdentity}>
              {t("Copy this device's ID code")}
            </button>
          </span>
        </summary>
        <div class="obs-detail-stack small" style="padding-top:8px">
          <div class="obs-kv-grid mono xs">
            <Kv label={t("Node ID")}>
              <span class="row gap-1" style="min-width:0">
                <span class="truncate">{status.self.node_id}</span>
                <CopyBtn text={status.self.node_id} />
              </span>
            </Kv>
            {status.owner_pubkey && (
              <Kv label={`Owner · v${status.version}`}>
                <span class="row gap-1" style="min-width:0">
                  <span class="truncate">{status.owner_pubkey}</span>
                  <CopyBtn text={status.owner_pubkey} />
                </span>
              </Kv>
            )}
            {status.self.bound_addrs.length > 0 && (
              <Kv label={t("Bound UDP")}><span>{status.self.bound_addrs.join(", ")}</span></Kv>
            )}
            {status.self.public_addrs.length > 0 && (
              <Kv label={t("Public addrs")}><span>{status.self.public_addrs.join(", ")}</span></Kv>
            )}
            {status.self.net && (() => {
              const net = status.self.net;
              const filterKey = natFilterLabelKey(net.nat_filter);
              const observedIps = [net.global_v4, net.global_v6].filter(Boolean) as string[];
              const prefRelayLat = net.preferred_relay
                ? net.relay_latencies.find((r) => r.url === net.preferred_relay)?.rtt_ms
                : undefined;
              return (
                <>
                  <Kv label="NATv4 / NATv6">
                    <span>
                      {t(natLabelKey(net.nat_v4))} / {t(natLabelKey(net.nat_v6))}
                    </span>
                  </Kv>
                  {net.nat_filter && (
                    <Kv label={t("NAT filter")}>
                      <span>{filterKey ? t(filterKey) : net.nat_filter}</span>
                    </Kv>
                  )}
                  {net.nat4_profile && (
                    <Kv label={t("NAT4 profile")}>
                      <span>{net.nat4_profile}</span>
                    </Kv>
                  )}
                  {net.port_map && (
                    <Kv label={t("Port mapping")}>
                      <span>{formatPortMap(net.port_map, t)}</span>
                    </Kv>
                  )}
                  {net.witness_capable != null && (
                    <Kv label={t("STUN witness")}>
                      <span>{net.witness_capable ? t("Ready") : t("Unavailable")}</span>
                    </Kv>
                  )}
                  {observedIps.length > 0 && (
                    <Kv label={t("Observed IP")}>
                      <span>{observedIps.join(", ")}</span>
                    </Kv>
                  )}
                  {net.preferred_relay && (
                    <Kv label={t("Relay")}>
                      <span>
                        {shortRelayHost(net.preferred_relay)}
                        {prefRelayLat != null ? ` (${formatMs(prefRelayLat)})` : ""}
                      </span>
                    </Kv>
                  )}
                </>
              );
            })()}
            {status.self.hlc_drift_ms != null && (
              <Kv label={t("HLC drift")}>
                <span>{status.self.hlc_drift_ms >= 0 ? "+" : ""}{status.self.hlc_drift_ms}ms</span>
              </Kv>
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
  const clusterError = useAppSelector(s => s.clusterError);
  const status = useAppSelector(s => s.clusterStatus);
  const [createdOwnerKey, setCreatedOwnerKey] = useState("");
  const [showAddDevice, setShowAddDevice] = useState(false);
  const [issued, setIssued] = useState<IssuedTokenInfo | null>(null);
  const [showSwitchBox, setShowSwitchBox] = useState(false);
  const [revokeNodeId, setRevokeNodeId] = useState<string | null>(null);
  const [busyKey, setBusyKey] = useState<string | null>(null);
  const [confirmLeave, setConfirmLeave] = useState(false);
  const [notice, setNotice] = useState("");
  const [err, setErr] = useState("");

  const operation = useRef<string | null>(null);
  const runBusy: RunBusyFn = async (key, fn, opts) => {
    if (operation.current) return;
    operation.current = key;
    setErr("");
    setNotice("");
    setBusyKey(key);
    try {
      await fn();
      await refreshClusterAfterMutation();
      if (opts?.notifyCluster !== false) onClusterChanged();
      if (opts?.toast) onToast?.(t(opts.toast), "ok");
    } catch (ex) {
      opts?.onError?.(ex);
      setErr(errorMessage(ex));
    } finally {
      operation.current = null;
      setBusyKey(null);
    }
  };

  const copyMyIdentity = async () => {
    setErr("");
    try {
      const res = await clusterApi.clusterIdentity();
      await navigator.clipboard.writeText(res.identity);
      onToast?.(t("Copied device ID code"), "ok");
    } catch (ex) {
      setErr(errorMessage(ex));
    }
  };

  const triggerSync = () =>
    runBusy("sync", async () => {
      const res = await clusterApi.clusterSync({});
      onToast?.(
        locale === "zh"
          ? `已与 ${res.peers_queried} 个节点对账，更新了 ${res.catalog_rows_updated} 条目录及密钥记录。`
          : `Reconciled with ${res.peers_queried} peers and updated ${res.catalog_rows_updated} catalog and secrets records.`,
        "ok"
      );
    });

  const leaveCluster = () =>
    runBusy(
      "leave",
      async () => {
        await clusterApi.leaveCluster();
        setIssued(null);
        setShowAddDevice(false);
        setShowSwitchBox(false);
        setRevokeNodeId(null);
        setConfirmLeave(false);
        setNotice(t("Left cluster and returned to standalone mode."));
      }
    );

  const busyLeave = busyKey === "leave";
  const isClustered = status?.mode === "cluster";
  const activePeers = status?.peers || [];
  const onlineCount = activePeers.filter((p) => p.online).length;

  return (
    <div class="tab-stack">
      {(err || clusterError) && <div class="err-inline">{err || clusterError}</div>}
      {notice && <div class="probe-box probe-ok small">{notice}</div>}

      {createdOwnerKey && (
        <section class="panel owner-key-panel">
          <div class="panel-head">
            <div class="row gap-1">
              <h4>{t("Owner key")}</h4>
              <HelpTip text={t("Members share all repository data, including chats and API keys.")} />
            </div>
            <CopyBtn text={createdOwnerKey} label={t("Copy all")} />
          </div>
          <div class="small muted">
            {t("Save the Owner key when it appears. It is shown only once.")}
          </div>
          <code style="overflow-wrap:anywhere">{createdOwnerKey}</code>
          <div class="row gap-1">
            <button type="button" class="btn-primary btn-xs" onClick={() => setCreatedOwnerKey("")}>
              {t("Saved, hide this")}
            </button>
          </div>
        </section>
      )}

      {status?.conflict_digest && (
        <div class="err-inline" role="alert">
          {t("Membership conflict. Review this list before signing it with the Owner key.")} (v{status.version})
          {!PROXIED_NODE_ID && <form class="row gap-1" onSubmit={(event) => {
            event.preventDefault();
            const form = event.currentTarget;
            const key = String(new FormData(form).get("owner_key"));
            form.reset();
            void runBusy("resolve", async () => { await clusterApi.resolveMembership(key); });
          }}>
            <input name="owner_key" type="password" required autocomplete="off" aria-label={t("Owner key")} placeholder={t("Enter Owner key")} />
            <button type="submit" class="btn-primary btn-xs" disabled={!!busyKey}>{t("Sign member list")}</button>
          </form>}
        </div>
      )}

      {status?.self.revoked && (
        <div class="err-inline">
          {t("This device was removed from the cluster. Leave cluster to switch back to standalone mode.")}
        </div>
      )}

      {status && (
        <SelfDevicePanel
          status={status}
          isClustered={isClustered}
          busyKey={busyKey}
          runBusy={runBusy}
          onSync={() => void triggerSync()}
          onCopyMyIdentity={() => void copyMyIdentity()}
        />
      )}

      {status && !isClustered && !PROXIED_NODE_ID && (
        <StandalonePanel
          busyKey={busyKey}
          runBusy={runBusy}
          onCreatedOwnerKey={setCreatedOwnerKey}
          onNotice={setNotice}
          onCopyMyIdentity={() => void copyMyIdentity()}
        />
      )}

      {status && isClustered && (
        <>
          <section class="panel">
            <div class="panel-head">
              <div class="row gap-1">
                <h4>{t("Cluster devices")}</h4>
                <span class="pill mono">{onlineCount + 1}/{activePeers.length + 1} {t("online")}</span>
              </div>
              <div class="row gap-1" style="flex-wrap:wrap">
                <button type="button" class="btn-ghost btn-xs" disabled={busyKey !== null} onClick={() => void refreshClusterBadge()}>
                  <Icon n="refresh" s={12} />{t("Refresh")}
                </button>
                {!PROXIED_NODE_ID && !status.self.revoked && !status.conflict_digest && (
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

            {!PROXIED_NODE_ID && !status.self.revoked && !status.conflict_digest && showAddDevice && (
              <AddDeviceDrawer busyKey={busyKey} runBusy={runBusy} onIssued={setIssued} />
            )}

            {issued && <IssuedTokenBox issued={issued} onDismiss={() => setIssued(null)} />}

            {showSwitchBox && (
              <JoinClusterForm
                busyKey={busyKey}
                runBusy={runBusy}
                onNotice={setNotice}
                onSuccess={() => setShowSwitchBox(false)}
                allowForce
              />
            )}

            <div class="item-list">
              {activePeers.length === 0 && (
                <div class="empty-hint small">
                  {t("No other devices yet. Click \"Add device\" to invite one.")}
                </div>
              )}
              {activePeers.map((p) => (
                <ClusterPeerRow
                  key={p.node_id}
                  peer={p}
                  canManage={!PROXIED_NODE_ID && !status.self.revoked}
                  hostClusterStatus={hostClusterStatus}
                  revoking={revokeNodeId === p.node_id}
                  busyKey={busyKey}
                  runBusy={runBusy}
                  onRevokeChange={(open) => setRevokeNodeId(open ? p.node_id : null)}
                />
              ))}
            </div>

          </section>
        </>
      )}
    </div>
  );
}
