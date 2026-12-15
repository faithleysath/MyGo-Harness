import type { TargetedSubmitEvent } from "preact";
import { useState } from "preact/hooks";
import { PROXIED_NODE_ID, formatBytesCompact, formatDuration, formatRate, nodeWebuiUrl } from "../../api.ts";
import { formatRelTimeLoc, useI18n } from "../../i18n.ts";
import { Icon } from "../../Icons.tsx";
import type { ClusterPeerView, ClusterStatus } from "../../types.ts";
import { CopyBtn } from "../../ui.tsx";
import {
  Kv,
  formatLossPct,
  formatMs,
  natLabelKey,
  pathKindLabelKey,
  type RunBusyFn,
} from "./shared.tsx";
import * as clusterApi from "../../api/cluster.ts";

function PeerRevokeForm({
  nodeId,
  busy,
  runBusy,
  onClose,
}: {
  nodeId: string;
  busy: boolean;
  runBusy: RunBusyFn;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const [ownerKey, setOwnerKey] = useState("");

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!ownerKey) return;
    await runBusy(
      "revoke",
      async () => {
        await clusterApi.revokeClusterNode(nodeId, { owner_key: ownerKey });
        onClose();
      },
      { toast: "Device removed" }
    );
  };

  return (
    <form class="form-box" style="margin:6px 0" onSubmit={submit}>
      <div class="field">
        <input
          type="password"
          autocomplete="off" aria-label={t("Owner key")}
          placeholder={t("Enter Owner key")}
          value={ownerKey}
          onInput={(e) => setOwnerKey(e.currentTarget.value)}
        />
      </div>
      <div class="row gap-1">
        <button type="submit" class="btn-danger btn-xs" disabled={busy || !ownerKey}>
          {busy ? t("Removing…") : t("Remove")}
        </button>
        <button type="button" class="btn-ghost btn-xs" onClick={onClose}>
          {t("Cancel")}
        </button>
      </div>
    </form>
  );
}

export function ClusterPeerRow({
  peer,
  canManage,
  hostClusterStatus,
  revoking,
  busyKey,
  runBusy,
  onRevokeChange,
}: {
  peer: ClusterPeerView;
  canManage: boolean;
  hostClusterStatus?: ClusterStatus | null;
  revoking: boolean;
  busyKey: string | null;
  runBusy: RunBusyFn;
  onRevokeChange: (open: boolean) => void;
}) {
  const { locale, t } = useI18n();
  const conn = peer.connection;
  const pathKey = pathKindLabelKey(conn?.path_type);
  const pathLabel = pathKey ? t(pathKey) : conn?.path_type || "";
  const hasDetail = Boolean(conn || peer.net || peer.sync);
  const isHostPeer = Boolean(PROXIED_NODE_ID && hostClusterStatus?.self.node_id === peer.node_id);
  const canOpenWebui = !PROXIED_NODE_ID
    ? peer.online && Boolean(peer.can_proxy_api)
    : !isHostPeer &&
      Boolean(
        hostClusterStatus?.peers.some(
          (hp) => hp.node_id === peer.node_id && hp.online && hp.can_proxy_api
        )
      );

  return (
    <div class="peer-row-wrap">
      <div class="list-row">
        <div style="min-width:0;flex:1">
          <div class="row gap-1" style="flex-wrap:wrap">
            <span
              class={`status-dot ${peer.online ? "dot-online" : ""}`}
              aria-hidden="true"
            />
            <strong>{peer.name || peer.node_id.slice(0, 12)}</strong>
            {peer.online && peer.access.run_ai && <span class="pill pill-succeeded">AI</span>}
            {peer.online && conn && pathLabel && (
              <span class="muted xs mono">
                {pathLabel}
                {conn.rtt_ms != null ? ` ${formatMs(conn.rtt_ms)}` : ""}
              </span>
            )}
          </div>
          <div class="meta-inline muted xs">
            {peer.os && <span class="mono">{peer.os}/{peer.arch}</span>}
            {peer.description && <span class="truncate">{peer.description}</span>}
            {peer.last_seen_at > 0 && !peer.online && (
              <span>{formatRelTimeLoc(peer.last_seen_at, locale)}</span>
            )}
          </div>
        </div>
        {(isHostPeer || canOpenWebui || canManage) && (
          <div class="row gap-1">
            {isHostPeer && (
              <a class="btn-ghost btn-xs" href={nodeWebuiUrl(null)}>
                {t("Back to local")}
              </a>
            )}
            {canOpenWebui && (
              <a
                class="btn-ghost btn-xs"
                href={nodeWebuiUrl(peer.node_id)}
                target="_blank"
                rel="noopener"
                title={t("Open in new tab")}
              >
                <span>{t("Open WebUI")}</span>
                <Icon n="external" s={11} />
              </a>
            )}
            {canManage && (
              <button
                type="button"
                class="btn-danger-muted btn-xs"
                onClick={() => onRevokeChange(!revoking)}
              >
                {t("Remove")}
              </button>
            )}
          </div>
        )}
      </div>

      {revoking && (
        <PeerRevokeForm
          nodeId={peer.node_id}
          busy={busyKey === "revoke"}
          runBusy={runBusy}
          onClose={() => onRevokeChange(false)}
        />
      )}

      {hasDetail && (
        <details class="peer-details">
          <summary class="obs-l3-summary xs">
            <Icon n="chevron" s={11} cls="chev" />
            <span>{t("Connection & Paths")}</span>
            {peer.sync?.last_sync_error && (
              <span class="err-text truncate">{peer.sync.last_sync_error}</span>
            )}
          </summary>
          <div class="call-detail small" style="margin:6px 0 8px">
            <div class="obs-kv-grid mono xs">
              <Kv label={t("Node ID")}>
                <span class="row gap-1" style="min-width:0">
                  <span class="truncate">{peer.node_id}</span>
                  <CopyBtn text={peer.node_id} />
                </span>
              </Kv>
              {conn && (
                <>
                  <Kv label="Path"><span>{conn.selected_addr || "—"}</span></Kv>
                  {conn.nat4_strategy && (
                    <Kv label={t("Punch strategy")}><span>{conn.nat4_strategy}</span></Kv>
                  )}
                  {conn.selected_local_addr && (
                    <Kv label={t("Local addr")}><span>{conn.selected_local_addr}</span></Kv>
                  )}
                  <Kv label="RTT / MTU"><span>{formatMs(conn.rtt_ms)} / {conn.mtu ?? "—"}</span></Kv>
                  <Kv label="TX / RX">
                    <span>{formatBytesCompact(conn.tx_bytes)} / {formatBytesCompact(conn.rx_bytes)}</span>
                  </Kv>
                  <Kv label="BW"><span>{formatRate(conn.bandwidth_bps)}</span></Kv>
                  {conn.sent_packets > 0 && (
                    <Kv label={t("Loss / Pkts")}>
                      <span>
                        {formatLossPct(conn.loss_rate)} ({conn.lost_packets}/{conn.sent_packets})
                      </span>
                    </Kv>
                  )}
                </>
              )}
              {peer.net && (
                <Kv label={t("Peer NAT")}>
                  <span>
                    {t(natLabelKey(peer.net.nat_v4))} / {t(natLabelKey(peer.net.nat_v6))}
                  </span>
                </Kv>
              )}
              {peer.sync && (
                <Kv label={t("Last reconciliation")}>
                  <span>
                    {peer.sync.last_sync_at == null
                      ? t("Awaiting reconciliation")
                      : formatRelTimeLoc(peer.sync.last_sync_at, locale)}
                    {peer.sync.last_sync_duration_ms != null && ` (${formatDuration(peer.sync.last_sync_duration_ms)})`}
                  </span>
                </Kv>
              )}
            </div>
            {conn && conn.paths.length > 0 && (
              <div class="obs-section" style="margin-top:8px">
                <div class="muted xs">{t("Paths")} ({conn.paths.length})</div>
                <div class="obs-table-wrap">
                  <table class="obs-table mono xs">
                    <thead>
                      <tr>
                        <th scope="col">Type</th>
                        <th scope="col">Addr</th>
                        <th scope="col">RTT</th>
                        <th scope="col">TX / RX</th>
                        <th scope="col">Loss</th>
                      </tr>
                    </thead>
                    <tbody>
                      {conn.paths.map((p, idx) => {
                        const pk = pathKindLabelKey(p.kind);
                        const kindLabel = pk ? t(pk) : p.kind;
                        const lossRate =
                          p.sent_packets > 0 ? p.lost_packets / p.sent_packets : 0;
                        return (
                          <tr
                            key={`${p.kind}-${p.addr}-${idx}`}
                            class={p.selected ? "is-selected" : undefined}
                          >
                            <td>
                              {p.selected ? "● " : ""}
                              {kindLabel}
                            </td>
                            <td>{p.addr}</td>
                            <td>{formatMs(p.rtt_ms)}</td>
                            <td>
                              {formatBytesCompact(p.tx_bytes)} / {formatBytesCompact(p.rx_bytes)}
                            </td>
                            <td>{formatLossPct(lossRate)}</td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </div>
        </details>
      )}
    </div>
  );
}
