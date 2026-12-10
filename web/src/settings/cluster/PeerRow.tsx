import type { TargetedSubmitEvent } from "preact";
import { useState } from "preact/hooks";
import {
  PROXIED_NODE_ID,
  apiFetch,
  formatBytesCompact,
  formatDuration,
  formatRate,
  nodeWebuiUrl,
} from "../../api.ts";
import { formatRelTimeLoc, formatShortTimeLoc, useI18n } from "../../i18n.ts";
import { Icon } from "../../Icons.tsx";
import type { AclPreset, ClusterPeerView, ClusterStatus, NodeAcl } from "../../types.ts";
import { CopyBtn } from "../../ui.tsx";
import {
  AclPermissionGroups,
  ExpiryOptions,
  Kv,
  RemotePasswordHint,
  defaultAclForPreset,
  formatLossPct,
  formatMs,
  natLabelKey,
  parseExpirySecs,
  pathKindLabelKey,
  presetLabelKey,
  presetPillCls,
  type RunBusyFn,
} from "./shared.tsx";

function PeerAclForm({
  peer,
  busy,
  runBusy,
  onClose,
}: {
  peer: ClusterPeerView;
  busy: boolean;
  runBusy: RunBusyFn;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const [preset, setPreset] = useState<AclPreset>(peer.preset);
  const [acl, setAcl] = useState<NodeAcl>(() => structuredClone(peer.acl));
  const [expiry, setExpiry] = useState("keep");
  const [passphrase, setPassphrase] = useState("");

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!passphrase) return;
    await runBusy(
      "acl",
      async () => {
        const body: Record<string, unknown> = {
          admin_passphrase: passphrase,
          preset,
          acl,
        };
        if (expiry === "keep") body.expires_at = peer.expires_at;
        else if (expiry === "never") body.expires_at = null;
        else body.expires_in_secs = parseExpirySecs(expiry);
        await apiFetch(`/cluster/nodes/${encodeURIComponent(peer.node_id)}/acl`, {
          method: "PATCH",
          body,
        });
        onClose();
      },
      { toast: "Permissions updated" }
    );
  };

  return (
    <form class="form-box" style="margin:6px 0" onSubmit={submit}>
      <div class="grid-2">
        <label class="field">
          <span>{t("Device role")}</span>
          <select
            value={preset}
            onChange={(e) => {
              const next = e.currentTarget.value as AclPreset;
              setPreset(next);
              if (next !== "custom") setAcl(defaultAclForPreset(next));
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
          <select value={expiry} onChange={(e) => setExpiry(e.currentTarget.value)}>
            <ExpiryOptions includeKeep />
          </select>
        </label>
      </div>
      <AclPermissionGroups preset={preset} acl={acl} onChange={setAcl} />
      <RemotePasswordHint />
      <div class="row gap-1">
        <input
          type="password"
          autocomplete="current-password"
          style="flex:1"
          placeholder={t("Enter local admin password")}
          value={passphrase}
          onInput={(e) => setPassphrase(e.currentTarget.value)}
        />
        <button type="submit" class="btn-primary btn-xs" disabled={busy || !passphrase}>
          {busy ? t("Saving…") : t("Save changes")}
        </button>
        <button type="button" class="btn-ghost btn-xs" onClick={onClose}>
          {t("Cancel")}
        </button>
      </div>
    </form>
  );
}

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
  const [passphrase, setPassphrase] = useState("");
  const [reason, setReason] = useState("");

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!passphrase) return;
    await runBusy(
      "revoke",
      async () => {
        await apiFetch(`/cluster/nodes/${encodeURIComponent(nodeId)}`, {
          method: "DELETE",
          body: { admin_passphrase: passphrase, reason: reason.trim() },
        });
        onClose();
      },
      { toast: "Device removed" }
    );
  };

  return (
    <form class="form-box" style="margin:6px 0" onSubmit={submit}>
      <RemotePasswordHint />
      <div class="grid-2">
        <input
          type="password"
          autocomplete="current-password"
          placeholder={t("Enter local admin password")}
          value={passphrase}
          onInput={(e) => setPassphrase(e.currentTarget.value)}
        />
        <input
          placeholder={t("Optional note")}
          value={reason}
          onInput={(e) => setReason(e.currentTarget.value)}
        />
      </div>
      <div class="row gap-1">
        <button type="submit" class="btn-danger btn-xs" disabled={busy || !passphrase}>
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
  isSelfAdmin,
  hostClusterStatus,
  activeMode,
  busyKey,
  runBusy,
  onToggleMode,
}: {
  peer: ClusterPeerView;
  isSelfAdmin: boolean;
  hostClusterStatus?: ClusterStatus | null;
  activeMode: "edit" | "revoke" | null;
  busyKey: string | null;
  runBusy: RunBusyFn;
  onToggleMode: (mode: "edit" | "revoke" | null) => void;
}) {
  const { locale, t } = useI18n();
  const conn = peer.connection;
  const pathKey = pathKindLabelKey(conn?.path_type);
  const pathLabel = pathKey ? t(pathKey) : conn?.path_type || "";
  const noData =
    !peer.acl.data.catalog_read && !peer.acl.data.secrets_read && !peer.acl.data.sessions_read;
  const canAdminManage = isSelfAdmin && !peer.is_admin;
  const watermarks = Object.entries(peer.sync?.watermarks || {});
  const hasDetail = Boolean(conn || peer.net || peer.sync);
  const isHostPeer = Boolean(PROXIED_NODE_ID && hostClusterStatus?.self.node_id === peer.node_id);
  const canOpenWebui = !PROXIED_NODE_ID
    ? peer.online && !peer.expired && !peer.revoked && Boolean(peer.can_proxy_api)
    : !isHostPeer &&
      Boolean(
        hostClusterStatus?.peers.some(
          (hp) => hp.node_id === peer.node_id && hp.online && !hp.expired && !hp.revoked && hp.can_proxy_api
        )
      );

  return (
    <div class="peer-row-wrap">
      <div class="list-row">
        <div style="min-width:0;flex:1">
          <div class="row gap-1" style="flex-wrap:wrap">
            <span
              class={`status-dot ${peer.online && !peer.expired ? "dot-online" : ""}`}
              aria-hidden="true"
            />
            <strong>{peer.name || peer.node_id.slice(0, 12)}</strong>
            <span class={`pill ${presetPillCls(peer.preset, peer.is_admin)}`}>
              {peer.is_admin ? t("Admin") : t(presetLabelKey(peer.preset))}
            </span>
            {peer.expired && <span class="pill pill-failed">{t("Expired")}</span>}
            {noData && <span class="pill">{t("No data sync")}</span>}
            {peer.expires_at != null && !peer.expired && (
              <span class="pill mono">
                {t("Valid until")} {formatShortTimeLoc(peer.expires_at, locale)}
              </span>
            )}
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
                href={nodeWebuiUrl(peer.node_id)}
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
                  onClick={() => onToggleMode(activeMode === "edit" ? null : "edit")}
                >
                  {t("Permissions")}
                </button>
                <button
                  type="button"
                  class="btn-danger-muted btn-xs"
                  onClick={() => onToggleMode(activeMode === "revoke" ? null : "revoke")}
                >
                  {t("Remove")}
                </button>
              </>
            )}
          </div>
        )}
      </div>

      {activeMode === "edit" && (
        <PeerAclForm
          peer={peer}
          busy={busyKey === "acl"}
          runBusy={runBusy}
          onClose={() => onToggleMode(null)}
        />
      )}

      {activeMode === "revoke" && (
        <PeerRevokeForm
          nodeId={peer.node_id}
          busy={busyKey === "revoke"}
          runBusy={runBusy}
          onClose={() => onToggleMode(null)}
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
              {peer.sync?.last_sync_at != null && (
                <Kv label={t("Sync status")}>
                  <span>
                    {formatRelTimeLoc(peer.sync.last_sync_at, locale)}
                    {peer.sync.last_sync_duration_ms != null
                      ? ` (${formatDuration(peer.sync.last_sync_duration_ms)})`
                      : ""}
                  </span>
                </Kv>
              )}
            </div>
            {peer.sync && <div class="obs-section" style="margin-top:8px">
              <div class="muted xs">{locale === "zh" ? "已应用的同步水位" : "Applied sync watermarks"}</div>
              {watermarks.length ? <table class="obs-table mono xs">
                <thead><tr><th scope="col">{locale === "zh" ? "数据域" : "Scope"}</th><th scope="col">{locale === "zh" ? "代次" : "Epoch"}</th><th scope="col">{locale === "zh" ? "已应用序号" : "Applied sequence"}</th></tr></thead>
                <tbody>{watermarks.map(([scope, mark]) => <tr key={scope}>
                  <th scope="row">{scope}</th><td>{mark.epoch}</td><td>{mark.applied_seq}</td>
                </tr>)}</tbody>
              </table> : <div class="muted xs">{locale === "zh" ? "尚无已应用的水位" : "No applied watermarks yet"}</div>}
            </div>}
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
