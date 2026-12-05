import type { TargetedSubmitEvent } from "preact";
import { useEffect, useState } from "preact/hooks";
import { ApiError, apiFetch, errorMessage, formatBytesCompact, formatDuration, formatRate } from "../api.ts";
import { formatRelTimeLoc, useI18n } from "../i18n.ts";
import type { Msg } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import { CopyBtn } from "../Timeline.tsx";
import type { ClusterStatus, ClusterSyncSummary } from "../types.ts";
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

export function ClusterTab({ onClusterChanged, onToast }: { onClusterChanged: () => void; onToast?: ToastFn }) {
  const { locale, t } = useI18n();
  const [status, setStatus] = useState<ClusterStatus | null>(null);
  const [selfName, setSelfName] = useState("");
  const [selfDesc, setSelfDesc] = useState("");
  const [selfDomain, setSelfDomain] = useState("");
  const [inviteCode, setInviteCode] = useState("");
  const [joinInvite, setJoinInvite] = useState("");
  const [pendingForceInvite, setPendingForceInvite] = useState("");
  const [busySync, setBusySync] = useState(false);
  const [busySave, setBusySave] = useState(false);
  const [busyJoin, setBusyJoin] = useState(false);
  const [busyLeave, setBusyLeave] = useState(false);
  const [confirmPeerId, setConfirmPeerId] = useState<string | null>(null);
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

  const generateInvite = async () => {
    setErr("");
    try {
      const res = await apiFetch<{ invite: string }>("/cluster/invite", { method: "POST" });
      setInviteCode(res.invite);
    } catch (ex) {
      setErr(errorMessage(ex));
    }
  };

  const joinWithInvite = async (inv: string, force: boolean) => {
    setErr("");
    setNotice("");
    setBusyJoin(true);
    try {
      const res = await apiFetch<{
        joined: boolean;
        peer: { name: string; node_id: string };
        renamed?: {
          node: { from: string; to: string } | null;
          providers: Array<{ id: string; from: string; to: string }>;
          mcp_servers: Array<{ id: string; from: string; to: string }>;
        };
      }>("/cluster/join", {
        method: "POST",
        body: force ? { invite: inv, force: true } : { invite: inv },
      });
      setJoinInvite("");
      setPendingForceInvite("");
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
      const baseNotice = `${t("Joined cluster via")} ${res.peer.name || res.peer.node_id}`;
      setNotice(
        renamedParts.length > 0
          ? `${baseNotice} · ${t("Auto-renamed due to name conflicts:")} ${renamedParts.join(", ")}`
          : baseNotice,
      );
      await load();
      onClusterChanged();
    } catch (ex) {
      if (ex instanceof ApiError && ex.status === 409 && !force) {
        setPendingForceInvite(inv);
      }
      setErr(errorMessage(ex));
    } finally {
      setBusyJoin(false);
    }
  };

  const submitJoin = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const inv = joinInvite.trim();
    if (!inv) return;
    await joinWithInvite(inv, false);
  };

  const removePeer = async (nodeId: string) => {
    setErr("");
    try {
      await apiFetch(`/cluster/peers/${encodeURIComponent(nodeId)}`, { method: "DELETE" });
      await load();
      onClusterChanged();
    } catch (ex) {
      setErr(errorMessage(ex));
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
      setInviteCode("");
      setPendingForceInvite("");
      setConfirmLeave(false);
      setNotice(t("Cluster secret rotated and peers cleared."));
      onClusterChanged();
    } catch (ex) {
      setErr(errorMessage(ex));
    } finally {
      setBusyLeave(false);
    }
  };

  return (
    <div class="tab-stack">
      {err && <div class="err-inline">{err}</div>}
      {notice && <div class="probe-box probe-ok small">{notice}</div>}

      <section class="panel">
        <div class="panel-head">
          <div class="row gap-1">
            <h4>{t("This Node")}</h4>
            {status?.self.local_only && <span class="pill">{t("Local-only")}</span>}
          </div>
          <div class="row gap-1">
            <button type="button" class="btn-ghost btn-xs" disabled={busySync} onClick={triggerSync}>
              <Icon n="refresh" s={12} />
              <span>{busySync ? t("Syncing…") : t("Sync Now")}</span>
            </button>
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
                        <div class="obs-kv">
                          <span class="muted">Relay ok / fail / limit</span>
                          <span>
                            {status.self.iroh_metrics.relay_conns_success} / {status.self.iroh_metrics.relay_conns_failed} / {status.self.iroh_metrics.relay_conns_ratelimited}
                          </span>
                        </div>
                        <div class="obs-kv">
                          <span class="muted">Link / Portmap / Home</span>
                          <span>
                            {status.self.iroh_metrics.actor_link_change} / {status.self.iroh_metrics.actor_tick_portmap_changed} / {status.self.iroh_metrics.relay_home_change}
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

      <section class="panel">
        <div class="panel-head">
          <h4>{t("Peers & Join")}</h4>
          <div class="row gap-1">
            <button type="button" class="btn-ghost btn-xs" onClick={generateInvite}>
              {t("Generate Invite")}
            </button>
            {confirmLeave ? (
              <InlineConfirm
                confirmLabel={busyLeave ? t("Rotating…") : t("Confirm?")}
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
                {(status?.peers.length || 0) > 0 ? t("Leave Cluster") : t("Rotate Secret")}
              </button>
            )}
          </div>
        </div>
        {inviteCode && (
          <div class="form-box">
            <div class="row gap-1" style="justify-content:space-between">
              <span class="small muted">{t("Invite code")}</span>
              <CopyBtn text={inviteCode} label={t("Copy")} />
            </div>
            <textarea rows={2} readOnly class="mono small" value={inviteCode} />
          </div>
        )}
        <form class="row gap-1" onSubmit={submitJoin}>
          <input
            style="flex:1"
            placeholder={t("Paste invite code…")}
            value={joinInvite}
            onInput={(e) => {
              setJoinInvite(e.currentTarget.value);
              if (pendingForceInvite) setPendingForceInvite("");
            }}
          />
          <button type="submit" class="btn-primary btn-xs" disabled={busyJoin || !joinInvite.trim()}>
            {busyJoin ? t("Joining…") : t("Join")}
          </button>
        </form>
        {pendingForceInvite && (
          <div class="form-box">
            <div class="small muted">
              {t("This node already has cluster peers. Switching cluster keeps local data and replaces peer membership.")}
            </div>
            <div class="row gap-1">
              <button
                type="button"
                class="btn-danger btn-xs"
                disabled={busyJoin}
                onClick={() => void joinWithInvite(pendingForceInvite, true)}
              >
                {busyJoin ? t("Joining…") : t("Force Switch Cluster")}
              </button>
              <button
                type="button"
                class="btn-ghost btn-xs"
                disabled={busyJoin}
                onClick={() => setPendingForceInvite("")}
              >
                {t("Cancel")}
              </button>
            </div>
          </div>
        )}
        <div class="item-list">
          {(!status || status.peers.length === 0) && (
            <div class="empty-hint small">
              {t("No peers registered yet. Generate an invite or join an existing cluster.")}
            </div>
          )}
          {(status?.peers || []).map((p) => {
            const confirming = confirmPeerId === p.node_id;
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
            const hasDetail = Boolean(conn || p.net || p.sync?.last_sync_at || p.sync?.last_sync_error);
            return (
              <div key={p.node_id} class="peer-row-wrap">
                <div class="list-row">
                  <div style="min-width:0;flex:1">
                    <div class="row gap-1" style="flex-wrap:wrap">
                      <strong>{p.name || p.node_id.slice(0, 12)}</strong>
                      <span class={`pill ${p.online ? "pill-succeeded" : ""}`}>
                        {p.online ? t("online") : t("offline")}
                      </span>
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
                      <span class="pill mono">{p.os}/{p.arch}</span>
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
                  {confirming ? (
                    <InlineConfirm
                      confirmLabel={t("Remove")}
                      cancelLabel={t("Cancel")}
                      onConfirm={() => {
                        setConfirmPeerId(null);
                        void removePeer(p.node_id);
                      }}
                      onCancel={() => setConfirmPeerId(null)}
                    />
                  ) : (
                    <button
                      type="button"
                      class="btn-danger-muted btn-xs"
                      onClick={() => setConfirmPeerId(p.node_id)}
                    >
                      {t("Remove")}
                    </button>
                  )}
                </div>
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
                      {(status?.self.net || p.net) && (
                        <div class="meta-inline xs mono">
                          <span class="muted">{t("Dual NAT")}:</span>
                          <span>
                            {t("This node")} ({status?.self.net?.nat_v4 ?? "?"}/{status?.self.net?.nat_v6 ?? "?"})
                            {" ↔ "}
                            {p.name || p.node_id.slice(0, 8)} ({p.net?.nat_v4 ?? "?"}/{p.net?.nat_v6 ?? "?"})
                          </span>
                          {p.net?.preferred_relay && (
                            <span class="muted">
                              {t("Relay")}: {shortRelayHost(p.net.preferred_relay)}
                            </span>
                          )}
                        </div>
                      )}
                      {conn && (
                        <>
                          <div class="obs-kv-grid mono xs">
                            <div class="obs-kv">
                              <span class="muted">Path</span>
                              <span>{conn.selected_addr || "—"}</span>
                            </div>
                            {conn.selected_local_addr && (
                              <div class="obs-kv">
                                <span class="muted">Local</span>
                                <span>{conn.selected_local_addr}</span>
                              </div>
                            )}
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
                            <div class="obs-kv">
                              <span class="muted">{t("loss")} / {t("congestion")}</span>
                              <span>
                                {(conn.loss_rate * 100).toFixed(2)}% ({conn.lost_packets}/{conn.sent_packets}) · {conn.congestion_events}
                              </span>
                            </div>
                          </div>
                          {conn.paths.length > 0 && (
                            <div class="obs-table-wrap">
                              <table class="obs-table mono xs">
                                <thead>
                                  <tr>
                                    <th>Path</th>
                                    <th>Remote</th>
                                    <th>Local</th>
                                    <th>RTT</th>
                                    <th>TX/RX</th>
                                  </tr>
                                </thead>
                                <tbody>
                                  {conn.paths.map((pt, idx) => (
                                    <tr key={`${pt.kind}-${pt.addr}-${idx}`} class={pt.selected ? "is-selected" : ""}>
                                      <td>{pt.selected ? "● " : ""}{pt.kind}</td>
                                      <td class="truncate">{pt.addr}</td>
                                      <td class="truncate">{pt.local_addr || "—"}</td>
                                      <td>{formatMs(pt.rtt_ms)}</td>
                                      <td>{formatBytesCompact(pt.tx_bytes)}/{formatBytesCompact(pt.rx_bytes)}</td>
                                    </tr>
                                  ))}
                                </tbody>
                              </table>
                            </div>
                          )}
                        </>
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
    </div>
  );
}
