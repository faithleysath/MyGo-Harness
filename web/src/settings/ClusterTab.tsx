import type { TargetedSubmitEvent } from "preact";
import { useEffect, useState } from "preact/hooks";
import { ApiError, apiFetch, errorMessage } from "../api.ts";
import { formatRelTimeLoc, useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import { CopyBtn } from "../Timeline.tsx";
import type { ClusterStatus, ClusterSyncSummary } from "../types.ts";
import { InlineConfirm } from "../ui.tsx";
import type { ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

export function ClusterTab({ onClusterChanged, onToast }: { onClusterChanged: () => void; onToast?: ToastFn }) {
  const { locale, t } = useI18n();
  const [status, setStatus] = useState<ClusterStatus | null>(null);
  const [selfName, setSelfName] = useState("");
  const [selfDesc, setSelfDesc] = useState("");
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
  };

  useEffect(() => {
    load().catch((e) => setErr(errorMessage(e)));
  }, []);

  const selfDirty = Boolean(
    status && (selfName !== status.self.name || selfDesc !== status.self.description)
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
        body: { name: selfName, description: selfDesc },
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
      const res = await apiFetch<{ joined: boolean; peer: { name: string; node_id: string } }>("/cluster/join", {
        method: "POST",
        body: force ? { invite: inv, force: true } : { invite: inv },
      });
      setJoinInvite("");
      setPendingForceInvite("");
      setNotice(`${t("Joined cluster via")} ${res.peer.name || res.peer.node_id}`);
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
              <div class="row gap-1">
                <button type="submit" class="btn-primary btn-xs" disabled={!selfDirty || busySave}>
                  {busySave ? t("Saving…") : t("Save")}
                </button>
              </div>
            </form>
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
            return (
              <div key={p.node_id} class="list-row">
                <div style="min-width:0">
                  <div class="row gap-1" style="flex-wrap:wrap">
                    <strong>{p.name || p.node_id.slice(0, 12)}</strong>
                    <span class={`pill ${p.online ? "pill-succeeded" : ""}`}>
                      {p.online ? t("online") : t("offline")}
                    </span>
                    <span class="pill mono">{p.os}/{p.arch}</span>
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
            );
          })}
        </div>
      </section>
    </div>
  );
}
