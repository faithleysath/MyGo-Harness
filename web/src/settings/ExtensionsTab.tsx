import { useState } from "preact/hooks";
import { apiFetch, errorMessage } from "../api.ts";
import { SAFE_MODE, safeModeUrl } from "../ExtHost.tsx";
import { useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { ClusterStatus, ExtensionSummary } from "../types.ts";
import { InlineConfirm } from "../ui.tsx";
import type { ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

export function ExtensionsTab({
  extensions,
  clusterStatus,
  onRefresh,
  onToast,
}: {
  extensions: ExtensionSummary[];
  clusterStatus?: ClusterStatus | null;
  onRefresh: () => Promise<void>;
  onToast?: ToastFn;
}) {
  const { t } = useI18n();
  const [busyId, setBusyId] = useState<string | null>(null);
  const [confirmDelId, setConfirmDelId] = useState<string | null>(null);
  const [clusterApproveId, setClusterApproveId] = useState<string | null>(null);
  const [adminPass, setAdminPass] = useState("");

  const isClusterAdmin = Boolean(clusterStatus?.self.is_active_admin);
  const nodeOptions = clusterStatus
    ? [
        { id: clusterStatus.self.node_id, name: `${clusterStatus.self.name} (${t("This node")})` },
        ...clusterStatus.peers
          .filter((p) => !p.revoked && !p.expired)
          .map((p) => ({ id: p.node_id, name: p.name })),
      ]
    : [];

  const runAction = async (id: string, fn: () => Promise<void>, okMsg?: string) => {
    setBusyId(id);
    try {
      await fn();
      await onRefresh();
      if (okMsg) onToast?.(okMsg, "ok");
    } catch (e) {
      onToast?.(errorMessage(e), "danger");
    } finally {
      setBusyId(null);
    }
  };

  const trustBadge = (ext: ExtensionSummary) => {
    switch (ext.trust_status) {
      case "builtin":
        return <span class="pill pill-running">{t("Built-in")}</span>;
      case "trusted_gov":
        return <span class="pill pill-running">{t("Trusted (Cluster)")}</span>;
      case "trusted_local":
        return <span class="pill pill-idle">{t("Trusted (Local)")}</span>;
      case "pending_approval":
        return <span class="pill pill-paused">{t("Pending approval")}</span>;
      case "hash_mismatch":
        return <span class="pill pill-error">{t("Hash mismatch")}</span>;
      case "revoked":
        return <span class="pill pill-error">{t("Revoked")}</span>;
      default:
        return <span class="pill">{ext.trust_status}</span>;
    }
  };

  return (
    <div class="tab-stack">
      <div class="row" style="justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">
        <div class="row gap-1">
          <strong>{t("Extensions")}</strong>
          <span class="mono muted xs">({extensions.length})</span>
        </div>
        <div class="row gap-1">
          <a class="btn-ghost btn-xs" href={safeModeUrl(!SAFE_MODE)}>
            <Icon n="alert" s={12} />
            <span>{SAFE_MODE ? t("Exit safe mode") : t("Enter safe mode")}</span>
          </a>
          <button type="button" class="btn-ghost btn-xs" onClick={() => void onRefresh()}>
            <Icon n="refresh" s={12} />
            <span>{t("Refresh")}</span>
          </button>
        </div>
      </div>

      {extensions.length === 0 && <div class="muted small">{t("No extensions installed.")}</div>}

      {extensions.map((ext) => {
        const busy = busyId === ext.id;
        const trusted =
          ext.trust_status === "builtin" ||
          ext.trust_status === "trusted_gov" ||
          ext.trust_status === "trusted_local";
        const needsApprove =
          ext.trust_status === "pending_approval" || ext.trust_status === "revoked";

        return (
          <div key={ext.id} class="card" style="padding:12px">
            <div class="tab-stack" style="gap:8px">
              <div class="row" style="justify-content:space-between;align-items:flex-start;gap:8px;flex-wrap:wrap">
                <div class="tab-stack" style="gap:2px;min-width:0;flex:1">
                  <div class="row gap-1" style="flex-wrap:wrap">
                    <strong>{ext.name || ext.id}</strong>
                    <span class="mono xs muted">{ext.id}@{ext.version}</span>
                    <span class="pill xs">{ext.scope}</span>
                    {trustBadge(ext)}
                  </div>
                  {ext.description && <div class="muted small">{ext.description}</div>}
                  <div class="mono xs muted">
                    BLAKE3: {ext.content_hash.slice(0, 16)}… · {ext.files.length} files
                  </div>
                </div>

                <label class="row gap-1 small" style="cursor:pointer;flex-shrink:0">
                  <input
                    type="checkbox"
                    checked={ext.enabled_default}
                    disabled={busy}
                    onChange={(e) =>
                      void runAction(ext.id, async () => {
                        await apiFetch(`/extensions/${encodeURIComponent(ext.id)}`, {
                          method: "PATCH",
                          body: { enabled_default: e.currentTarget.checked },
                        });
                      })
                    }
                  />
                  <span>{t("Enabled")}</span>
                </label>
              </div>

              {ext.requested_permissions.length > 0 && (
                <div class="row gap-1" style="flex-wrap:wrap">
                  <span class="xs muted">{t("Requested permissions")}:</span>
                  {ext.requested_permissions.map((p) => {
                    const granted = ext.effective_permissions.includes(p);
                    return (
                      <span key={p} class={`pill mono xs ${granted ? "" : "pill-paused"}`}>
                        {p}
                      </span>
                    );
                  })}
                </div>
              )}

              {nodeOptions.length > 0 && (ext.services.length > 0 || ext.crons.length > 0 || ext.scope === "cluster") && (
                <div class="row gap-1" style="align-items:center">
                  <span class="xs muted">{t("Pin to node")}:</span>
                  <select
                    class="small"
                    value={ext.pin_node_id}
                    disabled={busy}
                    onChange={(e) =>
                      void runAction(ext.id, async () => {
                        await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/pin`, {
                          method: "POST",
                          body: { pin_node_id: e.currentTarget.value },
                        });
                      })
                    }
                  >
                    <option value="">{t("Any / local")}</option>
                    {nodeOptions.map((n) => (
                      <option key={n.id} value={n.id}>
                        {n.name}
                      </option>
                    ))}
                  </select>
                </div>
              )}

              {clusterApproveId === ext.id && (
                <div class="row gap-1" style="flex-wrap:wrap;align-items:center">
                  <input
                    type="password"
                    class="small"
                    placeholder={t("Enter local admin password")}
                    value={adminPass}
                    onInput={(e) => setAdminPass(e.currentTarget.value)}
                  />
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    disabled={busy || !adminPass}
                    onClick={() =>
                      void runAction(
                        ext.id,
                        async () => {
                          await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/approve`, {
                            method: "POST",
                            body: {
                              mode: "cluster",
                              content_hash: ext.content_hash,
                              admin_passphrase: adminPass,
                            },
                          });
                          setClusterApproveId(null);
                          setAdminPass("");
                        },
                        t("Extension approved")
                      )
                    }
                  >
                    {t("Approve")}
                  </button>
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    onClick={() => {
                      setClusterApproveId(null);
                      setAdminPass("");
                    }}
                  >
                    {t("Cancel")}
                  </button>
                </div>
              )}

              <div class="row gap-1" style="flex-wrap:wrap;align-items:center">
                {needsApprove && (
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    disabled={busy}
                    onClick={() =>
                      void runAction(
                        ext.id,
                        async () => {
                          await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/approve`, {
                            method: "POST",
                            body: { mode: "local", content_hash: ext.content_hash },
                          });
                        },
                        t("Extension approved")
                      )
                    }
                  >
                    <Icon n="check" s={12} />
                    <span>{t("Approve locally")}</span>
                  </button>
                )}

                {isClusterAdmin && ext.scope === "cluster" && ext.trust_status !== "trusted_gov" && (
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    disabled={busy}
                    onClick={() => {
                      setClusterApproveId(ext.id);
                      setAdminPass("");
                    }}
                  >
                    <Icon n="key" s={12} />
                    <span>{t("Approve cluster")}</span>
                  </button>
                )}

                {trusted && !ext.is_builtin && (
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    disabled={busy}
                    onClick={() =>
                      void runAction(
                        ext.id,
                        async () => {
                          await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/revoke`, {
                            method: "POST",
                            body: { mode: "local" },
                          });
                        },
                        t("Extension revoked")
                      )
                    }
                  >
                    <span>{t("Revoke trust")}</span>
                  </button>
                )}

                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  disabled={busy}
                  onClick={() =>
                    void runAction(
                      ext.id,
                      async () => {
                        await apiFetch("/extensions/drafts", {
                          method: "POST",
                          body: { from_ext_id: ext.id, ext_id: ext.id },
                        });
                      },
                      t("Draft created from extension")
                    )
                  }
                >
                  <Icon n="gitBranch" s={12} />
                  <span>{t("Fork as draft")}</span>
                </button>

                {(ext.id === "compaction" ||
                  ext.id === "node-awareness" ||
                  ext.id === "graceful-migration" ||
                  ext.id === "creator-mode") &&
                  !ext.is_builtin && (
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      disabled={busy}
                      onClick={() =>
                        void runAction(
                          ext.id,
                          async () => {
                            await apiFetch(
                              `/extensions/${encodeURIComponent(ext.id)}/reset-builtin`,
                              { method: "POST" }
                            );
                          },
                          t("Extension reset to built-in")
                        )
                      }
                    >
                      <Icon n="rotateCw" s={12} />
                      <span>{t("Reset to built-in")}</span>
                    </button>
                  )}

                {!ext.is_builtin &&
                  (confirmDelId === ext.id ? (
                    <InlineConfirm
                      confirmLabel={t("Delete")}
                      cancelLabel={t("Cancel")}
                      disabled={busy}
                      onConfirm={() => {
                        setConfirmDelId(null);
                        void runAction(
                          ext.id,
                          async () => {
                            await apiFetch(
                              `/extensions/${encodeURIComponent(ext.id)}?purge_db=true`,
                              { method: "DELETE" }
                            );
                          },
                          t("Extension deleted")
                        );
                      }}
                      onCancel={() => setConfirmDelId(null)}
                    />
                  ) : (
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      disabled={busy}
                      onClick={() => setConfirmDelId(ext.id)}
                    >
                      <Icon n="trash" s={12} />
                      <span>{t("Delete")}</span>
                    </button>
                  ))}
              </div>
            </div>
          </div>
        );
      })}
    </div>
  );
}
