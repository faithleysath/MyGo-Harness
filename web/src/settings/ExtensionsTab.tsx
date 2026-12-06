import { useState } from "preact/hooks";
import { apiFetch, errorMessage } from "../api.ts";
import { SAFE_MODE, safeModeUrl } from "../ExtHost.tsx";
import { useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { ClusterStatus, ExtensionSummary } from "../types.ts";
import { ActionMenu, InlineConfirm, MenuSelect } from "../ui.tsx";
import type { ActionMenuItem, MenuSelectOption, ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

const BUILTIN_COPY: Record<string, { zh: { name: string; desc: string }; en: { name: string; desc: string } }> = {
  compaction: {
    zh: { name: "上下文压缩", desc: "零额外模型调用的确定性历史压缩、原文回查与分支修剪。" },
    en: { name: "Deterministic Compaction", desc: "Zero-LLM history compaction, lossless recall, and branch-safe pruning." },
  },
  "node-awareness": {
    zh: { name: "节点感知", desc: "向模型注入当前执行节点信息，跨机切换自动记录事件。" },
    en: { name: "Node Awareness", desc: "Injects execution node metadata and logs cross-node handoffs." },
  },
  "graceful-migration": {
    zh: { name: "会话迁移", desc: "将运行中的会话与工作区平滑交接至另一集群节点。" },
    en: { name: "Graceful Migration", desc: "Hands off active sessions and workspaces cleanly to another node." },
  },
  "creator-mode": {
    zh: { name: "创造模式", desc: "支持 Agent 创建并静态校验扩展草稿，经审批后热加载。" },
    en: { name: "Creator Mode", desc: "Lets the agent author and validate extension drafts for approval." },
  },
};

function isPendingTrust(status: string): boolean {
  return status === "pending_approval" || status === "hash_changed";
}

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
  const { locale, t } = useI18n();
  const [busyId, setBusyId] = useState<string | null>(null);
  const [confirmDelId, setConfirmDelId] = useState<string | null>(null);
  const [clusterApproveId, setClusterApproveId] = useState<string | null>(null);
  const [adminPass, setAdminPass] = useState("");
  const [expandedIds, setExpandedIds] = useState<Record<string, boolean>>({});

  const isClusterAdmin = Boolean(clusterStatus?.self.is_active_admin);
  const nodeOptions: MenuSelectOption[] = clusterStatus
    ? [
        { value: "", label: t("Any / local") },
        {
          value: clusterStatus.self.node_id,
          label: clusterStatus.self.name,
          sublabel: t("This node"),
          dot: "self",
        },
        ...clusterStatus.peers
          .filter((p) => !p.revoked && !p.expired)
          .map((p) => ({
            value: p.node_id,
            label: p.name,
            dot: (p.online ? "online" : "offline") as "online" | "offline",
          })),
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

  const toggleExpand = (id: string, current: boolean) => {
    setExpandedIds((prev) => ({ ...prev, [id]: !current }));
  };

  const trustBadge = (ext: ExtensionSummary) => {
    switch (ext.trust_status) {
      case "builtin":
        return <span class="pill">{t("Built-in extension")}</span>;
      case "trusted_gov":
        return <span class="pill pill-running">{t("Trusted (Cluster)")}</span>;
      case "trusted_local":
        return <span class="pill pill-idle">{t("Trusted (Local)")}</span>;
      case "pending_approval":
        return <span class="pill pill-paused">{t("Pending approval")}</span>;
      case "hash_changed":
        return <span class="pill pill-error">{t("Hash changed")}</span>;
      case "revoked":
        return <span class="pill pill-error">{t("Trust revoked")}</span>;
      default:
        return <span class="pill">{ext.trust_status}</span>;
    }
  };

  const pendingExts = extensions.filter((e) => isPendingTrust(e.trust_status));
  const normalExts = extensions.filter((e) => !isPendingTrust(e.trust_status));

  const renderRow = (ext: ExtensionSummary, defaultExpanded: boolean) => {
    const busy = busyId === ext.id;
    const trusted =
      ext.trust_status === "builtin" ||
      ext.trust_status === "trusted_gov" ||
      ext.trust_status === "trusted_local";
    const needsApprove = isPendingTrust(ext.trust_status) || ext.trust_status === "revoked";
    const isExpanded = expandedIds[ext.id] ?? defaultExpanded;
    const builtinMeta = BUILTIN_COPY[ext.id]?.[locale];
    const displayName = builtinMeta?.name || ext.name || ext.id;
    const displayDesc = builtinMeta?.desc || ext.description;
    const canPinNode =
      nodeOptions.length > 0 && (ext.services.length > 0 || ext.crons.length > 0 || ext.scope === "cluster");

    const menuItems: ActionMenuItem[] = [
      {
        label: isExpanded ? t("Hide details") : t("Details"),
        icon: "expand",
        onClick: () => toggleExpand(ext.id, isExpanded),
      },
    ];
    if (isClusterAdmin && ext.scope === "cluster" && ext.trust_status !== "trusted_gov") {
      menuItems.push({
        label: t("Approve cluster"),
        icon: "key",
        disabled: busy,
        onClick: () => {
          setClusterApproveId(ext.id);
          setAdminPass("");
        },
      });
    }
    menuItems.push({
      label: t("Fork as draft"),
      icon: "gitBranch",
      disabled: busy,
      onClick: () =>
        void runAction(
          ext.id,
          async () => {
            await apiFetch("/extensions/drafts", {
              method: "POST",
              body: { from_ext_id: ext.id, ext_id: ext.id },
            });
          },
          t("Draft created from extension")
        ),
    });
    if (trusted && !ext.is_builtin) {
      menuItems.push({
        label: t("Revoke trust"),
        icon: "shield",
        disabled: busy,
        onClick: () =>
          void runAction(
            ext.id,
            async () => {
              await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/revoke`, {
                method: "POST",
                body: { mode: "local" },
              });
            },
            t("Extension revoked")
          ),
      });
    }
    if (ext.id in BUILTIN_COPY && !ext.is_builtin) {
      menuItems.push({
        label: t("Reset to built-in"),
        icon: "rotateCw",
        disabled: busy,
        onClick: () =>
          void runAction(
            ext.id,
            async () => {
              await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/reset-builtin`, {
                method: "POST",
              });
            },
            t("Extension reset to built-in")
          ),
      });
    }
    if (!ext.is_builtin) {
      menuItems.push({
        label: t("Delete"),
        icon: "trash",
        danger: true,
        disabled: busy,
        onClick: () => setConfirmDelId(ext.id),
      });
    }

    return (
      <div key={ext.id} class="list-row ext-row">
        <div class="ext-row-top">
          <div class="ext-row-info">
            <div class="row gap-1" style="flex-wrap:wrap">
              <button
                type="button"
                class="ext-name-btn"
                aria-expanded={isExpanded}
                onClick={() => toggleExpand(ext.id, isExpanded)}
              >
                <span>{displayName}</span>
                <Icon n="chevronDown" s={12} cls={`chev-flip ${isExpanded ? "open" : ""}`} />
              </button>
              <span class="mono xs muted">v{ext.version}</span>
              {trustBadge(ext)}
              {ext.scope === "cluster" && <span class="pill">{t("Cluster")}</span>}
            </div>
            {displayDesc && <div class="muted small ext-desc">{displayDesc}</div>}
          </div>

          <div class="ext-row-actions">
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

            <label class="ui-switch" title={ext.enabled_default ? t("Enabled") : t("Disable")}>
              <input
                type="checkbox"
                switch
                role="switch"
                aria-label={displayName}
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
              <span class="ui-switch-track" aria-hidden="true" />
            </label>

            {confirmDelId === ext.id ? (
              <InlineConfirm
                confirmLabel={t("Delete")}
                cancelLabel={t("Cancel")}
                disabled={busy}
                onConfirm={() => {
                  setConfirmDelId(null);
                  void runAction(
                    ext.id,
                    async () => {
                      await apiFetch(`/extensions/${encodeURIComponent(ext.id)}?purge_db=true`, {
                        method: "DELETE",
                      });
                    },
                    t("Extension deleted")
                  );
                }}
                onCancel={() => setConfirmDelId(null)}
              />
            ) : (
              <ActionMenu items={menuItems} ariaLabel={t("More actions")} />
            )}
          </div>
        </div>

        {clusterApproveId === ext.id && (
          <form
            class="ext-admin-form"
            onSubmit={(e) => {
              e.preventDefault();
              if (busy || !adminPass) return;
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
              );
            }}
          >
            <input
              type="password"
              class="small"
              autoComplete="current-password"
              placeholder={t("Enter local admin password")}
              value={adminPass}
              onInput={(e) => setAdminPass(e.currentTarget.value)}
            />
            <button type="submit" class="btn-primary btn-xs" disabled={busy || !adminPass}>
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
          </form>
        )}

        {isExpanded && (
          <div class="ext-detail-drawer">
            <div class="ext-detail-meta mono xs muted">
              <span>{ext.id}</span>
              <span class="meta-div" aria-hidden="true" />
              <span>BLAKE3 {ext.content_hash.slice(0, 12)}</span>
              <span class="meta-div" aria-hidden="true" />
              <span>{ext.files.length} {t("files")}</span>
            </div>

            {ext.requested_permissions.length > 0 && (
              <div class="ext-perm-row">
                <span class="xs muted">{t("Requested permissions")}</span>
                <div class="row gap-1" style="flex-wrap:wrap">
                  {ext.requested_permissions.map((p) => {
                    const granted = ext.effective_permissions.includes(p);
                    return (
                      <span key={p} class={`pill mono xs ${granted ? "" : "pill-paused"}`}>
                        {p}
                      </span>
                    );
                  })}
                </div>
              </div>
            )}

            {canPinNode && (
              <div class="ext-pin-row">
                <span class="xs muted">{t("Pin to node")}</span>
                <MenuSelect
                  compact
                  value={ext.pin_node_id}
                  options={nodeOptions}
                  disabled={busy}
                  ariaLabel={t("Pin to node")}
                  onChange={(val) =>
                    void runAction(ext.id, async () => {
                      await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/pin`, {
                        method: "POST",
                        body: { pin_node_id: val },
                      });
                    })
                  }
                />
              </div>
            )}
          </div>
        )}
      </div>
    );
  };

  return (
    <div class="tab-stack">
      {pendingExts.length > 0 && (
        <div class="panel ext-pending-panel">
          <div class="panel-head">
            <div class="row gap-1">
              <Icon n="alert" s={14} />
              <h4>{t("Awaiting approval")}</h4>
              <span class="mono muted xs">({pendingExts.length})</span>
            </div>
          </div>
          <div class="item-list">{pendingExts.map((ext) => renderRow(ext, true))}</div>
        </div>
      )}

      <div class="panel">
        <div class="panel-head">
          <div class="row gap-1">
            <h4>{t("Installed extensions")}</h4>
            <span class="mono muted xs">({normalExts.length})</span>
          </div>
          <div class="row gap-1">
            <a class="btn-ghost btn-xs" href={safeModeUrl(!SAFE_MODE)}>
              <Icon n="shield" s={12} />
              <span>{SAFE_MODE ? t("Exit safe mode") : t("Enter safe mode")}</span>
            </a>
            <button
              type="button"
              class="btn-icon btn-xs"
              aria-label={t("Refresh")}
              title={t("Refresh")}
              onClick={() => void onRefresh()}
            >
              <Icon n="refresh" s={13} />
            </button>
          </div>
        </div>

        {normalExts.length === 0 ? (
          <div class="muted small">{t("No extensions installed.")}</div>
        ) : (
          <div class="item-list">{normalExts.map((ext) => renderRow(ext, false))}</div>
        )}
      </div>
    </div>
  );
}
