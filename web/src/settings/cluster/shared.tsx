import type { ComponentChildren } from "preact";
import { PROXIED_NODE_ID } from "../../api.ts";
import { useI18n } from "../../i18n.ts";
import type { Msg } from "../../i18n.ts";
import type { AclPreset, CapPrimitives, NodeAcl, PortMapView } from "../../types.ts";
import type { ToastItem } from "../../ui.tsx";

export type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

export type RunBusyOpts = {
  reload?: boolean;
  notifyCluster?: boolean;
  toast?: Msg;
  onError?: (ex: unknown) => void;
};

export type RunBusyFn = (
  key: string,
  fn: () => Promise<void>,
  opts?: RunBusyOpts
) => Promise<void>;

export function HelpTip({ text, align = "left" }: { text: string; align?: "left" | "right" }) {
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

export function LabelWithTip({
  label,
  tip,
  align = "left",
}: {
  label: string;
  tip?: string;
  align?: "left" | "right";
}) {
  return (
    <span class="field-label-row">
      <span>{label}</span>
      {tip && <HelpTip text={tip} align={align} />}
    </span>
  );
}

export function natLabelKey(nat?: string): Msg {
  if (nat === "cone") return "Cone NAT";
  if (nat === "symmetric") return "Symmetric NAT";
  return "NAT unknown";
}

export function natFilterLabelKey(filter?: string | null): Msg | null {
  if (filter === "nat1_full_cone") return "NAT1 (Full Cone)";
  if (filter === "nat2_addr_restricted") return "NAT2 (Address Restricted)";
  if (filter === "nat3_port_restricted") return "NAT3 (Port Restricted)";
  return null;
}

export function pathKindLabelKey(kind?: string | null): Msg | null {
  if (kind === "direct") return "Direct";
  if (kind === "direct_nat4") return "Direct (NAT4)";
  if (kind === "relay") return "Relay";
  if (kind === "peer_relay") return "Peer relay";
  if (kind === "mixed") return "Mixed";
  return null;
}

export function formatPortMap(pm: PortMapView, t: (key: Msg) => string): string {
  const proto =
    pm.protocol === "pcp"
      ? "PCP"
      : pm.protocol === "natpmp"
        ? "NAT-PMP"
        : pm.protocol === "upnp"
          ? "UPnP"
          : pm.protocol.toUpperCase();
  const parts: string[] = [proto];
  if (pm.external_v4) {
    parts.push(pm.v4_is_global ? pm.external_v4 : `${pm.external_v4} (CGNAT)`);
  }
  const tags: string[] = [];
  if (pm.witness_ports_mapped) tags.push(t("witness ports"));
  if (pm.ipv6_pinhole) tags.push(t("IPv6 pinhole"));
  if (tags.length > 0) parts.push(`[${tags.join(", ")}]`);
  return parts.join(" ");
}

export function formatLossPct(rate: number | null | undefined): string {
  if (rate == null || !Number.isFinite(rate) || rate <= 0) return "0%";
  const pct = rate * 100;
  return pct < 0.1 ? "<0.1%" : `${pct.toFixed(1)}%`;
}

export function shortRelayHost(url: string | null | undefined): string {
  if (!url) return "";
  try {
    return new URL(url).host;
  } catch {
    return url;
  }
}

export function formatMs(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  return ms < 10 ? `${ms.toFixed(1)}ms` : `${Math.round(ms)}ms`;
}

export const allPrims = (v: boolean): CapPrimitives => ({
  fs: v,
  http: v,
  proc: v,
  mcp: v,
  mygo_api: v,
  ext: v,
});

export function defaultAclForPreset(preset: AclPreset): NodeAcl {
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
        invoke_primitives: allPrims(true),
        provide_callers: { mode: "any" },
        provide_primitives: allPrims(true),
      },
      allow_relay: true,
    };
  }
  const isObserver = preset === "observer";
  return {
    data: {
      catalog_read: isObserver,
      catalog_write: false,
      secrets_read: false,
      secrets_write: false,
      sessions_read: isObserver,
      sessions_write: false,
    },
    exec: { control: false, run: false },
    cap: {
      invoke_targets: { mode: "none" },
      invoke_primitives: allPrims(false),
      provide_callers: { mode: isObserver ? "none" : "any" },
      provide_primitives: isObserver
        ? allPrims(false)
        : { ...allPrims(true), mygo_api: false },
    },
    allow_relay: false,
  };
}

const PRESET_LABELS: Record<AclPreset, Msg> = {
  admin: "Admin",
  member: "Member",
  worker: "Worker",
  observer: "Observer",
  custom: "Custom",
};

export const presetLabelKey = (preset: AclPreset): Msg => PRESET_LABELS[preset] || "Custom";

export function presetPillCls(preset: AclPreset, isAdmin?: boolean): string {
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

const EXPIRY_SECS: Record<string, number> = {
  "1h": 3600,
  "24h": 86400,
  "7d": 7 * 86400,
  "30d": 30 * 86400,
};

export const parseExpirySecs = (choice: string): number | null => EXPIRY_SECS[choice] ?? null;

export function CapChip({
  checked,
  label,
  onChange,
}: {
  checked: boolean;
  label: string;
  onChange: (checked: boolean) => void;
}) {
  return (
    <label class={`cap-chip${checked ? " on" : ""}`}>
      <input
        type="checkbox"
        checked={checked}
        onChange={(e) => onChange(e.currentTarget.checked)}
      />
      <span>{label}</span>
    </label>
  );
}

export function Kv({ label, children }: { label: string; children: ComponentChildren }) {
  return (
    <div class="obs-kv">
      <span class="muted">{label}</span>
      {children}
    </div>
  );
}

export function RemotePasswordHint() {
  const { t } = useI18n();
  if (!PROXIED_NODE_ID) return null;
  return (
    <div class="remote-hint xs">
      {t("In remote view, this password is encrypted and forwarded through the host node.")}
    </div>
  );
}

export function ExpiryOptions({ includeKeep = false }: { includeKeep?: boolean }) {
  const { t } = useI18n();
  return (
    <>
      {includeKeep && <option value="keep">{t("Keep current")}</option>}
      <option value="never">{t("Forever")}</option>
      <option value="1h">{t("1 hour")}</option>
      <option value="24h">{t("24 hours")}</option>
      <option value="7d">{t("7 days")}</option>
      <option value="30d">{t("30 days")}</option>
    </>
  );
}

export function SegBar<T extends string>({
  value,
  options,
  onChange,
}: {
  value: T;
  options: Array<{ value: T; label: string; show?: boolean }>;
  onChange: (v: T) => void;
}) {
  return (
    <div class="seg-bar">
      {options
        .filter((o) => o.show !== false)
        .map((o) => (
          <button
            key={o.value}
            type="button"
            class={`seg-btn${value === o.value ? " active" : ""}`}
            onClick={() => onChange(o.value)}
          >
            {o.label}
          </button>
        ))}
    </div>
  );
}

export function AclPermissionGroups({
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
      <div class="acl-group">
        <span class="xs muted">
          <LabelWithTip
            label={t("Allowed tools")}
            tip={t("Choose which remote capabilities other devices may invoke on this machine.")}
          />
        </span>
        <div class="cap-chips">
          {PRIM_META.map(({ key, label }) => (
            <CapChip
              key={key}
              checked={acl.cap.provide_primitives[key]}
              label={t(label)}
              onChange={(checked) => {
                const nextPrims = { ...acl.cap.provide_primitives, [key]: checked };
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
          ))}
        </div>
        {warnExposeApi && (
          <div class="acl-warn">
            {t("Opening \"API\" lets remote callers inspect or restart this device's daemon. Leave it off for worker machines unless needed.")}
          </div>
        )}
      </div>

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
            ).map(([field, label]) => (
              <CapChip
                key={field}
                checked={acl.data[field]}
                label={t(label)}
                onChange={(checked) => onChange({ ...acl, data: { ...acl.data, [field]: checked } })}
              />
            ))}
          </div>
        </div>
      )}

      {showAll && (
        <div class="acl-group">
          <span class="xs muted">
            <LabelWithTip
              label={t("What this device can do to the cluster")}
              tip={t("Control what this device can actively do to the rest of the cluster: steer sessions, act as a runner, invoke remote tools, or relay encrypted NAT traffic.")}
            />
          </span>
          <div class="cap-chips">
            <CapChip
              checked={acl.exec.control}
              label={t("Control chats")}
              onChange={(checked) => onChange({ ...acl, exec: { ...acl.exec, control: checked } })}
            />
            <CapChip
              checked={acl.exec.run}
              label={t("Run chats")}
              onChange={(checked) => onChange({ ...acl, exec: { ...acl.exec, run: checked } })}
            />
            <CapChip
              checked={invokeEnabled}
              label={t("Call other devices")}
              onChange={(checked) =>
                onChange({
                  ...acl,
                  cap: {
                    ...acl.cap,
                    invoke_targets: checked ? { mode: "any" } : { mode: "none" },
                    invoke_primitives: checked
                      ? { ...allPrims(true), mygo_api: false }
                      : allPrims(false),
                  },
                })
              }
            />
            <CapChip
              checked={acl.allow_relay}
              label={t("Help relay")}
              onChange={(checked) => onChange({ ...acl, allow_relay: checked })}
            />
          </div>

          {invokeEnabled && (
            <div class="acl-sub-chips">
              <span class="xs muted">{t("Tools it may call on other devices")}</span>
              <div class="cap-chips">
                {PRIM_META.map(({ key, label }) => (
                  <CapChip
                    key={`inv-${key}`}
                    checked={acl.cap.invoke_primitives[key]}
                    label={t(label)}
                    onChange={(checked) =>
                      onChange({
                        ...acl,
                        cap: {
                          ...acl.cap,
                          invoke_primitives: { ...acl.cap.invoke_primitives, [key]: checked },
                        },
                      })
                    }
                  />
                ))}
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
