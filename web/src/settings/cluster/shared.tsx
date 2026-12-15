import type { ComponentChildren } from "preact";
import type { Msg } from "../../i18n.ts";
import type { PortMapView } from "../../types.ts";
import type { ToastItem } from "../../ui.tsx";

export type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

export type RunBusyOpts = {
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

export function Kv({ label, children }: { label: string; children: ComponentChildren }) {
  return (
    <div class="obs-kv">
      <span class="muted">{label}</span>
      {children}
    </div>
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