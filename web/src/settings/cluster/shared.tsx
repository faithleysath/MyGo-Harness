import { useState } from "preact/hooks";
import type { ComponentChildren } from "preact";
import { useI18n, type Msg } from "../../shared/i18n.ts";
import type { ToastItem } from "../../ui/ui.tsx";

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

export function NewPassword({ name }: { name: string }) {
  const { locale } = useI18n();
  const [invalid, setInvalid] = useState(false);
  const hint = locale === "zh"
    ? "12–128 个字符，英文大写、小写、数字、半角标点至少选三类。"
    : "Use 12–128 characters with at least three ASCII classes from uppercase, lowercase, digits and punctuation.";
  return <>
    <input type="password" name={name} required autocomplete="new-password" onInput={e => {
      const input = e.currentTarget;
      const size = Array.from(input.value).length;
      const classes = [/[A-Z]/, /[a-z]/, /[0-9]/, /[!-/:-@[-`{-~]/].filter(re => re.test(input.value));
      input.setCustomValidity(size >= 12 && size <= 128 && classes.length >= 3 ? "" : hint);
      setInvalid(!input.validity.valid);
    }} aria-invalid={invalid} />
    <span class={invalid ? "err-inline small" : "small muted"}>{hint}</span>
  </>;
}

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

export function pathKindLabelKey(kind?: string | null): Msg | null {
  if (kind === "direct") return "Direct";
  if (kind === "relay") return "Relay";
  return null;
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