import type { ComponentChildren } from "preact";

export function SettingRow({
  title,
  desc,
  children,
}: {
  title: string;
  desc: string;
  children: ComponentChildren;
}) {
  return (
    <div class="setting-row">
      <div class="setting-row-info">
        <strong>{title}</strong>
        <div class="muted small">{desc}</div>
      </div>
      {children}
    </div>
  );
}
