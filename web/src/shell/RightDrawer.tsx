import type { ComponentChildren } from "preact";
import { useState } from "preact/hooks";
import { usePanelResize } from "./usePanelResize";
import { useI18n } from "../shared/i18n";
import { Icon } from "../ui/Icons";
import type { Entry } from "../api";

export function RightDrawer({
  children,
  current,
  folder,
  title,
  close,
}: {
  children: ComponentChildren;
  current?: Entry;
  folder: string;
  title: string;
  close: () => void;
}) {
  const { t } = useI18n();
  const [width, set] = useState(304);
  const resize = usePanelResize(
    width,
    set,
    (w) => Math.min(460, Math.max(264, w)),
    -1,
  );
  return (
    <>
      <button class="shade right" aria-label={t("Close")} onClick={close} />
      <aside class="drawer" style={{ width }}>
        <div
          class="sidebar-resizer"
          onPointerDown={resize.onResizeStart}
          onPointerMove={resize.onResizeMove}
          onPointerUp={resize.onResizeEnd}
          onPointerCancel={resize.onResizeEnd}
        />
        <div class="row">
          <Icon n="info" />
          <b>{t("Details")}</b>
          <button class="btn-icon" title={t("Close")} onClick={close}>
            <Icon n="x" />
          </button>
        </div>
        <strong class="truncate">{title}</strong>
        <dl>
          <dt>{t("Path")}</dt>
          <dd>{folder}</dd>
          {current && (
            <>
              <dt>{t("Type")}</dt>
              <dd>{current.extType || current.kind}</dd>
              <dt>ID</dt>
              <dd class="mono">{current.entryId}</dd>
            </>
          )}
        </dl>
        {children}
      </aside>
    </>
  );
}
