import { useState } from "preact/hooks";
import { BrandMark, Icon } from "../ui/Icons";
import { SidebarTree, type TreeProps } from "./SidebarTree";
import { usePanelResize } from "./usePanelResize";
import { useI18n } from "../shared/i18n";
import { kinds, type Dialog } from "./GlobalModals";

export function Sidebar(
  p: Omit<TreeProps, "path"> & {
    details: () => void;
    modal: (kind: Dialog) => void;
    palette: () => void;
    sidebar: boolean;
    toggleLeft: () => void;
  },
) {
  const { t } = useI18n();
  const [width, set] = useState(256);
  const resize = usePanelResize(
    width,
    set,
    (w) => Math.max(216, Math.min(w, 384)),
    1,
    !p.sidebar,
  );
  return (
    <>
      {p.sidebar && (
        <button
          class="shade left"
          aria-label={t("Close")}
          onClick={p.toggleLeft}
        />
      )}
      <aside
        class={
          "sidebar" +
          (!p.sidebar ? " collapsed" : "") +
          (resize.resizing ? " is-resizing" : "")
        }
        inert={!p.sidebar}
        style={{ "--sidebar-w": width + "px" }}
      >
        <div class="sidebar-inner">
          <div class="sidebar-head">
            <div class="brand">
              <BrandMark />
              <span class="brand-name">MyGo</span>
            </div>
            <button
              class="btn-icon"
              title={t("Sidebar")}
              onClick={p.toggleLeft}
            >
              <Icon n="sidebar" />
            </button>
          </div>
          <button class="jump" onClick={p.palette}>
            <Icon n="search" />
            {t("Search")}
            <kbd>⌘ K</kbd>
          </button>
          <div class="tools">
            {kinds.map(({ kind, label, icon }) => (
              <button
                key={kind}
                onClick={() => p.modal(kind)}
                title={t("New") + " · " + t(label)}
              >
                <Icon n={icon} />
                {t(label)}
              </button>
            ))}
          </div>
          <nav>
            <button
              aria-current={p.folder === "/"}
              onClick={() => p.select("/")}
            >
              <Icon n="hardDrive" />
              {t("Root")}
            </button>
            <SidebarTree {...p} path="/" />
          </nav>
          <button class="folder-info" onClick={p.details}>
            <Icon n="info" />
            {t("Folder details")}
            <span class="truncate">{p.folder}</span>
          </button>
        </div>
        <div
          class="sidebar-resizer"
          onPointerDown={resize.onResizeStart}
          onPointerMove={resize.onResizeMove}
          onPointerUp={resize.onResizeEnd}
          onPointerCancel={resize.onResizeEnd}
        />
      </aside>
    </>
  );
}
