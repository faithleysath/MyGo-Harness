import { useEffect, useState } from "preact/hooks";
import { ModalDialog, useImeGuard } from "../ui/ui";
import { Icon } from "../ui/Icons";
import { useI18n } from "../shared/i18n";
import { api, query, type Entry } from "../api";

export function CommandPalette({
  actions,
  folder,
  close,
  jump,
}: {
  actions: { label: string; go: () => void }[];
  folder: string;
  close: () => void;
  jump: (e: Entry, path: string) => void;
}) {
  const { t } = useI18n(),
    ime = useImeGuard();
  const [list, set] = useState<Entry[]>([]),
    [q, search] = useState(""),
    [index, pick] = useState(0);
  useEffect(() => {
    let live = true;
    api("fs/list" + query(folder))
      .then((items) => live && set(items))
      .catch(() => set([]));
    return () => {
      live = false;
    };
  }, [folder]);
  const rows = [
    ...list.map((e) => ({
      label: e.name,
      go: () =>
        jump(
          e,
          e.kind === "dir"
            ? (folder === "/" ? "" : folder) + "/" + e.name
            : folder,
        ),
    })),
    ...actions,
  ].filter((r) => r.label.toLowerCase().includes(q.trim().toLowerCase()));
  function choose(i: number) {
    if (rows[i]) {
      close();
      rows[i].go();
    }
  }
  return (
    <ModalDialog
      open
      onClose={close}
      ariaLabel={t("Search")}
      className="modal cmd-palette-modal"
    >
      <div class="cmd-head">
        <Icon n="search" />
        <input
          class="cmd-input"
          autoFocus
          placeholder={t("Search") + " · " + folder}
          onInput={(e) => {
            search(e.currentTarget.value);
            pick(0);
          }}
          onCompositionStart={ime.onCompositionStart}
          onCompositionEnd={ime.onCompositionEnd}
          onKeyDown={(e) => {
            if (ime.isImeEnter(e) || !rows.length) return;
            if (e.key === "Enter") choose(index);
            if (e.key === "ArrowDown" || e.key === "ArrowUp") {
              e.preventDefault();
              const i =
                (index + (e.key === "ArrowDown" ? 1 : -1) + rows.length) %
                rows.length;
              pick(i);
              document
                .querySelectorAll(".cmd-item")
                [i]?.scrollIntoView({ block: "nearest" });
            }
          }}
        />
        <kbd>Esc</kbd>
      </div>
      <div class="cmd-list">
        {rows.length
          ? rows.map((r, i) => (
              <button
                class={"cmd-item" + (i === index ? " is-sel" : "")}
                onClick={() => choose(i)}
              >
                {r.label}
              </button>
            ))
          : t("No results")}
      </div>
    </ModalDialog>
  );
}
