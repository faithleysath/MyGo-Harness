import { ModalDialog, useImeGuard } from "../ui/ui";
import { useI18n } from "../shared/i18n";
import { CommandPalette } from "./CommandPalette";
import type { Entry } from "../api";
export const kinds = [
  { kind: "dir", label: "Folder", icon: "folderPlus" },
  { kind: "file", label: "Document", icon: "filePlus" },
  { kind: "stream", label: "Branch", icon: "chat" },
  { kind: "canvas", label: "Canvas", icon: "layout" },
] as const;
export type Dialog = (typeof kinds)[number]["kind"] | "search";
export function GlobalModals(p: {
  dialog: Dialog;
  close: () => void;
  folder: string;
  open: (e: Entry) => void;
  select: (path: string) => void;
  setup: () => void;
  details: () => void;
  board: () => void;
  disabled: boolean;
  modal: (kind: Dialog) => void;
  create: (kind: string, name: string) => void;
}) {
  const { t } = useI18n(),
    ime = useImeGuard();
  if (p.dialog === "search")
    return (
      <CommandPalette
        folder={p.folder}
        close={p.close}
        jump={(e, path) => {
          p.select(path);
          p.open(e);
        }}
        actions={[
          ...kinds.map((k) => ({
            label: t("New") + " · " + t(k.label),
            go: () => p.modal(k.kind),
          })),
          { label: t("Settings"), go: p.setup },
          { label: t("Folder details"), go: p.details },
          ...(p.disabled ? [] : [{ label: t("Default canvas"), go: p.board }]),
        ]}
      />
    );
  const title =
    t("New") + " · " + t(kinds.find((k) => k.kind === p.dialog)!.label);
  return (
    <ModalDialog
      open
      onClose={p.close}
      ariaLabel={title}
      className="modal modal-compact"
    >
      <form
        class="create"
        onSubmit={(e) => {
          e.preventDefault();
          const name = String(new FormData(e.currentTarget).get("name")).trim();
          if (name) {
            p.create(p.dialog, name);
            p.close();
          }
        }}
      >
        <strong>{title}</strong>
        <small>{p.folder}</small>
        <input
          name="name"
          aria-label={t("Name")}
          placeholder={t("Name")}
          autoFocus
          required
          pattern={"[^\\/]+"}
          onCompositionStart={ime.onCompositionStart}
          onCompositionEnd={ime.onCompositionEnd}
          onKeyDown={(e) => {
            if (e.key === "Enter" && ime.isImeEnter(e)) e.preventDefault();
          }}
        />
        <div class="row">
          <button type="button" class="btn-ghost" onClick={p.close}>
            {t("Cancel")}
          </button>
          <button class="btn-primary">{t("Create")}</button>
        </div>
      </form>
    </ModalDialog>
  );
}
