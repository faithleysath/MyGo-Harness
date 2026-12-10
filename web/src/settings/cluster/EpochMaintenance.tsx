import { useRef, useState } from "preact/hooks";
import { apiFetch } from "../../api.ts";
import { useI18n } from "../../i18n.ts";
import { useImeGuard } from "../../ui.tsx";
import type { RunBusyFn } from "./shared.tsx";

export function EpochMaintenance({ clustered, busy, runBusy, onNotice }: {
  clustered: boolean;
  busy: boolean;
  runBusy: RunBusyFn;
  onNotice: (message: string) => void;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();
  const [open, setOpen] = useState(false);
  const [passphrase, setPassphrase] = useState("");
  const submitting = useRef(false);
  const cancel = () => { setOpen(false); setPassphrase(""); };

  const compact = async () => {
    if (submitting.current || busy || (clustered && !passphrase)) return;
    submitting.current = true;
    try {
      await runBusy("compact-epoch", async () => {
        const result = await apiFetch<{ epoch: number }>("/cluster/compact-epoch", {
          method: "POST", body: clustered ? { admin_passphrase: passphrase } : {},
        });
        cancel();
        onNotice(zh ? `已切换到同步代次 ${result.epoch}。` : `Switched to sync epoch ${result.epoch}.`);
      });
    } finally {
      setPassphrase("");
      submitting.current = false;
    }
  };

  return <section class="panel">
    <div class="panel-head">
      <h4>{zh ? "同步历史压缩" : "Sync history compaction"}</h4>
      {!open && <button type="button" class="btn-ghost btn-xs" disabled={busy} onClick={() => setOpen(true)}>{zh ? "压缩代次…" : "Compact epoch…"}</button>}
    </div>
    <p class="small muted">{clustered
      ? (zh ? "所有在籍写节点需在线并确认同步水位。换代后，已纳入新基线的旧同步日志将被清除。" : "All active writers must be online and acknowledge their watermarks. Compaction seals a new baseline and removes the sync log it covers.")
      : (zh ? "为本机生成新基线，并清理可回收的历史记录。" : "Create a new baseline on this node and prune eligible history.")}</p>
    {open && <form class="form-box" onSubmit={(e) => { e.preventDefault(); void compact(); }}>
      {clustered && <label class="field">
        <span>{t("Enter local admin password")}</span>
        <input type="password" autoComplete="current-password" autoFocus value={passphrase}
          onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd}
          onKeyDown={(e) => { if (e.key === "Enter" && ime.isImeEnter(e)) e.preventDefault(); }}
          onInput={(e) => setPassphrase(e.currentTarget.value)} />
      </label>}
      <div class="row gap-1">
        <button type="submit" class="btn-danger btn-xs" disabled={busy || (clustered && !passphrase)}>{zh ? "确认压缩" : "Confirm compaction"}</button>
        <button type="button" class="btn-ghost btn-xs" disabled={busy} onClick={cancel}>{t("Cancel")}</button>
      </div>
    </form>}
  </section>;
}
