import { useState } from "preact/hooks";
import * as api from "../../api/cluster.ts";
import { useI18n } from "../../shared/i18n.ts";
import type { ClusterStatus } from "../../shared/types.ts";
import { CopyBtn } from "../../ui/ui.tsx";
import { NewPassword, type RunBusyFn } from "./shared.tsx";

export function OwnerPanel({ status, busy, runBusy }: {
  status: ClusterStatus;
  busy: boolean;
  runBusy: RunBusyFn;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const [action, setAction] = useState(status.has_vault ? "export" : "import");
  const [backup, setBackup] = useState("");
  const [done, setDone] = useState(false);

  const options = [
    ...(status.has_vault ? [["export", zh ? "导出加密锁盒" : "Export encrypted vault"],
      ["password", zh ? "修改群主密码" : "Change Owner password"],
      ["add", zh ? "登记或更新 Worker" : "Register or update Worker"],
      ...(status.workers.length ? [["remove", zh ? "移除 Worker" : "Remove Worker"]] : [])] : []),
    ["import", zh ? "导入加密锁盒" : "Import encrypted vault"],
  ];
  return <section class="panel">
    <div class="panel-head"><h4>{zh ? "群主与外部 Worker" : "Owner and external Workers"}</h4></div>
    {status.workers.map(w => <div class="list-row" key={w.node_id}>
      <strong>{w.name}</strong><span class="mono truncate" title={w.node_id}>{w.node_id}</span>
      <CopyBtn text={w.node_id} /><span class="muted small">{w.addrs.join(", ")}</span>
    </div>)}
    <form class="form-box" onSubmit={e => {
      e.preventDefault();
      if (busy) return;
      const data = new FormData(e.currentTarget);
      const get = (name: string) => String(data.get(name) ?? "");
      const password = get("password");
      e.currentTarget.querySelectorAll<HTMLInputElement>('input[type="password"]').forEach(input => { input.value = ""; });
      setDone(false);
      setBackup("");
      void runBusy("owner", async () => {
        switch (action) {
          case "export": setBackup((await api.exportVault()).vault); break;
          case "import": {
            const file = data.get("file");
            let vault = get("vault").trim();
            if (file instanceof File && file.name) {
              if (vault || file.size > 514) throw new Error(zh ? "请只选一个不超过 514 字节的锁盒文件，并清空文本。" : "Choose one vault file up to 514 bytes and clear the text.");
              vault = (await file.text()).trim();
            }
            if (!vault) throw new Error(zh ? "请选择文件或粘贴锁盒。" : "Choose a file or paste a vault.");
            await api.manageOwner({ vault });
            break;
          }
          case "password": await api.manageOwner({ password, new_password: get("new_password") }); break;
          case "add": await api.setWorker(password, { node_id: get("target").trim(), name: get("name").trim(),
            addrs: get("addrs").split(",").map(s => s.trim()).filter(Boolean) }); break;
          case "remove": await api.removeWorker(password, get("target")); setAction("export"); break;
        }
        setDone(true);
      });
    }}>
      <label class="field">{zh ? "管理操作" : "Action"}
        <select disabled={busy} value={action} onChange={e => {
          setAction(e.currentTarget.value); setDone(false); setBackup("");
        }}>{options.map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select>
      </label>
      <div class="form-box" key={action}>
        {action === "import" && <>
          <label class="field">{zh ? "选择本群的锁盒文件" : "Choose this cluster’s vault file"}
            <input type="file" name="file" /></label>
          <label class="field">{zh ? "或粘贴锁盒文本" : "Or paste vault text"}
            <textarea name="vault" placeholder="mygo-owner-vault-v2:…" /></label>
        </>}
        {action === "password" && <label class="field">{zh ? "新密码将同步到全群。旧锁盒副本仍可用旧密码解密。" : "The new password applies across the cluster. Old copies still open with the old password."}
          <NewPassword name="new_password" /></label>}
        {action === "add" && <>
          <label class="field">{t("Node ID")}<input name="target" required pattern="[0-9a-f]{64}" /></label>
          <label class="field">{zh ? "名称" : "Name"}<input name="name" required /></label>
          <label class="field">{zh ? "地址，用逗号分隔" : "Comma-separated addresses"}<input name="addrs" required placeholder="IP:PORT" /></label>
        </>}
        {action === "remove" && <label class="field">Worker<select name="target" required>
          {status.workers.map(w => <option key={w.node_id} value={w.node_id}>{w.name} · {w.node_id.slice(0, 12)}</option>)}</select></label>}
        {action !== "export" && action !== "import" && <label class="field">{t("Owner password")}
          <input name="password" type="password" required autocomplete="off" /></label>}
      </div>
      <button type="submit" class="btn-primary btn-xs" disabled={busy || (action === "remove" && !status.workers.length)}>
        {options.find(([id]) => id === action)?.[1]}</button>
      {done && <span role="status">{zh ? "操作完成" : "Done"}</span>}
    </form>
    {backup && <div class="form-box"><code style="overflow-wrap:anywhere">{backup}</code>
      <div class="row gap-1"><a download="mygo-owner-vault.txt" href={`data:text/plain;charset=utf-8,${encodeURIComponent(backup)}`}>{zh ? "下载锁盒文件" : "Download vault file"}</a><CopyBtn text={backup} /><button class="btn-ghost btn-xs" onClick={() => setBackup("")}>{t("Close")}</button></div></div>}
  </section>;
}
