import { useState } from "preact/hooks";
import * as api from "../../api/cluster.ts";
import { useI18n } from "../../shared/i18n.ts";
import type { ClusterStatus } from "../../shared/types.ts";
import { CopyBtn } from "../../ui/ui.tsx";
import type { RunBusyFn } from "./shared.tsx";

export function OwnerPanel({ status, busy, runBusy }: {
  status: ClusterStatus;
  busy: boolean;
  runBusy: RunBusyFn;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const owner = status.owner_node_id === status.self.node_id;
  const [action, setAction] = useState(owner ? "export" : "import");
  const [backup, setBackup] = useState("");
  const [done, setDone] = useState(false);
  const peers = status.peers.filter(p => p.online);
  const blocked = !!status.conflict_digest && !["export", "import", "password"].includes(action);
  const options = [
    ...(owner ? [["export", zh ? "导出加密锁盒" : "Export encrypted vault"],
      ["password", zh ? "修改本机密码" : "Change local password"],
      ["transfer", zh ? "移交群主" : "Transfer ownership"],
      ["add", zh ? "登记或更新 Worker" : "Register or update Worker"],
      ...(status.workers.length ? [["remove", zh ? "移除 Worker" : "Remove Worker"]] : [])] : []),
    ["import", zh ? "导入锁盒并恢复群主身份" : "Import vault and take ownership"],
  ];
  return <section class="panel">
    <div class="panel-head"><h4>{zh ? "群主与外部 Worker" : "Owner and external Workers"}</h4></div>
    {status.workers.map(w => <div class="list-row" key={w.node_id}>
      <strong>{w.name}</strong><span class="mono truncate" title={w.node_id}>{w.node_id}</span>
      <CopyBtn text={w.node_id} /><span class="muted small">{w.addrs.join(", ")}</span>
    </div>)}
    <form class="form-box" onSubmit={e => {
      e.preventDefault();
      if (blocked || busy) return;
      const data = new FormData(e.currentTarget);
      const get = (name: string) => String(data.get(name) ?? "");
      const password = get("password");
      e.currentTarget.querySelectorAll<HTMLInputElement>('input[type="password"]').forEach(input => { input.value = ""; });
      setDone(false);
      setBackup("");
      void runBusy("owner", async () => {
        switch (action) {
          case "export": setBackup((await api.exportVault(password)).vault); break;
          case "import": await api.manageOwner({ password, vault: get("vault").trim() }); break;
          case "password": await api.manageOwner({ password, new_password: get("new_password") }); break;
          case "transfer": await api.manageOwner({ password, node_id: get("target") }); break;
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
        {action === "import" && <label class="field">{zh ? "恢复会将本机设为群主。请先核对最新名单。" : "Recovery makes this device the owner. Check the latest roster first."}
          <textarea name="vault" placeholder="mygo-owner-vault-v1:…" required /></label>}
        {action === "password" && <label class="field">{zh ? "新密码，旧备份仍使用原密码" : "New password. Existing backups keep their original password."}
          <input name="new_password" type="password" required autocomplete="new-password" /></label>}
        {action === "transfer" && <label class="field">{zh ? "选择在线成员。移交后本机会删除锁盒。" : "Choose an online member. This device will delete its vault."}
          <select name="target" required><option value="">{zh ? "选择成员" : "Choose member"}</option>
            {peers.map(p => <option key={p.node_id} value={p.node_id}>{p.name} · {p.node_id.slice(0, 12)}</option>)}</select></label>}
        {action === "add" && <>
          <label class="field">{t("Node ID")}<input name="target" required pattern="[0-9a-f]{64}" /></label>
          <label class="field">{zh ? "名称" : "Name"}<input name="name" required /></label>
          <label class="field">{zh ? "地址，用逗号分隔" : "Comma-separated addresses"}<input name="addrs" required placeholder="IP:PORT" /></label>
        </>}
        {action === "remove" && <label class="field">Worker<select name="target" required>
          {status.workers.map(w => <option key={w.node_id} value={w.node_id}>{w.name} · {w.node_id.slice(0, 12)}</option>)}</select></label>}
        <label class="field">{t("Owner password")}<input name="password" type="password" required autocomplete="off" /></label>
      </div>
      <button type="submit" class="btn-primary btn-xs" disabled={busy || blocked || (action === "remove" && !status.workers.length)}>
        {options.find(([id]) => id === action)?.[1]}</button>
      {done && <span role="status">{zh ? "操作完成" : "Done"}</span>}
    </form>
    {backup && <div class="form-box"><code style="overflow-wrap:anywhere">{backup}</code>
      <div class="row gap-1"><CopyBtn text={backup} /><button class="btn-ghost btn-xs" onClick={() => setBackup("")}>{t("Close")}</button></div></div>}
  </section>;
}
