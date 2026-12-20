import { useEffect, useState } from "preact/hooks";
import { api, check, type Focus, type Pane } from "./api";

type Note = {
  id: string;
  anchor: Record<string, unknown> | null;
  body: string;
  status: string;
  reply?: string;
  location?: string;
};
export function Notes({
  entry,
  run,
  focus,
  selected,
  quote,
  close,
}: {
  selected?: Focus;
  quote: (cid: string) => void;
  close: () => void;
} & Pane) {
  const [body, edit] = useState(""),
    [notes, set] = useState<Note[]>([]),
    [revision, base] = useState<string | null>(),
    [busy, lock] = useState(false);
  const path = "entries/" + entry.entryId + "/annotations";
  async function reload() {
    const list = await api(path);
    set(list.comments);
    base(list.revision);
  }
  useEffect(() => run(reload), [path, selected?.targetRevision]);
  function write(method: string, id: string, data: object) {
    run(async () => {
      lock(true);
      try {
        const r = await api(
          path + (id ? "/" + id : ""),
          { ...data, baseRevision: revision },
          method,
        );
        check(r);
        if (!id) {
          edit("");
          focus();
        }
        await reload();
      } finally {
        lock(false);
      }
    });
  }
  return (
    <aside class="notes">
      <div class="row">
        <b>批注 · {notes.length}</b>
        <button onClick={close}>关闭</button>
      </div>
      <section>
        {notes.map((c) => (
          <article key={c.id}>
            <small>
              {c.status === "resolved" ? "已解决" : "待处理"} ·{" "}
              {String(c.anchor?.kind || "整对象")}
            </small>
            {c.anchor && (
              <blockquote>
                {String(c.anchor.quote || JSON.stringify(c.anchor))}
              </blockquote>
            )}
            {c.location === "unresolved"
              ? "待重定位"
              : c.location === "original"
                ? "原版标记"
                : c.location === "relocated"
                  ? "已重定位"
                  : ""}
            <div>{c.body}</div>
            {c.reply && <p>回复 · {c.reply}</p>}
            <div class="row">
              <button onClick={() => quote(c.id)}>＠ 引用</button>
              <button
                disabled={busy}
                onClick={() =>
                  write("PATCH", c.id, {
                    status: c.status === "open" ? "resolved" : "open",
                  })
                }
              >
                {c.status === "open" ? "解决" : "重开"}
              </button>
              <button
                disabled={busy}
                onClick={() => {
                  const reply = prompt("回复");
                  if (reply) write("PATCH", c.id, { reply });
                }}
              >
                回复
              </button>
              <button disabled={busy} onClick={() => write("DELETE", c.id, {})}>
                删除
              </button>
            </div>
          </article>
        ))}
      </section>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          write("POST", "", {
            body,
            anchor: selected?.anchor ?? null,
            targetRevision: selected?.targetRevision,
          });
        }}
      >
        <small>
          {selected?.label || "整对象"}{" "}
          {selected && (
            <button type="button" onClick={() => focus()}>
              取消定位
            </button>
          )}
        </small>
        <textarea
          aria-label="批注正文"
          value={body}
          onInput={(e) => edit(e.currentTarget.value)}
        />
        <button
          class="primary"
          disabled={busy || revision === undefined || !body.trim()}
        >
          添加批注
        </button>
      </form>
    </aside>
  );
}
