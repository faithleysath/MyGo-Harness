import { useContext, useEffect, useState, useRef } from "preact/hooks";
import {
  api,
  headers,
  SessionPaused,
  query,
  type Entry,
  type Extension,
  type Focus,
  type Pane,
} from "../api";
import { Canvas } from "../canvas";
import { ExtensionFrame } from "../extension";
import { Editor } from "../editor";
import { Notes } from "../notes";

import { Sidebar } from "./Sidebar";
import { TopBar } from "./TopBar";
import { RightDrawer } from "./RightDrawer";
import { ShellShortcuts } from "./ShellShortcuts";
import { GlobalModals, type Dialog, kinds } from "./GlobalModals";
import type { useAppearance } from "./useAppearance";
import { BrandMark, Icon } from "../ui/Icons";
type Ref = { type: "ref"; uri: string; commentId: string };
export type Model = { id: string; modelKey: string };
type Message = {
  id: string;
  kind: string;
  body: {
    parts: {
      host?: string;
      text?: string;
      type: string;
      uri?: string;
      name?: string;
    }[];
  };
};

export function Workspace({
  appearance,
  models,
  extensions,
  load,
}: {
  appearance: ReturnType<typeof useAppearance>;
  models: Model[];
  extensions: Extension[];
  load: () => Promise<void>;
}) {
  const { t } = appearance;
  const paused = useContext(SessionPaused);
  const [sidebar, left] = useState(innerWidth > 760),
    [notes, show] = useState(innerWidth > 1000),
    [dialog, modal] = useState<Dialog>(),
    [settings, configure] = useState(false);
  const toggleLeft = () => left((v) => !v),
    toggleRight = () => show((v) => !v);
  const palette = () => modal("search");
  const [error, warn] = useState(""),
    [current, setCurrent] = useState<Entry>(),
    [folder, select] = useState("/"),
    [version, refresh] = useState(0);
  const run = (fn: () => Promise<void>) => {
    warn("");
    fn().catch((e) => warn(e.message));
  };
  const [selected, mark] = useState<Focus>(),
    [refs, cite] = useState<Ref[]>([]),
    [back, remember] = useState<Entry>();
  function focus(f?: Focus) {
    mark(f);
    if (f) show(true);
  }
  function open(e?: Entry) {
    configure(false);
    if (innerWidth <= 760) left(false);
    if (innerWidth <= 1000) show(false);
    mark(undefined);
    setCurrent(e);
    warn("");
  }
  const base = folder === "/" ? "" : folder;
  async function defaultBoard() {
    const owner = await api("fs/stat" + query(folder));
    const meta = ((await api("fs/list" + query(folder))) as Entry[]).find(
      (x) => x.name === ".mygo",
    );
    const file =
      meta &&
      ((await api("fs/list" + query(base + "/.mygo"))) as Entry[]).find(
        (x) => x.name === "default.canvas",
      );
    open(
      file || {
        entryId: "empty:" + owner.entryId,
        owner: owner.entryId,
        name: t("Default canvas"),
        kind: "file",
        extType: "mygo/canvas",
      },
    );
  }

  async function create(kind: string, name: string) {
    if (!name || name.includes("/")) return;
    const suffix =
      (
        { stream: ".branch", canvas: ".canvas", file: ".md" } as Record<
          string,
          string
        >
      )[kind] || "";
    const space = base.replace(/\/\.mygo(?:\/branch)?$/, "");
    const uri =
      (kind === "stream" ? space + "/.mygo/branch" : base) +
      "/" +
      name +
      (name.endsWith(suffix) ? "" : suffix);
    const data =
      kind === "dir"
        ? await api("fs/mkdir", { uri })
        : await api(
            "fs",
            {
              uri,
              baseRevision: null,
              ...(kind === "stream"
                ? {
                    kind,
                    extType: "mygo/branch",
                    config: models.length ? { modelId: models[0].id } : null,
                  }
                : kind === "canvas"
                  ? { extType: "mygo/canvas", text: "{}" }
                  : { text: "" }),
            },
            "PUT",
          );
    refresh((n) => n + 1);
    if (kind !== "dir") open(await api("entries/" + data.entryId));
  }
  const pane = current && { entry: current, focus, run };
  const canNote =
    current &&
    !current.owner &&
    current.extType !== "mygo/annotations" &&
    !current.structural;

  const board = () => run(defaultBoard),
    disabled = folder.split("/").includes(".mygo");
  const details = () =>
    run(async () => {
      open(await api("fs/stat" + query(folder)));
      show(true);
    });
  const setup = () => {
    open();
    configure(true);
  };
  const title =
    current?.name ||
    (current ? "/" : settings ? t("Models & extensions") : t("Workspace"));
  return (
    <div
      class="layout"
      inert={paused}
      style={paused ? { display: "none" } : undefined}
    >
      {!paused && (
        <ShellShortcuts {...{ toggleLeft, toggleRight, palette, setup }} />
      )}
      <Sidebar
        {...{
          folder,
          version,
          open,
          select,
          current,
          warn,
          extensions,
          details,
          modal,
          palette,
          sidebar,
          toggleLeft,
        }}
      />
      <div class="main">
        <TopBar
          {...{
            run,
            appearance,
            folder,
            title,
            sidebar,
            toggleLeft,
            toggleRight,
            notes,
            board,
            disabled,
            setup,
          }}
          back={
            back
              ? () => {
                  open(back);
                  remember(undefined);
                }
              : undefined
          }
        />
        <div class="stage">
          <main>
            {error && <output role="alert">{error}</output>}
            {refs.length > 0 && current?.extType !== "mygo/branch" && (
              <small>已选 {refs.length} 条批注 · 打开对话带入输入框</small>
            )}
            {current && pane ? (
              current.extType === "mygo/canvas" ? (
                <Canvas
                  key={current.entryId}
                  {...pane}
                  extensions={extensions}
                  open={(e) => {
                    remember(current);
                    open(e);
                  }}
                  created={(e) => {
                    refresh((n) => n + 1);
                    open(e);
                  }}
                />
              ) : current.extType && !current.extType.startsWith("mygo/") ? (
                <ExtensionFrame
                  key={current.entryId}
                  {...pane}
                  open={open}
                  notify={warn}
                />
              ) : current.kind === "file" ? (
                <Editor key={current.entryId} {...pane} />
              ) : current.extType === "mygo/branch" ? (
                <Chat
                  key={current.entryId}
                  {...pane}
                  extensions={extensions}
                  models={models}
                  refs={refs}
                  clear={() => cite([])}
                  warn={warn}
                />
              ) : (
                <p>
                  {current.extType || current.kind} · {current.entryId}
                </p>
              )
            ) : settings ? (
              <form
                class="settings"
                onSubmit={(e) => {
                  e.preventDefault();
                  const form = e.currentTarget;
                  const d = Object.fromEntries(new FormData(form));
                  run(async () => {
                    const { id: providerId } = await api("providers", {
                      name: d.name,
                      baseUrl: d.url,
                      protocol: d.protocol,
                    });
                    if (d.secret)
                      await api(
                        "secrets",
                        { providerId, value: d.secret },
                        "PUT",
                      );
                    await api("models", { providerId, modelKey: d.model });
                    form.reset();
                    await load();
                  });
                }}
              >
                <label>
                  协议
                  <select name="protocol">
                    {[
                      "anthropic-messages",
                      "openai-responses",
                      "openai-chat",
                    ].map((p) => (
                      <option key={p}>{p}</option>
                    ))}
                  </select>
                </label>
                {models.map((m) => (
                  <p key={m.id}>{m.modelKey}</p>
                ))}
                <label>
                  供应商
                  <input name="name" required />
                </label>
                <label>
                  服务地址
                  <input
                    name="url"
                    type="url"
                    placeholder="https://api.anthropic.com"
                    required
                  />
                </label>
                <label>
                  模型名称
                  <input name="model" required />
                </label>
                <label>
                  本机密钥
                  <input type="password" name="secret" autoComplete="off" />
                </label>
                <button class="primary">添加模型</button>
                {extensions.map((ext) => (
                  <button
                    type="button"
                    disabled={!!ext.error}
                    onClick={() =>
                      run(async () => {
                        await api(
                          "installations/extension/" + ext.id,
                          { enabled: !ext.enabled },
                          "PUT",
                        );
                        await load();
                      })
                    }
                  >
                    {ext.id} · {ext.error || (ext.enabled ? "停用" : "启用")}
                  </button>
                ))}
              </form>
            ) : (
              <div class="start">
                <BrandMark size={44} />
                <h2>{folder === "/" ? t("Workspace") : folder}</h2>
                <p class="muted">
                  {t("Open a file or create something here.")}
                </p>
                <div class="quick">
                  {kinds.map(({ kind, label, icon }) => (
                    <button key={kind} onClick={() => modal(kind)}>
                      <Icon n={icon} s={19} />
                      {t(label)}
                    </button>
                  ))}
                </div>
              </div>
            )}
          </main>
          {notes && (
            <RightDrawer
              {...{ folder, current, title }}
              close={() => show(false)}
            >
              {canNote && pane && current && (
                <Notes
                  key={current.entryId}
                  {...pane}
                  selected={selected}
                  close={() => show(false)}
                  quote={(commentId) =>
                    cite((old) =>
                      old.some((r) => r.commentId === commentId)
                        ? old
                        : [
                            ...old,
                            {
                              type: "ref",
                              uri: "mygo://" + current.entryId,
                              commentId,
                            },
                          ],
                    )
                  }
                />
              )}
            </RightDrawer>
          )}
        </div>
      </div>
      {!paused && dialog && (
        <GlobalModals
          {...{
            dialog,
            folder,
            open,
            select,
            setup,
            details,
            board,
            disabled,
            modal,
          }}
          close={() => modal(undefined)}
          create={(k, name) => run(() => create(k, name))}
        />
      )}
    </div>
  );
}
function Chat({
  entry,
  models,
  extensions,
  run,
  warn,
  focus,
  refs,
  clear,
}: Pane & {
  refs: Ref[];
  clear: () => void;
  models: Model[];
  extensions: Extension[];
  warn: (msg: string) => void;
}) {
  const [history, set] = useState<Message[]>([]),
    [draft, stream] = useState(""),
    [text, edit] = useState(""),
    [driver, selectDriver] = useState("mygo/native"),
    [model, choose] = useState(""),
    [sending, lock] = useState(false),
    [pending, count] = useState(0);
  const id = entry.entryId,
    path = "branches/" + id + "/",
    timeline = useRef<HTMLDivElement>(null);
  const call = (action: string, args = {}) =>
    api("entries/" + id + "/call", { action, ...args });
  const paused = useContext(SessionPaused);
  useEffect(() => {
    if (paused) return;
    const controller = new AbortController(),
      { signal } = controller;
    let seq = 0;
    async function reload() {
      const n = ++seq;
      const [rows, inbox, info] = await Promise.all([
        api(path + "records"),
        api(path + "inbox"),
        api("entries/" + id),
      ]);
      if (!signal.aborted && n === seq) {
        set(rows);
        count(inbox.length);
        selectDriver(info.meta.config?.driver || "mygo/native");
        choose(info.meta.config?.modelId || "");
      }
    }
    async function listen() {
      while (!signal.aborted) {
        try {
          const s = await fetch("/v1/" + path + "events", {
            headers: headers(),
            signal,
          });
          if (!s.ok || !s.body) throw Error("实时连接失败");
          const reader = s.body
            .pipeThrough(new TextDecoderStream())
            .getReader();
          stream("");
          await reload();
          let rest = "";
          while (!signal.aborted) {
            const { done, value } = await reader.read();
            if (done) break;
            rest += value;
            const events = rest.split("\n\n");
            rest = events.pop()!;
            for (const event of events) {
              const [name, line] = event.split("\n");
              if (!line) continue;
              const data = JSON.parse(line.slice(6));
              if (name === "event: message.delta" && data.field === "text")
                stream((t) => t + data.delta);
              if (name === "event: stream.snapshot")
                stream(
                  data.items.map((i: { text: string }) => i.text).join(""),
                );
              if (name === "event: stream.clear" || name === "event: resync")
                stream("");
              if (name === "event: branch.idle" && data.error)
                warn("运行中断，请检查模型设置后继续");
              if (name.startsWith("event: branch.") || name === "event: resync")
                void reload().catch((e) => warn(e.message));
            }
          }
        } catch {
          if (signal.aborted) return;
          warn("正在重新连接…");
        }
        await new Promise((r) => setTimeout(r, 1200));
      }
    }
    void listen();
    return () => controller.abort();
  }, [id, paused]);
  useEffect(() => {
    const el = timeline.current;
    if (el) el.scrollTop = el.scrollHeight;
  }, [history, draft]);
  async function send() {
    lock(true);
    try {
      const parts = text
        .split(/(@[^\s]+)/g)
        .filter(Boolean)
        .map((t) =>
          t.startsWith("@") && t.length > 1
            ? { type: "ref", uri: t.slice(1) }
            : { type: "text", text: t },
        );
      await call("enqueue", { payload: { parts: [...refs, ...parts] } });
      edit("");
      clear();
      try {
        await call("start");
      } catch {
        warn("已收件，尚未启动。请点继续。");
      }
    } finally {
      lock(false);
    }
  }
  return (
    <>
      <div class="row">
        <select
          aria-label="驱动"
          value={driver}
          onChange={(e) => {
            const next = e.currentTarget.value;
            run(async () => {
              const modelId =
                next === "mygo/native" ? models[0]?.id : model || "default";
              await call("configure", { value: { driver: next, modelId } });
              selectDriver(next);
              choose(modelId || "");
            });
          }}
        >
          <option value="mygo/native">MyGo 原生</option>
          {extensions
            .filter((x) => x.enabled)
            .flatMap(
              (x) =>
                x.drivers?.map((d) => (
                  <option key={x.id + d.id} value={x.id + "/" + d.id}>
                    {x.id} · {d.id}
                  </option>
                )) || [],
            )}
        </select>
        {driver !== "mygo/native" && (
          <small>换机、分叉或缓存缺失时通过 Handoff 接力</small>
        )}
        <select
          disabled={driver !== "mygo/native"}
          aria-label="模型"
          value={model}
          onChange={(e) => {
            const modelId = e.currentTarget.value;
            run(async () => {
              await call("configure", { value: { modelId } });
              choose(modelId);
            });
          }}
        >
          <option value="" disabled>
            选择模型
          </option>
          {models.map((m) => (
            <option value={m.id}>{m.modelKey}</option>
          ))}
        </select>
        {(["start", "pause", "stop"] as const).map((a) => (
          <button onClick={() => run(() => call(a))}>
            {{ start: "继续", pause: "暂停", stop: "停止" }[a]}
          </button>
        ))}
      </div>
      <section ref={timeline}>
        {!history.length && <h2>从一条消息开始</h2>}
        {history.map((r) => (
          <article key={r.id}>
            <small>
              {{ user: "你", assistant: "MyGo", tool: "工具" }[r.kind]}
            </small>
            {r.kind !== "tool" && (
              <button
                onClick={() =>
                  focus({
                    label: "分支消息",
                    anchor: { kind: "record_id", record_id: r.id },
                  })
                }
              >
                批注消息
              </button>
            )}
            {r.body.parts.map((p) =>
              p.host || p.type === "thinking" ? null : (
                <div>{p.text || p.name || (p.uri ? "@" + p.uri : "")}</div>
              ),
            )}
          </article>
        ))}
        {draft && (
          <article id="draft">
            <small>MyGo · 生成中</small>
            {draft}
          </article>
        )}
      </section>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          run(send);
        }}
      >
        {refs.length > 0 && (
          <button type="button" onClick={clear}>
            ＠ 已引用 {refs.length} 条批注 ×
          </button>
        )}
        <textarea
          aria-label="消息"
          placeholder="输入消息，@/文档.md 引用文件"
          disabled={sending}
          value={text}
          onInput={(e) => edit(e.currentTarget.value)}
        />
        <div class="row">
          <small>
            {pending ? "待处理 " + pending + " 条" : "引用在发送时锁定"}
          </small>
          <button
            class="primary"
            disabled={!model || (!text.trim() && !refs.length) || sending}
          >
            发送
          </button>
        </div>
      </form>
    </>
  );
}
