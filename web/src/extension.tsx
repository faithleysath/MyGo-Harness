import { useContext, useLayoutEffect, useRef, useState } from "preact/hooks";
import { SessionPaused, headers, query, type Entry, type Extension, type Pane } from "./api";
import { Editor } from "./editor";
import { bootstrap } from "./sdk";

type Props = Pane & { open: (e?: Entry) => void; notify: (s: string) => void };
function fail(): never {
  throw Error("扩展请求不可用");
}
function bound(value: string) {
  if (typeof value !== "string" || value.length > 256) fail();
  return value;
}
const version = (m?: Extension) =>
  JSON.stringify([m?.revision, m?.enabled, m?.files]);

export function ExtensionFrame(props: Props) {
  const [pkg, set] = useState<Extension>(),
    [reason, warn] = useState(""),
    [refreshId, reload] = useState(0),
    [raw, view] = useState(false);
  const [id, type] = props.entry.extType!.split("/");
  const paused = useContext(SessionPaused);
  useLayoutEffect(() => {
    if (paused) return;
    const abort = new AbortController();
    let timer: number;
    async function refresh() {
      try {
        const r = await fetch("/v1/extensions?entry=" + props.entry.entryId, {
          headers: headers(),
          signal: abort.signal,
        });
        const m = r.ok
          ? ((await r.json()) as Extension[]).find((m) => m.id === id)
          : undefined;
        if (abort.signal.aborted) return;
        if (
          !m?.enabled ||
          !m.files ||
          !m.ui ||
          !m.types?.some(
            (t) => t.local_type === type && t.kind === props.entry.kind,
          )
        ) {
          set(undefined);
          view(true);
          warn("扩展未启用或资源不可用，显示原件");
        } else {
          set(m);
        }
      } catch {
        if (!abort.signal.aborted) {
          set(undefined);
          view(true);
          warn("扩展资源离线");
        }
      }
      if (!abort.signal.aborted) timer = window.setTimeout(refresh, 1500);
    }
    void refresh();
    return () => {
      abort.abort();
      clearTimeout(timer);
    };
  }, [id, type, refreshId, paused]);
  if (!pkg || raw)
    return (
      <>
        {pkg && raw ? (
          <button onClick={() => view(false)}>打开扩展</button>
        ) : (
          <small>{reason || "正在读取扩展…"}</small>
        )}
        {(raw || reason) && props.entry.kind === "file" && (
          <Editor {...props} />
        )}
      </>
    );
  return (
    <>
      <button onClick={() => view(true)}>查看原件</button>
      <Frame
        key={version(pkg)}
        {...props}
        pkg={pkg}
        refresh={() => reload((n) => n + 1)}
        fallback={() => {
          view(true);
          props.notify("扩展视图不可用");
        }}
      />
    </>
  );
}

function Frame({
  pkg,
  entry,
  open,
  notify,
  fallback,
  refresh,
}: Props & { pkg: Extension; fallback: () => void; refresh: () => void }) {
  const frame = useRef<HTMLIFrameElement>(null);
  const events = useRef<MessagePort | null>(null);
  const stamps = useRef([
    JSON.stringify(pkg.entryState),
    JSON.stringify(pkg.notesState),
  ]);
  useLayoutEffect(() => {
    const next = [
      JSON.stringify(pkg.entryState),
      JSON.stringify(pkg.notesState),
    ];
    next.forEach((stamp, i) => {
      if (stamp !== stamps.current[i])
        events.current?.postMessage({
          event: i ? "annotations_changed" : "entry_changed",
        });
    });
    stamps.current = next;
  }, [pkg]);
  useLayoutEffect(() => {
    const el = frame.current!,
      abort = new AbortController(),
      signal = abort.signal,
      nonce = crypto.randomUUID(),
      { port1: port, port2 } = new MessageChannel(),
      base = "entries/" + entry.entryId,
      uri = "mygo://" + entry.entryId;
    events.current = port;
    let boundPort = false,
      pending = 0,
      last = 0,
      serial = 0,
      loading = true;
    const sockets = new Map<number, WebSocket>(),
      readers = new Map<
        number,
        { reader: ReadableStreamDefaultReader<Uint8Array>; size: number }
      >();
    const fetchHost = async (path: string, data?: object, command?: string) => {
      const h: Record<string, string> = headers();
      if (command) h["Idempotency-Key"] = command;
      const r = await fetch("/v1/" + path, {
        signal,
        headers: h,
        method: data ? "POST" : "GET",
        body: JSON.stringify(data),
      });
      if (command && r.status === 409 && !signal.aborted) refresh();
      if (!r.ok) throw Error("HTTP " + r.status);
      return r;
    };
    const get = async (path: string) => (await fetchHost(path)).json();
    function file(path: string) {
      path = bound(path);
      if (!path.startsWith("ui/")) path = "ui/" + path;
      if (!Object.hasOwn(pkg.files!, path) || !path.startsWith("ui/")) fail();
      return fetchHost(
        "extensions/" +
          pkg.id +
          "/assets/" +
          path +
          "?revision=" +
          encodeURIComponent(pkg.files![path]),
      );
    }
    async function dispatch(op: string, [a, b, c]: any[]) {
      switch (op) {
        case "asset": {
          if (readers.size >= 4) fail();
          const reader = (await file(a)).body!.getReader();
          signal.throwIfAborted();
          if (readers.size >= 4) {
            await reader.cancel();
            fail();
          }
          readers.set(++serial, { reader, size: 0 });
          return serial;
        }
        case "chunk": {
          const stream = readers.get(a) || fail(),
            { done, value } = await stream.reader.read();
          if (done) {
            readers.delete(a);
            return null;
          }
          if ((stream.size += value.length) > 64 << 20) {
            readers.delete(a);
            await stream.reader.cancel();
            fail();
          }
          return value.slice().buffer;
        }
        case "read": {
          let path = uri;
          if (a) {
            if (entry.kind !== "dir") fail();
            for (const name of bound(a).split("/")) {
              if (!name || name === "." || name === "..") fail();
              const list: Entry[] = await get("fs/list" + query(path));
              const child = list.filter((e) => e.name === name);
              if (child.length !== 1) fail();
              path = "mygo://" + child[0].entryId;
            }
          }
          return get(
            "fs" +
              query(path) +
              (b?.revision
                ? "&revision=" + encodeURIComponent(bound(b.revision))
                : ""),
          );
        }
        case "actions":
        case "context":
        case "annotations":
          return get(base + "/" + op);
        case "call": {
          const args = {
            ...b,
            ...c,
            action: bound(a),
            packageRevision: { manifest: pkg.revision, files: pkg.files },
          };
          if (
            !pkg.types
              ?.find((t) => t.local_type === entry.extType!.split("/")[1])
              ?.actions?.some((x) => x.name === a) &&
            ![
              "annotations.add",
              "annotations.remove",
              "annotations.update",
              "annotations.list",
            ].includes(a)
          )
            fail();
          if (a === "annotations.list") return get(base + "/annotations");
          const key = bound(args.commandId);
          if (!key || args.node || a.startsWith("events.")) fail();
          delete args.commandId;
          if (JSON.stringify(args).length > 262144) fail();
          return (await fetchHost(base + "/call", args, key)).json();
        }
        case "connect": {
          if (sockets.size >= 4 || !/^[a-zA-Z0-9_-]+$/.test(bound(b))) fail();
          const path = "nodes/" + b + "/channel";
          const { ticket } = await (
            await fetchHost(path + "/ticket", { service: bound(a) })
          ).json();
          signal.throwIfAborted();
          if (sockets.size >= 4) fail();
          const ws = new WebSocket(
            "ws://" +
              location.host +
              "/v1/" +
              path +
              "?ticket=" +
              encodeURIComponent(ticket),
            "mygo.pull",
          );
          const id = ++serial;
          sockets.set(id, ws);
          ws.binaryType = "arraybuffer";
          // One read grants one binary frame. Unread bytes stay in the bounded transport.
          let next:
            | {
                resolve: (v: ArrayBuffer | null) => void;
                reject: (e: Error) => void;
              }
            | undefined;
          let failure: Error | undefined;
          let opened = false;
          ws.onmessage = ({ data }) => {
            if (!next || !(data instanceof ArrayBuffer)) {
              failure = Error("通道超出读取额度");
              ws.close();
              return;
            }
            next.resolve(data);
            next = undefined;
          };
          ws.onclose = (e) => {
            if (![1000, 1005].includes(e.code))
              failure ??= Error("通道异常断开");
            if (failure) next?.reject(failure);
            else next?.resolve(null);
            if (!opened || next || !failure) {
              receivers.delete(id);
              sockets.delete(id);
            }
            next = undefined;
          };
          receivers.set(id, () => {
            if (failure) {
              receivers.delete(id);
              sockets.delete(id);
              throw failure;
            }
            if (next || ws.readyState !== WebSocket.OPEN) fail();
            return new Promise<ArrayBuffer | null>((resolve, reject) => {
              ws.send("read");
              next = { resolve, reject };
            });
          });
          await new Promise<void>((resolve, reject) => {
            ws.onopen = () => {
              opened = true;
              resolve();
            };
            ws.onerror = () => reject(Error("通道不可用"));
          });
          return id;
        }
        case "receive":
          return receivers.get(a)?.() ?? null;
        case "send": {
          const ws = sockets.get(a) || fail();
          if (
            ws.readyState !== WebSocket.OPEN ||
            !(b instanceof ArrayBuffer || b instanceof Uint8Array) ||
            b.byteLength > 65536 ||
            ws.bufferedAmount > 262144
          )
            fail();
          ws.send(b instanceof Uint8Array ? b.slice() : b);
          return;
        }
        case "disconnect":
          sockets.get(a)?.close();
          sockets.delete(a);
          receivers.delete(a);
          return;
        case "notify":
          notify(bound(b));
          return;
        case "close":
          open();
          return;
        case "open": {
          if (!bound(a).startsWith("/") && !a.startsWith("mygo://")) fail();
          const other = await get("fs/stat" + query(a));
          if (!signal.aborted) open(other);
          return;
        }
        default:
          fail();
      }
    }
    const receivers = new Map<
      number,
      () => ArrayBuffer | Promise<ArrayBuffer | null>
    >();
    port.onmessage = async ({ data }) => {
      const { req_id, op, args } = data || {};
      if (
        signal.aborted ||
        !Number.isSafeInteger(req_id) ||
        req_id <= last ||
        !Array.isArray(args)
      )
        return;
      last = req_id;
      if (pending >= 16) {
        port.postMessage({ req_id, error: "busy" });
        return;
      }
      pending++;
      try {
        const value = await dispatch(op, args);
        if (!signal.aborted)
          port.postMessage(
            { req_id, value },
            value instanceof ArrayBuffer ? [value] : [],
          );
      } catch (e) {
        if (!signal.aborted)
          port.postMessage({
            req_id,
            error: e instanceof Error ? e.message : "请求失败",
          });
      } finally {
        pending--;
      }
    };
    const theme = matchMedia("(prefers-color-scheme:dark)");
    theme.addEventListener(
      "change",
      () =>
        port.postMessage({
          event: "theme_changed",
          value: theme.matches ? "dark" : "light",
        }),
      { signal },
    );
    window.addEventListener(
      "message",
      (e) => {
        if (
          boundPort ||
          e.origin !== "null" ||
          e.source !== el.contentWindow ||
          e.data?.type !== "ready" ||
          e.data.nonce !== nonce
        )
          return;
        boundPort = true;
        el.contentWindow!.postMessage({ type: "bind", nonce }, "*", [port2]);
      },
      { signal },
    );
    el.onload = () => {
      if (!el.hasAttribute("srcdoc")) return;
      if (!loading) {
        fallback();
        return;
      }
      loading = false;
      el.contentWindow?.postMessage({ type: "hello", nonce }, "*");
    };
    async function load() {
      const token = document.querySelector("script")!.nonce;
      let budget = 4 << 20;
      async function inline(path: string) {
        const reader = (await file(path)).body!.getReader(),
          decoder = new TextDecoder();
        let text = "";
        for (;;) {
          const { done, value } = await reader.read();
          if (done) return text + decoder.decode();
          if ((budget -= value.length) < 0) {
            await reader.cancel();
            fail();
          }
          text += decoder.decode(value, { stream: true });
        }
      }
      const html = await inline(pkg.ui!.entry);
      if (html.length > 524288) fail();
      const doc = new DOMParser().parseFromString(html, "text/html");
      const resolve = (s: string) =>
        new URL(s, "https://package.invalid/" + pkg.ui!.entry).pathname.slice(
          1,
        );
      for (const script of doc.querySelectorAll("script")) {
        const src = script.getAttribute("src");
        if (src) {
          script.removeAttribute("src");
          script.textContent = (await inline(resolve(src))).replace(
            /<\/script/gi,
            "<\\/script",
          );
        }
        script.setAttribute("nonce", token);
      }
      for (const link of doc.querySelectorAll('link[rel="stylesheet"]')) {
        const style = doc.createElement("style");
        style.textContent = await inline(resolve(link.getAttribute("href")!));
        link.replaceWith(style);
      }
      signal.throwIfAborted();
      const policy =
        "default-src 'none'; script-src 'nonce-" +
        token +
        "' 'wasm-unsafe-eval'; worker-src blob:; img-src blob: data:; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'";
      el.srcdoc =
        '<!doctype html><meta http-equiv="Content-Security-Policy" content="' +
        policy +
        '"><script nonce="' +
        token +
        '">(' +
        bootstrap.toString() +
        ")(" +
        JSON.stringify(location.origin) +
        "," +
        JSON.stringify(nonce) +
        ")</script>" +
        doc.head.innerHTML +
        doc.body.outerHTML;
    }
    void load().catch(() => {
      if (!signal.aborted) fallback();
    });
    return () => {
      events.current = null;
      el.onload = null;
      abort.abort();
      port.close();
      port2.close();
      sockets.forEach((s) => s.close());
      sockets.clear();
      receivers.clear();
      readers.forEach((s) => void s.reader.cancel().catch(() => {}));
      readers.clear();
      el.removeAttribute("srcdoc");
    };
  }, [entry.entryId]);
  return (
    <iframe
      ref={frame}
      title="ExtensionFrame"
      sandbox="allow-scripts"
      referrerPolicy="no-referrer"
    />
  );
}
