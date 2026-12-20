// Serialized into the opaque iframe. No imports, host credentials or outer closures.
export function bootstrap(origin: string, nonce: string) {
  let port: MessagePort,
    sequence = 0;
  const waiting = new Map<
      number,
      { resolve: (v: any) => void; reject: (e: Error) => void }
    >(),
    listeners = new Map<string, Set<(v: any) => void>>();
  const ready = new Promise<void>((resolve) => {
    function handshake(e: MessageEvent) {
      if (e.source !== parent || e.origin !== origin || e.data?.nonce !== nonce)
        return;
      if (e.data.type === "hello") {
        parent.postMessage({ type: "ready", nonce }, origin);
      } else if (e.data.type === "bind" && e.ports.length === 1) {
        window.removeEventListener("message", handshake);
        port = e.ports[0];
        port.onmessage = ({ data }) => {
          if (data.event) {
            listeners.get(data.event)?.forEach((f) => f(data.value));
            return;
          }
          const p = waiting.get(data.req_id);
          waiting.delete(data.req_id);
          if (data.error) p?.reject(Error(data.error));
          else p?.resolve(data.value);
        };
        resolve();
      }
    }
    window.addEventListener("message", handshake);
  });
  async function rpc(op: string, ...args: any[]) {
    await ready;
    if (waiting.size >= 16) throw Error("Too many requests");
    return new Promise<any>((resolve, reject) => {
      const req_id = ++sequence;
      if (op === "send") {
        const bytes = args[1];
        if (
          !(bytes instanceof Uint8Array || bytes instanceof ArrayBuffer) ||
          bytes.byteLength > 65536
        )
          throw Error("Chunk limit");
        const buf =
          bytes instanceof Uint8Array ? bytes.slice().buffer : bytes.slice(0);
        port.postMessage({ req_id, op, args: [args[0], buf] }, [buf]);
      } else {
        if (JSON.stringify(args).length > 262144) throw Error("Request limit");
        port.postMessage({ req_id, op, args });
      }
      waiting.set(req_id, { resolve, reject });
    });
  }
  const call = (action: string, args = {}, opts = {}) =>
    rpc("call", action, args, opts);
  const sdk = {
    entry: {
      read: (path = "", opts = {}) => rpc("read", path, opts),
      context: () => rpc("context"),
      actions: () => rpc("actions"),
      call,
    },
    annotations: {
      list: () => rpc("annotations"),
      add: (a: object, o: object) => call("annotations.add", a, o),
      update: (a: object, o: object) => call("annotations.update", a, o),
      remove: (a: object, o: object) => call("annotations.remove", a, o),
    },
    ui: {
      open: (uri: string) => rpc("open", uri),
      notify: (level: string, text: string) => rpc("notify", level, text),
      close: () => rpc("close"),
    },
    on(event: string, handler: (v: any) => void) {
      const set = listeners.get(event) || new Set();
      listeners.set(event, set);
      set.add(handler);
      return () => set.delete(handler);
    },
    async asset(path: string) {
      const id = await rpc("asset", path);
      const chunks: Uint8Array[] = [];
      let length = 0;
      for (;;) {
        const buf = await rpc("chunk", id);
        if (!buf) break;
        chunks.push(new Uint8Array(buf));
        length += buf.byteLength;
      }
      const out = new Uint8Array(length);
      let offset = 0;
      for (const c of chunks) {
        out.set(c, offset);
        offset += c.length;
      }
      return out.buffer;
    },
    async connect(service: string, opts: { node?: string } = {}) {
      const id = await rpc("connect", service, opts.node || "local");
      return {
        read: () => rpc("receive", id),
        write: (data: ArrayBuffer | Uint8Array) => rpc("send", id, data),
        close: () => rpc("disconnect", id),
      };
    },
  };
  Object.defineProperty(window, "sdk", { value: sdk });
  const workers = new Set<Worker>(),
    urls = new Set<string>();
  window.Worker = class extends Worker {
    constructor(url: string | URL, options?: WorkerOptions) {
      super(url, options);
      workers.add(this);
    }
    terminate() {
      workers.delete(this);
      super.terminate();
    }
  };
  const create = URL.createObjectURL.bind(URL),
    revoke = URL.revokeObjectURL.bind(URL);
  URL.createObjectURL = (b) => {
    const url = create(b);
    urls.add(url);
    return url;
  };
  URL.revokeObjectURL = (url) => {
    urls.delete(url);
    revoke(url);
  };
  window.addEventListener(
    "pagehide",
    () => {
      workers.forEach((w) => w.terminate());
      urls.forEach(revoke);
      port?.close();
      waiting.clear();
      listeners.clear();
    },
    { once: true },
  );
}
