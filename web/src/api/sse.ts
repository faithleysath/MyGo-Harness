import { isSseEventName, type SseEventName } from "../shared/eventsBus.ts";
import type { SseStatus } from "../shared/types.ts";
import { getToken, handleUnauthorized, resolveApiPath } from "./http.ts";

export interface SseOptions {
  onOpen?: (view: string) => void;
  onEvent?: (name: SseEventName, data: unknown) => void;
  onStatus?: (status: SseStatus) => void;
  signal?: AbortSignal;
}

export function connectSse(path: string, { onOpen, onEvent, onStatus, signal }: SseOptions = {}): () => void {
  let active = true;
  let backoff = 500;
  let currentAbort: AbortController | null = null;

  const stop = () => {
    active = false;
    currentAbort?.abort();
  };
  if (signal) {
    if (signal.aborted) return stop;
    signal.addEventListener("abort", stop, { once: true });
  }

  void (async () => {
    while (active) {
      currentAbort = new AbortController();
      try {
        const headers = new Headers({ Accept: "text/event-stream" });
        const token = getToken();
        if (token) headers.set("Authorization", `Bearer ${token}`);
        const res = await fetch(resolveApiPath(path, "view"), { headers, signal: currentAbort.signal });
        if (handleUnauthorized(res)) return;
        if (!res.ok || !res.body) {
          throw new Error(`SSE HTTP ${res.status}`);
        }
        onOpen?.(res.headers.get("X-History-View") || "");
        onStatus?.("open");
        backoff = 500;

        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let eventName = "";
        let dataLines: string[] = [];

        const dispatch = () => {
          if (!eventName && dataLines.length === 0) return;
          const raw = dataLines.join("\n");
          let parsed: unknown = raw;
          if (raw) {
            try {
              parsed = JSON.parse(raw);
            } catch {}
          }
          if (isSseEventName(eventName)) onEvent?.(eventName, parsed);
          eventName = "";
          dataLines = [];
        };

        while (active) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          let start = 0;
          let nl: number;
          while ((nl = buffer.indexOf("\n", start)) !== -1) {
            const line = buffer.slice(start, nl).replace(/\r$/, "");
            start = nl + 1;
            if (line === "") {
              dispatch();
            } else if (line.startsWith(":")) {
              continue;
            } else if (line.startsWith("event:")) {
              eventName = line.slice(6).trim();
            } else if (line.startsWith("data:")) {
              dataLines.push(line.slice(5).replace(/^ /, ""));
            }
          }
          buffer = buffer.slice(start);
        }
      } catch (err) {
        if (!active || (err instanceof Error && err.name === "AbortError")) break;
        onStatus?.("reconnecting");
      }
      if (!active) break;
      await new Promise((r) => setTimeout(r, backoff));
      backoff = Math.min(backoff * 2, 8000);
    }
  })();

  return stop;
}
