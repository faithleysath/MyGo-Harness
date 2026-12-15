import { useEffect } from "preact/hooks";
import { initAuth } from "../app/appStore.ts";

export function useBootstrap() {
  useEffect(() => {
    initAuth();
    // Delegate composition tracking so nested search boxes and modal forms share the same shortcut guard.
    const composing = new WeakSet<EventTarget>();
    const ended = new WeakMap<EventTarget, number>();
    const start = (e: CompositionEvent) => { if (e.target) composing.add(e.target); };
    const end = (e: CompositionEvent) => {
      if (!e.target) return;
      composing.delete(e.target);
      ended.set(e.target, e.timeStamp);
    };
    const guard = (e: KeyboardEvent) => {
      if (!e.target) return;
      if (e.isComposing || e.keyCode === 229 || composing.has(e.target)) {
        e.stopImmediatePropagation();
      } else if (e.key === "Enter" && e.timeStamp - (ended.get(e.target) ?? -Infinity) < 60) {
        ended.delete(e.target);
        e.preventDefault();
        e.stopImmediatePropagation();
      }
    };
    window.addEventListener("compositionstart", start, true);
    window.addEventListener("compositionend", end, true);
    window.addEventListener("keydown", guard, true);
    return () => {
      window.removeEventListener("compositionstart", start, true);
      window.removeEventListener("compositionend", end, true);
      window.removeEventListener("keydown", guard, true);
    };
  }, []);
}
