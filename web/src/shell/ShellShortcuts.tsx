import { useEffect } from "preact/hooks";
export function ShellShortcuts(actions: {
  toggleLeft: () => void;
  toggleRight: () => void;
  palette: () => void;
  setup: () => void;
}) {
  useEffect(() => {
    function key(e: KeyboardEvent) {
      if (
        e.isComposing ||
        e.keyCode === 229 ||
        e.defaultPrevented ||
        e.repeat ||
        !(e.metaKey || e.ctrlKey) ||
        document.querySelector("dialog[open]")
      )
        return;
      const k = e.key.toLowerCase();
      const act =
        k === "k"
          ? actions.palette
          : k === ","
            ? actions.setup
            : k === "b"
              ? e.shiftKey
                ? actions.toggleRight
                : actions.toggleLeft
              : null;
      if (act) {
        e.preventDefault();
        act();
      }
    }
    window.addEventListener("keydown", key);
    return () => window.removeEventListener("keydown", key);
  });
  return null;
}
