import { useEffect } from "preact/hooks";
import { useAppSelector } from "../appStore.ts";
import { useShellControls } from "./context.ts";

export function ShellShortcuts() {
  const {
    setPaletteOpen, settingsState, setSettingsState, guardNavigation, navigateRoute, toggleSidebarCollapse,
    toggleRightDrawer, handleCreateBranch
  } = useShellControls();
  const authed = useAppSelector(s => s.authed);
  useEffect(() => {
    if (!authed) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.isComposing || e.keyCode === 229) return;
      const mod = e.metaKey || e.ctrlKey;
      const key = e.key.toLowerCase();
      if (mod && key === "k") {
        e.preventDefault();
        if (settingsState.open) return;
        setPaletteOpen((v) => !v);
      } else if (mod && e.key === ",") {
        e.preventDefault();
        setPaletteOpen(false);
        setSettingsState((prev) =>
          prev.open ? { ...prev, open: false } : { open: true, tab: prev.tab || "models" }
        );
      } else if (mod && e.key === "\\") {
        e.preventDefault();
        toggleSidebarCollapse();
      } else if (mod && e.key === ".") {
        e.preventDefault();
        if (settingsState.open) return;
        toggleRightDrawer();
      } else if (mod && !e.shiftKey && !e.altKey && e.key === "1" && !settingsState.open) {
        e.preventDefault();
        navigateRoute("canvas");
      } else if (mod && !e.shiftKey && !e.altKey && e.key === "2" && !settingsState.open) {
        e.preventDefault();
        navigateRoute("library");
      } else if (mod && !e.shiftKey && !e.altKey && e.key === "3" && !settingsState.open) {
        e.preventDefault();
        navigateRoute("usage");
      } else if (e.altKey && !mod && key === "n" && !settingsState.open) {
        e.preventDefault();
        guardNavigation(() => void handleCreateBranch());
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [
    authed,
    settingsState.open,
    toggleSidebarCollapse,
    toggleRightDrawer,
    navigateRoute,
    guardNavigation,
    handleCreateBranch,
  ]);

  return null;
}
