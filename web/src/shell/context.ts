import { createContext } from "preact";
import { useContext } from "preact/hooks";
import type { Shell } from "./useShell.ts";

export const ShellContext = createContext<Shell | null>(null);
export function useShellControls() {
  const shell = useContext(ShellContext);
  if (!shell) throw new Error("Workspace controls require the shell provider");
  return shell;
}
