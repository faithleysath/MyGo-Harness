import type { SystemInfo, UpdateCheck } from "../shared/types.ts";
import { PROXIED_NODE_ID, getToken, resolveApiPath, setToken } from "../api/http.ts";
import { errorMessage } from "../shared/errors.ts";
import * as systemApi from "../api/system.ts";
import type { AppState } from "./appStore.ts";

export function createSystemUpdates(
  getState: () => AppState,
  patchState: (changes: Partial<AppState> | ((cur: AppState) => Partial<AppState>)) => void,
  setAuthed: (authed: boolean) => void
) {
  let restartPollTimer: ReturnType<typeof setTimeout> | null = null;
  let restartPollToken = 0;

  function stopRestartPolling(): void {
    restartPollToken += 1;
    if (restartPollTimer !== null) {
      clearTimeout(restartPollTimer);
      restartPollTimer = null;
    }
  }

  function dismissRestartOverlay(): void {
    stopRestartPolling();
    const needReauth = getState().restartState === "reauth" && !PROXIED_NODE_ID;
    patchState({ restartState: "idle", restartTargetVersion: null });
    if (needReauth) {
      setToken("");
      setAuthed(false);
    }
  }

  function beginRestartRecovery(targetVersion: string | null): void {
    if (getState().restartState === "restarting") return;
    stopRestartPolling();
    const myToken = ++restartPollToken;
    const authToken = getToken();
    patchState({ restartState: "restarting", restartTargetVersion: targetVersion });
    let sawDisconnect = false;
    let attempts = 0;

    const poll = async () => {
      if (restartPollToken !== myToken) return;
      attempts += 1;
      try {
        const headers = new Headers();
        if (authToken) headers.set("Authorization", `Bearer ${authToken}`);
        const res = await fetch(resolveApiPath("/system/info", "view"), { headers, cache: "no-store" });
        if (restartPollToken !== myToken) return;
        if (res.status === 401) {
          stopRestartPolling();
          patchState({ restartState: "reauth" });
          return;
        }
        if (res.ok) {
          const info = (await res.json()) as SystemInfo;
          if (info.update_status.phase !== "restarting" || sawDisconnect) {
            stopRestartPolling();
            location.reload();
            return;
          }
        } else {
          sawDisconnect = true;
        }
      } catch {
        sawDisconnect = true;
      }
      if (restartPollToken !== myToken) return;
      if (attempts >= 45) {
        stopRestartPolling();
        patchState({ restartState: "reauth" });
        return;
      }
      restartPollTimer = setTimeout(() => void poll(), 1000);
    };

    restartPollTimer = setTimeout(() => void poll(), 1200);
  }

  async function refreshSystemInfo(): Promise<SystemInfo | null> {
    try {
      const info = await systemApi.getSystemInfo();
      patchState({ systemInfo: info });
      return info;
    } catch {
      return null;
    }
  }

  async function checkForUpdates(refresh = false, silent = false): Promise<UpdateCheck | null> {
    if (!silent) patchState({ updateChecking: true, updateCheckErr: "" });
    try {
      const data = await systemApi.checkSystemUpdates(refresh);
      patchState({ updateCheck: data, updateCheckErr: "" });
      return data;
    } catch (e) {
      if (!silent) patchState({ updateCheckErr: errorMessage(e) });
      return null;
    } finally {
      if (!silent) patchState({ updateChecking: false });
    }
  }

  async function triggerSystemUpdate(): Promise<void> {
    const status = await systemApi.startSystemUpdate();
    patchState((cur) => ({
      systemInfo: cur.systemInfo ? { ...cur.systemInfo, update_status: status } : cur.systemInfo,
    }));
  }

  async function triggerSystemRestart(): Promise<void> {
    const status = await systemApi.restartSystemService();
    patchState((cur) => ({
      systemInfo: cur.systemInfo ? { ...cur.systemInfo, update_status: status } : cur.systemInfo,
    }));
    beginRestartRecovery(null);
  }

  function notifyServiceRestarting(): void {
    beginRestartRecovery(null);
  }

  return {
    stopRestartPolling, beginRestartRecovery, dismissRestartOverlay, refreshSystemInfo,
    checkForUpdates, triggerSystemUpdate, triggerSystemRestart, notifyServiceRestarting,
  };
}
