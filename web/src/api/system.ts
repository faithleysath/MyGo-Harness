import type {
  ChangelogResponse,
  MacPermissionsSnapshot,
  MacRequestPermissionsResult,
  MacSetupSigningResult,
  SystemInfo,
  UpdateCheck,
  UpdateJobStatus,
  ReleaseSettings,
  RuntimeSnapshot,
} from "../shared/types.ts";
import { apiFetch } from "./http.ts";

export function getRuntime(signal?: AbortSignal): Promise<RuntimeSnapshot> {
  return apiFetch<RuntimeSnapshot>("/runtime", { signal });
}

export function getSystemChangelog() {
  return apiFetch<ChangelogResponse>("/system/changelog");
}

export function getSystemInfo() {
  return apiFetch<SystemInfo>("/system/info");
}

export function checkSystemUpdates(refresh = false) {
  return apiFetch<UpdateCheck>(`/system/updates${refresh ? "?refresh=1" : ""}`);
}

export function startSystemUpdate() {
  return apiFetch<UpdateJobStatus>("/system/update", { method: "POST" });
}

export function restartSystemService() {
  return apiFetch<UpdateJobStatus>("/system/restart", { method: "POST" });
}

export function getSystemPermissions() {
  return apiFetch<MacPermissionsSnapshot>("/system/permissions");
}

export function setupSystemPermissionSigning() {
  return apiFetch<MacSetupSigningResult>("/system/permissions/setup-signing", { method: "POST" });
}

export function requestSystemPermissions(body: {
  ids?: Array<string>;
  automation_targets?: Array<string>;
  open_settings?: boolean;
  reveal_app?: boolean;
}) {
  return apiFetch<MacRequestPermissionsResult>("/system/permissions/request", { method: "POST", body });
}

export function openSystemPermissionSettings(body: { id: string; reveal_app?: boolean }) {
  return apiFetch<void>("/system/permissions/open-settings", { method: "POST", body });
}

export function getReleaseSettings() {
  return apiFetch<ReleaseSettings>("/settings/release");
}

export function putReleaseSettings(body: ReleaseSettings) {
  return apiFetch<ReleaseSettings>("/settings/release", { method: "PUT", body });
}
