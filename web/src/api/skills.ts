import type { SkillCatalog, SkillDetailResp, SkillSummary } from "../shared/types.ts";
import type { RequestOptions } from "./http.ts";
import { apiFetch } from "./http.ts";

export function listVfsSkills(options: RequestOptions = {}) {
  return apiFetch<SkillCatalog>("/skills", options);
}

export function createVfsSkill(body: {
  name: string;
  description?: string;
  content?: string | null;
  files?: Record<string, string>;
}) {
  return apiFetch<SkillSummary>("/skills", { method: "POST", body });
}

export function deleteVfsSkill({ name, entry_id }: SkillSummary) {
  return apiFetch<void>(`/skills/${encodeURIComponent(name)}?expected_id=${encodeURIComponent(entry_id)}`, { method: "DELETE" });
}

export function getVfsSkill(name: string, options: RequestOptions = {}) {
  return apiFetch<SkillDetailResp>(`/skills/${encodeURIComponent(name)}`, options);
}

export function updateVfsSkillFiles(
  name: string,
  body: { files: Record<string, string>; base_revisions?: Record<string, string>; delete_missing?: boolean },
) {
  return apiFetch<SkillSummary>(`/skills/${encodeURIComponent(name)}/files`, { method: "PUT", body });
}
