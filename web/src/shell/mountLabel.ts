import { getTranslator } from "../i18n.ts";
import type { SidebarExtMount } from "../Sidebar.tsx";

export function mountLabel(mount: SidebarExtMount | null, t: ReturnType<typeof getTranslator>) {
  if (mount?.extId === "graceful-migration") return t("Migrate Node");
  return mount?.label || t("Extension panel");
}
