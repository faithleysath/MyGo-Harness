import { createContext } from "preact";
import { useContext } from "preact/hooks";

export type Locale = "zh" | "en";
export type LocalePref = "auto" | "zh" | "en";

const LANG_KEY = "mygo_lang";

export function readLocalePref(): LocalePref {
  try {
    const v = localStorage.getItem(LANG_KEY);
    if (v === "zh" || v === "en") return v;
  } catch {}
  return "auto";
}

export function saveLocalePref(pref: LocalePref): void {
  try {
    if (pref === "auto") localStorage.removeItem(LANG_KEY);
    else localStorage.setItem(LANG_KEY, pref);
  } catch {}
}

export function resolveLocale(pref: LocalePref): Locale {
  if (pref === "zh" || pref === "en") return pref;
  if (typeof navigator !== "undefined" && navigator.language?.toLowerCase().startsWith("zh")) {
    return "zh";
  }
  return "en";
}

const ZH = {
  "Connecting…": "正在连接…",
  "Enter the daemon TCP Bearer token to connect.": "输入访问令牌以连接本机服务。",
  "Bearer token": "访问令牌",
  "Show token": "显示令牌",
  "Hide token": "隐藏令牌",
  "Connect": "连接",
  "Verifying…": "验证中…",
  "Run": "运行",
  "Invalid Bearer token": "访问令牌无效",
  "Settings": "设置",
  "System": "跟随系统",
  "Dark": "深色",
  "Light": "浅色",
  "Auto": "自动",
  "Language": "界面语言",
  "Copy": "复制",
  "Copied": "已复制",
  "Cancel": "取消",
  "Close preview": "关闭预览",
  "to open a signed-in tab.": "自动打开已登录的页面。",
  "Sign-in expired. Run mygo webui again.": "登录已失效，请重新运行 mygo webui。",
  "Workspace": "工作区",
  "Folder": "目录",
  "Document": "文档",
  "Branch": "对话分支",
  "Canvas": "画布",
  "Default canvas": "默认画布",
  "Folder details": "目录详情",
  "Details": "详情",
  "Search": "快速跳转",
  "New": "新建",
  "Name": "名称",
  "Create": "创建",
  "Close": "关闭",
  "Sidebar": "侧边栏",
  "Inspector": "伴随面板",
  "Root": "空间根目录",
  "online": "台在线",
  "Models & extensions": "模型与扩展",
  "Open a file or create something here.": "从左侧打开对象，或在这里新建。",
  "No results": "没有匹配的对象",
  "Back to canvas": "返回画布",
  "Type": "类型",
  "Path": "路径"
} as const;

export type Msg = keyof typeof ZH;

export const I18nContext = createContext<Locale>("zh");

const T_ZH = (s: Msg): string => ZH[s];
const T_EN = (s: Msg): string => s;
const I18N_ZH = { locale: "zh" as const, t: T_ZH };
const I18N_EN = { locale: "en" as const, t: T_EN };

export function getTranslator(locale: Locale): (s: Msg) => string {
  return locale === "zh" ? T_ZH : T_EN;
}

export function tr(locale: Locale, s: Msg): string {
  return locale === "zh" ? ZH[s] : s;
}

export function useI18n(): { locale: Locale; t: (s: Msg) => string } {
  return useContext(I18nContext) === "zh" ? I18N_ZH : I18N_EN;
}

export function formatRelTimeLoc(ms: number | null | undefined, locale: Locale): string {
  if (!ms) return "";
  const diff = Math.max(0, Math.floor((Date.now() - ms) / 1000));
  if (locale === "zh") {
    if (diff < 60) return "刚刚";
    if (diff < 3600) return `${Math.floor(diff / 60)}分`;
    if (diff < 86400) return `${Math.floor(diff / 3600)}时`;
    return `${Math.floor(diff / 86400)}天`;
  }
  if (diff < 60) return "now";
  if (diff < 3600) return `${Math.floor(diff / 60)}m`;
  if (diff < 86400) return `${Math.floor(diff / 3600)}h`;
  return `${Math.floor(diff / 86400)}d`;
}

export function formatShortTimeLoc(ms: number | null | undefined, locale: Locale): string {
  if (!ms) return "";
  try {
    const d = new Date(ms);
    const hm = `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}`;
    if (locale === "zh") return `${d.getMonth() + 1}月${d.getDate()}日 ${hm}`;
    return `${d.toLocaleDateString("en-US", { month: "short", day: "numeric" })} ${hm}`;
  } catch {
    return "";
  }
}
