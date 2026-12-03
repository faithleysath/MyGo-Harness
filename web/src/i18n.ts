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
  "Enter the daemon TCP Bearer token to connect.": "请输入守护进程的 TCP Bearer Token 以连接。",
  "Bearer token": "Bearer Token",
  "Show token": "显示 Token",
  "Hide token": "隐藏 Token",
  "Connect": "连接",
  "Verifying…": "验证中…",
  "Run": "运行",
  "on the host to view the token.": "查看宿主机 Token。",
  "Invalid Bearer token": "Bearer token 无效",
  "Select a session from the sidebar or create a new one.": "从左侧选择一个会话，或新建会话开始。",
  "No available models configured yet — open Settings to add a provider and model.": "暂未配置可用模型——请先打开设置添加供应商和模型。",
  "New Session": "新会话",
  "Settings": "设置",
  "Models & Providers": "模型与供应商",
  "MCP Servers": "MCP 服务",
  "Usage & Cost": "用量统计",
  "Sessions": "会话",
  "Filter sessions… (⌘K)": "筛选会话… (⌘K)",
  "Search sessions": "搜索会话",
  "Clear filter": "清除筛选",
  "No sessions yet.": "暂无会话。",
  "No matching sessions": "没有匹配的会话",
  "Collapse sidebar": "收起侧栏",
  "Close sidebar": "关闭侧栏",
  "Show sessions": "展开侧栏",
  "Delete session": "删除会话",
  "Click again to delete": "再次点击确认删除",
  "Delete?": "确认删除?",
  "System": "跟随系统",
  "Light": "浅色",
  "Dark": "深色",
  "Chat": "对话",
  "Trace": "轨迹",
  "Context": "上下文",
  "reconnecting": "重连中",
  "Session": "会话",
  "Resume": "继续运行",
  "Dismiss": "关闭",
  "Load earlier": "加载更早记录",
  "Loading…": "加载中…",
  "No model selected": "未选择模型",
  "Configure model": "配置模型",
  "Send a message below to queue input and run the model, or queue multiple inputs before starting.": "在下方输入消息即可入队并运行模型，也可以先连续入队多条输入再启动。",
  "Enter send": "Enter 发送",
  "Shift+Enter newline": "Shift+Enter 换行",
  "Paste or drop media": "粘贴或拖入媒体",
  "Copy": "复制",
  "Copied": "已复制",
  "withdrawn": "已撤回",
  "queued": "已入队",
  "Withdraw": "撤回",
  "Thought process": "思考过程",
  "Thinking…": "思考中…",
  "chars": "字",
  "Code": "代码",
  "Trigger code": "触发脚本",
  "Arguments": "参数",
  "No arguments": "无参数",
  "Result": "结果",
  "No output": "无输出",
  "streaming": "生成中",
  "Working…": "处理中…",
  "Pausing after current step…": "等待当前步骤完成后暂停…",
  "Upstream retry": "上游重试",
  "Latest": "回到底部",
  "Conversation turns": "对话轮次导航",
  "Close preview": "关闭预览",
  "Click to enlarge": "点击放大",
  "Loading": "正在加载",
  "Usage": "用量",
  "Toggle line wrap": "切换自动换行",
  "All": "全部",
  "Expand all": "全部展开",
  "Collapse all": "全部折叠",
  "Refresh": "刷新",
  "Filter id, kind, text…": "筛选 id、类型、文本…",
  "Filter pos, item_id, text…": "筛选 pos、item_id、文本…",
  "No matching records": "没有匹配的记录",
  "No items recorded in this session yet.": "当前会话还没有任何 items 记录。",
  "Context window is currently empty.": "当前上下文窗口为空。",
  "Static developer instructions and tool definitions are prepended dynamically per call and not stored in context_items.": "静态开发者指令与工具定义在每次请求时动态前置，不写入 context_items。",
  "Payload JSON": "Payload JSON",
  "LIVE": "实时",
  "Context window": "上下文占用",
  "Message MyGo… (Enter to send, Shift+Enter for newline)": "发送消息给 MyGo…（Enter 发送，Shift+Enter 换行）",
  "Steer running session (queues for next step)…": "引导运行中的会话（将排队到下一步）…",
  "Add media": "添加图片或音视频",
  "Uploading…": "上传中…",
  "Steer": "引导",
  "Queue message for the next step": "将消息加入队列，等待下一步处理",
  "Pause": "暂停",
  "Pause after the current step finishes": "等待当前步骤结束后暂停",
  "Pausing…": "暂停中…",
  "Stop": "停止",
  "Stop the active run immediately": "立即终止当前运行",
  "Queue": "仅入队",
  "Add message to queue without starting a run": "将消息加入队列但暂不启动运行",
  "Send & Run": "发送并运行",
  "Sending…": "发送中…",
  "No model": "未选模型",
  "auto": "自动",
  "Session Model": "会话模型",
  "Reasoning Effort": "推理强度",
  "Drop image, audio, or video to attach": "拖放图片、音频或视频即可附件上传",
  "Inspect": "查看",
  "Hide": "收起",
  "Kill": "终止",
  "Stopping…": "停止中…",
  "Console tail": "控制台尾部",
  "calls": "次调用",
  "cache hit": "缓存命中",
  "Only image, audio, or video files are supported.": "仅支持图片、音频或视频文件。",
  "Message queued, but failed to start run:": "消息已入队，但启动运行失败：",
  "Models": "模型",
  "MCP": "MCP",
  "General": "通用",
  "Software updates": "软件更新",
  "These settings apply only to this node. Command-line options and environment variables take precedence.": "这些设置仅对本节点生效，命令行参数和环境变量优先。",
  "Release channel": "更新通道",
  "Stable releases": "正式版本",
  "Include prereleases": "包含预发布版本",
  "Release source": "更新源",
  "Leave blank to use the built-in default source.": "留空时使用内置默认源。",
  "Saving…": "保存中…",
  "Saved": "已保存",
  "Close settings": "关闭设置",
  "Default Selection": "默认模型配置",
  "Show archived": "显示已归档",
  "Default Model": "默认模型",
  "Default Effort": "默认推理强度",
  "None": "无",
  "Default": "默认",
  "Providers": "供应商",
  "+ Provider": "+ 供应商",
  "Protocol": "协议",
  "Name": "名称",
  "Base URL": "Base URL",
  "API Key": "API Key",
  "(leave blank to keep)": "（留空则保留原密钥）",
  "Clear stored key": "清除已存密钥",
  "Save": "保存",
  "Cancel": "取消",
  "Edit": "编辑",
  "Restore": "恢复",
  "Archive": "归档",
  "archived": "已归档",
  "key set": "已设密钥",
  "no key": "未设密钥",
  "No providers configured yet.": "暂未配置供应商。",
  "Provider preset": "供应商预设",
  "Custom provider": "自定义供应商",
  "Search providers": "搜索供应商",
  "Provider name or ID…": "供应商名称或 ID…",
  "Choose a preset or enter details below": "选择预设，或在下方手动填写",
  "Catalog unavailable; built-in presets are available.": "在线目录不可用，仍可使用内置预设。",
  "Catalog warning:": "目录提示：",
  "Fetch Models": "拉取模型",
  "Import from models.dev": "从 models.dev 导入",
  "Catalog provider": "目录中的供应商",
  "Select a matching provider": "选择匹配的供应商",
  "No provider matched automatically. Choose one with the same protocol.": "未自动匹配到供应商，请选择使用相同协议的供应商。",
  "Could not load the models.dev catalog.": "无法加载 models.dev 目录。",
  "Try again": "重试",
  "Close": "关闭",
  "Previous": "上一页",
  "Next": "下一页",
  "models": "个模型",
  "Several providers match. Select one before matching.": "匹配到多个供应商，请选择后再匹配。",
  "API key cleared because the provider endpoint changed.": "供应商地址已改变，已清除已输入的 API Key。",
  "Search models": "搜索模型",
  "Model name or key…": "模型名称或标识…",
  "Select visible": "选择当前结果",
  "Clear selection": "清空选择",
  "selected": "个已选择",
  "No matching models.": "没有匹配的模型。",
  "Max output tokens": "最大输出 Token",
  "Price / 1M tokens": "每百万 Token 价格",
  "Already added": "已添加",
  "Matched": "已匹配",
  "Imported": "已导入",
  "Skipped": "已跳过",
  "Failed": "失败",
  "Could not refresh the model list:": "刷新模型列表失败：",
  "Importing…": "导入中…",
  "Import selected": "导入所选模型",
  "Match from models.dev": "从 models.dev 匹配填充",
  "Matching…": "匹配中…",
  "Enter a model key first.": "请先填写模型标识。",
  "No matching model was found in models.dev.": "models.dev 中没有找到匹配的模型。",
  "Model details filled from models.dev.": "已从 models.dev 填充模型信息。",
  "+ Model": "+ 模型",
  "Provider": "供应商",
  "Model Key": "Model Key",
  "Context Window": "上下文窗口",
  "Efforts (comma-separated)": "推理强度（逗号分隔）",
  "optional": "可选",
  "No models configured yet.": "暂未配置模型。",
  "priced": "已设价格",
  "efforts": "强度",
  "+ Server": "+ 服务",
  "(immutable)": "（不可修改）",
  "Transport": "传输方式",
  "Description": "描述",
  "Timeout (ms)": "超时 (ms)",
  "URL (query parameters hidden)": "URL（查询参数已隐藏）",
  "Replace URL": "替换 URL",
  "URL": "URL",
  "Headers": "请求头 Headers",
  "Keep existing headers": "保留现有 Headers",
  "None (unchanged)": "无（未变更）",
  "Replace headers (JSON)": "替换 Headers (JSON)",
  "Clear headers": "清空 Headers",
  "OAuth 2.1": "OAuth 2.1",
  "Keep existing OAuth config": "保留现有 OAuth 配置",
  "Disabled (unchanged)": "未启用（未变更）",
  "Replace / enable OAuth config": "替换 / 启用 OAuth 配置",
  "Disable OAuth": "禁用 OAuth",
  "Enable OAuth 2.1": "启用 OAuth 2.1",
  "Headers JSON": "Headers JSON",
  "OAuth Config JSON (optional)": "OAuth 配置 JSON（可选）",
  "Command": "命令",
  "Working Dir (optional)": "工作目录（可选）",
  "Args": "参数 Args",
  "Keep existing": "保留现有",
  "Replace args": "替换参数",
  "Clear args": "清空参数",
  "Env": "环境变量 Env",
  "Keep existing env": "保留现有 Env",
  "Replace env (JSON)": "替换 Env (JSON)",
  "Clear env": "清空 Env",
  "Args (one per line)": "参数（每行一个）",
  "Env JSON": "Env JSON",
  "Tool Policy": "工具策略",
  "Allow all tools": "允许全部工具",
  "Deny all tools": "禁用全部工具",
  "Allow listed tools only": "仅允许白名单工具",
  "Allowed Tools (exact names)": "允许的工具（精确名称）",
  "Exact tool name…": "精确工具名…",
  "+ Add": "+ 添加",
  "Enabled": "已启用",
  "No MCP servers configured yet.": "暂未配置 MCP 服务。",
  "disabled": "已禁用",
  "tools: none": "工具: 禁用",
  "Test": "测试",
  "Testing…": "测试中…",
  "Login": "登录",
  "Logout": "注销",
  "Delete": "删除",
  "Confirm?": "确认删除?",
  "FAILED at": "失败于",
  "Authorize here:": "点击授权：",
  "Open OAuth Login": "打开 OAuth 登录页",
  "Paste redirect URL if remote…": "如为远程环境请粘贴回调 URL…",
  "Submit Callback": "提交回调",
  "All sessions": "全部会话",
  "Session ID…": "会话 ID…",
  "Total Cost": "总费用",
  "Calls": "调用次数",
  "Input": "输入",
  "cached": "命中",
  "Output": "输出",
  "No calls recorded for this filter.": "当前筛选条件下暂无调用记录。",
  "deleted": "已删除",
  "Started": "开始时间",
  "Load more": "加载更多",
  "Untitled": "未命名会话",
  "Appearance": "外观主题",
  "Theme preference across sessions": "跨会话保留的界面明暗偏好",
  "Language": "界面语言",
  "Interface display language": "切换 WebUI 显示语言",
  "Auto": "自动",
  "API Documentation": "API 文档",
  "Scalar interactive reference & OpenAPI schema (loopback only)": "Scalar 交互式接口文档与 OpenAPI Schema（仅限本机访问）",
  "Authentication": "身份凭据",
  "Clear stored Bearer token from this browser": "清除浏览器本地保存的 Bearer Token",
  "Sign out": "退出登录",
  "active codemode": "个活跃 codemode",
  "task": "任务",
  "tasks": "任务",
  "Cluster": "集群",
  "Sync across cluster": "全集群同步",
  "shared": "已同步",
  "Disabling cluster sync detaches this server into a new local copy and removes the old shared server from other nodes.": "关闭全集群同步会把当前服务分离为新的本地副本，并从其他节点移除旧的共享条目。",
  "Cluster & Sync": "集群与同步",
  "This Node": "当前节点",
  "Node ID": "节点 ID",
  "Local-only": "仅本地模式",
  "Sync Now": "立即同步",
  "Syncing…": "同步中…",
  "Peers & Join": "节点与加入",
  "Generate Invite": "生成邀请码",
  "Invite code": "邀请码",
  "Join Cluster": "加入集群",
  "Paste invite code…": "粘贴邀请码…",
  "Join": "加入",
  "Joining…": "加入中…",
  "No peers registered yet. Generate an invite or join an existing cluster.": "暂无已登记的对等节点。可生成邀请码，或加入已有集群。",
  "online": "在线",
  "offline": "离线",
  "Remove": "移除",
  "Branch": "上下文分支",
  "Synced:": "同步完成：",
  "peers queried": "个节点已询问",
  "catalog updated": "条目录已更新",
  "sessions updated": "个会话已更新",
  "Joined cluster via": "已通过节点加入集群：",
  "No available models": "无可用模型",
  "This node already has cluster peers. Switching cluster keeps local data and replaces peer membership.": "当前节点已加入其他集群。切换集群会保留本地数据并替换对等节点成员关系。",
  "Force Switch Cluster": "强制切换集群",
  "Leave Cluster": "退出集群",
  "Rotate Secret": "轮换密钥",
  "Rotating…": "轮换中…",
  "Cluster secret rotated and peers cleared.": "已轮换集群密钥并清空对等节点列表。",
  "Local ID": "本地 ID",
  "Add an active model before creating a session.": "请先添加可用模型后再创建会话。",
  "Execution Node": "执行节点",
  "This node": "本节点",
  "Offline": "离线",
  "Running on": "运行节点",
  "Branches": "分支列表",
  "branches": "条分支",
  "Active": "当前",
  "Switch": "切换",
  "Fork": "分叉",
  "Fork session": "Fork 为新会话",
  "Fork from here": "从此处 Fork 为新会话",
  "Delete branch": "删除分支",
  "Pricing (USD per 1M tokens)": "定价（美元 / 百万 tokens）",
  "Leave a price blank if it is unknown.": "价格未知时可留空。",
  "Editing version 1, default tier 1.": "正在编辑版本 1 的默认阶梯 1。",
  "Cache Read": "缓存读取",
  "Cache Write": "缓存写入",
  "Clear pricing": "清除定价",
  "Advanced pricing": "高级定价",
  "Price version": "价格版本",
  "Add version": "添加版本",
  "Remove version": "删除版本",
  "Effective from (UTC)": "生效时间（UTC）",
  "Use an RFC 3339 timestamp with a timezone, or Unix milliseconds.": "请输入带时区的 RFC 3339 时间，或 Unix 毫秒时间戳。",
  "Default tiers": "默认阶梯",
  "Tier": "阶梯",
  "Input tokens up to": "输入 tokens 上限",
  "Unlimited (last tier)": "无上限（最后一档）",
  "Add tier": "添加阶梯",
  "Remove tier": "删除阶梯",
  "Move tier up": "上移阶梯",
  "Move tier down": "下移阶梯",
  "Time periods": "分时段定价",
  "Period": "时段",
  "Add period": "添加时段",
  "Remove period": "删除时段",
  "Days of week": "星期",
  "Weekdays": "工作日",
  "Mon": "周一",
  "Tue": "周二",
  "Wed": "周三",
  "Thu": "周四",
  "Fri": "周五",
  "Sat": "周六",
  "Sun": "周日",
  "Start (UTC)": "开始时间（UTC）",
  "End (UTC)": "结束时间（UTC）",
  "Exclude holidays": "节假日不适用",
  "Add covered years to a holiday calendar to price these periods.": "请在节假日日历中添加覆盖年份，才能计算这些时段的价格。",
  "Holiday calendar": "节假日日历",
  "Override the shared holiday calendar for this version": "为此版本单独设置节假日日历",
  "Covered years": "覆盖年份",
  "Year": "年份",
  "Add year": "添加年份",
  "Remove year": "删除年份",
  "Holiday dates": "节假日日期",
  "Date": "日期",
  "Add date": "添加日期",
  "Remove date": "删除日期",
  "Enter a nonnegative decimal, such as 0 or 1.25.": "请输入非负小数，例如 0 或 1.25。",
  "Enter a nonnegative whole number within the safe integer range.": "请输入安全整数范围内的非负整数。",
  "Tier limits must increase and the final tier must be unlimited.": "阶梯上限必须递增，最后一档必须无上限。",
  "Enter a valid timestamp with timezone or Unix milliseconds.": "请输入有效的带时区时间或 Unix 毫秒时间戳。",
  "Select at least one weekday.": "请至少选择一天。",
  "Enter a UTC time from 00:00 to 24:00.": "请输入 00:00 至 24:00 的 UTC 时间。",
  "The end time must be later than the start time.": "结束时间必须晚于开始时间。",
  "Enter a valid 32-bit year.": "请输入有效的 32 位年份。",
  "Enter a valid date (YYYY-MM-DD).": "请输入有效的日期（YYYY-MM-DD）。",
  "Untitled session": "未命名会话",
  "Rename session": "重命名会话",
  "Configure first model": "配置第一个模型",
  "Manage models…": "管理模型…",
  "Import models": "导入模型",
  "Remote API": "远端拉取",
  "models.dev": "models.dev",
  "More actions": "更多操作",
  "Incompatible": "不兼容",
  "Filter models…": "筛选模型…",
  "Filter or paste session ID…": "搜索会话或粘贴会话 ID…",
  "Locked while running": "运行中无法切换节点",
  "Forked into new session": "已分叉为新会话",
  "Message withdrawn": "已撤回消息",
  "Branch deleted": "已删除分支",
  "Copied error": "已复制错误信息",
  "Details": "详情",
  "Hide details": "收起详情",
  "Show error": "查看错误",
  "items": "条记录",
  "nodes online": "节点在线",
  "Local node": "仅本机",
  "Daemon reconnecting…": "守护进程重连中…",
  "err": "失败",
  "Uncached": "非缓存",
  "Cache read": "缓存读取",
  "Cache write": "缓存写入",
  "Tools": "工具",
  "authorized": "已授权",
  "required": "需登录",
  "pending": "授权中",
  "text": "文本",
  "image": "图片",
  "audio": "音频",
  "video": "视频",
  "ctx": "上下文",
  "Supports": "支持",
  "No options": "无可用项",
  "Node info saved": "节点信息已保存",
  "Release settings saved": "更新设置已保存",
  "Provider saved": "供应商已保存",
  "Model saved": "模型已保存",
  "MCP server saved": "MCP 服务已保存",
  "Resize sidebar": "调整侧边栏宽度",
  "Drag to resize, double-click to reset": "拖动调整宽度，双击恢复默认",
  "Update available": "有新版本",
  "New version available": "发现新版本",
  "Changelog": "更新日志",
  "Releases": "发布版本",
  "Built-in": "内置日志",
  "Current": "当前版本",
  "Prerelease": "预发布",
  "No changelog entries available.": "暂无更新日志。",
  "Check for updates": "检查更新",
  "Checking…": "检查中…",
  "Up to date": "已是最新版本",
  "Already up to date.": "当前已是最新版本。",
  "Last checked": "上次检查",
  "Update & restart": "更新并重启",
  "Install update": "下载并安装",
  "Downloading update…": "正在下载更新…",
  "Installing update": "正在安装更新",
  "Restarting service…": "正在重启服务…",
  "Restarting service": "正在重启服务",
  "Service restarted": "服务已重启",
  "Restart service": "重启服务",
  "Restart": "重启",
  "running": "运行中",
  "User service": "用户服务",
  "System service": "系统服务",
  "Standalone daemon": "独立进程",
  "Managed service required for web restart": "需以系统托管服务运行才支持网页重启",
  "Release channel & source": "更新通道与更新源",
  "Update installed. Restart the daemon to apply.": "更新已安装，请重启守护进程以应用新版本。",
  "Updating to": "正在更新至",
  "Waiting for MyGo Harness to come back…": "正在等待 MyGo Harness 恢复服务…",
  "This page will reconnect automatically once the service is ready.": "服务就绪后页面将自动重新连接。",
  "The service restarted with a new session token. Run mygo webui (or open WebUI from the tray) to sign in automatically, or enter the new token manually.": "服务重启后已生成新的会话 Token。可运行 mygo webui（或从系统托盘打开 WebUI）自动登录，或手动输入新 Token。",
  "Sign in again": "重新登录",
  "Search provider presets…": "搜索供应商预设…",
  "No matching presets": "没有匹配的预设",
  "Enter endpoint details manually": "手动填写供应商名称与接口地址",
  "Pricing mode": "定价模式",
  "Simple": "简单固定价",
  "Advanced": "高级定价",
  "Clear": "清空",
  "Clear extra tiers, periods, or versions to switch back to Simple": "清除多余阶梯、时段或版本后可切回简单模式",
  "Unlimited": "无上限",
  "Always (from start)": "自始生效（默认）",
  "Date picker": "日期选择",
  "Raw timestamp": "原始时间戳",
  "No days": "未选日期",
  "Every day": "每天",
  "Weekend": "周末",
  "No time-based discounts configured.": "暂未配置分时段优惠定价。",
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

const STATUS_ZH: Record<string, string> = {
  idle: "空闲",
  running: "运行中",
  pausing: "暂停中",
  paused: "已暂停",
  succeeded: "成功",
  failed: "失败",
  cancelled: "已取消",
  interrupted: "已中断",
  expired: "已过期",
  done: "完成",
  background: "后台运行",
  in_flight: "进行中",
  woke: "已唤醒",
  error: "错误",
};

export function statusText(status: string, locale: Locale): string {
  return locale === "zh" ? STATUS_ZH[status] || status : status;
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

export function dateGroupLabelLoc(ms: number | null | undefined, locale: Locale): string {
  const now = new Date();
  const startOfToday = new Date(now.getFullYear(), now.getMonth(), now.getDate()).getTime();
  if (!ms || ms < startOfToday - 7 * 86400_000) return locale === "zh" ? "更早" : "Older";
  if (ms >= startOfToday) return locale === "zh" ? "今天" : "Today";
  if (ms >= startOfToday - 86400_000) return locale === "zh" ? "昨天" : "Yesterday";
  return locale === "zh" ? "近 7 天" : "Previous 7 days";
}

export function utf8ByteLength(text: string): number {
  let bytes = 0;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code < 0x80) {
      bytes += 1;
    } else if (code < 0x800) {
      bytes += 2;
    } else if (code >= 0xd800 && code <= 0xdbff && i + 1 < text.length) {
      const next = text.charCodeAt(i + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i += 1;
      } else {
        bytes += 3;
      }
    } else {
      bytes += 3;
    }
  }
  return bytes;
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}
