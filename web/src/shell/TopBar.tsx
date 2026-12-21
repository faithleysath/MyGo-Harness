import { useContext, useEffect, useState } from "preact/hooks";
import { SessionPaused, api, type Pane } from "../api";
import { Icon } from "../ui/Icons";
import type { useAppearance } from "./useAppearance";
import { useI18n } from "../shared/i18n";
export function TopBar(p: {
  appearance: ReturnType<typeof useAppearance>;
  folder: string;
  title: string;
  sidebar: boolean;
  toggleLeft: () => void;
  toggleRight: () => void;
  notes: boolean;
  setup: () => void;
  back?: () => void;
  board: () => void;
  disabled: boolean;
  run: Pane["run"];
}) {
  const { themePref, cycleTheme, cycleLocale, t, locale } = p.appearance;
  return (
    <header class="topbar-shell">
      <div class="topbar-row-main">
        <div class="topbar-left">
          {!p.sidebar && (
            <button
              class="btn-icon"
              title={t("Sidebar")}
              onClick={p.toggleLeft}
            >
              <Icon n="sidebar" />
            </button>
          )}
          {p.back && (
            <button
              class="btn-icon"
              title={t("Back to canvas")}
              onClick={p.back}
            >
              <Icon n="arrowLeft" />
            </button>
          )}
          <span class="muted truncate crumb">{p.folder}</span>
          <strong class="truncate">{p.title}</strong>
        </div>
        <button
          class="btn-ghost"
          title={t("Default canvas")}
          disabled={p.disabled}
          onClick={p.board}
        >
          <Icon n="layout" />
          <span>{t("Default canvas")}</span>
        </button>
        <Cluster run={p.run} />
        <button class="btn-icon" title={t("Language")} onClick={cycleLocale}>
          {locale === "zh" ? "中" : "EN"}
        </button>
        <button
          class="btn-icon"
          title={t(
            themePref === "system"
              ? "System"
              : themePref === "dark"
                ? "Dark"
                : "Light",
          )}
          onClick={cycleTheme}
        >
          <Icon
            n={
              themePref === "system"
                ? "monitor"
                : themePref === "dark"
                  ? "moon"
                  : "sun"
            }
          />
        </button>
        <button class="btn-icon" title={t("Settings")} onClick={p.setup}>
          <Icon n="settings" />
        </button>
        <button
          class="btn-icon"
          title={t("Inspector")}
          aria-pressed={p.notes}
          onClick={p.toggleRight}
        >
          <Icon n="panelRight" />
        </button>
      </div>
    </header>
  );
}
function Cluster({ run }: { run: Pane["run"] }) {
  const { t } = useI18n();
  const [status, update] = useState<{
      nodeId: string;
      clusterId?: string;
      online: string[];
    }>(),
    [code, show] = useState("");
  const paused = useContext(SessionPaused);
  useEffect(() => {
    if (paused) return;
    let live = true;
    const load = () =>
      api("cluster/status")
        .then((s) => live && update(s))
        .catch(() => live && update(undefined));
    void load();
    const timer = setInterval(load, 5000);
    return () => {
      live = false;
      clearInterval(timer);
    };
  }, [paused]);
  return (
    <details class="devices">
      <summary>
        <i class={status ? "online" : ""} />
        <span>
          {status
            ? status.online.length + 1 + " " + t("online")
            : t("Connecting…")}
        </span>
      </summary>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const form = e.currentTarget,
            data = Object.fromEntries(new FormData(form));
          const op = (e as SubmitEvent).submitter?.getAttribute("value");
          if (!op) return;
          run(async () => {
            const result = await api(
              "cluster/" + op,
              op === "join"
                ? { code: data.code }
                : { password: data.password, nodeId: data.nodeId },
            );
            update(result.status);
            show(result.code || "");
            form.reset();
          });
        }}
      >
        <label>
          本机 ID
          <input readOnly value={status?.nodeId || ""} />
        </label>
        {status?.online.map((n) => (
          <small key={n}>{n}</small>
        ))}
        <label>
          群主口令
          <input type="password" autoComplete="off" name="password" />
        </label>
        {status?.clusterId ? (
          <>
            <label>
              目标设备 ID
              <input name="nodeId" />
            </label>
            <button value="grant">生成授权码</button>
            {code && <textarea readOnly aria-label="授权码" value={code} />}
          </>
        ) : (
          <>
            <button value="create">创建集群</button>
            <label>
              授权码
              <textarea name="code" />
            </label>
            <button value="join">加入集群</button>
          </>
        )}
      </form>
    </details>
  );
}
