import { useEffect, useRef } from "preact/hooks";
import { formatBytesCompact, formatDuration } from "../shared/format.ts";
import { useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import type { ComposerProps } from "./Composer.tsx";

function formatRem(sec: number | null | undefined): string {
  if (sec == null) return "";
  if (sec < 60) return `${sec}s`;
  if (sec < 3600) return `${Math.floor(sec / 60)}m`;
  return `${Math.floor(sec / 3600)}h${Math.floor((sec % 3600) / 60)}m`;
}

type TaskProps = Pick<ComposerProps, "tasks" | "tasksOpen" | "onToggleTasksOpen" | "onKillTask">;

export function ComposerTasks({ tasks, tasksOpen, onToggleTasksOpen, onKillTask }: TaskProps) {
  const { t } = useI18n();
  const tasksAnchorRef = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!tasksOpen) return;
    const onDown = (e: MouseEvent) => {
      if (tasksAnchorRef.current && !tasksAnchorRef.current.contains(e.target as Node)) {
        onToggleTasksOpen(false);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onToggleTasksOpen(false);
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [tasksOpen, onToggleTasksOpen]);

  if (!tasks.length) return null;
  const primaryTask = tasks[0];
  return (
    <div class="tasks-anchor" ref={tasksAnchorRef}>
      {tasksOpen && (
        <div class="tasks-popover no-scrollbar" role="region" aria-label={t("active codemode")}>
          <div class="tasks-list">
            {tasks.map((task) => (
              <div key={task.id} class="task-row">
                <div class="task-row-head">
                  <span class="mono small">{task.id}</span>
                  {task.label && <span class="small">{task.label}</span>}
                  <span class="pill">{task.delivery}</span>
                  {task.remaining_seconds != null && (
                    <span class="pill mono task-ttl">
                      <Icon n="clock" s={11} />
                      <span>{formatRem(task.remaining_seconds)}</span>
                    </span>
                  )}
                  <button
                    type="button"
                    class="btn-danger btn-xs"
                    disabled={task.state === "stopping"}
                    onClick={() => onKillTask(task.id)}
                  >
                    <Icon n="stop" s={11} />
                    <span>{task.state === "stopping" ? t("Stopping…") : t("Kill")}</span>
                  </button>
                </div>
                {(task.js_memory || task.host_calls || task.io_slots_used != null) && (
                  <div class="task-metrics-row mono xs muted">
                    {task.js_memory && (
                      <span class="pill">
                        JS {formatBytesCompact(task.js_memory.malloc_size)} / {formatBytesCompact(task.js_memory.malloc_limit)}
                      </span>
                    )}
                    {task.io_slots_limit != null && (
                      <span class="pill">
                        I/O {task.io_slots_used ?? 0}/{task.io_slots_limit}
                      </span>
                    )}
                    {task.host_calls && (
                      <span>
                        {[
                          task.host_calls.fs ? `fs:${task.host_calls.fs}` : "",
                          task.host_calls.http ? `http:${task.host_calls.http}` : "",
                          task.host_calls.proc ? `proc:${task.host_calls.proc}` : "",
                          task.host_calls.mcp ? `mcp:${task.host_calls.mcp}` : "",
                          task.host_calls.mygo ? `mygo:${task.host_calls.mygo}` : "",
                        ]
                          .filter(Boolean)
                          .join(" ") || "0 host calls"}
                        {task.host_calls.io_bytes > 0 ? ` (${formatBytesCompact(task.host_calls.io_bytes)})` : ""}
                      </span>
                    )}
                  </div>
                )}
                {(task.js_memory || (task.running_mcp_calls && task.running_mcp_calls.length > 0)) && (
                  <details class="obs-l3-details">
                    <summary class="obs-l3-summary xs" style="justify-content:flex-start">
                      <Icon n="chevron" s={11} cls="chev" />
                      <span>{t("JS Kernel")}</span>
                    </summary>
                    <div class="meta-inline mono xs muted" style="padding-top:4px">
                      {task.js_memory && (
                        <>
                          <span>used {formatBytesCompact(task.js_memory.memory_used_size)}</span>
                          <span>objs {task.js_memory.obj_count}</span>
                          <span>str {formatBytesCompact(task.js_memory.str_size)}</span>
                          <span>atoms {task.js_memory.atom_count}</span>
                        </>
                      )}
                      {task.completed_commands != null && task.completed_commands > 0 && (
                        <span>cmds {task.completed_commands}</span>
                      )}
                    </div>
                    {task.running_mcp_calls?.map((mc) => (
                      <div key={mc.id} class="mono xs muted" style="padding-top:3px">
                        MCP [{mc.node}] {mc.server || ""} {mc.tool || mc.operation} ({mc.phase}, {formatDuration(mc.elapsed_ms)})
                      </div>
                    ))}
                  </details>
                )}
                {task.running_commands?.map((c) => (
                  <div key={c.id} class="task-cmd">
                    <div class="mono muted xs">
                      {c.node ? `[${c.node}] ` : ""}$ {c.program}
                    </div>
                    {c.stdout && <pre class="code-box">{c.stdout}</pre>}
                    {c.stderr && <pre class="code-box err-text">{c.stderr}</pre>}
                  </div>
                ))}
                {task.console?.output && (
                  <div>
                    {task.console.truncated && (
                      <div class="muted xs">
                        {t("Console tail")} ({task.console.total_bytes || 0} B)
                      </div>
                    )}
                    <pre class="code-box">{task.console.output}</pre>
                  </div>
                )}
              </div>
            ))}
          </div>
        </div>
      )}

      <button
        type="button"
        class={`tasks-bar-head ${tasksOpen ? "is-open" : ""}`}
        aria-expanded={tasksOpen}
        onClick={() => onToggleTasksOpen(!tasksOpen)}
      >
        <span class="pulse-dot" />
        <span class="tasks-bar-count">
          {tasks.length} {t("active codemode")} {tasks.length === 1 ? t("task") : t("tasks")}
        </span>
        {primaryTask?.label && (
          <span class="muted truncate">{primaryTask.label}</span>
        )}
        {primaryTask?.remaining_seconds != null && (
          <span class="muted small mono" style="flex-shrink:0">
            {formatRem(primaryTask.remaining_seconds)}
          </span>
        )}
        <span class="card-spacer" />
        <span class="muted small" style="flex-shrink:0">
          {tasksOpen ? t("Hide") : t("Inspect")}
        </span>
        <Icon n="chevronDown" s={12} cls={`chev-flip ${tasksOpen ? "open" : ""}`} />
      </button>
    </div>
  );
}
