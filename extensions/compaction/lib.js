const DEFAULTS = {
  thresholdRatio: 0.8, keepRecentTokens: 20000, toolArgs: 300,
  toolResultHead: 200, toolResultTail: 100,
  collapseOldTools: true, collapseEvents: true, mergeRepeats: true,
};
const HEADER = "Compacted branch messages. Recall the originals by message ID.";
const SUMMARY_BYTES = 128 * 1024;
const HEADER_PATTERN = /^\[([a-z_]+) (msg_[0-9a-hjkmnp-tv-z]{26})( pruned)?\]$/;

function integer(value, fallback, max) {
  return Number.isSafeInteger(value) && value >= 0 ? Math.min(value, max) : fallback;
}

async function loadConfig(ext) {
  let stored;
  try { stored = await ext.kv.get("config"); } catch {}
  const base = Object.assign({}, DEFAULTS, ext.config, stored);
  const ratio = base.thresholdRatio;
  return {
    thresholdRatio: typeof ratio === "number" && ratio > 0.1 && ratio <= 0.98 ? ratio : DEFAULTS.thresholdRatio,
    keepRecentTokens: integer(base.keepRecentTokens, DEFAULTS.keepRecentTokens, Number.MAX_SAFE_INTEGER),
    toolArgs: integer(base.toolArgs, DEFAULTS.toolArgs, 16384),
    toolResultHead: integer(base.toolResultHead, DEFAULTS.toolResultHead, 16384),
    toolResultTail: integer(base.toolResultTail, DEFAULTS.toolResultTail, 16384),
    collapseOldTools: base.collapseOldTools !== false, collapseEvents: base.collapseEvents !== false,
    mergeRepeats: base.mergeRepeats !== false,
  };
}

function truncate(text, head, tail = 0) {
  if (text.length <= head + tail) return text;
  return text.slice(0, head) + `…(+${text.length - head - tail})` + (tail ? text.slice(-tail) : "");
}

function message(row) {
  if (row.kind !== "merge_import" || !row.payload) return row;
  return { ...row, id: row.payload.source_message_id, kind: row.payload.kind, payload: row.payload.payload };
}

function formatContentBlocks(content, refs = []) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  return content.map(part => {
    if (!part || typeof part !== "object") return "";
    if (typeof part.text === "string") return part.text;
    if (typeof part.refusal === "string") return part.refusal;
    const source = part.source;
    if (source?.owner_kind !== "message_part") return "";
    const ref = refs.find(r => r.source.owner_id === source.owner_id && r.source.slot === source.slot);
    return `[${part.type} ${ref?.mime_type || ""} ${source.owner_id}/${source.slot}]`;
  }).filter(Boolean).join("\n");
}

function messageText(row) {
  if (!row.payload) return `[${row.payload_bytes || 0} bytes omitted from history view]`;
  const p = row.payload;
  if (row.kind === "checkpoint") return p.summary;
  if (row.kind === "tool_call") return `${p.name}(${p.arguments})`;
  if (row.kind === "reasoning") return formatContentBlocks(p.summary, row.parts);
  return formatContentBlocks(p.output ?? p.content, row.parts);
}

// Keep one page at a time. Every later page and the eventual write are tied to the first head.
async function walk(ext, head, customType, visit) {
  let after = 0;
  for (;;) {
    const opts = { head_message_id: head, after_position: after, limit: 128 };
    const page = customType ? await ext.branch.readCustomMessages(customType, opts) : await ext.branch.readMessages(opts);
    head = page.head_message_id;
    for (const row of page.messages) if (visit(row) === false) return head;
    if (page.next_position == null) return head;
    if (page.next_position <= after) throw new Error("history cursor did not advance");
    after = page.next_position;
  }
}

async function context(ext, head) {
  const turns = [];
  let checkpoint = null;
  let openCalls = 0;
  head = await walk(ext, head, null, row => {
    const turn = row.turn_id || row.id;
    if (turns.length === 0 || turns[turns.length - 1].id !== turn) {
      if (turns.length === 32768) throw new Error("branch exceeds the checkpoint turn budget");
      turns.push({ id: turn, position: row.position, tokens: 0 });
    }
    if (row.kind === "checkpoint") checkpoint = row;
    if (!row.send_to_llm) return;
    const current = message(row);
    turns[turns.length - 1].tokens += Math.ceil(row.payload_bytes / 4);
    if (current.kind === "tool_call") openCalls++;
    if (current.kind === "tool_result") openCalls--;
  });
  return { head, turns, checkpoint, openTools: openCalls !== 0 };
}

function quoted(text) {
  return String(text).replace(/^(?=[\\[])/gm, "\\");
}
function unquoted(text) {
  return text.replace(/^\\(?=[\\[])/gm, "");
}

// Only summaries produced by this extension have editable records. A user checkpoint stays opaque.
function records(checkpoint) {
  if (!checkpoint) return [];
  const summary = checkpoint.payload?.summary;
  if (typeof summary !== "string") throw new Error("checkpoint exceeds the extension history read budget");
  if (!summary.startsWith(HEADER + "\n")) {
    return [{ kind: "checkpoint", id: checkpoint.id, body: summary }];
  }
  const out = [];
  let current;
  for (const line of summary.slice(HEADER.length + 1).split("\n")) {
    const m = HEADER_PATTERN.exec(line);
    if (m) {
      if (current) out.push({ ...current, body: unquoted(current.body.join("\n")) });
      current = { kind: m[1], id: m[2], pruned: !!m[3], body: [] };
    } else if (current) current.body.push(line);
  }
  if (current) out.push({ ...current, body: unquoted(current.body.join("\n")) });
  return out;
}

async function edits(ext, head) {
  const byId = new Map();
  let restoreAll = false, chars = 0;
  await walk(ext, head, "compaction-prune", row => {
    const data = message(row).payload?.metadata?.data;
    if (data?.op === "revert_all") { byId.clear(); restoreAll = true; chars = 0; return; }
    for (const edit of data?.edits || []) {
      if (typeof edit.id !== "string" || !(edit.text === null || typeof edit.text === "string")) continue;
      chars -= (byId.get(edit.id) || "").length;
      byId.set(edit.id, edit.text);
      chars += (edit.text || "").length;
      if (byId.size > 4096 || chars > SUMMARY_BYTES) throw new Error("prune overrides exceed the checkpoint budget");
    }
  });
  return { byId, restoreAll };
}

async function resolveEdits(ext, head, previous, overrides) {
  const restore = [];
  for (const r of previous) {
    if (r.kind !== "user" && r.kind !== "assistant") continue;
    if (typeof overrides.byId.get(r.id) === "string") {
      r.body = overrides.byId.get(r.id);
      r.pruned = true;
    } else if (r.pruned && (overrides.restoreAll || overrides.byId.has(r.id))) restore.push(r);
  }
  let restoredChars = 0;
  for (let i = 0; i < restore.length; i += 32) {
    const batch = restore.slice(i, i + 32);
    const wanted = new Map(batch.map(r => [r.id, r]));
    const opts = { ids: batch.map(r => r.id), head_message_id: head };
    do {
      const page = await ext.branch.readHistory(opts);
      for (const row of page.messages) {
        const r = wanted.get(row.id);
        if (!r || row.omitted) continue;
        r.body = truncate(messageText(message(row)), 12000);
        restoredChars += r.body.length;
        if (restoredChars > SUMMARY_BYTES * 4) throw new Error("restored text exceeds the checkpoint budget");
        r.pruned = false;
        wanted.delete(r.id);
      }
      opts.cursor = page.next_cursor;
    } while (opts.cursor != null);
    if (wanted.size) throw new Error("original message unavailable for prune revert");
  }
}

function record(row, cfg) {
  const n = message(row);
  if (!row.send_to_llm || n.kind === "reasoning") return null;
  const p = n.payload || {};
  let kind = n.kind, body = messageText(n);
  if (kind === "tool_call") body = truncate(body, cfg.toolArgs);
  else if (kind === "tool_result") body = truncate(body, cfg.toolResultHead, cfg.toolResultTail);
  else if (kind === "external_event") {
    kind = p.task_id ? "background" : "event";
    body = `${p.task_id || p.source}/${p.event || p.event_type}${p.group_key ? "#" + p.group_key : ""}\n${truncate(body, cfg.toolResultHead, cfg.toolResultTail)}`;
  } else body = truncate(body, 12000);
  return { kind, id: n.id, body };
}

function foldOld(rows, cfg) {
  const out = [];
  for (let i = 0; i < rows.length; i++) {
    const r = rows[i];
    if (cfg.collapseOldTools && (r.kind === "tool_call" || r.kind === "tool_result")) {
      let calls = 0, end = i;
      while (end < rows.length && ["tool_call", "tool_result"].includes(rows[end].kind)) {
        if (rows[end].kind === "tool_call") calls++;
        end++;
      }
      out.push({ kind: "tools", id: r.id, body: `${calls} tool calls through ${rows[end - 1].id}` });
      i = end - 1;
    } else if (cfg.collapseEvents && (r.kind === "event" || r.kind === "background")) {
      const key = r.body.split("\n", 1)[0];
      let count = 1;
      while (cfg.mergeRepeats && rows[i+1]?.kind === r.kind && rows[i+1].body.split("\n", 1)[0] === key) { count++; i++; }
      out.push({ ...r, body: truncate(r.body, 120) + (count > 1 ? ` ×${count}` : "") });
    } else out.push(r);
  }
  return out;
}

function keepTurns(turns, keepTokens) {
  let kept = 0, sum = 0;
  for (let i = turns.length - 1; i >= 0; i--) {
    if (kept > 0 && sum + turns[i].tokens > keepTokens) break;
    sum += turns[i].tokens;
    kept++;
  }
  return kept;
}

async function performCompaction(ext, opts = {}) {
  const cfg = await loadConfig(ext);
  const state = await context(ext, opts.head_message_id);
  if (state.openTools) return { compacted: false, pending_tools: true };
  const rebuild = opts.checkpoint_id != null;
  if (rebuild && opts.checkpoint_id !== state.checkpoint?.id) return { compacted: false, reason: "checkpoint changed" };
  const estimated = keepTurns(state.turns, opts.keep_recent_tokens ?? cfg.keepRecentTokens);
  const suggested = opts.emergency ? Math.min(estimated, Math.max(0, state.turns.length - 1)) : estimated;
  const keep = rebuild ? state.turns.length - 1 : integer(opts.keep_recent_turns, suggested, state.turns.length);
  const folded = state.turns.length - keep;
  if (folded <= 0 || (!rebuild && state.checkpoint && folded === 1)) return { compacted: false, reason: "no new complete turns to compact" };
  const stop = state.turns[folded]?.position ?? Infinity;
  const prior = records(state.checkpoint);
  await resolveEdits(ext, state.head, prior, await edits(ext, state.head));
  const chunks = [HEADER];
  let bytes = HEADER.length, omitted = 0, firstOmitted = null;
  const append = r => {
    if (!r) return;
    const entry = `[${r.kind} ${r.id}${r.pruned ? " pruned" : ""}]\n${quoted(r.body)}`;
    // UTF-8 uses at most three bytes per UTF-16 code unit; account for JSON escaping too.
    const size = 1 + JSON.stringify(entry).length * 3;
    if (bytes + size > SUMMARY_BYTES - 256) { omitted++; firstOmitted ??= r.id; return; }
    bytes += size;
    chunks.push(entry);
  };
  for (const r of foldOld(prior, cfg)) append(r);
  await walk(ext, state.head, null, row => {
    if (row.position >= stop) return false;
    if (row.kind !== "checkpoint") append(record(row, cfg));
  });
  if (omitted) chunks.push(`[omitted ${firstOmitted}]\n${omitted} records exceeded the summary budget. Originals are retained.`);
  const summary = chunks.join("\n");
  const cp = await ext.branch.writeCheckpoint({ head_message_id: state.head, keep_recent_turns: keep, summary });
  return { compacted: true, head_message_id: cp.head_message_id, keep_recent_turns: keep,
    compacted_turns: folded, tokens_before: state.turns.slice(0, folded).reduce((n,t) => n + t.tokens, 0),
    tokens_after: Math.ceil(summary.length / 4), summary_chars: summary.length };
}

module.exports = { loadConfig, integer, message, messageText, context, records, edits, performCompaction };
