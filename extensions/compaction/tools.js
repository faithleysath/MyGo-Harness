const { loadConfig, integer, message, messageText, records, edits, performCompaction } = require("./lib.js");

async function compact(opts = {}) {
  const request = { keep_recent_turns: opts.keep_recent_turns, keep_recent_tokens: opts.keep_recent_tokens, emergency: !!opts.force };
  const result = await performCompaction(ext, request);
  if (result.pending_tools) {
    await ext.scratch.set("deferred_compaction", request);
    return { compacted: false, deferred: true, reason: "waiting for tool results" };
  }
  return result;
}

async function recall(opts = {}) {
  const page = await ext.branch.readHistory({ ids: opts.ids, q: opts.query, kinds: opts.kinds, limit: opts.limit,
    cursor: opts.cursor, head_message_id: opts.head_message_id, all_branches: !!opts.all_branches });
  const offset = integer(opts.offset, 0, Number.MAX_SAFE_INTEGER);
  const max = integer(opts.max_chars, 60000, 60000);
  let remaining = max;
  const items = page.messages.map(row => {
    const n = message(row), text = messageText(n), slice = text.slice(offset, offset + remaining);
    remaining -= slice.length;
    const parts = (row.parts || []).map(ref => {
      const part = (n.payload?.output || n.payload?.content)?.[Number(ref.source.slot)];
      return { ...ref, type: part?.type || "file" };
    });
    return { id: row.id, source_message_id: n.id, kind: n.kind, created_at: row.created_at,
      text: slice, total_chars: text.length, next_offset: offset + slice.length < text.length ? offset + slice.length : null,
      omitted: row.omitted, truncated: !!row.omitted || slice.length + offset < text.length, parts };
  });
  return { head_message_id: page.head_message_id, next_cursor: page.next_cursor, count: items.length, items };
}

async function prune(opts = {}) {
  const first = await ext.branch.readMessages({ limit: 1 });
  const head = first.head_message_id;
  const checkpoint = first.messages[0]?.kind === "checkpoint" ? first.messages[0] : null;
  const byId = new Map(records(checkpoint).filter(r => r.kind === "user" || r.kind === "assistant").map(r => [r.id, r]));
  const op = opts.op || "list";
  if (op === "list") {
    const overrides = await edits(ext, head);
    const entries = (opts.ids || [...byId.keys()]).flatMap(id => {
      const r = byId.get(id);
      if (!r) return [{ id, status: "not_in_compacted_prefix" }];
      const changed = overrides.byId.get(id);
      const pruned = typeof changed === "string" || (changed === undefined && !overrides.restoreAll && !!r.pruned);
      if (!opts.ids && !pruned) return [];
      return [{ id, kind: r.kind, chars: r.body.length, first_line: r.body.split("\n", 1)[0].slice(0, 120),
        pruned, pruned_chars: pruned ? (changed ?? r.body).length : null }];
    });
    return { active_checkpoint: checkpoint?.id || null, entries };
  }
  if (op === "apply" || op === "revert") {
    const accepted = [], skipped = [];
    const input = op === "apply" ? opts.edits || [{ id: opts.id, text: opts.text }] : (opts.id ? [{ id: opts.id, text: null }] : []);
    for (const e of input) {
      if (!byId.has(e?.id) || (op === "apply" && typeof e.text !== "string")) {
        skipped.push({ id: e?.id, reason: "expected a compacted user or assistant message" });
      } else accepted.push({ id: e.id, text: e.text });
    }
    const all = op === "revert" && !opts.id;
    if (accepted.length || all) await ext.branch.writeCustom({ head_message_id: head, custom_type: "compaction-prune",
      data: all ? { op: "revert_all" } : { edits: accepted } });
    return op === "apply" ? { applied: accepted.length, skipped } : { reverted: all ? "all" : accepted[0]?.id ?? null, skipped };
  }
  if (op === "commit") {
    if (!checkpoint) return { armed: false, reason: "no active checkpoint" };
    await ext.scratch.set("deferred_compaction", { checkpoint_id: checkpoint.id });
    return { armed: true, checkpoint_id: checkpoint.id };
  }
  throw new Error(`unknown prune op: ${op}`);
}

async function config(patch) {
  const current = await loadConfig(ext);
  if (!patch || typeof patch !== "object") return current;
  const next = Object.assign({}, current, patch);
  await ext.kv.set("config", next);
  return next;
}

module.exports = { compact, recall, prune, config };
