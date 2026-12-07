const { loadConfig, formatContentBlocks, buildPruneMap, performCompaction } = require("./lib.js");

async function compact(opts = {}) {
  return performCompaction(ext, {
    keepRecentTokens: opts.keep_recent_tokens ?? opts.keepRecentTokens,
    emergency: Boolean(opts.force),
    reason: "manual",
  });
}

async function recall(opts = {}) {
  const params = {};
  if (Array.isArray(opts.ids) && opts.ids.length > 0) params.ids = opts.ids;
  if (typeof opts.query === "string" && opts.query.trim()) params.q = opts.query.trim();
  if (Array.isArray(opts.kinds) && opts.kinds.length > 0) params.kinds = opts.kinds;
  if (typeof opts.limit === "number" && opts.limit > 0) params.limit = Math.min(opts.limit, 100);
  if (opts.all_branches) params.all_branches = true;

  const items = await ext.branch.readHistory(params);
  const maxChars = typeof opts.max_chars === "number" ? Math.min(opts.max_chars, 60000) : 60000;
  let usedChars = 0;
  const out = [];
  for (const it of items) {
    const text = it.kind === "function_call"
      ? `${it.payload?.name || "tool"}(${it.payload?.arguments || ""})`
      : it.kind === "function_call_output"
        ? formatContentBlocks(it.payload?.output)
        : formatContentBlocks(it.payload?.content);
    const sliceOffset = typeof opts.offset === "number" && opts.offset > 0 ? opts.offset : 0;
    const remain = Math.max(0, maxChars - usedChars);
    const sliced = text.slice(sliceOffset, sliceOffset + remain);
    usedChars += sliced.length;
    out.push({
      id: it.id,
      kind: it.kind,
      created_at: it.created_at,
      text: sliced,
      total_chars: text.length,
      truncated: sliceOffset + sliced.length < text.length,
      next_offset: sliceOffset + sliced.length < text.length ? sliceOffset + sliced.length : null,
      attachments: it.attachments || [],
    });
    if (usedChars >= maxChars) break;
  }
  return { count: out.length, items: out };
}

async function prune(opts = {}) {
  const op = opts.op || "list";
  const rawNodes = await ext.branch.readCommits({ include_covered: true });
  const customNodes = await ext.branch.readCustomCommits("compaction-prune");
  const pruneMap = buildPruneMap(customNodes);

  // Determine currently compacted prefix boundary
  let activeCp = null;
  for (let i = rawNodes.length - 1; i >= 0; i--) {
    if (rawNodes[i].kind === "checkpoint") {
      activeCp = rawNodes[i];
      break;
    }
  }
  const keptFrom = activeCp?.payload?.kept_from_commit_id || null;
  const msgNodes = rawNodes.filter((n) => n.kind === "message_item");
  const cutIdx = keptFrom ? msgNodes.findIndex((n) => n.commit_id === keptFrom) : -1;
  const compactedByItem = new Map();
  if (cutIdx > 0) {
    for (let i = 0; i < cutIdx; i++) {
      if (msgNodes[i].item_id) compactedByItem.set(msgNodes[i].item_id, msgNodes[i]);
    }
  }

  if (op === "list") {
    if (Array.isArray(opts.ids) && opts.ids.length > 0) {
      return {
        entries: opts.ids.map((id) => {
          const n = compactedByItem.get(id);
          if (!n) return { item_id: id, status: "not_in_compacted_prefix" };
          const body = formatContentBlocks(n.payload?.content);
          return {
            item_id: id,
            kind: n.item_kind,
            chars: body.length,
            first_line: body.split("\n")[0].slice(0, 120),
            pruned: pruneMap.has(id),
            pruned_chars: pruneMap.has(id) ? pruneMap.get(id).length : null,
          };
        }),
      };
    }
    const pending = [];
    for (const [id, text] of pruneMap.entries()) {
      pending.push({ item_id: id, chars: text.length, preview: text.slice(0, 120) });
    }
    return { active_checkpoint: activeCp?.commit_id || null, kept_from_commit_id: keptFrom, overrides: pending };
  }

  if (op === "apply") {
    const editsInput = Array.isArray(opts.edits)
      ? opts.edits
      : typeof opts.id === "string"
        ? [{ id: opts.id, text: opts.text }]
        : [];
    const accepted = [];
    const skipped = [];
    for (const e of editsInput) {
      const id = e.id || e.target_item_id;
      if (typeof id !== "string" || typeof e.text !== "string") {
        skipped.push({ id, reason: "invalid_entry" });
        continue;
      }
      const n = compactedByItem.get(id);
      if (!n) {
        skipped.push({ id, reason: "in_active_tail_or_unknown" });
        continue;
      }
      if (n.item_kind !== "user_message" && n.item_kind !== "assistant_message") {
        skipped.push({ id, reason: `kind_${n.item_kind}_not_prunable` });
        continue;
      }
      accepted.push({ target_item_id: id, text: e.text });
    }
    if (accepted.length > 0) {
      await ext.branch.writeCustom({
        custom_type: "compaction-prune",
        data: { edits: accepted },
      });
    }
    return { applied: accepted.length, skipped };
  }

  if (op === "revert") {
    if (typeof opts.id === "string") {
      await ext.branch.writeCustom({
        custom_type: "compaction-prune",
        data: { target_item_id: opts.id, text: null },
      });
      return { reverted: opts.id };
    }
    await ext.branch.writeCustom({
      custom_type: "compaction-prune",
      data: { op: "revert_all" },
    });
    return { reverted: "all" };
  }

  if (op === "commit") {
    if (!keptFrom) {
      return { armed: false, reason: "no active checkpoint yet; run compact() first" };
    }
    // Arm deferred commit so before_settle writes the updated checkpoint without touching the live tail!
    await ext.scratch.set("prune_commit_armed", { kept_from_commit_id: keptFrom, armed_at: Date.now() });
    return { armed: true, kept_from_commit_id: keptFrom, note: "Will commit cleanly at turn settle without invalidating current tail." };
  }

  throw new Error(`unknown prune op: ${op}`);
}

async function config(patch) {
  if (patch && typeof patch === "object") {
    const cur = await loadConfig(ext);
    const next = Object.assign({}, cur, patch);
    await ext.kv.set("config", next);
    return next;
  }
  return loadConfig(ext);
}

module.exports = {
  compact,
  recall,
  prune,
  config,
};
