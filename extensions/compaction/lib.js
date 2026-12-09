const DEFAULTS = {
  thresholdRatio: 0.8,
  keepRecentTokens: 20000,
  toolArgs: 300,
  toolResultHead: 200,
  toolResultTail: 100,
  collapseOldTools: true,
  collapseEvents: true,
  mergeRepeats: true,
};

function posInt(val, fallback) {
  return typeof val === "number" && Number.isInteger(val) && val >= 0 ? val : fallback;
}

async function loadConfig(ext) {
  let kvCfg = null;
  try {
    kvCfg = await ext.kv.get("config");
  } catch {}
  const base = Object.assign({}, DEFAULTS, ext.config || {}, kvCfg && typeof kvCfg === "object" ? kvCfg : {});
  const ratio = typeof base.thresholdRatio === "number" && base.thresholdRatio > 0.1 && base.thresholdRatio <= 0.98
    ? base.thresholdRatio
    : DEFAULTS.thresholdRatio;
  return {
    thresholdRatio: ratio,
    keepRecentTokens: posInt(base.keepRecentTokens, DEFAULTS.keepRecentTokens),
    toolArgs: posInt(base.toolArgs, DEFAULTS.toolArgs),
    toolResultHead: posInt(base.toolResultHead, DEFAULTS.toolResultHead),
    toolResultTail: posInt(base.toolResultTail, DEFAULTS.toolResultTail),
    collapseOldTools: base.collapseOldTools !== false,
    collapseEvents: base.collapseEvents !== false,
    mergeRepeats: base.mergeRepeats !== false,
  };
}

function estimateChars(node) {
  if (!node) return 0;
  if (node.kind === "checkpoint") {
    return typeof node.payload?.summary === "string" ? node.payload.summary.length : 0;
  }
  const p = node.payload;
  if (!p) return 0;
  try {
    return JSON.stringify(p).length;
  } catch {
    return 0;
  }
}

function estimateTokens(node) {
  return Math.ceil(estimateChars(node) / 4);
}

function truncateHead(text, limit) {
  const s = String(text || "");
  if (limit === 0) return s.length > 0 ? `…(+${s.length})` : "";
  if (s.length <= limit) return s;
  return `${s.slice(0, limit)}…(+${s.length - limit})`;
}

function truncateHeadTail(text, head, tail) {
  const s = String(text || "");
  if (head === 0 && tail === 0) return s.length > 0 ? `…(+${s.length})` : "";
  if (s.length <= head + tail) return s;
  if (tail === 0) return `${s.slice(0, head)}…(+${s.length - head})`;
  const cut = s.length - head - tail;
  return `${s.slice(0, head)}…(+${cut})…${s.slice(s.length - tail)}`;
}

function formatContentBlocks(content) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  const parts = [];
  for (const blk of content) {
    if (!blk || typeof blk !== "object") continue;
    const t = blk.type;
    if (t === "text" || t === "input_text" || t === "output_text" || t === "refusal") {
      const txt = typeof blk.text === "string" ? blk.text : typeof blk.refusal === "string" ? blk.refusal : "";
      if (txt) parts.push(txt);
    } else if (t === "image" || t === "audio" || t === "video") {
      const mime = typeof blk.mime_type === "string" ? blk.mime_type : "";
      const fmt = mime.includes("/") ? mime.split("/")[1] : t;
      const aid = blk.attachment_id || "";
      parts.push(`[${t} ${fmt}${aid ? " " + aid : ""}]`);
    }
  }
  return parts.join("\n");
}

function escapeLineMarkers(text) {
  return String(text || "")
    .split("\n")
    .map((line) => {
      if (/^(\[(user|assistant|background|event)\b|\* |→|\(collapsed )/.test(line)) {
        return "\\" + line;
      }
      return line;
    })
    .join("\n");
}

function buildPruneMap(customNodes) {
  // Replays branch-scoped immutable custom nodes in order: latest entry per target_item_id wins;
  // text === null means reverted.
  const map = new Map();
  for (const cn of customNodes || []) {
    const p = cn.payload || {};
    if (p.custom_type !== "compaction-prune") continue;
    const d = p.data || {};
    if (d.op === "revert_all") {
      map.clear();
    } else if (typeof d.target_item_id === "string") {
      if (d.text === null || d.text === undefined) {
        map.delete(d.target_item_id);
      } else {
        map.set(d.target_item_id, String(d.text));
      }
    } else if (Array.isArray(d.edits)) {
      for (const e of d.edits) {
        if (!e || typeof e.target_item_id !== "string") continue;
        if (e.text === null || e.text === undefined) map.delete(e.target_item_id);
        else map.set(e.target_item_id, String(e.text));
      }
    }
  }
  return map;
}

function renderSummary(nodesToCompact, prevRoundCutoffIdx, cfg, pruneMap) {
  const header =
    "Format: entries start with [user itm_...] / [assistant itm_...] / * tool itm_... / → itm_...; " +
    "a leading backslash marks literal text; '(collapsed N tool calls ...)' folds older tool runs; " +
    "'[background]' / '[event]' are folded structured events. Use cluster.node(target).ext.compaction.recall({ ids }) to read full text or return [{ type:'image', attachment_id }] to inspect media.";

  const blocks = [header];
  let toolRun = [];
  let bgNotices = [];

  const flushToolRun = () => {
    if (toolRun.length === 0) return;
    const firstId = toolRun[0].item_id || "";
    const lastId = toolRun[toolRun.length - 1].item_id || "";
    const callCount = toolRun.filter((x) => x.item_kind === "function_call").length || toolRun.length;
    blocks.push(`(collapsed ${callCount} tool calls ${firstId}..${lastId})`);
    for (const notice of bgNotices) blocks.push(notice);
    toolRun = [];
    bgNotices = [];
  };

  let i = 0;
  while (i < nodesToCompact.length) {
    const n = nodesToCompact[i];
    const isOldRound = i < prevRoundCutoffIdx;

    if (n.kind !== "message_item" && n.kind !== "context_snapshot") {
      i += 1;
      continue;
    }
    if (n.kind === "context_snapshot") {
      flushToolRun();
      const title = n.payload?.title ? ` ${n.payload.title}` : "";
      const txt = formatContentBlocks(n.payload?.content);
      blocks.push(`[snapshot ${n.commit_id}${title}]\n${escapeLineMarkers(truncateHead(txt, 600))}`);
      i += 1;
      continue;
    }

    const ik = n.item_kind;
    const iid = n.item_id || n.commit_id;
    const payload = n.payload || {};

    if (ik === "reasoning") {
      i += 1;
      continue;
    }

    if (ik === "function_call" || ik === "function_call_output") {
      if (isOldRound && cfg.collapseOldTools) {
        toolRun.push(n);
        if (ik === "function_call_output" && n.codemode_call_item_id) {
          const outText = formatContentBlocks(payload.output).slice(0, 120).replace(/\s+/g, " ");
          bgNotices.push(`[background] started (${n.codemode_call_item_id}): ${outText}`);
        }
        i += 1;
        continue;
      }
      flushToolRun();
      if (ik === "function_call") {
        const name = payload.name || "tool";
        const argsStr = typeof payload.arguments === "string"
          ? payload.arguments
          : JSON.stringify(payload.arguments || {});
        blocks.push(`* ${name} ${iid} ${truncateHead(argsStr, cfg.toolArgs)}`);
      } else {
        const outStr = formatContentBlocks(payload.output);
        blocks.push(`→ ${iid} ${truncateHeadTail(outStr, cfg.toolResultHead, cfg.toolResultTail)}`);
      }
      i += 1;
      continue;
    }

    flushToolRun();

    // Structured background task events: zero regex!
    if (ik === "codemode_event") {
      if (isOldRound && cfg.collapseEvents) {
        const taskId = payload.task_id || "";
        const evKind = payload.event || "event";
        let count = 1;
        if (cfg.mergeRepeats && evKind === "message") {
          while (
            i + 1 < nodesToCompact.length &&
            i + 1 < prevRoundCutoffIdx &&
            nodesToCompact[i + 1].item_kind === "codemode_event" &&
            (nodesToCompact[i + 1].payload?.task_id || "") === taskId &&
            (nodesToCompact[i + 1].payload?.event || "") === "message"
          ) {
            count += 1;
            i += 1;
          }
        }
        const suffix = count > 1 ? ` ×${count}` : "";
        const snippet = formatContentBlocks(payload.content).slice(0, 100).replace(/\s+/g, " ");
        blocks.push(`[background] ${taskId} ${evKind}${suffix}: ${snippet}`);
      } else {
        const taskId = payload.task_id || "";
        const evKind = payload.event || "event";
        const body = truncateHeadTail(formatContentBlocks(payload.content), cfg.toolResultHead, cfg.toolResultTail);
        blocks.push(`[background] ${iid} (${taskId} ${evKind})\n${escapeLineMarkers(body)}`);
      }
      i += 1;
      continue;
    }

    // Structured external events: zero regex!
    if (ik === "external_event") {
      const src = payload.source || "external";
      const evType = payload.event_type || "event";
      const gkey = payload.group_key || "";
      if (isOldRound && cfg.collapseEvents) {
        let count = 1;
        if (cfg.mergeRepeats) {
          while (
            i + 1 < nodesToCompact.length &&
            i + 1 < prevRoundCutoffIdx &&
            nodesToCompact[i + 1].item_kind === "external_event" &&
            (nodesToCompact[i + 1].payload?.source || "external") === src &&
            (nodesToCompact[i + 1].payload?.event_type || "event") === evType &&
            (nodesToCompact[i + 1].payload?.group_key || "") === gkey
          ) {
            count += 1;
            i += 1;
          }
        }
        const suffix = count > 1 ? ` ×${count}` : "";
        const snippet = formatContentBlocks(payload.content).slice(0, 120).replace(/\s+/g, " ");
        blocks.push(`[event] ${src}/${evType}${gkey ? "#" + gkey : ""}${suffix}: ${snippet}`);
      } else {
        const body = truncateHeadTail(formatContentBlocks(payload.content), cfg.toolResultHead, cfg.toolResultTail);
        blocks.push(`[event] ${iid} (${src}/${evType})\n${escapeLineMarkers(body)}`);
      }
      i += 1;
      continue;
    }

    if (ik === "user_message" || ik === "assistant_message") {
      const role = ik === "user_message" ? "user" : "assistant";
      const pruned = pruneMap.get(iid);
      if (pruned !== undefined) {
        blocks.push(`[${role} ${iid} pruned]\n${escapeLineMarkers(pruned)}`);
      } else {
        const body = formatContentBlocks(payload.content);
        blocks.push(`[${role} ${iid}]\n${escapeLineMarkers(body)}`);
      }
      i += 1;
      continue;
    }

    i += 1;
  }

  flushToolRun();
  blocks.push("---\nRecall any item_id with cluster.node(target).ext.compaction.recall({ ids: ['itm_...'] }).");
  return blocks.join("\n\n");
}

function chooseCutPoint(rawNodes, keepRecentTokens, minNodesToCompact) {
  // Find safe turn/user boundary keeping ~keepRecentTokens at the tail.
  // Never cut inside an unclosed tool call sequence.
  const msgNodes = rawNodes.filter((n) => n.kind === "message_item" || n.kind === "context_snapshot");
  if (msgNodes.length <= minNodesToCompact) return null;

  let tailTokens = 0;
  let cutIdx = msgNodes.length;
  for (let i = msgNodes.length - 1; i >= 0; i--) {
    const n = msgNodes[i];
    const t = estimateTokens(n);
    if (tailTokens + t > keepRecentTokens && i < msgNodes.length - 1) {
      break;
    }
    tailTokens += t;
    cutIdx = i;
  }

  // Snap cutIdx forward/backward to a clean user_message or context_snapshot boundary so we never split a tool step.
  while (cutIdx < msgNodes.length && msgNodes[cutIdx].item_kind !== "user_message") {
    cutIdx += 1;
  }
  if (cutIdx <= 0) {
    // Fallback: keep only the last turn if even one turn exceeds keepRecentTokens
    for (let i = msgNodes.length - 1; i >= 1; i--) {
      if (msgNodes[i].item_kind === "user_message") {
        cutIdx = i;
        break;
      }
    }
  }
  if (cutIdx <= 0 || cutIdx >= msgNodes.length) {
    // Can still compact everything except the final node if forced (overflow)
    if (minNodesToCompact === 1 && msgNodes.length >= 2) {
      cutIdx = msgNodes.length - 1;
    } else {
      return null;
    }
  }
  return {
    msgNodes,
    cutIdx,
    keptFromCommitId: msgNodes[cutIdx].commit_id,
    nodesToCompact: msgNodes.slice(0, cutIdx),
  };
}

async function performCompaction(ext, opts) {
  const cfg = await loadConfig(ext);
  const keepTokens = opts && typeof opts.keepRecentTokens === "number"
    ? Math.max(0, Math.floor(opts.keepRecentTokens))
    : cfg.keepRecentTokens;
  const forceBoundaryCommitId = opts && typeof opts.forceKeptFromCommitId === "string"
    ? opts.forceKeptFromCommitId
    : null;
  const minCompact = opts && opts.emergency ? 1 : 2;

  const rawNodes = await ext.branch.readCommits({ include_covered: true });
  const customNodes = await ext.branch.readCustomCommits("compaction-prune");
  const pruneMap = buildPruneMap(customNodes);

  // Locate previous checkpoint boundary (if any) so older rounds fold tool calls
  let prevKeptCommitId = null;
  for (let i = rawNodes.length - 1; i >= 0; i--) {
    if (rawNodes[i].kind === "checkpoint") {
      prevKeptCommitId = rawNodes[i].payload?.kept_from_commit_id || null;
      break;
    }
  }

  const msgNodes = rawNodes.filter((n) => n.kind === "message_item" || n.kind === "context_snapshot");
  let cutIdx = -1;
  let keptFromCommitId = null;
  let nodesToCompact = [];

  if (forceBoundaryCommitId) {
    const idx = msgNodes.findIndex((n) => n.commit_id === forceBoundaryCommitId);
    if (idx <= 0) {
      return { compacted: false, reason: "no compacted prefix to rebuild" };
    }
    cutIdx = idx;
    keptFromCommitId = forceBoundaryCommitId;
    nodesToCompact = msgNodes.slice(0, cutIdx);
  } else {
    const choice = chooseCutPoint(rawNodes, keepTokens, minCompact);
    if (!choice) {
      return { compacted: false, reason: "history too short to compact" };
    }
    cutIdx = choice.cutIdx;
    keptFromCommitId = choice.keptFromCommitId;
    nodesToCompact = choice.nodesToCompact;
  }

  // Cutoff between previous round(s) and newly compacted round
  let prevRoundCutoffIdx = 0;
  if (prevKeptCommitId) {
    const prevIdx = nodesToCompact.findIndex((n) => n.commit_id === prevKeptCommitId);
    if (prevIdx > 0) prevRoundCutoffIdx = prevIdx;
    else if (forceBoundaryCommitId) prevRoundCutoffIdx = nodesToCompact.length;
  }

  const tokensBefore = nodesToCompact.reduce((s, n) => s + estimateTokens(n), 0);
  const summary = renderSummary(nodesToCompact, prevRoundCutoffIdx, cfg, pruneMap);
  const tokensAfter = Math.ceil(summary.length / 4);

  const cp = await ext.branch.writeCheckpoint({
    summary,
    kept_from_commit_id: keptFromCommitId,
    tokens_before: tokensBefore,
    metadata: {
      ext_id: "compaction",
      compacted_commits: nodesToCompact.length,
      tokens_after: tokensAfter,
      pruned_entries: pruneMap.size,
      reason: opts?.reason || "manual",
    },
  });

  return {
    compacted: true,
    checkpoint_commit_id: cp.id,
    kept_from_commit_id: keptFromCommitId,
    compacted_commits: nodesToCompact.length,
    tokens_before: tokensBefore,
    tokens_after: tokensAfter,
    summary_chars: summary.length,
  };
}

module.exports = {
  DEFAULTS,
  loadConfig,
  estimateTokens,
  formatContentBlocks,
  buildPruneMap,
  performCompaction,
};
