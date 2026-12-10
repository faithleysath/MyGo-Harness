const { loadConfig, performCompaction } = require("./lib.js");

async function flushDeferred(settling) {
  const request = await ext.scratch.get("deferred_compaction");
  if (!request) return null;
  if (request.checkpoint_id && !settling) return { armed: true };
  const result = await performCompaction(ext, request);
  if (!result.pending_tools) await ext.scratch.delete("deferred_compaction");
  return result;
}

async function before_step(ctx) {
  const deferred = await flushDeferred(false);
  if (deferred) return deferred;
  const cfg = await loadConfig(ext);
  const pressure = ctx.context_pressure || {};
  if (!pressure.context_window_tokens) return {};
  const tokens = Math.max(pressure.last_input_tokens || 0, pressure.estimated_tokens || 0);
  if (tokens < pressure.context_window_tokens * cfg.thresholdRatio) return {};
  return performCompaction(ext, { keep_recent_tokens: cfg.keepRecentTokens });
}

async function on_context_overflow() {
  const cfg = await loadConfig(ext);
  const result = await performCompaction(ext, { keep_recent_tokens: Math.floor(cfg.keepRecentTokens / 2), emergency: true });
  return { retry: result.compacted, head_message_id: result.head_message_id };
}

async function before_settle() {
  return await flushDeferred(true) || {};
}

module.exports = { before_step, on_context_overflow, before_settle };
