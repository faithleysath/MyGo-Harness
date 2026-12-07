const { loadConfig, performCompaction } = require("./lib.js");

async function before_step(ctx) {
  const cfg = await loadConfig(ext);
  const pressure = ctx.context_pressure || {};
  const windowTokens = pressure.context_window_tokens;
  if (!windowTokens || windowTokens <= 0) return {};

  const currentTokens = Math.max(
    Number(pressure.last_input_tokens || 0),
    Number(pressure.estimated_tokens || 0)
  );
  if (currentTokens < Math.floor(windowTokens * cfg.thresholdRatio)) {
    return {};
  }
  const res = await performCompaction(ext, {
    keepRecentTokens: cfg.keepRecentTokens,
    reason: "threshold",
  });
  return { compacted: res.compacted, checkpoint_commit_id: res.checkpoint_commit_id || null };
}

async function on_context_overflow(ctx) {
  const cfg = await loadConfig(ext);
  const keep = Math.max(2000, Math.floor(cfg.keepRecentTokens / 2));
  const res = await performCompaction(ext, {
    keepRecentTokens: keep,
    emergency: true,
    reason: "overflow",
  });
  if (res.compacted) {
    return { retry: true, checkpoint_commit_id: res.checkpoint_commit_id };
  }
  return { retry: false };
}

async function before_settle(ctx) {
  const armed = await ext.scratch.get("prune_commit_armed");
  if (!armed || !armed.kept_from_commit_id) return {};
  await ext.scratch.delete("prune_commit_armed");
  const res = await performCompaction(ext, {
    forceKeptFromCommitId: armed.kept_from_commit_id,
    reason: "prune_commit",
  });
  return { committed: res.compacted, checkpoint_commit_id: res.checkpoint_commit_id || null };
}

module.exports = {
  before_step,
  on_context_overflow,
  before_settle,
};
