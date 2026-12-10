function withReview(summary) {
  if (summary.trust_status !== "pending_approval") return summary;
  return {
    ...summary,
    review: { content_hash: summary.content_hash, permissions: summary.requested_permissions },
  };
}

async function createExtension(opts = {}) {
  const res = await ext.mygo.request("/extensions", {
    method: "POST",
    body: {
      manifest: opts.manifest,
      files: opts.files || {},
      scope: opts.scope || "local",
      enabled: false,
      auto_attach: Boolean(opts.auto_attach),
      config: opts.config || {},
    },
  });
  if (!res.ok) throw new Error(`createExtension failed (${res.status}): ${JSON.stringify(res.body)}`);
  return withReview(res.body);
}

async function getFiles(extId) {
  if (!extId) throw new Error("extId is required");
  const res = await ext.mygo.request(`/extensions/${encodeURIComponent(extId)}/files`, {
    method: "GET",
  });
  if (!res.ok) throw new Error(`getFiles failed (${res.status}): ${JSON.stringify(res.body)}`);
  return res.body;
}

async function saveFiles(extId, opts = {}) {
  if (!extId) throw new Error("extId is required");
  const body = { files: opts.files || {} };
  if (opts.manifest) body.manifest = opts.manifest;
  const res = await ext.mygo.request(`/extensions/${encodeURIComponent(extId)}/files`, {
    method: "PUT",
    body,
  });
  if (!res.ok) throw new Error(`saveFiles failed (${res.status}): ${JSON.stringify(res.body)}`);
  return withReview(res.body);
}

async function listExtensions() {
  const res = await ext.mygo.request("/extensions", { method: "GET" });
  if (!res.ok) throw new Error(`listExtensions failed (${res.status}): ${JSON.stringify(res.body)}`);
  return res.body;
}

module.exports = {
  createExtension,
  getFiles,
  saveFiles,
  listExtensions,
};
