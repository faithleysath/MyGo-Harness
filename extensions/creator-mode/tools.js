async function createDraft(opts = {}) {
  const res = await ext.mygo.request("/extensions/drafts", {
    method: "POST",
    body: {
      ext_id: opts.ext_id,
      scope: opts.scope || "local",
      from_ext_id: opts.from_ext_id,
      manifest: opts.manifest,
      files: opts.files,
    },
  });
  if (!res.ok) throw new Error(`createDraft failed (${res.status}): ${JSON.stringify(res.body)}`);
  return res.body;
}

async function writeFile(draftId, path, content) {
  if (!draftId || !path) throw new Error("draftId and path are required");
  const body = typeof content === "string" ? content : JSON.stringify(content, null, 2);
  const res = await ext.mygo.request(`/extensions/drafts/${encodeURIComponent(draftId)}/files/${path}`, {
    method: "PUT",
    body,
  });
  if (!res.ok) throw new Error(`writeFile failed (${res.status}): ${JSON.stringify(res.body)}`);
  return res.body;
}

async function deleteFile(draftId, path) {
  const res = await ext.mygo.request(`/extensions/drafts/${encodeURIComponent(draftId)}/files/${path}`, {
    method: "DELETE",
  });
  if (!res.ok) throw new Error(`deleteFile failed (${res.status}): ${JSON.stringify(res.body)}`);
  return res.body;
}

async function validate(draftId) {
  const res = await ext.mygo.request(`/extensions/drafts/${encodeURIComponent(draftId)}/validate`, {
    method: "POST",
  });
  if (!res.ok) throw new Error(`validate failed (${res.status}): ${JSON.stringify(res.body)}`);
  return res.body;
}

async function submit(draftId) {
  const res = await ext.mygo.request(`/extensions/drafts/${encodeURIComponent(draftId)}/submit`, {
    method: "POST",
  });
  if (!res.ok) throw new Error(`submit failed (${res.status}): ${JSON.stringify(res.body)}`);
  return res.body;
}

async function listDrafts() {
  const res = await ext.mygo.request("/extensions/drafts", { method: "GET" });
  if (!res.ok) throw new Error(`listDrafts failed (${res.status}): ${JSON.stringify(res.body)}`);
  return res.body;
}

module.exports = {
  createDraft,
  writeFile,
  deleteFile,
  validate,
  submit,
  listDrafts,
};
