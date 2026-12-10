const { refresh_node } = require("./nodes.js");

async function fetchPr(owner, repo, number, opts = {}) {
  return refresh_node({
    kind: "pr",
    node: { props: { owner, repo, number, api_base: opts.api_base } },
  });
}

async function fetchIssue(owner, repo, number, opts = {}) {
  return refresh_node({
    kind: "issue",
    node: { props: { owner, repo, number, api_base: opts.api_base } },
  });
}

module.exports = { fetchPr, fetchIssue };
