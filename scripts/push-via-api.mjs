#!/usr/bin/env node
// Push local commits to GitHub through the REST API when github.com:443 is
// unreachable but api.github.com works (this host's DNS/route is unstable).
//
// It mirrors commits one by one: create blobs, build a tree on top of the
// parent tree, create the commit with the original author/committer/dates, then
// fast-forward refs/heads/<branch>. If GitHub produces the same commit SHAs the
// local and remote histories stay identical.
//
// Usage: node scripts/push-via-api.mjs [--branch main] [--dry-run]
//
// Token: taken from Git Credential Manager (`git credential fill`), which now
// stores the OAuth credential for github.com.
import { execFileSync } from "node:child_process";

const args = process.argv.slice(2);
const getArg = (name, fallback) => {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] ? args[i + 1] : fallback;
};
const BRANCH = getArg("--branch", "main");
const DRY = args.includes("--dry-run");
const OWNER = "zhangmingze1913";
const REPO = "mq-rust";
const API = `https://api.github.com/repos/${OWNER}/${REPO}`;

const git = (...a) => execFileSync("git", a, { maxBuffer: 64 * 1024 * 1024 }).toString().trim();
const gitBuf = (...a) => execFileSync("git", a, { maxBuffer: 256 * 1024 * 1024 });

function token() {
  const out = execFileSync("git", ["credential", "fill"], {
    input: "protocol=https\nhost=github.com\n\n",
  }).toString();
  const m = out.match(/^password=(.+)$/m);
  if (!m) throw new Error("no stored GitHub credential (run git push once interactively)");
  return m[1].trim();
}

async function api(method, path, body) {
  const res = await fetch(API + path, {
    method,
    headers: {
      Authorization: `Bearer ${TOKEN}`,
      Accept: "application/vnd.github+json",
      "User-Agent": "mq-rust-pusher",
      "Content-Type": "application/json",
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`${method} ${path} -> ${res.status} ${text.slice(0, 300)}`);
  return JSON.parse(text);
}

// path -> { mode, sha } for every blob in a tree.
function treeOf(rev) {
  const out = new Map();
  const lines = git("ls-tree", "-r", "-z", rev).split("\0");
  for (const line of lines) {
    if (!line) continue;
    const m = line.match(/^(\d+) (\w+) ([0-9a-f]+)\t(.*)$/s);
    if (!m) continue;
    out.set(m[4], { mode: m[1], sha: m[3] });
  }
  return out;
}

function commitMeta(sha) {
  const f = (fmt) => git("log", "-1", `--format=${fmt}`, sha);
  // The commit object message must be byte-identical or the rebuilt SHA changes;
  // `git cat-file commit` gives it verbatim (including the trailing newline).
  const raw = execFileSync("git", ["cat-file", "commit", sha], {
    maxBuffer: 16 * 1024 * 1024,
  }).toString();
  const split = raw.indexOf("\n\n");
  const message = split >= 0 ? raw.slice(split + 2) : "";
  return {
    message,
    author: { name: f("%an"), email: f("%ae"), date: f("%aI") },
    committer: { name: f("%cn"), email: f("%ce"), date: f("%cI") },
  };
}

const TOKEN = token();

const ref = await api("GET", `/git/ref/heads/${BRANCH}`);
let parent = ref.object.sha;
const head = git("rev-parse", "HEAD");
if (parent === head) {
  console.log(`already up to date (${head})`);
  process.exit(0);
}
const commits = git("rev-list", "--reverse", `${parent}..HEAD`).split("\n").filter(Boolean);
console.log(`remote ${parent.slice(0, 10)} -> local ${head.slice(0, 10)}: ${commits.length} commit(s)`);

for (const sha of commits) {
  const meta = commitMeta(sha);
  const parentRev = git("rev-parse", `${sha}^`);
  const current = treeOf(parentRev);
  const target = treeOf(sha);
  const entries = [];
  for (const [path, info] of target) {
    const old = current.get(path);
    if (old && old.sha === info.sha && old.mode === info.mode) continue;
    const blob = gitBuf("cat-file", "blob", info.sha);
    const created = await api("POST", "/git/blobs", {
      content: blob.toString("base64"),
      encoding: "base64",
    });
    entries.push({ path, mode: info.mode, type: "blob", sha: created.sha });
  }
  for (const path of current.keys()) {
    if (!target.has(path)) entries.push({ path, mode: "100644", type: "blob", sha: null });
  }
  if (entries.length === 0) throw new Error(`commit ${sha} has no tree changes?`);
  if (DRY) {
    console.log(`[dry-run] ${sha.slice(0, 10)} ${entries.length} entry(ies): ${meta.message.split("\n")[0]}`);
    continue;
  }
  const tree = await api("POST", "/git/trees", {
    base_tree: git("rev-parse", `${parentRev}^{tree}`),
    tree: entries,
  });
  if (process.env.DEBUG) {
    console.log(`  base_tree=${git("rev-parse", `${parentRev}^{tree}`)} local_tree=${git("rev-parse", `${sha}^{tree}`)} api_tree=${tree.sha}`);
    for (const e of entries) console.log(`  entry ${e.sha ? "blob" : "delete"} ${e.mode} ${e.path}`);
  }
  const created = await api("POST", "/git/commits", {
    message: meta.message,
    tree: tree.sha,
    parents: [parent],
    author: meta.author,
    committer: meta.committer,
  });
  if (created.sha !== sha) {
    // A different SHA means the tree/message we rebuilt is not byte-identical to
    // the local commit; refuse to move the branch so history cannot diverge.
    throw new Error(
      `rebuilt commit ${created.sha} != local ${sha}; aborting before ref update`,
    );
  }
  await api("PATCH", `/git/refs/heads/${BRANCH}`, { sha: created.sha, force: false });
  console.log(`mirrored ${created.sha.slice(0, 10)} ${meta.message.split("\n")[0]}`);
  parent = created.sha;
}

git("update-ref", `refs/remotes/origin/${BRANCH}`, parent);
if (parent === head) console.log(`ok: remote ${BRANCH} == local HEAD (${head})`);
else console.log(`warning: remote ${parent} != local ${head}; run a normal push later to reconcile`);
