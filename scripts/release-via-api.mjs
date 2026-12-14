#!/usr/bin/env node
// Create (or refresh) the annotated git tag and GitHub release for the current
// version using the REST API.
//
// Usage: node scripts/release-via-api.mjs [--dry-run] [--notes docs/73-...md]
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const args = process.argv.slice(2);
const DRY = args.includes("--dry-run");
const getArg = (name, fallback) => {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] ? args[i + 1] : fallback;
};
const OWNER = "zhangmingze1913";
const REPO = "mq-rust";
const API = `https://api.github.com/repos/${OWNER}/${REPO}`;

const git = (...a) => execFileSync("git", a).toString().trim();

function token() {
  const out = execFileSync("git", ["credential", "fill"], {
    input: "protocol=https\nhost=github.com\n\n",
  }).toString();
  const m = out.match(/^password=(.+)$/m);
  if (!m) throw new Error("no stored GitHub credential");
  return m[1].trim();
}

const TOKEN = token();
async function api(method, path, body) {
  const res = await fetch(API + path, {
    method,
    headers: {
      Authorization: `Bearer ${TOKEN}`,
      Accept: "application/vnd.github+json",
      "User-Agent": "mq-rust-release",
      "Content-Type": "application/json",
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`${method} ${path} -> ${res.status} ${text.slice(0, 300)}`);
  return text ? JSON.parse(text) : {};
}

const cargo = readFileSync("Cargo.toml", "utf8");
const version = cargo.match(/^version\s*=\s*"([^"]+)"/m)?.[1];
if (!version) throw new Error("cannot read version from Cargo.toml");
const tag = `v${version}`;
const head = git("rev-parse", "HEAD");
const notesPath = getArg("--notes", "docs/73-2.1.0-alpha.1-发布说明.md");
const notes = readFileSync(notesPath, "utf8");
const prerelease = /-(alpha|beta|rc)(\.|\b)/.test(version);

if (DRY) {
  console.log(JSON.stringify({ tag, head, prerelease, notes: notes.slice(0, 120) }, null, 2));
  process.exit(0);
}

let tagExists = false;
try {
  const existing = await api("GET", `/git/ref/tags/${tag}`);
  tagExists = true;
  const sha = existing.object?.sha;
  if (sha === head) {
    console.log(`tag ${tag} already points at HEAD (${head})`);
  } else {
    await api("DELETE", `/git/refs/tags/${tag}`);
    console.log(`moved tag ${tag}: deleted ref at ${sha}`);
    tagExists = false;
  }
} catch {
  // missing
}

if (!tagExists) {
  const tagObject = await api("POST", "/git/tags", {
    tag,
    message: `mq-rust ${version}`,
    object: head,
    type: "commit",
  });
  await api("POST", "/git/refs", { ref: `refs/tags/${tag}`, sha: tagObject.sha });
  console.log(`created tag ${tag} -> ${head}`);
}

let release;
try {
  release = await api("GET", `/releases/tags/${tag}`);
  const updated = await api("PATCH", `/releases/${release.id}`, {
    name: `mq-rust ${version}`,
    body: notes,
    prerelease,
    target_commitish: head,
  });
  console.log(`updated release ${tag}: ${updated.html_url}`);
} catch {
  release = await api("POST", "/releases", {
    tag_name: tag,
    target_commitish: head,
    name: `mq-rust ${version}`,
    body: notes,
    draft: false,
    prerelease,
  });
  console.log(`created release ${tag}: ${release.html_url}`);
}
console.log(`ok: release ${tag} at ${head}`);
