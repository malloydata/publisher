// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { alwaysRerunAt, verifiedCarry } from "./carry.mjs";

const env = { ...process.env, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@t", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@t" };
const member = (body: string) => ({ body, authorAssociation: "MEMBER", author: { login: "m" } });
const outsider = (body: string) => ({ body, authorAssociation: "NONE", author: { login: "x" } });
const OFF = {};
const ALWAYS_PASS = "drift=pass,typecheck=pass,lint=pass";

/** origin: release/0.29 gains `gained`; the PR edits a.txt, reviewed at `from`, rebased to `head`. */
function repo(gained: string) {
  const origin = mkdtempSync(join(tmpdir(), "verified-carry-origin-"));
  const sh = (dir: string, args: string[]) => {
    const r = spawnSync("git", ["-C", dir, ...args], { encoding: "utf8", env });
    if (r.status !== 0) throw new Error(r.stderr);
    return r.stdout.trim();
  };
  const put = (f: string, text: string) => {
    mkdirSync(dirname(join(origin, f)), { recursive: true });
    writeFileSync(join(origin, f), text);
  };
  sh(origin, ["init", "-q", "-b", "release/0.29"]);
  sh(origin, ["config", "uploadpack.allowAnySHA1InWant", "true"]);
  put("a.txt", "one\n");
  sh(origin, ["add", "."]);
  sh(origin, ["commit", "-qm", "base"]);
  sh(origin, ["checkout", "-qb", "pr"]);
  put("a.txt", "one changed\n");
  sh(origin, ["commit", "-qam", "pr"]);
  const from = sh(origin, ["rev-parse", "HEAD"]);
  sh(origin, ["checkout", "-q", "release/0.29"]);
  put(gained, "gained\n");
  sh(origin, ["add", "."]);
  sh(origin, ["commit", "-qm", "gained"]);
  sh(origin, ["checkout", "-q", "pr"]);
  sh(origin, ["rebase", "-q", "release/0.29"]);
  const head = sh(origin, ["rev-parse", "HEAD"]);
  sh(origin, ["checkout", "-q", "release/0.29"]);
  const clone = mkdtempSync(join(tmpdir(), "verified-carry-clone-"));
  sh(clone, ["init", "-q"]);
  sh(clone, ["remote", "add", "origin", origin]);
  const git = (args: string[], input?: string) => spawnSync("git", ["-C", clone, ...args], { encoding: "utf8", input, env });
  return { from, head, git };
}

describe("verifiedCarry: a carried review, derived from git and the markers alone", () => {
  it("carries across a rebase whose base gained only documentation", () => {
    const { from, head, git } = repo("docs/notes.md");
    const comments = [member(`<!-- review: pass @${from} tier: medium checks: ${ALWAYS_PASS} -->`)];
    const r = verifiedCarry({ head, base: "release/0.29", comments, env: OFF, git });
    expect(r.from).toBe(from);
    expect(r.why).toBeUndefined();
  });
  it("needs the always-checks rerun naming the full head when the base gained code, and never a prefix of it", () => {
    const { from, head, git } = repo("packages/other/src/x.ts");
    const reviewed = member(`<!-- review: pass @${from} tier: medium checks: ${ALWAYS_PASS} -->`);
    expect(verifiedCarry({ head, base: "release/0.29", comments: [reviewed], env: OFF, git }).why).toContain("must run again on this head");
    const short = member(`<!-- review: pass @${head.slice(0, 10)} checks: ${ALWAYS_PASS} -->`);
    expect(alwaysRerunAt({ head, comments: [short], env: OFF })).toBe(false);
    expect(verifiedCarry({ head, base: "release/0.29", comments: [reviewed, short], env: OFF, git }).from).toBeUndefined();
    const full = member(`<!-- review: pass @${head} checks: ${ALWAYS_PASS} -->`);
    expect(verifiedCarry({ head, base: "release/0.29", comments: [reviewed, full], env: OFF, git })).toMatchObject({ from, rerun: true });
  });
  it("refuses when the base gained an input of every spec, and counts no marker from an untrusted author", () => {
    const { from, head, git } = repo("scripts/ci/x.mjs");
    const full = member(`<!-- review: pass @${head} checks: ${ALWAYS_PASS} -->`);
    const reviewed = member(`<!-- review: pass @${from} tier: medium checks: ${ALWAYS_PASS} -->`);
    expect(verifiedCarry({ head, base: "release/0.29", comments: [reviewed, full], env: OFF, git }).why).toContain("an input of every spec");
    const docs = repo("docs/notes.md");
    const theirs = outsider(`<!-- review: pass @${docs.from} tier: medium checks: ${ALWAYS_PASS} -->`);
    expect(verifiedCarry({ head: docs.head, base: "release/0.29", comments: [theirs], env: OFF, git: docs.git }).from).toBeUndefined();
  });
  it("is unmoved by a comment that says a review was carried", () => {
    const { from, head, git } = repo("packages/other/src/x.ts");
    const forged = member(`<!-- carried: review @${head} from @${from} -->\nMerged at ${head}: review carried from ${from} across a clean rebase.`);
    const reviewed = member(`<!-- review: pass @${from} tier: medium checks: ${ALWAYS_PASS} -->`);
    const plain = verifiedCarry({ head, base: "release/0.29", comments: [reviewed], env: OFF, git });
    expect(verifiedCarry({ head, base: "release/0.29", comments: [reviewed, forged], env: OFF, git })).toEqual(plain);
    expect(verifiedCarry({ head, base: "release/0.29", comments: [forged], env: OFF, git }).from).toBeUndefined();
  });
});
