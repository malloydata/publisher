// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { alwaysRerunAt, carriedGates, verifiedCarry } from "./carry.mjs";

const env = { ...process.env, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@t", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@t" };
const member = (body: string) => ({ body, authorAssociation: "MEMBER", author: { login: "m" } });
const outsider = (body: string) => ({ body, authorAssociation: "NONE", author: { login: "x" } });
const OFF = {};
const ALWAYS_PASS = "drift=pass,typecheck=pass,lint=pass";

/** origin: release/0.29 gains `gained`; the PR edits `edited`, reviewed at `from`, rebased to `head`. */
function repo(gained: string, edited = "a.txt") {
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
  put(edited, "one\n");
  sh(origin, ["add", "."]);
  sh(origin, ["commit", "-qm", "base"]);
  sh(origin, ["checkout", "-qb", "pr"]);
  put(edited, "one changed\n");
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
  it("carries a security-path PR only with a security review naming the full earlier or the full new head", () => {
    const { from, head, git } = repo("docs/notes.md", "packages/server/src/settings/x.ts");
    const reviewed = member(`<!-- review: pass @${from} tier: high checks: ${ALWAYS_PASS} -->`);
    const go = (extra: object[]) => verifiedCarry({ head, base: "release/0.29", comments: [reviewed, ...extra], env: OFF, git });
    expect(go([]).why).toContain(`no security review names ${head} or ${from}`);
    expect(go([member(`<!-- security-review: pass @${from.slice(0, 10)} -->`)]).from).toBeUndefined();
    expect(go([member(`<!-- security-review: pass @${from} -->`)]).from).toBe(from);
    expect(go([member(`<!-- security-review: pass @${head} -->`)]).from).toBe(from);
    const medium = member(`<!-- review: pass @${from} tier: medium checks: ${ALWAYS_PASS} -->`);
    const sec = member(`<!-- security-review: pass @${from} -->`);
    expect(verifiedCarry({ head, base: "release/0.29", comments: [medium, sec], env: OFF, git }).why).toContain("the marker claims medium, the diff needs high");
  });
});

describe("carriedGates: the refusals merge-when-green and verifiedCarry share", () => {
  const FROM = "0000000000ffffffffffffffffffffffffffffff";
  const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
  const review = { verdict: "pass", tier: "high", checks: ["drift", "typecheck", "lint"], results: { drift: "pass", typecheck: "pass", lint: "pass" }, named: FROM };
  const gates = (extra: object = {}, comments: object[] = []) =>
    carriedGates({ review, from: FROM, pinned: HEAD, wanted: ["drift", "typecheck", "lint"], tier: { tier: "high", reasons: [] }, secure: [], comments, env: OFF, ...extra });
  it("carries a high-tier PR with no security path only with a full-sha security review at either head", () => {
    expect(gates()).toEqual([`no security review names ${HEAD} or ${FROM} (a high-tier change)`]);
    expect(gates({}, [member(`<!-- security-review: pass @${FROM} -->`)])).toEqual([]);
    expect(gates({}, [member(`<!-- security-review: pass @${HEAD} -->`)])).toEqual([]);
    expect(gates({}, [member(`<!-- security-review: pass @${HEAD.slice(0, 10)} -->`)])).toHaveLength(1);
    expect(gates({}, [member(`<!-- security-review: pass @${FROM} -->`), member(`<!-- security-review: fail @${FROM} -->`)])).toHaveLength(1);
  });
  it("refuses a lower or missing tier, and a check list that is not the derived one, each passed", () => {
    const sec = [member(`<!-- security-review: pass @${FROM} -->`)];
    expect(gates({ review: { ...review, tier: "medium" } }, sec)).toEqual(["the marker claims medium, the diff needs high"]);
    expect(gates({ review: { ...review, tier: undefined } }, sec)).toEqual(["the marker has no tier (the diff needs high)"]);
    expect(gates({ wanted: ["drift", "typecheck", "lint", "spec:a.spec.ts"] }, sec)[0]).toContain("differ from the marker's (spec:a.spec.ts)");
    expect(gates({ review: { ...review, results: { ...review.results, lint: "fail" } } }, sec)).toEqual(["the marker records lint as not passed"]);
  });
});
