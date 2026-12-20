// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/merge-when-green.mjs against recorded `gh` JSON:
// a fake `gh` answers from fixtures, so nothing touches the network.

import { describe, expect, it } from "bun:test";
import {
  approvedAtHead,
  checksVerdict,
  mergeWhenGreen,
  ownersOf,
  parseArgs,
  parseCodeowners,
} from "./merge-when-green.mjs";

const HEAD = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
const OLD = "0000000000ffffffffffffffffffffffffffffff";
const rules = parseCodeowners(`
# comment
/.github/CODEOWNERS      @kylenesbit
/docs/authorize.md       @kylenesbit
/packages/server/src/mcp/tools/ @kylenesbit
/packages/server/src/service/model/annotation_*.ts @kylenesbit
*.golden.json            @kylenesbit
/docs/authorize.md       @someone-else
/packages/server/src/mcp/tools/free.ts
`);

describe("CODEOWNERS matching", () => {
  it("matches an anchored file and a directory's contents", () => {
    expect(ownersOf(rules, ".github/CODEOWNERS")).toEqual(["@kylenesbit"]);
    expect(ownersOf(rules, "packages/server/src/mcp/tools/a/b.ts")).toEqual(["@kylenesbit"]);
    expect(ownersOf(rules, "docs/other.md")).toBeNull();
  });
  it("matches a glob within one directory only", () => {
    expect(ownersOf(rules, "packages/server/src/service/model/annotation_x.ts")).toEqual(["@kylenesbit"]);
    expect(ownersOf(rules, "packages/server/src/service/model/sub/annotation_x.ts")).toBeNull();
    expect(ownersOf(rules, "packages/server/src/service/model/annotation_x.js")).toBeNull();
  });
  it("matches an unanchored glob at any depth", () => {
    expect(ownersOf(rules, "a/b/tools_list.golden.json")).toEqual(["@kylenesbit"]);
  });
  it("lets the last match win, including a rule with no owner", () => {
    expect(ownersOf(rules, "docs/authorize.md")).toEqual(["@someone-else"]);
    expect(ownersOf(rules, "packages/server/src/mcp/tools/free.ts")).toBeNull();
  });
});

describe("approvedAtHead", () => {
  const owners = ["@kylenesbit"];
  const review = (oid: string, state = "APPROVED", who = "kylenesbit") => ({
    author: { login: who }, state, commit: { oid },
  });
  const comment = (body: string, who = "kylenesbit") => ({ author: { login: who }, body });
  it("takes an approving review on the head", () => {
    expect(approvedAtHead({ owners, head: HEAD, reviews: [review(HEAD)], comments: [] })).toBe("review");
  });
  it("refuses a review on an old head, a non-approval, or another user", () => {
    for (const r of [review(OLD), review(HEAD, "COMMENTED"), review(HEAD, "APPROVED", "bot")]) {
      expect(approvedAtHead({ owners, head: HEAD, reviews: [r], comments: [] })).toBeNull();
    }
  });
  it("takes a Maintainer review comment naming the head", () => {
    const c = comment(`Maintainer review: approved at head ${HEAD.slice(0, 10)}.`);
    expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [c] })).toBe("comment");
  });
  it("a later CHANGES_REQUESTED voids an earlier approval", () => {
    const rs = [review(HEAD), review(HEAD, "CHANGES_REQUESTED")];
    expect(approvedAtHead({ owners, head: HEAD, reviews: rs, comments: [] })).toBeNull();
  });
  it("refuses a negated comment", () => {
    for (const body of [
      `Maintainer review: NOT approved at head ${HEAD.slice(0, 10)}`,
      `Maintainer review: disapproved at head ${HEAD.slice(0, 10)}`,
    ]) {
      expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [comment(body)] })).toBeNull();
    }
  });
  it("refuses a comment at an old head, without the prefix, or by someone else", () => {
    const cs = [
      comment(`Maintainer review: approved at head ${OLD.slice(0, 10)}`),
      comment(`LGTM, approved at head ${HEAD.slice(0, 10)}`),
      comment(`Maintainer review: approved at head ${HEAD.slice(0, 10)}`, "stranger"),
    ];
    for (const c of cs) expect(approvedAtHead({ owners, head: HEAD, reviews: [], comments: [c] })).toBeNull();
  });
});

describe("checksVerdict", () => {
  const c = (name: string, bucket: string, startedAt = "2026-12-20T10:00:00Z") => ({ name, bucket, startedAt });
  it("passes, fails and waits", () => {
    expect(checksVerdict([c("a", "pass"), c("b", "pass")]).state).toBe("pass");
    expect(checksVerdict([c("a", "pass"), c("b", "fail")])).toEqual({ state: "fail", names: ["b"] });
    expect(checksVerdict([c("a", "pass"), c("b", "pending")]).state).toBe("pending");
    expect(checksVerdict([]).state).toBe("pending");
  });
  it("ignores a cancelled run a newer run superseded", () => {
    const v = checksVerdict([c("a", "cancel", "2026-12-20T09:00:00Z"), c("a", "pass", "2026-12-20T10:00:00Z")]);
    expect(v.state).toBe("pass");
  });
  it("a queued rerun is newer than an old pass", () => {
    const v = checksVerdict([c("a", "pass"), { name: "a", bucket: "pending", startedAt: "0001-01-01T00:00:00Z" }]);
    expect(v.state).toBe("pending");
  });
  it("counts a cancelled newest run as a failure", () => {
    expect(checksVerdict([c("a", "pass", "2026-12-20T09:00:00Z"), c("a", "cancel", "2026-12-20T10:00:00Z")]).state).toBe("fail");
  });
});

type Fixture = {
  state?: string;
  head?: string;
  checks?: unknown[];
  files?: string[];
  reviews?: unknown[];
  comments?: unknown[];
  mergeStatus?: number;
  filesStatus?: number;
};

/** A fake gh answering from recorded JSON; records the merge calls. */
function fakeGh(fx: Fixture, headSequence?: string[]) {
  const merges: string[][] = [];
  let views = 0;
  const gh = (args: string[]) => {
    const [, sub] = args;
    const fields = args[args.indexOf("--json") + 1];
    const out = (v: unknown) => ({ status: 0, stdout: JSON.stringify(v), stderr: "" });
    if (args[0] === "pr" && args[1] === "merge") {
      merges.push(args);
      return { status: fx.mergeStatus ?? 0, stdout: "", stderr: "" };
    }
    if (args[0] === "api") {
      return fx.filesStatus
        ? { status: fx.filesStatus, stdout: "", stderr: "406" }
        : { status: 0, stdout: (fx.files ?? []).map((f) => (f.includes("<-") ? f.split("<-").join("\t") : `${f}\t`)).join("\n"), stderr: "" };
    }
    if (sub === "checks") return { status: 8, stdout: JSON.stringify(fx.checks ?? []), stderr: "" };
    if (fields === "headRefOid") return out({ headRefOid: headSequence?.[views++] ?? fx.head ?? HEAD });
    if (fields === "state,headRefOid") return out({ state: fx.state ?? "OPEN", headRefOid: headSequence?.[Math.min(views, headSequence.length - 1)] ?? fx.head ?? HEAD });
    if (fields === "reviews,comments") return out({ reviews: fx.reviews ?? [], comments: fx.comments ?? [] });
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };
  return { gh, merges };
}

const pass = [{ name: "ci", bucket: "pass", startedAt: "2026-12-20T10:00:00Z" }];
async function run(fx: Fixture, opts: { dryRun?: boolean; heads?: string[] } = {}) {
  const { gh, merges } = fakeGh(fx, opts.heads);
  const lines: string[] = [];
  const result = await mergeWhenGreen({
    prs: [7], gh, rules, dryRun: opts.dryRun, log: (l: string) => lines.push(l),
    sleep: async () => { fx.checks = pass; }, interval: 0,
  });
  return { result, merges, lines: lines.join("\n") };
}

describe("mergeWhenGreen", () => {
  it("merges an unowned PR pinned to its head", async () => {
    const r = await run({ checks: pass, files: ["README.md"] });
    expect(r.merges).toEqual([["pr", "merge", "7", "--squash", "--admin", "--match-head-commit", HEAD]]);
    expect(r.result.merged).toEqual([7]);
  });
  it("waits for pending checks, then merges", async () => {
    const r = await run({ checks: [{ name: "ci", bucket: "pending" }], files: ["README.md"] });
    expect(r.result.merged).toEqual([7]);
  });
  it("skips a failing required check", async () => {
    const r = await run({ checks: [{ name: "ci", bucket: "fail" }], files: ["README.md"] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("required check failed: ci");
  });
  it("holds an owned PR with no approval", async () => {
    const r = await run({ checks: pass, files: ["docs/givens.md", ".github/CODEOWNERS"] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain(`approval at ${HEAD.slice(0, 10)}`);
  });
  it("merges an owned PR approved by a review at the head", async () => {
    const reviews = [{ author: { login: "kylenesbit" }, state: "APPROVED", commit: { oid: HEAD } }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS"], reviews });
    expect(r.result.merged).toEqual([7]);
  });
  it("merges an owned PR approved by a comment at the head", async () => {
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review: approved at head ${HEAD.slice(0, 10)}` }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS"], comments });
    expect(r.result.merged).toEqual([7]);
  });
  it("refuses a comment approval at an old head", async () => {
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review: approved at head ${OLD.slice(0, 10)}` }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS"], comments });
    expect(r.merges).toEqual([]);
  });
  it("refuses when the changed files cannot be listed", async () => {
    const r = await run({ checks: pass, files: [], filesStatus: 1 });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("could not list changed files");
  });
  it("holds a PR that renames a file out of an owned path", async () => {
    const r = await run({ checks: pass, files: ["notes/x.md<-.github/CODEOWNERS"] });
    expect(r.merges).toEqual([]);
  });
  it("needs an owner for each owned file", async () => {
    const comments = [{ author: { login: "kylenesbit" }, body: `Maintainer review: approved at head ${HEAD.slice(0, 10)}` }];
    const r = await run({ checks: pass, files: [".github/CODEOWNERS", "docs/authorize.md"], comments });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("docs/authorize.md");
  });
  it("refuses a head that moved since pinning", async () => {
    const r = await run({ checks: pass, files: ["README.md"] }, { heads: [HEAD, OLD] });
    expect(r.merges).toEqual([]);
    expect(r.lines).toContain("head moved");
  });
  it("refuses a PR that is no longer open", async () => {
    const r = await run({ checks: pass, files: ["README.md"], state: "MERGED" });
    expect(r.merges).toEqual([]);
  });
  it("--dry-run decides without merging or waiting", async () => {
    const ok = await run({ checks: pass, files: ["README.md"] }, { dryRun: true });
    expect(ok.merges).toEqual([]);
    expect(ok.lines).toContain("would merge");
    const pending = await run({ checks: [{ name: "ci", bucket: "pending" }], files: [] }, { dryRun: true });
    expect(pending.lines).toContain("would wait");
  });
});

describe("parseArgs", () => {
  it("reads PR numbers and flags", () => {
    expect(parseArgs(["--dry-run", "1", "2"])).toMatchObject({ dryRun: true, prs: [1, 2] });
    expect(() => parseArgs([])).toThrow();
    expect(() => parseArgs(["x"])).toThrow();
  });
});

describe("the real CODEOWNERS", () => {
  it("parses and owns its own file", async () => {
    const text = await Bun.file(new URL("../../.github/CODEOWNERS", import.meta.url)).text();
    const real = parseCodeowners(text);
    expect(ownersOf(real, ".github/CODEOWNERS")).toEqual(["@kylenesbit"]);
    expect(ownersOf(real, "README.md")).toBeNull();
  });
});
