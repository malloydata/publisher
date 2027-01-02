// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Specs for scripts/release/merge-group.mjs: a real repository with a bare
// origin, and a fake `gh` that reads it and squashes into it as GitHub does.
// Nothing touches the network.

import { afterEach, describe, expect, it, setDefaultTimeout } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { formatGroupMarker, newestGroupMarker } from "./markers.mjs";
import { combine, defaultGit, groupChecks, mergeGroup, parseArgs, runGroup } from "./merge-group.mjs";
import { parseCodeowners } from "./merge-when-green.mjs";

const BASE = "release/0.31";
const rules = parseCodeowners("/.github/CODEOWNERS @kylenesbit\n");
const ALWAYS = { drift: "pass", typecheck: "pass", lint: "pass" };

type Comment = Record<string, unknown>;
type Pull = {
  head: string; title: string; body: string; draft: boolean; base: string; headRef: string;
  state: string; mergeCommit: string | null; comments: Comment[]; checks: { name: string; bucket: string }[];
};
const by = (body: string, over: Comment = {}): Comment => ({
  author: { login: "kylenesbit" }, authorAssociation: "OWNER", body, ...over,
});

const LONG = "a\nb\nc\nd\ne\nf\ng\n";

// Real git processes, and a slow runner may be sharing its cores.
setDefaultTimeout(30_000);

const roots: string[] = [];
afterEach(() => { for (const r of roots.splice(0)) rmSync(r, { recursive: true, force: true }); });

/** The repository, its PRs, and the fake gh. */
function world() {
  const root = mkdtempSync(path.join(tmpdir(), "merge-group-spec-"));
  roots.push(root);
  const [origin, work] = [path.join(root, "origin.git"), path.join(root, "work")];
  const git = (cwd: string, ...args: string[]) => {
    const r = spawnSync("git", args, { cwd, encoding: "utf8" });
    if (r.status !== 0) throw new Error(`git ${args.join(" ")}: ${r.stderr}`);
    return r.stdout.trim();
  };
  git(root, "init", "-q", "--bare", "-b", "main", origin);
  git(origin, "config", "uploadpack.allowAnySHA1InWant", "true");
  git(root, "clone", "-q", origin, work);
  for (const dir of [origin, work]) {
    for (const [k, v] of [["user.email", "t@example.test"], ["user.name", "T"], ["commit.gpgsign", "false"], ["core.autocrlf", "false"]]) {
      git(dir, "config", k, v);
    }
  }
  const write = (files: Record<string, string | null>) => {
    for (const [f, text] of Object.entries(files)) {
      if (text === null) rmSync(path.join(work, f));
      else {
        mkdirSync(path.dirname(path.join(work, f)), { recursive: true });
        writeFileSync(path.join(work, f), text);
      }
    }
    git(work, "add", "-A");
  };
  git(work, "checkout", "-q", "-b", BASE);
  write({ "docs/a.md": "one\ntwo\nthree\nfour\nfive\nsix\nseven\n", "scripts/m.mjs": "export const m = 1;\n", "scripts/old.spec.ts": "old\n", "scripts/long.mjs": LONG });
  git(work, "commit", "-q", "-m", "base");
  git(work, "push", "-q", "origin", BASE);
  const start = git(work, "rev-parse", "HEAD");

  const pulls = new Map<number, Pull>();
  const open = (n: number, files: Record<string, string | null>, over: Partial<Pull> = {}, tier = "low") => {
    git(work, "checkout", "-q", "--detach", start);
    write(files);
    git(work, "commit", "-q", "-m", `pr ${n}`);
    const head = git(work, "rev-parse", "HEAD");
    git(work, "push", "-q", "origin", `+HEAD:refs/pull/${n}/head`);
    pulls.set(n, {
      head, title: `docs: change ${n}`, body: `* pr ${n}`, draft: false, base: BASE, headRef: `fix/${n}`, state: "OPEN", mergeCommit: null,
      comments: [by(`<!-- review: pass @${head} tier: ${tier} -->`)], checks: [{ name: "DCO", bucket: "pass" }], ...over,
    });
    return head;
  };
  const tip = () => git(origin, "rev-parse", BASE);
  /** A commit straight on the release branch, as another merge would leave. */
  const push = (files: Record<string, string>) => {
    git(work, "fetch", "-q", "origin", BASE);
    git(work, "checkout", "-q", "--detach", "FETCH_HEAD");
    write(files);
    git(work, "commit", "-q", "-m", "someone else");
    git(work, "push", "-q", "origin", `HEAD:${BASE}`);
  };

  /** The dispatched runs, by workflow: what `gh` lists of a branch. */
  const runs: Record<string, object[]> = { build: [], "connection-integration-tests": [] };
  /** Both full runs of a version, as `over` says they went. */
  const ran = (tree: string, over: object = {}) => {
    for (const list of Object.values(runs)) {
      list.push({
        id: list.length + 1, branch: `group/${tree}`, event: "workflow_dispatch", sha: "0".repeat(40), tree,
        status: "completed", conclusion: "success", url: "https://github.com/o/r/actions/runs/1", ...over,
      });
    }
  };
  const merges: string[][] = [];
  const hooks: { beforeMerge?: (n: number) => void; afterMerge?: (n: number) => void; required?: string; answer?: (n: number) => { status: number; stderr: string } | null } = {};
  const squash = (n: number, subject: string) => {
    const p = pulls.get(n)!;
    const tree = git(origin, "merge-tree", "--write-tree", BASE, p.head).split("\n")[0];
    const sha = git(origin, "commit-tree", tree, "-p", BASE, "-m", subject);
    git(origin, "update-ref", `refs/heads/${BASE}`, sha);
    Object.assign(p, { state: "MERGED", mergeCommit: sha });
  };
  const ok = (stdout: string) => ({ status: 0, stdout, stderr: "" });
  const gh = (args: string[]) => {
    const json = (v: unknown) => ok(JSON.stringify(v));
    const url = args.find((a) => a.startsWith("repos/")) ?? "";
    const jq = args[args.indexOf("--jq") + 1] ?? "";
    if (args[0] === "pr") {
      const n = Number(args[2]);
      const p = pulls.get(n)!;
      if (args[1] === "merge") {
        merges.push(args);
        hooks.beforeMerge?.(n);
        const refused = hooks.answer?.(n);
        if (refused && refused.stderr.startsWith("refused")) return { stdout: "", ...refused };
        if (args[args.indexOf("--match-head-commit") + 1] !== p.head) return { status: 1, stdout: "", stderr: "head moved" };
        squash(n, args[args.indexOf("--subject") + 1]);
        hooks.afterMerge?.(n);
        return refused ? { stdout: "", ...refused } : ok("");
      }
      if (args[1] === "checks") return json(args.includes("--required") ? p.checks.filter((c) => c.name === "DCO") : p.checks);
      const all: Record<string, unknown> = {
        state: p.state, headRefOid: p.head, baseRefName: p.base, headRefName: p.headRef, isCrossRepository: false, mergeable: "UNKNOWN",
        isDraft: p.draft, title: p.title, body: "", author: { login: "kylenesbit", is_bot: false }, reviews: [], comments: p.comments, labels: [],
        mergeCommit: p.mergeCommit && { oid: p.mergeCommit },
      };
      return json(Object.fromEntries(args[args.indexOf("--json") + 1].split(",").map((f) => [f, all[f]])));
    }
    if (args[1] === "graphql") {
      const p = pulls.get(Number(args.find((a) => a.startsWith("number="))!.slice(7)))!;
      return json({ headRefOid: p.head, title: p.title, viewerMergeBodyText: p.body });
    }
    if (url.includes("/rules/branches/")) return ok(hooks.required ?? "DCO\n");
    const full = /\/actions\/workflows\/([a-z-]+)\.yml\/runs\?event=workflow_dispatch&branch=([^&]+)&/.exec(url);
    if (full) {
      const on = decodeURIComponent(full[2]);
      return ok(runs[full[1]].filter((x) => (x as { branch: string }).branch === on).map((x) => JSON.stringify(x)).join("\n"));
    }
    if (url.includes("/check-runs") || url.includes("/actions/runs")) return ok("");
    if (url.endsWith("/permission")) return ok("write\n");
    if (url.includes("/git/ref/heads/")) return ok(`${git(origin, "rev-parse", url.split("/git/ref/heads/")[1])}\n`);
    if (url.includes("/git/commits/")) {
      const sha = url.split("/").at(-1)!;
      return ok(`${git(origin, "show", "-s", "--format=%T %P", sha)}\n`);
    }
    if (url.includes("/compare/")) {
      const [a, b] = url.split("/compare/")[1].split("...").map(decodeURIComponent);
      if (jq === ".behind_by") return ok(`${git(origin, "rev-list", "--count", `${b}..${a}`)}\n`);
      const files = git(origin, "diff", "--name-only", `${a}...${b}`).split("\n").filter(Boolean);
      return ok([String(files.length), ...files.map((f) => `${f}\t\tmodified`)].join("\n"));
    }
    if (url.endsWith("/files")) {
      const p = pulls.get(Number(url.split("/").at(-2)))!;
      const S: Record<string, string> = { A: "added", D: "removed", M: "modified" };
      const rows = git(origin, "diff", "--no-renames", "--name-status", `${start}...${p.head}`).split("\n").map((l) => l.split("\t"));
      return ok(rows.map(([s, file]) => jq.includes("tojson")
        ? JSON.stringify({ file, status: S[s], patch: git(origin, "diff", start, p.head, "--", file), previous: null })
        : `${file}\t\t${S[s]}`).join("\n"));
    }
    throw new Error(`unexpected gh ${args.join(" ")}`);
  };

  const localGit = (args: string[], opts: object = {}) => defaultGit(args, { cwd: work, ...opts });
  const steps = (prs: number[], base = tip()) =>
    combine({ base, pulls: prs.map((pr) => ({ pr, head: pulls.get(pr)!.head, message: `${pulls.get(pr)!.title} (#${pr})\n` })), git: localGit });
  /** Post the marker a clean --run prints, changed by `over`. */
  const tested = (prs: number[], over: object = {}, full: object | null = {}) => {
    const base = tip();
    const made = steps(prs, base);
    const results = Object.fromEntries(groupChecks(made, localGit).map((c: string) => [c, "pass"]));
    const marker = formatGroupMarker({
      verdict: "pass", branch: BASE, base, prs: made.map(({ pr, head }: { pr: number; head: string }) => ({ pr, head })),
      tree: made.at(-1)!.tree, results, ...over,
    });
    pulls.get(prs.at(-1)!)!.comments.push(by(marker));
    if (full) ran(made.at(-1)!.tree, full);
    return made;
  };
  const merge = async (prs: number[], opts: object = {}) => {
    const lines: string[] = [];
    const r = await mergeGroup({
      branch: BASE, prs, gh, git: localGit, rules, env: {}, log: (l: string) => lines.push(l), sleep: async () => {},
      branchState: () => ({ state: "green" }), repoAt: () => ({ read: () => "", exists: () => false, grep: () => [], files: () => [] }), ...opts,
    });
    return { ...r, lines: lines.join("\n") };
  };
  return { work, origin, git, localGit, write, open, pulls, tip, push, merges, hooks, steps, tested, merge, start, squash, ran };
}

/** Three PRs, two of which change one page. */
function three() {
  const w = world();
  w.open(1, { "docs/a.md": "ONE\ntwo\nthree\nfour\nfive\nsix\nseven\n" });
  w.open(2, { "docs/a.md": "one\ntwo\nthree\nfour\nfive\nsix\nSEVEN\n" });
  w.open(3, { "docs/c.md": "c\n" });
  return w;
}

describe("the arguments", () => {
  it("take one release branch and 1 to 5 PRs, in order", () => {
    expect(parseArgs(["--base", BASE, "--merge", "9", "7"])).toEqual({ base: BASE, mode: "merge", dryRun: false, prs: [9, 7] });
    for (const base of ["release/0.33", "release/0.33.1"]) expect(parseArgs(["--base", base, "1"]).base).toBe(base);
    for (const base of ["main", "release/next", "fix/x"]) {
      expect(() => parseArgs(["--base", base, "1"])).toThrow("a group lands only on a release branch");
    }
    expect(() => parseArgs(["1"])).toThrow("a group lands only on");
    expect(() => parseArgs(["--base", BASE])).toThrow("1 to 5");
    expect(() => parseArgs(["--base", BASE, "1", "2", "3", "4", "5", "6"])).toThrow("1 to 5");
    expect(() => parseArgs(["--base", BASE, "1", "1"])).toThrow("twice");
    expect(() => parseArgs(["--base", BASE, "--run", "--merge", "1"])).toThrow("unknown argument");
    expect(() => parseArgs(["--base", BASE, "--dry-run", "1"])).toThrow("--merge");
  });
});

describe("the combined version", () => {
  it("is one squash commit per PR, in order, and the same each time", () => {
    const w = three();
    const steps = w.steps([1, 2, 3]);
    expect(w.steps([1, 2, 3])).toEqual(steps);
    expect(steps.map((s: { from: string }) => s.from)).toEqual([w.start, steps[0].commit, steps[1].commit]);
    expect(w.git(w.work, "show", "-s", "--format=%s", steps[1].commit)).toBe("docs: change 2 (#2)");
    expect(w.git(w.work, "show", `${steps[2].commit}:docs/a.md`)).toBe("ONE\ntwo\nthree\nfour\nfive\nsix\nSEVEN");
    expect(w.steps([2, 1, 3])[0].tree).not.toBe(steps[0].tree);
  });
  it("stops at a conflict, naming the PR and the file", () => {
    const w = three();
    w.open(4, { "docs/a.md": "uno\ntwo\nthree\nfour\nfive\nsix\nseven\n" });
    expect(() => w.steps([1, 4])).toThrow("#4 conflicts with what lands before it, in docs/a.md");
  });
  it("stops at a PR that changes nothing, such as one already on the branch", () => {
    const w = three();
    w.squash(1, "docs: change 1 (#1)");
    expect(() => w.steps([1, 2])).toThrow("#1 changes nothing");
  });
  it("needs every PR's checks, read on the combined version", () => {
    const w = world();
    w.open(1, { "scripts/m.mjs": "export const m = 2;\n" }, {}, "medium");
    // Imports what #1 changes: only the two together need it.
    w.open(2, { "scripts/n.spec.ts": 'import { m } from "./m.mjs";\n' });
    w.open(3, { "scripts/old.spec.ts": "new\n" });
    w.open(4, { "scripts/old.spec.ts": null });
    const checks = (prs: number[]) => groupChecks(w.steps(prs), w.localGit).slice(3);
    expect(checks([1])).toEqual([]);
    expect(checks([1, 2])).toEqual(["spec:scripts/n.spec.ts"]);
    expect(checks([1, 2, 3])).toEqual(["spec:scripts/n.spec.ts", "spec:scripts/old.spec.ts"]);
    expect(checks([4])).toEqual([]);
  });
});

describe("the check run", () => {
  it("runs only on the combined version, clean, and names it", () => {
    const w = three();
    const steps = w.steps([1, 2, 3]);
    const go = (run: () => number = () => 0) => runGroup({ branch: BASE, base: w.start, steps, git: w.localGit, run });
    expect(() => go()).toThrow(`git checkout --detach ${steps[2].commit}`);
    w.git(w.work, "checkout", "-q", "--detach", steps[2].commit);
    expect(go()).toEqual({
      verdict: "pass", branch: BASE, base: w.start, tree: steps[2].tree, results: ALWAYS,
      prs: [1, 2, 3].map((pr) => ({ pr, head: w.pulls.get(pr)!.head })),
    });
    expect(go(() => 1).verdict).toBe("fail");
    expect(() => go(() => { writeFileSync(path.join(w.work, "docs/c.md"), "changed\n"); return 0; })).toThrow("a check changed tracked files");
    expect(() => go()).toThrow("the worktree has files the combined version does not");
  });
});

describe("the group marker", () => {
  const sha = (c: string) => c.repeat(40);
  const marker = {
    verdict: "pass", branch: BASE, base: sha("a"), prs: [{ pr: 7, head: sha("b") }, { pr: 9, head: sha("c") }], tree: sha("d"),
    results: { drift: "pass", "spec:a/b.spec.ts": "skipped" },
  };
  const text = formatGroupMarker(marker);
  const newest = (comments: Comment[], opts = {}) => newestGroupMarker({ comments, env: {}, ...opts });
  it("reads what it writes, in the maintainer's unedited comment", () => {
    expect(newest([by(`Ran it.\n${text}`)])).toEqual(marker);
    expect(newest([by("Ran it.")])).toBeNull();
    expect(newest([by(text, { authorAssociation: "NONE" })])).toBeNull();
    expect(newest([by(text)], { canWrite: () => false })).toBeNull();
    expect(newest([by(text, { isMinimized: true })])).toBeNull();
    expect(newest([by(text)], { env: { PUBLISHER_AGENT_IDENTITY: "apps" } })).toBeNull();
  });
  it("the newest decides, and one that does not count never leaves an older one standing", () => {
    expect(newest([by(text), by(text.replace("pass base", "fail base"))])).toMatchObject({ verdict: "fail" });
    for (const [c, why] of [
      [by(text, { author: { login: "colleague" } }), "maintainer's account"],
      [by(text, { includesCreatedEdit: true }), "edited"],
      [by(text.replace(sha("d"), "d".repeat(10))), "exact form"],
      [by(text.replace("group-checks:", "group-checks")), "exact form"],
      [by(text.replace(" -->", "")), "exact form"],
      [by(text.replace("drift=pass", "drift=fail,drift=pass")), "names a check twice"],
    ] as [Comment, string][]) {
      expect(newest([by(text), c])?.why).toContain(why);
    }
  });
});

describe("landing a group", () => {
  it("squashes each PR as a single merge does, and leaves the tested tree", async () => {
    const w = three();
    const steps = w.tested([1, 2, 3]);
    const r = await w.merge([1, 2, 3]);
    expect(r).toMatchObject({ landed: [1, 2, 3], left: [], why: null });
    expect(w.merges).toEqual([1, 2, 3].map((n) => [
      "pr", "merge", String(n), "--squash", "--admin", "--subject", `docs: change ${n} (#${n})`, "--match-head-commit", w.pulls.get(n)!.head,
    ]));
    expect(w.git(w.origin, "rev-parse", `${BASE}^{tree}`)).toBe(steps[2].tree);
    expect(w.git(w.origin, "rev-list", "--count", `${w.start}..${BASE}`)).toBe("3");
  });
  it("lands nothing on a dry run", async () => {
    const w = three();
    w.tested([1, 2, 3]);
    const r = await w.merge([1, 2, 3], { dryRun: true });
    expect([r.why, w.merges]).toEqual([null, []]);
    expect(r.lines).toContain("#3 would merge");
  });

  /** Lands nothing, and says why. */
  const refused = async (w: ReturnType<typeof world>, prs: number[], why: string, opts = {}) => {
    const r = await w.merge(prs, opts);
    expect(r.why).toContain(why);
    expect(r.landed).toEqual([]);
    expect(w.merges).toEqual([]);
    expect(r.lines).toContain("landed: none; not landed: #");
  };
  it("refuses a marker that is missing, failed, or for other PRs, order or heads", async () => {
    const w = three();
    await refused(w, [1, 2, 3], "no group-checks marker on #3");
    w.tested([1, 2, 3]);
    await refused(w, [2, 1, 3], "the group was tested as");
    await refused(w, [2, 3], "the group was tested as");
    const p = w.pulls.get(1)!;
    const old = p.head;
    w.open(1, { "docs/a.md": "ONE!\ntwo\nthree\nfour\nfive\nsix\nseven\n" });
    expect(w.pulls.get(1)!.head).not.toBe(old);
    await refused(w, [1, 2, 3], "the group was tested as");
    w.tested([1, 2, 3], { verdict: "fail" });
    await refused(w, [1, 2, 3], "did not pass");
    w.tested([1, 2, 3], { branch: "release/0.30" });
    await refused(w, [1, 2, 3], "tested for release/0.30");
  });
  it("refuses another tree, a missing, extra or failed check, and names a spec that ran no test", async () => {
    const w = three();
    w.open(4, { "scripts/new.spec.ts": "x\n" });
    const spec = "spec:scripts/new.spec.ts";
    w.tested([3, 4], { tree: "e".repeat(40) });
    await refused(w, [3, 4], "the tested tree is eeeeeeeeee");
    w.tested([3, 4], { results: ALWAYS });
    await refused(w, [3, 4], `lacks ${spec}`);
    w.tested([3, 4], { results: { ...ALWAYS, [spec]: "pass", "spec:other.spec.ts": "pass" } });
    await refused(w, [3, 4], "does not derive them, spec:other.spec.ts");
    w.tested([3, 4], { results: { ...ALWAYS, [spec]: "fail" } });
    await refused(w, [3, 4], `records as not passed ${spec}`);
    w.tested([3, 4], { results: { ...ALWAYS, lint: "skipped", [spec]: "pass" } });
    await refused(w, [3, 4], "records as not passed lint");
    w.tested([3, 4], { results: { ...ALWAYS, [spec]: "skipped" } });
    const r = await w.merge([3, 4]);
    expect(r.landed).toEqual([3, 4]);
    expect(r.lines).toContain("ran no test: scripts/new.spec.ts");
  });
  it("needs the full runs once, on the combined version, for every PR of the group", async () => {
    const w = three();
    w.open(4, { "scripts/new.mjs": "x\n" }, {}, "medium");
    const group = [1, 4];
    const last = w.tested(group, {}, null).at(-1)!;
    await refused(w, group, `no dispatched run on the combined version (tree ${last.tree.slice(0, 10)}) of build.yml and connection-integration-tests.yml`);
    expect((await w.merge(group)).why).toMatch(
      // The commit is made again each time, with its own date; the tree stays.
      new RegExp(`git push origin [0-9a-f]{40}:refs/heads/group/${last.tree} && gh workflow run build\\.yml --ref group/${last.tree}`),
    );
    w.ran(last.tree, { tree: "e".repeat(40) }); // another version, pushed to the same branch
    await refused(w, group, "no dispatched run");
    w.ran(last.tree, { conclusion: "failure" });
    await refused(w, group, "did not pass on the combined version");
    w.ran(last.tree, { status: "in_progress", conclusion: null });
    await refused(w, group, "not finished on the combined version");
    w.ran(last.tree);
    expect(await w.merge(group)).toMatchObject({ landed: group, why: null });
  });
  it("needs no full runs for a group that is documentation only", async () => {
    const w = three();
    w.tested([1, 2, 3], {}, null);
    expect((await w.merge([1, 2, 3])).landed).toEqual([1, 2, 3]);
  });
  it("refuses when the branch moved since the test", async () => {
    const w = three();
    w.tested([1, 2, 3]);
    w.push({ "docs/z.md": "z\n" });
    await refused(w, [1, 2, 3], "is not what was tested");
  });
  it("holds the whole group for one PR that is not ready, by its own gates", async () => {
    const w = three();
    w.tested([1, 2, 3]);
    const p = w.pulls.get(3)!;
    const held = async (over: Partial<Pull>, why: string, opts = {}) => {
      const before = { ...p };
      Object.assign(p, over);
      await refused(w, [1, 2, 3], why, opts);
      Object.assign(p, before);
    };
    const marker = p.comments.at(-1)!;
    const review = (text: string) => ({ comments: [by(text), marker] });
    await held({ draft: true }, "#3 is a draft");
    await held({ state: "CLOSED" }, "#3 is CLOSED");
    await held({ base: "main" }, "#3 targets main");
    await held({ comments: [marker] }, `needs the marker "<!-- review: pass @${p.head} tier: low -->"`);
    await held(review(`<!-- review: pass @${p.head} -->`), "a tier in the review marker");
    await held(review(`<!-- review: fail @${p.head} tier: low -->`), "needs the marker");
    await held(review(`<!-- review: pass @${p.head} tier: low checks: drift=pass,lint=fail -->`), "records lint as not passed");
    await held(review(`<!-- review: pass @${p.head} tier: low checks: lint=pass -->`), "the marker lacks drift");
    await held(review(`<!-- review: pass @${w.pulls.get(1)!.head} tier: low -->`), "needs the marker");
    await held({ checks: [{ name: "DCO", bucket: "fail" }] }, "required check failed: DCO");
    await held({ checks: [{ name: "DCO", bucket: "pass" }, { name: "Release", bucket: "fail" }] }, "has a failed check: Release");
    await held({ title: "docs!: change 3" }, "asks the maintainer about a breaking change");
    await held({ headRef: "sync/0.31-aaaaaaaaaa" }, "a sync merge lands as a merge commit");
    await held({}, "merges held until it is green", { branchState: () => ({ state: "red", redAt: "x", culprit: null }) });
  });
  it("asks for the security review and the maintainer on the paths that need them", async () => {
    const w = three();
    const head = w.open(4, { "scripts/release/markers.mjs": "x\n" }, {}, "high");
    w.tested([3, 4]);
    await refused(w, [3, 4], `<!-- security-review: pass @${head} -->`);
    w.pulls.get(4)!.comments.push(by(`<!-- security-review: pass @${head} -->`));
    await refused(w, [3, 4], "asks the maintainer about changed paths (scripts/release/markers.mjs)");
    w.pulls.get(4)!.comments.push(by(`Maintainer review (2026-12-26): approved at head ${head}`));
    expect((await w.merge([3, 4])).landed).toEqual([3, 4]);
  });
  it("lands PRs that change one code file, which would refuse the later one on its own", async () => {
    const w = world();
    w.open(1, { "scripts/long.mjs": LONG.replace("a", "A") }, {}, "medium");
    w.open(2, { "scripts/long.mjs": LONG.replace("g", "G") }, {}, "medium");
    w.tested([1, 2]);
    expect(await w.merge([1, 2])).toMatchObject({ landed: [1, 2], why: null });
  });
  it("asks for one security review of the combined version when two PRs change a security path, the same or not", async () => {
    const w = world();
    const tool = (n: number, file: string) => {
      const head = w.open(n, { [file]: `${n}\n` }, {}, "high");
      w.pulls.get(n)!.comments.push(by(`<!-- security-review: pass @${head} -->`));
    };
    tool(1, "packages/server/src/settings/a.ts");
    tool(2, "packages/server/src/settings/b.ts"); // the same entry, a folder
    tool(3, "packages/server/src/config.ts");
    const [, last] = w.tested([1, 2]);
    await refused(w, [1, 2], `"<!-- security-review: pass @${last.tree} -->"`);
    w.pulls.get(2)!.comments.push(by(`<!-- security-review: fail @${last.tree} -->`));
    await refused(w, [1, 2], "#1, #2 each change a security path");
    const [, other] = w.tested([1, 3]); // two entries
    await refused(w, [1, 3], `"<!-- security-review: pass @${other.tree} -->"`);
    w.open(4, { "docs/d.md": "d\n" });
    w.tested([1, 4]);
    expect((await w.merge([1, 4], { dryRun: true })).why).toBeNull();
    w.pulls.get(2)!.comments.push(by(`<!-- security-review: pass @${last.tree} -->`));
    expect((await w.merge([1, 2])).landed).toEqual([1, 2]);
  });
  it("refuses skipped for a spec that holds a test and cannot skip", async () => {
    const w = three();
    w.open(4, { "scripts/new.spec.ts": 'it("a", () => {});\n' });
    w.tested([3, 4], { results: { ...ALWAYS, "spec:scripts/new.spec.ts": "skipped" } });
    await refused(w, [3, 4], "a run of scripts/new.spec.ts, which the marker says ran no test");
  });
  it("refuses a branch whose rules require no check", async () => {
    const w = three();
    w.tested([1, 2, 3]);
    w.hooks.required = "";
    await refused(w, [1, 2, 3], "require no status checks");
  });
  it("still asks for a rebase when a PR lacks a commit of the tested tip that it may not", async () => {
    const w = three();
    w.push({ "package.json": "{}\n" });
    w.tested([1, 2]);
    await refused(w, [1, 2], "those commits touch a lockfile (package.json)");
  });
});

describe("a group that stops in the middle", () => {
  it("says what landed, and goes on from there when run again", async () => {
    const w = three();
    const steps = w.tested([1, 2, 3]);
    w.hooks.answer = (n) => (n === 2 ? { status: 1, stderr: "refused: Base branch was modified" } : null);
    const first = await w.merge([1, 2, 3]);
    expect(first).toMatchObject({ landed: [1], left: [2, 3] });
    expect(first.why).toContain("Base branch was modified");
    expect(first.lines).toContain(`landed: #1 as ${w.tip().slice(0, 10)}; not landed: #2, #3`);
    expect(first.lines).toContain("Run the same command again");
    w.hooks.answer = undefined;
    const again = await w.merge([1, 2, 3]);
    expect(again).toMatchObject({ landed: [1, 2, 3], left: [], why: null });
    expect(w.merges.map((m) => m[2])).toEqual(["1", "2", "2", "3"]);
    expect(w.git(w.origin, "rev-parse", `${BASE}^{tree}`)).toBe(steps[2].tree);
    // Once all landed, another run merges nothing, though the branch went on.
    w.push({ "docs/z.md": "z\n" });
    expect(await w.merge([1, 2, 3])).toMatchObject({ landed: [1, 2, 3], why: null });
    expect(w.merges).toHaveLength(4);
  });
  it("goes on when the merge's answer was lost and the merge landed", async () => {
    const w = three();
    w.tested([1, 2, 3]);
    w.hooks.answer = (n) => (n === 1 ? { status: 1, stderr: "HTTP 502: Bad Gateway" } : null);
    expect((await w.merge([1, 2, 3])).landed).toEqual([1, 2, 3]);
  });
  it("stops at a PR that stopped being ready", async () => {
    const w = three();
    w.tested([1, 2, 3]);
    w.hooks.beforeMerge = (n) => { if (n === 1) w.pulls.get(2)!.comments.push(by(`<!-- review: fail @${w.pulls.get(2)!.head} -->`)); };
    expect(await w.merge([1, 2, 3])).toMatchObject({ landed: [1], left: [2, 3] });
  });
  it("takes a PR's own marker that names every check the PR derives, as a single merge does", async () => {
    const w = three();
    const p = w.pulls.get(3)!;
    const own = groupChecks(w.steps([3]), w.localGit).map((c: string) => `${c}=pass`).join(",");
    p.comments = [by(`<!-- review: pass @${p.head} tier: low checks: ${own} -->`)];
    w.tested([1, 2, 3]);
    expect(await w.merge([1, 2, 3])).toMatchObject({ landed: [1, 2, 3] });
  });
  it("stops when the group's marker or its security review is voided", async () => {
    for (const verdict of ["group", "security-review"]) {
      const w = world();
      for (const n of [1, 2]) {
        const head = w.open(n, { [`packages/server/src/settings/${n}.ts`]: "x\n" }, {}, "high");
        w.pulls.get(n)!.comments.push(by(`<!-- security-review: pass @${head} -->`));
      }
      const [, last] = w.tested([1, 2]);
      const on = w.pulls.get(2)!.comments;
      const group = on.at(-1)!.body as string;
      on.push(by(`<!-- security-review: pass @${last.tree} -->`));
      w.hooks.afterMerge = () => {
        on.push(by(verdict === "group" ? group.replace(": pass", ": fail") : `<!-- security-review: fail @${last.tree} -->`));
      };
      const r = await w.merge([1, 2]);
      expect(r).toMatchObject({ landed: [1], left: [2] });
      expect(r.why).toContain(verdict === "group" ? "no longer the newest" : "one security review of the combined version");
    }
  });
  it("stops when another commit slips in, and at every run after it", async () => {
    const w = three();
    w.tested([1, 2, 3]);
    w.hooks.beforeMerge = (n) => { if (n === 2) w.push({ "docs/z.md": "z\n" }); };
    for (let i = 0; i < 2; i++) {
      const r = await w.merge([1, 2, 3]);
      expect(r).toMatchObject({ landed: [1, 2], left: [3] });
      expect(r.why).toMatch(/#2 landed as \w+ on \w+, not straight after \w+, with the tree \w+, not the tested \w+/);
    }
    expect(w.merges).toHaveLength(2);
  });
  it("stops when a PR landed at another head or into another branch", async () => {
    for (const [over, why] of [[{ head: "f".repeat(40) }, "at head ffffffffff, not the tested"], [{ base: "main" }, "into main"]] as [Partial<Pull>, string][]) {
      const w = three();
      w.tested([1, 2, 3]);
      w.hooks.afterMerge = (n) => { Object.assign(w.pulls.get(n)!, over); };
      const r = await w.merge([1, 2, 3]);
      expect(r).toMatchObject({ landed: [1], left: [2, 3] });
      expect(r.why).toContain(why);
    }
  });
  it("does not go on when a later PR landed on its own first", async () => {
    const w = three();
    w.tested([1, 2, 3]);
    w.squash(2, "docs: change 2 (#2)");
    const r = await w.merge([1, 2, 3]);
    expect(r).toMatchObject({ landed: [], left: [1, 2, 3] });
    expect(w.merges).toEqual([]);
  });
});
