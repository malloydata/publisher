// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import {
  codeSpan,
  issueTitle,
  normalizeSpec,
  paginate,
  parseSightings,
  recentSightings,
  releaseEntry,
  sighting,
  sightingComment,
} from "./flake.mjs";

const R = "malloydata/publisher";
const SPEC = "packages/server/tests/component/b.spec.ts";
const TEST = "b > settles";
const DAY = 24 * 60 * 60 * 1000;
const MAINTAINER = "kylenesbit";

type Call = { method: string; path: string; body: Record<string, unknown> };
type Comment = { id: number; body: string; user: { login: string } };

/** An in-memory GitHub behind a mocked fetch, paging every list by `per_page`. */
function fakeGitHub() {
  const calls: Call[] = [];
  const issues: {
    number: number;
    title: string;
    state: string;
    labels: { name: string }[];
    comments: Comment[];
    pull_request?: object;
  }[] = [];
  const pulls: { number: number; head: string }[] = [];
  const refs = new Set<string>();
  const state = {
    me: MAINTAINER,
    /** Actions runs by id; null answers 404, any other id a pull request's run. */
    runs: {} as Record<number, Record<string, unknown> | null>,
    /** Run attempts by `<run>/<attempt>`, and jobs by id; others answer 404. */
    attempts: {} as Record<string, Record<string, unknown>>,
    jobs: {} as Record<number, Record<string, unknown>>,
    quarantine: { $comment: "x", files: [] as Record<string, unknown>[] },
  };
  let next = 100;
  const json = (body: unknown, status = 200) =>
    new Response(JSON.stringify(body), { status });
  const page = (u: URL, items: unknown[]) => {
    const size = Number(u.searchParams.get("per_page") ?? 30);
    const n = Number(u.searchParams.get("page") ?? 1);
    return json(items.slice((n - 1) * size, n * size));
  };

  const fetchMock = async (url: string, init: RequestInit = {}) => {
    const method = init.method ?? "GET";
    const u = new URL(url);
    const path = u.pathname.replace(`/repos/${R}`, "");
    const body = init.body ? JSON.parse(String(init.body)) : {};
    calls.push({ method, path: `${path}${u.search}`, body });
    let m: RegExpExecArray | null;
    if ((m = /^\/actions\/runs\/(\d+)$/.exec(path)) && method === "GET") {
      const id = Number(m[1]);
      const r = state.runs[id];
      if (r === null) return new Response("Not Found", { status: 404 });
      return json(
        r ?? {
          id,
          html_url: `https://github.com/${R}/actions/runs/${id}`,
          repository: { full_name: R },
          event: "pull_request",
          head_branch: "fix/x",
          head_repository: { full_name: R },
          conclusion: "failure",
        },
      );
    }
    if (
      (m = /^\/actions\/runs\/(\d+)\/attempts\/(\d+)$/.exec(path)) &&
      method === "GET"
    ) {
      const a = state.attempts[`${m[1]}/${m[2]}`];
      return a ? json(a) : new Response("Not Found", { status: 404 });
    }
    if ((m = /^\/actions\/jobs\/(\d+)$/.exec(path)) && method === "GET") {
      const j = state.jobs[Number(m[1])];
      return j ? json(j) : new Response("Not Found", { status: 404 });
    }
    if (method === "GET" && path === "/issues") {
      return page(
        u,
        issues
          .filter((i) => i.state === "open")
          .map((i) => ({ ...i, comments: undefined })),
      );
    }
    if (method === "POST" && path === "/issues") {
      const issue = {
        number: next++,
        title: body.title,
        state: "open",
        labels: body.labels.map((name: string) => ({ name })),
        comments: [],
      };
      issues.push(issue);
      return json(issue, 201);
    }
    if ((m = /^\/issues\/(\d+)$/.exec(path))) {
      return json(issues.find((i) => i.number === Number(m![1])));
    }
    if ((m = /^\/issues\/(\d+)\/comments$/.exec(path))) {
      const issue = issues.find((i) => i.number === Number(m![1]))!;
      if (method === "GET") return page(u, issue.comments);
      const comment = {
        id: next++,
        body: body.body,
        user: { login: state.me },
      };
      issue.comments.push(comment);
      return json(comment, 201);
    }
    if ((m = /^\/issues\/comments\/(\d+)$/.exec(path))) {
      for (const i of issues)
        for (const c of i.comments)
          if (c.id === Number(m[1])) c.body = body.body;
      return json({});
    }
    if ((m = /^\/issues\/(\d+)\/labels$/.exec(path))) {
      const issue = issues.find((i) => i.number === Number(m![1]))!;
      for (const name of body.labels) issue.labels.push({ name });
      return json(issue.labels);
    }
    if (path === "/pulls" && method === "GET") {
      const head = u.searchParams.get("head")!.split(":")[1];
      return page(
        u,
        pulls.filter((p) => p.head === head),
      );
    }
    if (path === "/pulls" && method === "POST") {
      const pr = { number: next++, head: body.head };
      pulls.push(pr);
      return json(pr, 201);
    }
    if (path === "/contents/packages/server/tests/quarantine.json") {
      if (method === "PUT") {
        state.quarantine = JSON.parse(
          Buffer.from(body.content, "base64").toString("utf8"),
        );
        return json({});
      }
      return json({
        sha: "filesha",
        content: Buffer.from(JSON.stringify(state.quarantine)).toString(
          "base64",
        ),
      });
    }
    if (path.startsWith("/contents/") && method === "GET") {
      return json({ sha: "s" });
    }
    if (path === "/git/ref/heads/main") return json({ object: { sha: "m" } });
    if (path === "/git/refs" && method === "POST") {
      if (refs.has(body.ref)) return new Response("exists", { status: 422 });
      refs.add(body.ref);
      return json({}, 201);
    }
    if (path.startsWith("/git/refs/heads/") && method === "PATCH")
      return json({});
    return new Response(`unexpected ${method} ${path}`, { status: 500 });
  };
  return { calls, issues, pulls, refs, state, fetchMock };
}

let gh: ReturnType<typeof fakeGitHub>;
let root: string;
const realFetch = globalThis.fetch;
const realToken = process.env.GH_TOKEN;
beforeEach(() => {
  gh = fakeGitHub();
  globalThis.fetch = gh.fetchMock as unknown as typeof fetch;
  process.env.GH_TOKEN = "test-token";
  root = mkdtempSync(join(tmpdir(), "flake-"));
  for (const path of [
    SPEC,
    "packages/server/src/service/governance/gate.spec.ts",
    "packages/sdk/src/x.spec.ts",
    "packages/server/src/service/query/query_execution.ts",
  ]) {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), "");
  }
  writeFileSync(
    join(root, "packages/server/tests/component/q.spec.ts"),
    'import { run } from "../../src/service/query/query_execution";\n',
  );
});
afterEach(() => {
  globalThis.fetch = realFetch;
  if (realToken === undefined) delete process.env.GH_TOKEN;
  else process.env.GH_TOKEN = realToken;
  rmSync(root, { recursive: true, force: true });
});

const run = (id: number) => `https://github.com/${R}/actions/runs/${id}`;
const now = new Date("2026-12-20T12:00:00Z");
const sight = (
  id: number,
  opts: Partial<Parameters<typeof sighting>[0]> = {},
) => sighting({ runUrl: run(id), spec: SPEC, test: TEST, now, root, ...opts });

describe("flake.mjs sighting", () => {
  it("opens the ci:flake issue on the first sighting, and only records it", async () => {
    const result = await sight(1, { error: "expected 1, got 2" });
    expect(result).toMatchObject({
      created: true,
      sightings: 1,
      action: "recorded",
    });
    expect(gh.issues).toHaveLength(1);
    expect(gh.issues[0].title).toBe(`ci:flake: ${SPEC} — ${TEST}`);
    expect(gh.issues[0].labels.map((l) => l.name)).toEqual(["ci:flake"]);
    expect(gh.issues[0].comments[0].body).toContain(run(1));
    expect(gh.issues[0].comments[0].body).toContain("expected 1, got 2");
    expect(gh.pulls).toHaveLength(0);
  });

  it("does not count the same run twice", async () => {
    await sight(1);
    const again = await sight(1);
    expect(again).toMatchObject({ created: false, sightings: 1 });
    expect(gh.issues[0].comments).toHaveLength(1);
  });

  it("quarantines on the second sighting within 7 days: bug label, PR, entry with owner and expiry", async () => {
    await sight(1, { now: new Date(now.getTime() - 3 * DAY) });
    const result = await sight(2, {
      spec: "tests/component/b.spec.ts",
      identity: { name: "A B", email: "a@b.c" },
    });
    expect(result).toMatchObject({
      sightings: 2,
      action: "quarantine-pr-opened",
    });
    expect(gh.issues[0].labels.map((l) => l.name)).toContain("bug");
    expect(gh.state.quarantine.files).toEqual([
      {
        path: "tests/component/b.spec.ts",
        issues: [{ issue: gh.issues[0].number, test: TEST }],
        owner: "patch-agent",
        quarantinedAt: "2026-12-20",
        expiresAt: "2026-12-27",
      },
    ]);
    const put = gh.calls.find((c) => c.method === "PUT")!;
    expect(put.body.branch).toBe(`ci/flake-quarantine-${gh.issues[0].number}`);
    expect(put.body.message).toContain("Signed-off-by: A B <a@b.c>");
    expect(gh.pulls).toHaveLength(1);
    expect(
      gh.issues[0].comments.some((c) => c.body.includes(`#${result.pr}`)),
    ).toBe(true);

    // A third sighting finds the open PR rather than opening another.
    const third = await sight(3);
    expect(third).toMatchObject({
      action: "quarantine-pr-open",
      pr: result.pr,
    });
    expect(gh.pulls).toHaveLength(1);
  });

  it("adds a second flaky test in a listed file to its entry, expiry unchanged", async () => {
    gh.state.quarantine.files.push({
      path: "tests/component/b.spec.ts",
      issues: [{ issue: 7, test: "b > other" }],
      owner: "patch-agent",
      quarantinedAt: "2026-12-18",
      expiresAt: "2026-12-25",
    });
    await sight(1);
    const result = await sight(2);
    expect(result.action).toBe("quarantine-pr-opened");
    expect(gh.state.quarantine.files).toHaveLength(1);
    expect(gh.state.quarantine.files[0]).toMatchObject({
      issues: [
        { issue: 7, test: "b > other" },
        { issue: gh.issues[0].number, test: TEST },
      ],
      expiresAt: "2026-12-25",
    });
  });

  it("does not quarantine when the earlier sighting is older than 7 days", async () => {
    await sight(1, { now: new Date(now.getTime() - 8 * DAY) });
    const result = await sight(2);
    expect(result).toMatchObject({ sightings: 1, action: "recorded" });
    expect(gh.pulls).toHaveLength(0);
  });

  it("counts only sightings posted by the maintainer or an allowlisted agent", async () => {
    gh.state.me = "someone-else";
    await sight(1);
    const second = await sight(2);
    expect(second).toMatchObject({ sightings: 0, action: "recorded" });
    expect(gh.pulls).toHaveLength(0);
    // A forged comment from another account does not stop a real sighting of that run.
    gh.state.me = MAINTAINER;
    expect(await sight(1)).toMatchObject({ sightings: 1 });
  });

  it("pages through more than 100 comments", async () => {
    await sight(1);
    for (let i = 0; i < 150; i++)
      gh.issues[0].comments.unshift({
        id: 9000 + i,
        body: "noise",
        user: { login: "x" },
      });
    const result = await sight(2);
    expect(result).toMatchObject({ sightings: 2 });
    expect(
      gh.calls.some(
        (c) => c.path.includes("/comments") && c.path.includes("page=2"),
      ),
    ).toBe(true);
  });

  it("never quarantines a security test: it says the test stays blocking", async () => {
    const spec = "packages/server/src/service/governance/gate.spec.ts";
    await sight(1, { spec });
    const result = await sight(2, { spec });
    expect(result.action).toBe("security-blocking");
    expect(gh.issues[0].labels.map((l) => l.name)).toContain("bug");
    expect(gh.pulls).toHaveLength(0);
    expect(gh.calls.some((c) => c.method === "PUT")).toBe(false);
    expect(
      gh.issues[0].comments.some((c) => /stays blocking/.test(c.body)),
    ).toBe(true);
  });

  it("asks for a security review on the quarantine PR of a spec that imports a security path", async () => {
    const spec = "packages/server/tests/component/q.spec.ts";
    await sight(1, { spec });
    const result = await sight(2, { spec });
    expect(result).toMatchObject({
      action: "quarantine-pr-opened",
      needsSecurityReview: true,
    });
    const body = gh.calls.find(
      (c) => c.method === "POST" && c.path === "/pulls",
    )!.body.body as string;
    expect(body).toContain("`Security-review: approved`");
    expect(body).toContain("query_execution.ts");
  });

  it("does not ask for a review when the spec imports no security path", async () => {
    await sight(1);
    expect((await sight(2)).needsSecurityReview).toBe(false);
  });

  it("does not quarantine a spec outside the server suites", async () => {
    const spec = "packages/sdk/src/x.spec.ts";
    await sight(1, { spec });
    const result = await sight(2, { spec });
    expect(result.action).toBe("not-quarantinable");
    expect(gh.pulls).toHaveLength(0);
  });

  it.each([
    "file:///x",
    "https://github.com/someone/else/actions/runs/1",
    "https://github.com/malloydata/publisher/actions/runs/1/../../x",
    "https://github.com/malloydata/publisher/actions/runs/1?x=1",
    `${run(1)} @someone`,
  ])("refuses the run URL %s", async (runUrl) => {
    await expect(sight(1, { runUrl })).rejects.toThrow(/run URL/);
    expect(gh.calls).toHaveLength(0);
  });

  it("accepts a job link", async () => {
    await expect(
      sight(1, { runUrl: `${run(1)}/job/42` }),
    ).resolves.toMatchObject({ action: "recorded" });
  });

  it("refuses a multi-line test name", async () => {
    await expect(sight(1, { test: "a\nb" })).rejects.toThrow();
    expect(gh.calls).toHaveLength(0);
  });

  it("puts the test name in a code span and mentions no one", async () => {
    await sight(1, { test: "pings @kylenesbit about `x`" });
    const issue = gh.issues[0];
    expect(issue.title).not.toContain("@kylenesbit");
    const body = gh.calls.find(
      (c) => c.method === "POST" && c.path === "/issues",
    )!.body.body as string;
    expect(body).toContain("`` pings @\u2060kylenesbit about `x` ``");
  });
});

describe("flake.mjs agent-ok at creation", () => {
  const ghRun = (id: number, over: Record<string, unknown> = {}) => ({
    id,
    html_url: run(id),
    repository: { full_name: R },
    name: "build",
    path: ".github/workflows/build.yml",
    event: "push",
    head_branch: "main",
    head_repository: { full_name: R },
    conclusion: "failure",
    run_attempt: 1,
    ...over,
  });
  const labels = () => gh.issues[0].labels.map((l) => l.name);

  it("labels the issue agent-ok when the first sighting is a failed main push run", async () => {
    gh.state.runs[1] = ghRun(1);
    await sight(1);
    expect(labels()).toEqual(["ci:flake", "agent-ok"]);
    expect(gh.calls).toContainEqual({
      method: "GET",
      path: "/actions/runs/1",
      body: {},
    });
  });

  it("labels it for a dispatched run on a release branch", async () => {
    gh.state.runs[1] = ghRun(1, {
      event: "workflow_dispatch",
      head_branch: "release/0.29",
    });
    await sight(1);
    expect(labels()).toEqual(["ci:flake", "agent-ok"]);
  });

  it("labels it when an earlier attempt failed and the rerun passed", async () => {
    gh.state.runs[1] = ghRun(1, { conclusion: "success", run_attempt: 2 });
    gh.state.attempts["1/1"] = { id: 1, conclusion: "failure" };
    await sight(1);
    expect(labels()).toEqual(["ci:flake", "agent-ok"]);
  });

  it("labels it when the named job belongs to the run and failed", async () => {
    gh.state.runs[1] = ghRun(1, { conclusion: "success", run_attempt: 2 });
    gh.state.jobs[9] = { id: 9, run_id: 1, conclusion: "failure" };
    await sight(1, { runUrl: `${run(1)}/job/9` });
    expect(labels()).toEqual(["ci:flake", "agent-ok"]);
  });

  it("does not label it when the run succeeded on every attempt", async () => {
    gh.state.runs[1] = ghRun(1, { conclusion: "success", run_attempt: 2 });
    gh.state.attempts["1/1"] = { id: 1, conclusion: "success" };
    await sight(1);
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("does not label it when the named job cannot be matched to the run", async () => {
    gh.state.runs[1] = ghRun(1);
    await sight(1, { runUrl: `${run(1)}/job/9` });
    expect(labels()).toEqual(["ci:flake"]);

    gh = fakeGitHub();
    globalThis.fetch = gh.fetchMock as unknown as typeof fetch;
    gh.state.runs[1] = ghRun(1);
    gh.state.jobs[9] = { id: 9, run_id: 2, conclusion: "failure" };
    await sight(1, { runUrl: `${run(1)}/job/9` });
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("does not label it when the named job passed", async () => {
    gh.state.runs[1] = ghRun(1);
    gh.state.jobs[9] = { id: 9, run_id: 1, conclusion: "success" };
    await sight(1, { runUrl: `${run(1)}/job/9` });
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("does not label it for a scan workflow's run, whatever its name", async () => {
    gh.state.runs[1] = ghRun(1, {
      event: "schedule",
      path: ".github/workflows/security-scan.yml",
    });
    await sight(1);
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("does not label it when only the run's page differs from the link", async () => {
    gh.state.runs[1] = ghRun(1, {
      html_url: "https://github.com/someone/publisher/actions/runs/1",
    });
    await sight(1);
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("does not label it when only the run's repository differs", async () => {
    gh.state.runs[1] = ghRun(1, {
      repository: { full_name: "someone/publisher" },
    });
    await sight(1);
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("labels it for a failed scheduled run on main", async () => {
    gh.state.runs[1] = ghRun(1, { event: "schedule" });
    await sight(1);
    expect(labels()).toEqual(["ci:flake", "agent-ok"]);
  });

  it("does not label it when GitHub answers with a different run", async () => {
    gh.state.runs[1] = ghRun(2);
    await sight(1);
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("does not label it for a fork's pull request run", async () => {
    gh.state.runs[1] = ghRun(1, {
      event: "pull_request",
      head_repository: { full_name: "someone/publisher" },
    });
    await sight(1);
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("does not label it for a pull_request run from this repository", async () => {
    gh.state.runs[1] = ghRun(1, {
      event: "pull_request",
      head_branch: "fix/x",
    });
    await sight(1);
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("does not label it when the run cannot be read", async () => {
    gh.state.runs[1] = null;
    await sight(1);
    expect(labels()).toEqual(["ci:flake"]);
  });

  it("never adds the label from a later sighting, and never removes it", async () => {
    gh.state.runs[2] = ghRun(2);
    await sight(1);
    await sight(2);
    expect(labels()).not.toContain("agent-ok");

    gh = fakeGitHub();
    globalThis.fetch = gh.fetchMock as unknown as typeof fetch;
    gh.state.runs[1] = ghRun(1);
    gh.state.runs[2] = ghRun(2, { event: "pull_request" });
    await sight(1);
    await sight(2);
    expect(labels()).toContain("agent-ok");
    expect(
      gh.calls.filter((c) => c.path.startsWith("/actions/runs/")),
    ).toHaveLength(1);
  });
});

describe("flake.mjs spec paths", () => {
  it("normalizes a spec from either root", () => {
    expect(normalizeSpec("tests/component/b.spec.ts", root)).toEqual({
      repoPath: SPEC,
      serverPath: "tests/component/b.spec.ts",
    });
    expect(normalizeSpec(SPEC, root).serverPath).toBe(
      "tests/component/b.spec.ts",
    );
    expect(
      normalizeSpec("packages/sdk/src/x.spec.ts", root).serverPath,
    ).toBeNull();
  });

  it.each([
    "./tests/component/b.spec.ts",
    "tests/./component/b.spec.ts",
    "tests/component/../component/b.spec.ts",
    "tests//component/b.spec.ts",
    "/packages/server/tests/component/b.spec.ts",
    "packages/server/tests/component/B.spec.ts",
    "Packages/server/tests/component/b.spec.ts",
    "../x.spec.ts",
    "packages/server/tests/component/missing.spec.ts",
    "packages/sdk/src/../src/x.spec.ts",
  ])("refuses %s", (spec) => {
    expect(() => normalizeSpec(spec, root)).toThrow();
  });
});

describe("flake.mjs helpers", () => {
  it("parses trusted sightings, one per run, and keeps the last 7 days", () => {
    const by = (login: string, body: string) => ({ body, user: { login } });
    const comments = [
      by(
        MAINTAINER,
        sightingComment({
          runUrl: run(1),
          at: "2026-12-01T00:00:00.000Z",
          error: "",
        }),
      ),
      by(
        MAINTAINER,
        sightingComment({
          runUrl: run(2),
          at: "2026-12-19T00:00:00.000Z",
          error: "e",
        }),
      ),
      by(
        MAINTAINER,
        sightingComment({
          runUrl: run(2),
          at: "2026-12-19T01:00:00.000Z",
          error: "e",
        }),
      ),
      by(
        "mallory",
        sightingComment({
          runUrl: run(3),
          at: "2026-12-19T00:00:00.000Z",
          error: "",
        }),
      ),
      by(MAINTAINER, "an ordinary comment"),
    ];
    const all = parseSightings(comments);
    expect(all.map((s) => s.runUrl)).toEqual([run(1), run(2)]);
    expect(recentSightings(all, now).map((s) => s.runUrl)).toEqual([run(2)]);
  });

  it("fences error text that holds backticks, truncates a long one, and mentions no one", () => {
    const body = sightingComment({
      runUrl: run(1),
      at: now.toISOString(),
      error: "```\nescape @team\n" + "x".repeat(5000),
    });
    expect(body).toContain("````text");
    expect(body).toContain("more characters");
    expect(body).not.toContain("@team");
    expect(issueTitle(SPEC, TEST)).toBe(`ci:flake: ${SPEC} — ${TEST}`);
  });

  it("builds a code span no backtick can close", () => {
    expect(codeSpan("plain")).toBe("`plain`");
    expect(codeSpan("a`b")).toBe("`` a`b ``");
    expect(codeSpan("a``b")).toBe("``` a``b ```");
  });

  it("pages until a short page", async () => {
    const items = Array.from({ length: 250 }, (_, i) => ({ id: i }));
    globalThis.fetch = (async (url: string) => {
      const u = new URL(url);
      const n = Number(u.searchParams.get("page"));
      return new Response(JSON.stringify(items.slice((n - 1) * 100, n * 100)));
    }) as unknown as typeof fetch;
    expect(await paginate("/repos/x/y/issues?state=open")).toHaveLength(250);
  });
});

describe("flake.mjs release", () => {
  let dir: string;
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "flake-release-"));
  });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  const write = (files: unknown[]) => {
    const list = join(dir, "quarantine.json");
    writeFileSync(list, JSON.stringify({ $comment: "c", files }));
    return list;
  };
  const read = (list: string) => JSON.parse(readFileSync(list, "utf8"));

  it("removes the file's entry when its only issue is released", async () => {
    const list = write([
      { path: "a", issues: [{ issue: 1, test: "t" }] },
      { path: "b", issues: [{ issue: 2, test: "t" }] },
    ]);
    expect(await releaseEntry(1, list, async () => true)).toEqual({
      path: "a",
      removed: true,
      open: [],
    });
    expect(read(list).files.map((f: { path: string }) => f.path)).toEqual([
      "b",
    ]);
    await expect(releaseEntry(1, list, async () => true)).rejects.toThrow(
      /no quarantine entry/,
    );
  });

  it("keeps the entry while another issue on the file is open, and frees it once all have closed", async () => {
    const list = write([
      {
        path: "a",
        issues: [
          { issue: 1, test: "t" },
          { issue: 2, test: "u" },
          { issue: 3, test: "v" },
        ],
      },
    ]);
    const closed = new Set([3]);
    expect(await releaseEntry(1, list, async (n) => closed.has(n))).toEqual({
      path: "a",
      removed: false,
      open: [2],
    });
    expect(read(list).files[0].issues).toEqual([
      { issue: 2, test: "u" },
      { issue: 3, test: "v" },
    ]);
    expect(
      (await releaseEntry(2, list, async (n) => closed.has(n))).removed,
    ).toBe(true);
    expect(read(list).files).toEqual([]);
  });
});
