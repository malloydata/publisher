// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  issueTitle,
  normalizeSpec,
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

type Call = { method: string; path: string; body: Record<string, unknown> };

/** An in-memory GitHub behind a mocked fetch: issues, comments, contents, refs and pulls. */
function fakeGitHub() {
  const calls: Call[] = [];
  const issues: {
    number: number;
    title: string;
    labels: { name: string }[];
    comments: { id: number; body: string }[];
  }[] = [];
  const pulls: { number: number; head: string }[] = [];
  const refs = new Set<string>();
  let quarantine = { $comment: "x", files: [] as unknown[] };
  let next = 100;
  const json = (body: unknown, status = 200) =>
    new Response(JSON.stringify(body), { status });

  const fetchMock = async (url: string, init: RequestInit = {}) => {
    const method = init.method ?? "GET";
    const u = new URL(url);
    const path = u.pathname.replace(`/repos/${R}`, "");
    const body = init.body ? JSON.parse(String(init.body)) : {};
    calls.push({ method, path: `${path}${u.search}`, body });
    let m: RegExpExecArray | null;
    if (method === "GET" && path === "/issues") {
      return json(issues.map((i) => ({ ...i, comments: undefined })));
    }
    if (method === "POST" && path === "/issues") {
      const issue = {
        number: next++,
        title: body.title,
        labels: body.labels.map((name: string) => ({ name })),
        comments: [],
      };
      issues.push(issue);
      return json(issue, 201);
    }
    if ((m = /^\/issues\/(\d+)\/comments$/.exec(path))) {
      const issue = issues.find((i) => i.number === Number(m![1]))!;
      if (method === "GET") return json(issue.comments);
      const comment = { id: next++, body: body.body };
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
      return json(pulls.filter((p) => p.head === head));
    }
    if (path === "/pulls" && method === "POST") {
      const pr = { number: next++, head: body.head };
      pulls.push(pr);
      return json(pr, 201);
    }
    if (path === "/contents/packages/server/tests/quarantine.json") {
      if (method === "PUT") {
        quarantine = JSON.parse(
          Buffer.from(body.content, "base64").toString("utf8"),
        );
        return json({});
      }
      return json({
        sha: "filesha",
        content: Buffer.from(JSON.stringify(quarantine)).toString("base64"),
      });
    }
    if (path.startsWith("/contents/") && method === "GET") {
      return path === `/contents/${SPEC}`
        ? json({ sha: "s" })
        : new Response("Not Found", { status: 404 });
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
  return {
    calls,
    issues,
    pulls,
    refs,
    fetchMock,
    get quarantine() {
      return quarantine;
    },
  };
}

let gh: ReturnType<typeof fakeGitHub>;
const realFetch = globalThis.fetch;
const realToken = process.env.GH_TOKEN;
beforeEach(() => {
  gh = fakeGitHub();
  globalThis.fetch = gh.fetchMock as unknown as typeof fetch;
  process.env.GH_TOKEN = "test-token";
});
afterEach(() => {
  globalThis.fetch = realFetch;
  if (realToken === undefined) delete process.env.GH_TOKEN;
  else process.env.GH_TOKEN = realToken;
});

const run = (id: number) => `https://github.com/${R}/actions/runs/${id}`;
const now = new Date("2026-12-20T12:00:00Z");

describe("flake.mjs sighting", () => {
  it("opens the ci:flake issue on the first sighting, and only records it", async () => {
    const result = await sighting({
      runUrl: run(1),
      spec: SPEC,
      test: TEST,
      error: "expected 1, got 2",
      now,
    });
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
    await sighting({ runUrl: run(1), spec: SPEC, test: TEST, now });
    const again = await sighting({
      runUrl: run(1),
      spec: SPEC,
      test: TEST,
      now,
    });
    expect(again).toMatchObject({ created: false, sightings: 1 });
    expect(gh.issues[0].comments).toHaveLength(1);
  });

  it("quarantines on the second sighting within 7 days: bug label, PR, entry with owner and expiry", async () => {
    await sighting({
      runUrl: run(1),
      spec: SPEC,
      test: TEST,
      now: new Date(now.getTime() - 3 * DAY),
    });
    const result = await sighting({
      runUrl: run(2),
      spec: "tests/component/b.spec.ts",
      test: TEST,
      now,
      identity: { name: "A B", email: "a@b.c" },
    });
    expect(result).toMatchObject({
      sightings: 2,
      action: "quarantine-pr-opened",
    });
    expect(gh.issues[0].labels.map((l) => l.name)).toContain("bug");
    expect(gh.quarantine.files).toEqual([
      {
        path: "tests/component/b.spec.ts",
        test: TEST,
        issue: gh.issues[0].number,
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
    const third = await sighting({
      runUrl: run(3),
      spec: SPEC,
      test: TEST,
      now,
    });
    expect(third).toMatchObject({
      action: "quarantine-pr-open",
      pr: result.pr,
    });
    expect(gh.pulls).toHaveLength(1);
  });

  it("does not quarantine when the earlier sighting is older than 7 days", async () => {
    await sighting({
      runUrl: run(1),
      spec: SPEC,
      test: TEST,
      now: new Date(now.getTime() - 8 * DAY),
    });
    const result = await sighting({
      runUrl: run(2),
      spec: SPEC,
      test: TEST,
      now,
    });
    expect(result).toMatchObject({ sightings: 1, action: "recorded" });
    expect(gh.pulls).toHaveLength(0);
  });

  it("never quarantines a security-path spec: it says the test stays blocking", async () => {
    const spec = "packages/server/src/service/governance/gate.spec.ts";
    await sighting({ runUrl: run(1), spec, test: TEST, now });
    const result = await sighting({ runUrl: run(2), spec, test: TEST, now });
    expect(result.action).toBe("security-blocking");
    expect(gh.issues[0].labels.map((l) => l.name)).toContain("bug");
    expect(gh.pulls).toHaveLength(0);
    expect(gh.calls.some((c) => c.method === "PUT")).toBe(false);
    expect(
      gh.issues[0].comments.some((c) => /stays blocking/.test(c.body)),
    ).toBe(true);
  });

  it("does not quarantine a spec outside the server suites", async () => {
    const spec = "packages/sdk/src/x.spec.ts";
    await sighting({ runUrl: run(1), spec, test: TEST, now });
    const result = await sighting({ runUrl: run(2), spec, test: TEST, now });
    expect(result.action).toBe("not-quarantinable");
    expect(gh.pulls).toHaveLength(0);
  });

  it("refuses a run URL that is not a GitHub link, or a multi-line test name", async () => {
    await expect(
      sighting({ runUrl: "file:///x", spec: SPEC, test: TEST, now }),
    ).rejects.toThrow();
    await expect(
      sighting({ runUrl: run(1), spec: SPEC, test: "a\nb", now }),
    ).rejects.toThrow();
    expect(gh.calls).toHaveLength(0);
  });
});

describe("flake.mjs helpers", () => {
  it("normalizes a spec from either root", () => {
    expect(normalizeSpec("./tests/component/b.spec.ts")).toEqual({
      repoPath: SPEC,
      serverPath: "tests/component/b.spec.ts",
    });
    expect(normalizeSpec(SPEC).serverPath).toBe("tests/component/b.spec.ts");
    expect(normalizeSpec("packages/sdk/a.spec.ts").serverPath).toBeNull();
    expect(() => normalizeSpec("../x.spec.ts")).toThrow();
  });

  it("parses sightings, one per run, and keeps the last 7 days", () => {
    const comments = [
      {
        body: sightingComment({
          runUrl: run(1),
          at: "2026-12-01T00:00:00.000Z",
          error: "",
        }),
      },
      {
        body: sightingComment({
          runUrl: run(2),
          at: "2026-12-19T00:00:00.000Z",
          error: "e",
        }),
      },
      {
        body: sightingComment({
          runUrl: run(2),
          at: "2026-12-19T01:00:00.000Z",
          error: "e",
        }),
      },
      { body: "an ordinary comment" },
    ];
    const all = parseSightings(comments);
    expect(all.map((s) => s.runUrl)).toEqual([run(1), run(2)]);
    expect(recentSightings(all, now).map((s) => s.runUrl)).toEqual([run(2)]);
  });

  it("fences error text that holds backticks, and truncates a long one", () => {
    const body = sightingComment({
      runUrl: run(1),
      at: now.toISOString(),
      error: "```\nescape\n" + "x".repeat(5000),
    });
    expect(body).toContain("````text");
    expect(body).toContain("more characters");
    expect(issueTitle(SPEC, TEST)).toBe(`ci:flake: ${SPEC} — ${TEST}`);
  });
});

describe("flake.mjs release", () => {
  let dir: string;
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "flake-"));
  });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  it("removes the issue's entry and keeps the rest", () => {
    const list = join(dir, "quarantine.json");
    writeFileSync(
      list,
      JSON.stringify({
        $comment: "c",
        files: [
          { path: "a", issue: 1 },
          { path: "b", issue: 2 },
        ],
      }),
    );
    expect(releaseEntry(1, list)).toEqual([{ path: "a", issue: 1 }]);
    expect(JSON.parse(readFileSync(list, "utf8"))).toEqual({
      $comment: "c",
      files: [{ path: "b", issue: 2 }],
    });
    expect(() => releaseEntry(1, list)).toThrow(/no quarantine entry/);
  });
});
