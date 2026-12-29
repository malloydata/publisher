// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import {
  AGENT_OK,
  admitsAgent,
  decide,
  issueTitle,
  labelsFor,
  LABEL,
  LABELS,
  decideStartup,
  failsAtStartup,
  MAX_STARTUP_OPENS,
  ownRuns,
  startupTitle,
  startupWorkflow,
  stillTriggers,
  report,
  summarize,
  sweepStartupFailures,
} from "./red-run-issue.mjs";

const R = "malloydata/publisher";
const WORKFLOWS = join(import.meta.dir, "../../.github/workflows");

type Run = {
  id: number;
  run_number: number;
  run_attempt: number;
  name: string;
  path: string;
  workflow_id: number;
  event: string;
  head_branch: string;
  head_sha: string;
  head_repository: { full_name: string };
  conclusion: string;
  html_url: string;
  created_at: string;
};

function run(n: number, conclusion: string, over: Partial<Run> = {}): Run {
  return {
    id: 1000 + n,
    run_number: n,
    run_attempt: 1,
    name: "nightly",
    path: ".github/workflows/nightly.yml",
    workflow_id: 7,
    event: "schedule",
    head_branch: "main",
    head_sha: `${n}`.padStart(40, "a"),
    head_repository: { full_name: R },
    conclusion,
    html_url: `https://github.com/${R}/actions/runs/${1000 + n}`,
    created_at: `2026-12-${String(n).padStart(2, "0")}T06:41:00Z`,
    ...over,
  };
}

type Issue = {
  number: number;
  title: string;
  body: string;
  state: string;
  labels: { name: string }[];
  comments: string[];
};

/** An in-memory GitHub behind a mocked fetch. */
function fakeGitHub(
  history: Run[],
  jobs: Record<number, object[]> = {},
  startupFailures: Run[] = [],
  byWorkflow: Record<string, Run[]> = {},
) {
  const calls: { method: string; path: string; query?: string }[] = [];
  const issues: Issue[] = [];
  const labels = new Set<string>();
  let next = 1;
  const json = (body: unknown, status = 200) =>
    new Response(JSON.stringify(body), { status });
  const fetchMock = async (url: string, init: RequestInit = {}) => {
    const method = init.method ?? "GET";
    const u = new URL(url);
    const path = u.pathname.replace(`/repos/${R}`, "");
    const body = init.body ? JSON.parse(String(init.body)) : {};
    calls.push({ method, path });
    let m: RegExpExecArray | null;
    if (method === "GET" && path === "/issues") {
      const label = u.searchParams.get("labels");
      return json(
        issues.filter(
          (i) =>
            i.state === (u.searchParams.get("state") ?? "open") &&
            i.labels.some((l) => l.name === label),
        ),
      );
    }
    if (method === "POST" && path === "/labels") {
      if (labels.has(body.name)) return new Response("exists", { status: 422 });
      labels.add(body.name);
      return json({}, 201);
    }
    if (method === "POST" && path === "/issues") {
      const issue = {
        number: next++,
        title: body.title,
        body: body.body,
        state: "open",
        labels: body.labels.map((name: string) => ({ name })),
        comments: [],
      };
      issues.push(issue);
      return json(issue, 201);
    }
    if ((m = /^\/issues\/(\d+)$/.exec(path)) && method === "PATCH") {
      const issue = issues.find((i) => i.number === Number(m![1]))!;
      Object.assign(issue, body);
      return json(issue);
    }
    if ((m = /^\/issues\/(\d+)\/comments$/.exec(path)) && method === "POST") {
      issues.find((i) => i.number === Number(m![1]))!.comments.push(body.body);
      return json({}, 201);
    }
    if ((m = /^\/actions\/workflows\/(\d+)\/runs$/.exec(path))) {
      const event = u.searchParams.get("event");
      return json({
        workflow_runs:
          byWorkflow[`${m[1]}/${event}`] ?? byWorkflow[m[1]] ?? history,
      });
    }
    if (method === "GET" && path === "/actions/runs") {
      calls[calls.length - 1].query = u.search;
      return json({ workflow_runs: startupFailures });
    }
    if ((m = /^\/actions\/runs\/(\d+)\/attempts\/\d+\/jobs$/.exec(path))) {
      return json({ jobs: jobs[Number(m[1])] ?? [] });
    }
    return new Response(`unexpected ${method} ${path}`, { status: 500 });
  };
  return { calls, issues, labels, fetchMock };
}

let gh: ReturnType<typeof fakeGitHub>;
const realFetch = globalThis.fetch;
const realToken = process.env.GH_TOKEN;
const realRepo = process.env.GITHUB_REPOSITORY;
function useGitHub(
  history: Run[],
  jobs: Record<number, object[]> = {},
  startupFailures: Run[] = [],
  byWorkflow: Record<string, Run[]> = {},
) {
  gh = fakeGitHub(history, jobs, startupFailures, byWorkflow);
  globalThis.fetch = gh.fetchMock as unknown as typeof fetch;
}
beforeEach(() => {
  process.env.GH_TOKEN = "test-token";
  process.env.GITHUB_REPOSITORY = R;
});
afterEach(() => {
  globalThis.fetch = realFetch;
  if (realToken === undefined) delete process.env.GH_TOKEN;
  else process.env.GH_TOKEN = realToken;
  if (realRepo === undefined) delete process.env.GITHUB_REPOSITORY;
  else process.env.GITHUB_REPOSITORY = realRepo;
});

const failedJob = (name: string, conclusion = "failure") => ({
  name,
  conclusion,
  html_url: `https://github.com/${R}/actions/runs/1/job/${name.length}`,
});

describe("summarize", () => {
  it("counts the red streak back to the last green run, skipping cancelled", () => {
    const s = summarize(
      [
        run(5, "failure"),
        run(4, "cancelled"),
        run(3, "timed_out"),
        run(2, "success"),
        run(1, "failure"),
      ],
      R,
    );
    expect(s.state).toBe("red");
    expect(s.newest.run_number).toBe(5);
    expect(s.first.run_number).toBe(3);
    expect(s.count).toBe(2);
    expect(s.atLeast).toBe(false);
    expect(s.lastGreen.run_number).toBe(2);
  });

  it("says `at least` when no green run is in the history", () => {
    const s = summarize([run(2, "failure"), run(1, "failure")], R);
    expect(s.count).toBe(2);
    expect(s.atLeast).toBe(true);
    expect(s.lastGreen).toBeNull();
  });

  it("follows the newest run, whatever order the runs finished in", () => {
    expect(summarize([run(3, "success"), run(4, "failure")], R).state).toBe(
      "red",
    );
    expect(summarize([run(4, "success"), run(3, "failure")], R).state).toBe(
      "green",
    );
  });

  it("counts only schedule and push runs on this repository's main", () => {
    const s = summarize(
      [
        run(9, "failure", { event: "pull_request", head_branch: "fix" }),
        run(8, "failure", { event: "push", head_branch: "release/0.29" }),
        run(7, "failure", { event: "workflow_dispatch" }),
        run(6, "failure", {
          event: "pull_request",
          head_repository: { full_name: "someone/publisher" },
        }),
        run(5, "success", { event: "push" }),
      ],
      R,
    );
    expect(s.state).toBe("green");
    expect(s.newest.run_number).toBe(5);
  });
});

describe("summarize, attempts of one run", () => {
  const attempt = (n: number, conclusion: string) =>
    run(7, conclusion, { run_attempt: n });

  it("follows a run's newest attempt, whatever order they are listed in", () => {
    for (const [older, newer, state] of [
      ["success", "failure", "red"],
      ["failure", "success", "green"],
    ]) {
      const rows = [attempt(1, older), attempt(2, newer)];
      for (const listed of [rows, rows.toReversed()]) {
        const s = summarize([...listed, run(6, "failure")], R);
        expect(s.state).toBe(state);
        expect(s.newest.run_attempt).toBe(2);
      }
    }
  });

  it("counts a run once, however many attempts are listed", () => {
    const s = summarize(
      [attempt(1, "failure"), attempt(2, "failure"), run(6, "success")],
      R,
    );
    expect(s.count).toBe(1);
  });

  it("keeps an attempt's result when a later one was cancelled", () => {
    const s = summarize(
      [attempt(2, "cancelled"), attempt(1, "failure"), run(6, "success")],
      R,
    );
    expect(s.state).toBe("red");
    expect(s.newest.run_attempt).toBe(1);
  });
});

describe("summarize, startup failures", () => {
  it("counts a startup failure as red, in the same streak as a failure", () => {
    const s = summarize(
      [
        run(3, "success"),
        run(4, "failure"),
        run(5, "cancelled"),
        run(6, "startup_failure"),
      ],
      R,
    );
    expect(s.state).toBe("red");
    expect(s.newest.run_number).toBe(6);
    expect(s.first.run_number).toBe(4);
    expect(s.count).toBe(2);
  });
});

describe("failsAtStartup and decideStartup", () => {
  const sf = (n: number) =>
    run(n, "startup_failure", { event: "pull_request_target" });
  it("flags a workflow whose last three runs on the event all failed at startup", () => {
    expect(failsAtStartup([sf(9), sf(8), sf(7), run(6, "success")])).toBe(true);
    expect(failsAtStartup([sf(9), sf(8), run(7, "success")])).toBe(false);
    expect(failsAtStartup([sf(9), sf(8)])).toBe(false);
  });

  it("opens, updates, closes once a run starts, or does nothing", () => {
    const issue = { number: 1 };
    expect(decideStartup([sf(9), sf(8), sf(7)], null)).toBe("open");
    expect(decideStartup([sf(9), sf(8), sf(7)], issue)).toBe("update");
    expect(decideStartup([run(10, "failure"), sf(9), sf(8)], issue)).toBe(
      "close",
    );
    expect(decideStartup([sf(10), run(9, "success"), sf(8)], issue)).toBe(
      "none",
    );
    expect(decideStartup([run(10, "success")], null)).toBe("none");
  });

  it("reads only this repository's own runs, newest first", () => {
    const fork = { head_repository: { full_name: "someone/publisher" } };
    expect(
      ownRuns([sf(7), run(9, "success", fork), sf(8)], R).map(
        (r) => r.run_number,
      ),
    ).toEqual([8, 7]);
  });
});

describe("sweepStartupFailures", () => {
  const NOW = new Date("2026-12-21T12:00:00Z");
  const label = {
    workflow_id: 9,
    name: "@someone `injected`",
    path: ".github/workflows/label-community.yml",
    head_branch: "feature/@someone",
  };
  const sf = (n: number, event = "pull_request_target", over = {}) =>
    run(n, "startup_failure", { ...label, event, ...over });
  const fork = { head_repository: { full_name: "someone/publisher" } };
  // Every trigger still on main unless a case says otherwise.
  const sweep = (now = NOW, triggers = () => true) =>
    sweepStartupFailures(now, triggers);

  it("reports a workflow failing at startup on a pull request event, not only main", async () => {
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
    });
    expect(await sweep()).toEqual([
      {
        workflow: label.path,
        event: "pull_request_target",
        action: "open",
        issue: 1,
      },
    ]);
    const listing = gh.calls.find((c) => c.path === "/actions/runs")!;
    const q = new URLSearchParams(listing.query);
    expect(q.get("status")).toBe("startup_failure");
    expect(q.get("created")).toBe(">=2026-12-14");
    expect(q.has("branch")).toBe(false);
    const [issue] = gh.issues;
    expect(issue.title).toBe(startupTitle(label.path, "pull_request_target"));
    expect(issue.labels.map((l) => l.name)).toEqual(LABELS);
    expect(startupWorkflow(issue.body)).toEqual({
      id: 9,
      path: label.path,
      event: "pull_request_target",
    });
  });

  it("puts no run-supplied text in the issue: no workflow name, no branch", async () => {
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
    });
    await sweep();
    const [issue] = gh.issues;
    expect(issue.body).not.toContain("@");
    expect(issue.body).not.toContain("injected");
    expect(issue.body).toContain("`.github/workflows/label-community.yml`");
  });

  it("never reads a fork's runs", async () => {
    // A fork's startup failures name nothing, and a fork's runs in a
    // workflow's history do not count towards the three.
    useGitHub([], {}, [sf(20, "pull_request", fork)], {
      "9/pull_request": [sf(20, "pull_request", fork)],
    });
    expect(await sweep()).toEqual([]);
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [
        sf(12, "pull_request_target", fork),
        sf(11, "pull_request_target", fork),
        sf(9),
        run(8, "success", label),
      ],
    });
    expect(await sweep()).toEqual([
      { workflow: label.path, event: "pull_request_target", action: "none" },
    ]);
    expect(gh.issues).toHaveLength(0);
  });

  it("checks each event on its own, so runs that start on one cannot hide another", async () => {
    useGitHub([], {}, [sf(9), sf(5, "push")], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
      "9/push": [
        run(10, "success", { ...label, event: "push" }),
        sf(5, "push"),
      ],
    });
    expect(await sweep()).toEqual([
      {
        workflow: label.path,
        event: "pull_request_target",
        action: "open",
        issue: 1,
      },
      { workflow: label.path, event: "push", action: "none" },
    ]);
  });

  it("opens at most MAX_STARTUP_OPENS issues per sweep and logs the rest", async () => {
    const many = Array.from({ length: MAX_STARTUP_OPENS + 2 }, (_, k) => ({
      workflow_id: 100 + k,
      path: `.github/workflows/w${k}.yml`,
    }));
    const listing = many.map((w, k) => sf(50 + k, "push", w));
    const histories = Object.fromEntries(
      many.map((w) => [
        `${w.workflow_id}/push`,
        [sf(3, "push", w), sf(2, "push", w), sf(1, "push", w)],
      ]),
    );
    useGitHub([], {}, listing, histories);
    const results = await sweep();
    expect(gh.issues).toHaveLength(MAX_STARTUP_OPENS);
    expect(results.filter((r) => r.action === "capped")).toHaveLength(2);
  });

  it("leaves a workflow alone until three runs in a row failed at startup", async () => {
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), run(8, "success", label), sf(7)],
    });
    expect(await sweep()).toEqual([
      { workflow: label.path, event: "pull_request_target", action: "none" },
    ]);
    expect(gh.issues).toHaveLength(0);
  });

  it("closes the issue once the workflow starts again, past the sweep window", async () => {
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
    });
    await sweep();
    const { issues } = gh;
    // No startup failure in the window: the open issue alone names the workflow.
    useGitHub([], {}, [], {
      "9/pull_request_target": [run(10, "success", label), sf(9), sf(8)],
    });
    gh.issues.push(...issues);
    expect(await sweep()).toEqual([
      {
        workflow: label.path,
        event: "pull_request_target",
        action: "close",
        issue: 1,
      },
    ]);
    expect(gh.issues[0].state).toBe("closed");
    expect(gh.issues[0].comments[0]).toContain("Starts again");
  });

  it("reopens the closed issue when the workflow fails at startup again", async () => {
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
    });
    await sweep();
    gh.issues[0].state = "closed";
    const { issues } = gh;
    useGitHub([], {}, [sf(12)], {
      "9/pull_request_target": [sf(12), sf(11), sf(10)],
    });
    gh.issues.push(...issues);
    expect(await sweep()).toEqual([
      {
        workflow: label.path,
        event: "pull_request_target",
        action: "reopen",
        issue: 1,
      },
    ]);
    expect(gh.issues).toHaveLength(1);
    expect(gh.issues[0].state).toBe("open");
  });

  it("does nothing when no workflow failed at startup and no issue is open", async () => {
    useGitHub([], {}, []);
    expect(await sweep(new Date())).toEqual([]);
  });

  it("closes the issue of a trigger the workflow on main no longer has, as not planned", async () => {
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
    });
    await sweep();
    const { issues } = gh;
    // Still in the window, history still all startup failures: only the file says it is retired.
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
    });
    gh.issues.push(...issues);
    expect(
      await sweep(NOW, (path, event) => event !== "pull_request_target"),
    ).toEqual([
      {
        workflow: label.path,
        event: "pull_request_target",
        action: "retire",
        issue: 1,
      },
    ]);
    expect(gh.issues[0].state).toBe("closed");
    expect(
      (gh.issues[0] as Issue & { state_reason?: string }).state_reason,
    ).toBe("not_planned");
    expect(gh.issues[0].comments[0]).toContain("no longer runs on");
    expect(gh.calls.some((c) => c.path.startsWith("/actions/workflows/"))).toBe(
      false,
    );
  });

  it("opens no issue for a retired trigger", async () => {
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
    });
    expect(await sweep(NOW, () => false)).toEqual([
      { workflow: label.path, event: "pull_request_target", action: "none" },
    ]);
    expect(gh.issues).toHaveLength(0);
  });

  it("reads main's workflow file by default: label-community.yml no longer runs on pull_request_target", async () => {
    useGitHub([], {}, [sf(9)], {
      "9/pull_request_target": [sf(9), sf(8), sf(7)],
    });
    expect(await sweepStartupFailures(NOW)).toEqual([
      { workflow: label.path, event: "pull_request_target", action: "none" },
    ]);
  });
});

describe("stillTriggers", () => {
  const read = (name: string) => readFileSync(join(WORKFLOWS, name), "utf8");

  it("reads the trigger, not a comment that names an old one", () => {
    const text = read("label-community.yml");
    expect(text).toContain("pull_request_target");
    expect(stillTriggers(text, "pull_request_target")).toBe(false);
    expect(stillTriggers(text, "workflow_run")).toBe(true);
  });

  it("matches whole event names only", () => {
    const text = "on:\n  pull_request_target:\n    types: [opened]\n";
    expect(stillTriggers(text, "pull_request_target")).toBe(true);
    expect(stillTriggers(text, "pull_request")).toBe(false);
    expect(stillTriggers("on: [push, pull_request]\n", "push")).toBe(true);
    expect(stillTriggers("on:\n  workflow-dispatch-ish:\n", "workflow")).toBe(
      false,
    );
  });

  it("a deleted workflow runs on nothing", () => {
    expect(stillTriggers(null, "push")).toBe(false);
  });
});

describe("decide", () => {
  it("opens, updates, closes, or does nothing", () => {
    const red = summarize([run(1, "failure")], R);
    const green = summarize([run(1, "success")], R);
    expect(decide(red, null)).toBe("open");
    expect(decide(red, { number: 1 })).toBe("update");
    expect(decide(green, { number: 1 })).toBe("close");
    expect(decide(green, null)).toBe("none");
    expect(decide({ state: "none" }, { number: 1 })).toBe("none");
  });
});

describe("report", () => {
  it("opens one labelled issue on a red run, naming jobs, streak and last green", async () => {
    const red = run(5, "failure");
    useGitHub([run(4, "failure"), run(3, "success")], {
      [red.id]: [
        failedJob("mixed version (main builds, latest release serves)"),
        failedJob("hammer", "timed_out"),
        { name: "passed", conclusion: "success", html_url: "x" },
      ],
    });
    expect(await report(red)).toEqual({ action: "open", issue: 1 });
    expect(gh.labels.has(LABEL)).toBe(true);
    expect(gh.issues).toHaveLength(1);
    const [issue] = gh.issues;
    expect(issue.title).toBe(issueTitle(red.path));
    expect(issue.title).toBe("CI: nightly.yml is red on main");
    expect(issue.labels.map((l) => l.name)).toEqual([...LABELS, AGENT_OK]);
    expect(LABELS).toContain("triage");
    expect(issue.body).toContain(
      "mixed version (main builds, latest release serves)",
    );
    expect(issue.body).toContain("hammer](");
    expect(issue.body).toContain("(timed out)");
    expect(issue.body).not.toContain("passed");
    expect(issue.body).toContain("[#4](");
    expect(issue.body).toContain("2 red runs in a row");
    expect(issue.body).toContain("**Last green run:** [#3](");
  });

  it("updates the open issue on the next red run, without opening another", async () => {
    useGitHub([run(4, "failure"), run(3, "success")]);
    await report(run(4, "failure"));
    useGitHubKeeping([run(5, "failure"), run(4, "failure"), run(3, "success")]);
    expect(await report(run(5, "failure"))).toEqual({
      action: "update",
      issue: 1,
    });
    expect(gh.issues).toHaveLength(1);
    expect(gh.issues[0].body).toContain("2 red runs in a row");
    expect(gh.issues[0].body).toContain("[#5](");
    expect(
      gh.calls.some((c) => c.method === "POST" && c.path === "/issues"),
    ).toBe(false);
  });

  it("leaves an unchanged body alone", async () => {
    useGitHub([run(4, "failure"), run(3, "success")]);
    await report(run(4, "failure"));
    const before = gh.calls.length;
    await report(run(4, "failure"));
    const after = gh.calls.slice(before);
    expect(after.some((c) => c.method === "PATCH")).toBe(false);
  });

  it("closes the issue with a comment on the next green run", async () => {
    useGitHub([run(4, "failure"), run(3, "success")]);
    await report(run(4, "failure"));
    useGitHubKeeping([run(5, "success"), run(4, "failure")]);
    expect(await report(run(5, "success"))).toEqual({
      action: "close",
      issue: 1,
    });
    expect(gh.issues[0].state).toBe("closed");
    expect(gh.issues[0].comments[0]).toContain("Green again: [#5](");
  });

  it("reopens the same issue when a flaky workflow goes red, green, red", async () => {
    useGitHub([run(4, "failure"), run(3, "success")]);
    const opened = await report(run(4, "failure"));
    useGitHubKeeping([run(5, "success"), run(4, "failure")]);
    await report(run(5, "success"));
    expect(gh.issues[0].state).toBe("closed");
    useGitHubKeeping([run(6, "failure"), run(5, "success"), run(4, "failure")]);
    expect(await report(run(6, "failure"))).toEqual({
      action: "reopen",
      issue: opened.issue,
    });
    expect(gh.issues).toHaveLength(1);
    expect(gh.issues[0].state).toBe("open");
    expect(gh.issues[0].body).toContain("**Last green run:** [#5](");
    expect(gh.issues[0].comments.at(-1)).toContain("Red again: [#6](");
    expect(
      gh.calls.some((c) => c.method === "POST" && c.path === "/issues"),
    ).toBe(false);
  });

  it("opens a new issue rather than reopen a closed one without the label", async () => {
    useGitHub([run(4, "failure")]);
    gh.issues.push({
      number: 50,
      title: issueTitle(run(4, "failure").path),
      body: "",
      state: "closed",
      labels: [{ name: "bug" }],
      comments: [],
    });
    expect((await report(run(4, "failure"))).action).toBe("open");
    expect(gh.issues.find((i) => i.number === 50)!.state).toBe("closed");
  });

  it("does not close for a green run older than the newest red one", async () => {
    useGitHub([run(5, "failure")]);
    await report(run(5, "failure"));
    useGitHubKeeping([run(5, "failure"), run(4, "success")]);
    expect((await report(run(4, "success"))).action).toBe("update");
    expect(gh.issues[0].state).toBe("open");
  });

  it("does not close for an older green attempt of a run whose newest attempt is red", async () => {
    const red = run(5, "failure", { run_attempt: 2 });
    useGitHub([red]);
    await report(red);
    useGitHubKeeping([red]);
    expect((await report(run(5, "success"))).action).toBe("update");
    expect(gh.issues[0].state).toBe("open");
    expect(gh.issues[0].comments).toEqual([]);
  });

  it("closes for a run whose newest attempt is green, woken by an older red one", async () => {
    useGitHub([run(5, "failure")]);
    await report(run(5, "failure"));
    useGitHubKeeping([run(5, "success", { run_attempt: 2 })]);
    expect((await report(run(5, "failure"))).action).toBe("close");
    expect(gh.issues[0].state).toBe("closed");
  });

  it("reads nothing more for a green run when no issue is open", async () => {
    useGitHub([run(5, "success")]);
    expect(await report(run(5, "success"))).toEqual({ action: "none" });
    expect(gh.calls).toEqual([{ method: "GET", path: "/issues" }]);
  });

  it("opens an issue for a run that failed at startup, reading no jobs", async () => {
    const red = run(5, "startup_failure", { event: "push" });
    useGitHub([red, run(4, "success")]);
    expect(await report(red)).toEqual({ action: "open", issue: 1 });
    const [issue] = gh.issues;
    expect(issue.body).toContain("failed at startup, before any job ran");
    expect(issue.body).toContain("**Failing jobs:** none ran.");
    expect(issue.body).toContain("1 red run in a row");
    expect(gh.calls.some((c) => c.path.includes("/jobs"))).toBe(false);
  });

  it("ignores a cancelled run", async () => {
    useGitHub([]);
    expect(await report(run(5, "cancelled"))).toEqual({ action: "ignored" });
    expect(gh.calls).toEqual([]);
  });

  it("ignores pull request, release branch and dispatched runs", async () => {
    useGitHub([]);
    for (const over of [
      { event: "pull_request", head_branch: "feature" },
      {
        event: "pull_request",
        head_repository: { full_name: "someone/publisher" },
      },
      { event: "push", head_branch: "release/0.29" },
      { event: "workflow_dispatch" },
    ]) {
      expect(await report(run(5, "failure", over))).toEqual({
        action: "ignored",
      });
    }
    expect(gh.calls).toEqual([]);
  });
});

describe("agent-ok at creation", () => {
  const fork = { head_repository: { full_name: "someone/publisher" } };

  it("admits a push, dispatch or schedule on main or a release branch of this repository", () => {
    for (const over of [
      { event: "push" },
      { event: "schedule" },
      { event: "schedule", head_branch: "release/0.29" },
      { event: "workflow_dispatch" },
      { event: "push", head_branch: "release/0.29" },
      { event: "workflow_dispatch", head_branch: "release/0.28.7" },
    ]) {
      expect(admitsAgent(run(5, "failure", over), R)).toBe(true);
      expect(labelsFor(run(5, "failure", over), R)).toEqual([
        ...LABELS,
        AGENT_OK,
      ]);
    }
  });

  it("does not admit a pull request, a fork, a scan or another branch", () => {
    for (const over of [
      { event: "pull_request" },
      { event: "pull_request", ...fork },
      { event: "pull_request_target" },
      { event: "push", ...fork },
      { event: "workflow_dispatch", ...fork },
      { event: "schedule", ...fork },
      { event: "schedule", head_branch: "feature" },
      { event: "schedule", path: ".github/workflows/security-scan.yml" },
      { event: "schedule", path: ".github/workflows/image-scan.yml" },
      { event: "schedule", conclusion: "startup_failure" },
      { event: "push", head_branch: "feature" },
      { event: "push", head_branch: "release/0.29-hotfix" },
      { event: "push", head_branch: "release/next" },
      { event: "push", head_branch: "sync/0.29-0123456789" },
      { event: "push", conclusion: "startup_failure" },
      { event: "push", conclusion: "success" },
      { event: "push", conclusion: "cancelled" },
      { event: "push", path: ".github/workflows/security-scan.yml" },
      {
        event: "schedule",
        name: "nightly",
        path: ".github/workflows/security-scan.yml@refs/heads/main",
      },
      { event: "push", path: undefined },
      { event: "push", path: "" },
      { event: "schedule", path: "./.github/workflows/security-scan.yml" },
      { event: "workflow_dispatch", path: ".github/workflows/image-scan.yml" },
    ]) {
      const r = run(5, "failure");
      expect(admitsAgent({ ...r, ...over }, R)).toBe(false);
      expect(labelsFor({ ...r, ...over }, R)).toEqual(LABELS);
    }
  });

  it("labels the issue a red main push run opens", async () => {
    const red = run(5, "failure", { event: "push" });
    useGitHub([red, run(4, "success")]);
    expect(await report(red)).toEqual({ action: "open", issue: 1 });
    expect(gh.issues[0].labels.map((l) => l.name)).toEqual([
      ...LABELS,
      AGENT_OK,
    ]);
  });

  it("labels the issue a failed scheduled main run opens", async () => {
    const red = run(5, "failure");
    expect(red.event).toBe("schedule");
    useGitHub([red, run(4, "success")]);
    expect((await report(red)).action).toBe("open");
    expect(gh.issues[0].labels.map((l) => l.name)).toEqual([
      ...LABELS,
      AGENT_OK,
    ]);
  });

  for (const file of ["security-scan.yml", "image-scan.yml"]) {
    it(`does not label the issue a failed scheduled ${file} run opens, whatever its name`, async () => {
      const scan = { path: `.github/workflows/${file}`, name: "nightly" };
      const red = run(5, "failure", scan);
      useGitHub([red, run(4, "success", scan)]);
      expect((await report(red)).action).toBe("open");
      expect(gh.issues[0].labels.map((l) => l.name)).toEqual(LABELS);
    });
  }

  it("labels a run named like a scan whose file is not one", async () => {
    expect(admitsAgent(run(5, "failure", { name: "Security Scan" }), R)).toBe(
      true,
    );
  });

  it("a later failed run does not add the label to an issue opened without it", async () => {
    const startup = run(4, "startup_failure", { event: "push" });
    useGitHub([startup, run(3, "success")]);
    await report(startup);
    expect(gh.issues[0].labels.map((l) => l.name)).toEqual(LABELS);
    const red = run(5, "failure");
    useGitHubKeeping([red, startup, run(3, "success")]);
    expect((await report(red)).action).toBe("update");
    expect(gh.issues[0].labels.map((l) => l.name)).toEqual(LABELS);
  });

  it("keeps a reopened issue's labels as they are", async () => {
    useGitHub([run(4, "failure")]);
    gh.issues.push({
      number: 50,
      title: issueTitle(run(4, "failure").path),
      body: "",
      state: "closed",
      labels: [{ name: LABEL }, { name: AGENT_OK }],
      comments: [],
    });
    expect((await report(run(4, "failure"))).action).toBe("reopen");
    expect(gh.issues[0].labels.map((l) => l.name)).toEqual([LABEL, AGENT_OK]);
  });

  it("does not label the issue a main push that failed at startup opens", async () => {
    const red = run(5, "startup_failure", { event: "push" });
    useGitHub([red, run(4, "success")]);
    expect((await report(red)).action).toBe("open");
    expect(gh.issues[0].labels.map((l) => l.name)).toEqual(LABELS);
  });

  it("never labels a startup-sweep issue, even from a main push", async () => {
    const sf = (n: number) =>
      run(n, "startup_failure", { workflow_id: 9, event: "push" });
    useGitHub([], {}, [sf(9)], { "9/push": [sf(9), sf(8), sf(7)] });
    await sweepStartupFailures(new Date("2026-12-21T12:00:00Z"), () => true);
    expect(gh.issues[0].labels.map((l) => l.name)).toEqual(LABELS);
  });
});

/** A new history, keeping the issues and labels the last fake holds. */
function useGitHubKeeping(history: Run[]) {
  const { issues, labels } = gh;
  useGitHub(history);
  gh.issues.push(...issues);
  for (const l of labels) gh.labels.add(l);
}

describe("red-run-issue.yml", () => {
  const yaml = (file: string) =>
    Bun.YAML.parse(readFileSync(join(WORKFLOWS, file), "utf8")) as {
      name: string;
      on: Record<string, { workflows?: string[] } | null>;
    };

  it("watches build and every workflow with a schedule", () => {
    const expected = ["build"];
    for (const file of readdirSync(WORKFLOWS)) {
      if (!file.endsWith(".yml")) continue;
      const doc = yaml(file);
      if (doc.on && "schedule" in doc.on) expected.push(doc.name);
    }
    const watched = yaml("red-run-issue.yml").on.workflow_run!.workflows!;
    expect([...watched].sort()).toEqual([...new Set(expected)].sort());
  });

  it("sweeps startup failures in a job of its own, after `report`, with pinned actions", () => {
    const doc = Bun.YAML.parse(
      readFileSync(join(WORKFLOWS, "red-run-issue.yml"), "utf8"),
    ) as {
      jobs: Record<
        string,
        {
          needs?: string;
          if?: string;
          steps: { uses?: string; run?: string }[];
        }
      >;
    };
    const sweep = doc.jobs.startup_failures;
    expect(sweep.needs).toBe("report");
    expect(sweep.if).toContain("!cancelled()");
    expect(sweep.steps.map((s) => s.run ?? "")).toContain(
      "node scripts/ci/red-run-issue.mjs --startup-failures",
    );
    for (const job of Object.values(doc.jobs)) {
      for (const step of job.steps) {
        if (step.uses) expect(step.uses).toMatch(/@[0-9a-f]{40}$/);
      }
    }
  });

  it("label-community.yml finds the pull request into main by head owner and branch, not commit", () => {
    const text = readFileSync(join(WORKFLOWS, "label-community.yml"), "utf8");
    expect(text).toContain('-f head="$HEAD_OWNER:$HEAD_BRANCH" -f base=main');
    // Labelled on an earlier run (a push re-runs it): no second review request.
    expect(text).toContain('[ "$labelled" = true ] && community=false');
    expect(text).not.toContain(".head.sha");
    expect(text).not.toContain("pull_request_target:");
  });

  it("pull-request-opened.yml runs on pull requests into main, including the push that resolves a conflict", () => {
    const doc = Bun.YAML.parse(
      readFileSync(join(WORKFLOWS, "pull-request-opened.yml"), "utf8"),
    ) as {
      on: { pull_request: { branches: string[]; types: string[] } };
    };
    expect(doc.on.pull_request.branches).toEqual(["main"]);
    expect(doc.on.pull_request.types).toEqual([
      "opened",
      "reopened",
      "synchronize",
    ]);
  });
});
