// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { evaluate } from "./actions-expression";
import { PATH_FILTERED_WORKFLOWS, WINDOWS_ROLLUP } from "./branch-watch.mjs";
import { FULL_RUNS } from "./merge-when-green.mjs";
import {
  everyWindowsJob,
  MAC_JOBS,
  MAC_TESTS,
  macNames,
  ROLLUP,
} from "./unavailable-macs.mjs";

// CI for release branches (docs/release-process.md, "What runs where"): a PR
// into release/<minor> starts no CI (its full runs are dispatched, and
// merge-when-green.mjs reads them; DCO is a GitHub App), while every push to release/<minor>, one
// per merge, runs what a push to main runs plus the Playwright suite and the
// path-filtered suites, and is never cancelled, so the branch watcher can map a
// red run to its merge. The
// nightly macOS and Windows suites run on each open release branch's tip.

const WORKFLOWS = path.resolve(
  import.meta.dir,
  "..",
  "..",
  ".github",
  "workflows",
);
type Trigger = { branches?: string[]; "branches-ignore"?: string[] } | null;
const on = (file: string): Record<string, Trigger> => {
  const doc = Bun.YAML.parse(
    readFileSync(path.join(WORKFLOWS, file), "utf8"),
  ) as Record<string, unknown>;
  return (doc.on ?? doc["true"]) as Record<string, Trigger>;
};

/** Whether a branch filter lets `branch` through (`release/**` stands for any release branch). */
const reaches = (trigger: Trigger | undefined, branch: string) => {
  if (trigger === undefined) return false;
  if (trigger === null || (!trigger.branches && !trigger["branches-ignore"]))
    return true;
  if (trigger.branches) return trigger.branches.includes(branch);
  return !trigger["branches-ignore"]!.includes(branch);
};

// The workflows whose push run tests each merge into a release branch.
const BRANCH_RUNS = [
  "build.yml",
  "app-playwright.yml",
  "security-scan.yml",
  "image-scan.yml",
];
// The path-filtered suites that run on a release branch's push in place of its PRs.
// The path-filtered suites that moved from release-branch PRs to its push.
const PATH_FILTERED_BRANCH_RUNS = [
  "connection-integration-tests.yml",
  "main-thread-regression.yml",
  "skills-npm.yml",
  "store-migrations.yml",
];

/** Whether a branch glob (`release/**`, `release/[0-9]*`) matches `branch`. */
const globMatches = (glob: string, branch: string) =>
  new RegExp(
    `^${glob
      .replace(/[.+^${}()|\\]/g, "\\$&")
      .replace(/\*\*/g, "\u0000")
      .replace(/\*/g, "[^/]*")
      .replace(/\u0000/g, ".*")}$`,
  ).test(branch);
const doc = (file: string) =>
  Bun.YAML.parse(readFileSync(path.join(WORKFLOWS, file), "utf8")) as {
    concurrency?: { group: string; "cancel-in-progress": string | boolean };
    jobs: Record<string, { if?: string; steps?: { run?: string }[] }>;
  };

describe("release branch CI", () => {
  it.each(BRANCH_RUNS)("%s runs on a push to a release branch", (file) => {
    expect(reaches(on(file).push, "release/**")).toBe(true);
  });

  it.each(BRANCH_RUNS)(
    "%s runs nothing on a PR into a release branch",
    (file) => {
      expect(reaches(on(file).pull_request, "release/**")).toBe(false);
    },
  );

  // A PR into a release branch merges on its own full runs, dispatched on its
  // branch: no event starts them, so each must take a dispatch.
  it.each(FULL_RUNS)(
    "%s can be dispatched on the branch of a PR into a release branch",
    (file) => {
      expect("workflow_dispatch" in on(file)).toBe(true);
    },
  );

  // What still reaches a PR into a release branch by itself is advisory: no
  // merge waits on it. The Release check is a
  // title lint; the platform suites run there only with their label.
  it("only the advisory workflows reach a PR into a release branch", () => {
    const reached = readdirSync(WORKFLOWS)
      .filter((f) => /\.ya?ml$/.test(f))
      .filter((f) => reaches(on(f)?.pull_request, "release/**"))
      .sort();
    expect(reached).toEqual([
      "actionlint.yml",
      "cross-platform-nightly.yml",
      "release-check.yml",
    ]);
  });

  // The path-filtered suites run on the branch's push instead, where the branch
  // watcher reads them and a red holds the branch's merges (a red behind newer
  // merges that never ran the suite is held too: branch-watch.mjs,
  // stickyFailures). The bisect dispatches the workflow, so each takes
  // workflow_dispatch. Warehouse conformance holds warehouse secrets and runs
  // long: the release gate covers it, and it runs on neither.
  it.each(PATH_FILTERED_BRANCH_RUNS)(
    "%s runs on a release branch's push, on the PR's paths, and the bisect can dispatch it",
    (file) => {
      const o = on(file) as Record<string, { paths?: string[] } | null>;
      expect(reaches(o.push as Trigger, "release/**")).toBe(true);
      expect(o.push!.paths).toEqual(o.pull_request!.paths);
      expect("workflow_dispatch" in o).toBe(true);
    },
  );

  // A workflow on a release branch's push that runs on only some merges
  // (`paths` or `paths-ignore`) can leave a red behind newer merges that never
  // ran it, so the branch watcher must read its runs: it is in
  // PATH_FILTERED_WORKFLOWS.
  it("watches every path-filtered workflow on a release branch's push", () => {
    const filtered = readdirSync(WORKFLOWS)
      .filter((f) => /\.ya?ml$/.test(f))
      .filter((f) => {
        const push = on(f)?.push as
          | { branches?: string[]; paths?: string[]; "paths-ignore"?: string[] }
          | null
          | undefined;
        if (!push) return false;
        const branches = push.branches ?? ["**"];
        return (
          branches.some((b) => globMatches(b, "release/0.29")) &&
          !!(push.paths ?? push["paths-ignore"])
        );
      });
    expect(filtered).toContain("upgrade-test.yml");
    expect(filtered).toContain("image-scan.yml");
    expect(
      filtered.filter((f) => !PATH_FILTERED_WORKFLOWS.includes(f)),
    ).toEqual([]);
    // Each one watched can be dispatched, to bisect it or to clear a hold.
    for (const f of PATH_FILTERED_WORKFLOWS) {
      expect([f, "workflow_dispatch" in on(f)]).toEqual([f, true]);
    }
  });

  it("runs warehouse conformance on no release-branch push or PR", () => {
    const o = on("warehouse-conformance.yml");
    expect(reaches(o.push, "release/**")).toBe(false);
    expect(reaches(o.pull_request, "release/**")).toBe(false);
  });

  it.each([
    ...BRANCH_RUNS,
    ...PATH_FILTERED_BRANCH_RUNS,
    "cross-platform-nightly.yml",
  ])(
    "%s coalesces a release branch's push runs into one group per branch",
    (file) => {
      // One running run and the newest waiting push: every merge is covered by a run.
      expect(doc(file).concurrency!.group).toContain(
        "(github.event_name == 'push' && startsWith(github.ref, 'refs/heads/release/') && github.ref)",
      );
    },
  );

  it.each([...BRANCH_RUNS, ...PATH_FILTERED_BRANCH_RUNS])(
    "%s never cancels a run on a release branch",
    (file) => {
      const c = doc(file).concurrency!;
      // Cancelling is only for a pull request, or a push to main.
      expect(String(c["cancel-in-progress"])).not.toContain("release/");
      expect(String(c["cancel-in-progress"])).toMatch(
        /^\$\{\{ github\.event_name == 'pull_request'( \|\| \(github\.event_name == 'push' && github\.ref == 'refs\/heads\/main'\))? \}\}$/,
      );
    },
  );

  it("runs the platform suites on a release-branch push only when the shared rule matches its diff", () => {
    expect(reaches(on("cross-platform-nightly.yml").push, "release/**")).toBe(
      true,
    );
    const jobs = doc("cross-platform-nightly.yml").jobs;
    const script = jobs.push_select.steps!.map((s) => s.run ?? "").join("\n");
    // One matcher for both lanes (docs/process-decisions.md, 2026-12-21).
    expect(script).toContain(
      'node scripts/ci/cross-platform-match.mjs --git "$BASE" "$HEAD_SHA"',
    );
    // The diff starts at the last push run that passed, so what a dropped or a
    // failed run covered is tested again. With none, the empty base matches:
    // never the push's own base, which would leave the failed merge out.
    expect(script).toContain(
      'BASE=$(node scripts/release/platform-base.mjs "$BRANCH" "$RUN_ID" || true)',
    );
    expect(script).not.toContain("BEFORE");
    expect(jobs.cross_platform_test.if).toContain(
      "github.event_name == 'push' && needs.push_select.outputs.match == 'true'",
    );
  });

  it("leaves the Macs out of a push, by a roll-up name no gate or landing takes for both", () => {
    const suite = doc("cross-platform-tests.yml").jobs as Record<string, any>;
    const include = suite.cross_platform.strategy.matrix.include;
    const jobs = (macos: boolean, windows = true) =>
      (
        evaluate(include, { inputs: { macos, windows } }) as {
          os: string;
          suites: string;
        }[]
      ).map((r) => `${r.os} ${r.suites}`);
    const all = "SDK, Console, skills, examples, scripts, CLI";
    const windows = [
      `windows-latest ${all}`,
      ...[1, 2, 3, 4, 5].map((n) => `windows-latest server (${n}/5)`),
    ];
    expect(jobs(false)).toEqual(windows);
    // What counts as the whole Windows suite is this matrix, no job less.
    const names = windows.map((w) => `Platform: (${w.replace(" ", ") ")}`);
    expect(everyWindowsJob(names)).toBe(true);
    for (const n of names)
      expect(everyWindowsJob(names.filter((x) => x !== n))).toBe(false);
    const macs = [
      "macos-latest server (1/3)",
      "macos-latest server (2/3)",
      `macos-latest server (3/3), ${all}`,
    ];
    expect(jobs(true)).toEqual([...windows, ...macs]);
    expect(jobs(true, false)).toEqual(macs);
    // The Mac jobs a landing and a release name (macsNotPassed) are these.
    expect(
      macs.map((m) => macNames([`Platform: (${m.replace(" ", ") ")}`])),
    ).toEqual(MAC_JOBS);
    const rollup = (macos: boolean, windows = true) =>
      evaluate(suite.cross_platform_test.name, { inputs: { macos, windows } });
    expect(rollup(true)).toBe(ROLLUP);
    expect(rollup(false)).toBe(WINDOWS_ROLLUP);
    expect(rollup(true, false)).toBe("Platform: (macOS)");

    // A push and the release gates leave them out; a hand dispatch runs both.
    const called = doc("cross-platform-nightly.yml").jobs
      .cross_platform_test as any;
    const asks = (event_name: string) =>
      evaluate(called.with.macos, { github: { event_name } });
    expect(asks("push")).toBe(false);
    expect(asks("workflow_dispatch")).toBe(true);
    const raw = (file: string) =>
      Bun.YAML.parse(readFileSync(path.join(WORKFLOWS, file), "utf8")) as any;
    const { inputs } = raw("cross-platform-tests.yml").on.workflow_call;
    expect([inputs.macos.default, inputs.windows.default]).toEqual([
      true,
      true,
    ]);
    expect(raw("release-gates.yml").jobs["cross-platform"].with).toMatchObject({
      macos_windows: true,
      macos: false,
    });
  });
  it("runs the release's Mac tests alone, under the names that keep them from holding the branch", () => {
    const wf = Bun.YAML.parse(
      readFileSync(path.join(WORKFLOWS, "release-macs.yml"), "utf8"),
    ) as any;
    expect(Object.keys(wf.on)).toEqual(["workflow_dispatch"]);
    expect(wf.name).toBe(MAC_TESTS);
    expect(wf["run-name"]).toBe(
      `${MAC_TESTS} on \${{ inputs.commit || github.sha }}`,
    );
    // Each job's check is under the name branch-watch.mjs ignores.
    expect(Object.keys(wf.jobs)).toEqual(["commit", "macs"]);
    expect(wf.jobs.commit.name).toStartWith(`${MAC_TESTS} / `);
    expect(wf.jobs.macs).toMatchObject({
      needs: "commit",
      name: MAC_TESTS,
      permissions: { contents: "read" },
      with: {
        linux: false,
        macos_windows: true,
        windows: false,
        restore_cache: false,
        ref: "${{ needs.commit.outputs.sha }}",
      },
    });
  });
  // Not on Windows: the script is bash, as on the workflow's Linux runner.
  it.skipIf(process.platform === "win32")(
    "tests on a Mac only a full sha on the ref's history, by the gates' own check",
    () => {
      const step = (file: string, job: string) =>
        (
          Bun.YAML.parse(
            readFileSync(path.join(WORKFLOWS, file), "utf8"),
          ) as any
        ).jobs[job].steps.find((s: any) => s.id === "commit");
      const { run, env } = step("release-macs.yml", "commit");
      expect(env.COMMIT).toBe("${{ inputs.commit }}");
      // The same two checks, but for the gates' own rule about a ref's head.
      const upTo = (script: string, end: string) =>
        script.slice(0, script.indexOf(end));
      expect(upTo(run, 'echo "sha=')).toBe(
        upTo(step("release-gates.yml", "reuse").run, "# Off main a run's"),
      );
      const cwd = mkdtempSync(path.join(tmpdir(), "macs-commit-"));
      const git = (...args: string[]) => {
        const r = spawnSync(
          "git",
          ["-c", "user.name=t", "-c", "user.email=t@example.test", ...args],
          { cwd, encoding: "utf8" },
        );
        expect(r.status).toBe(0);
        return r.stdout.trim();
      };
      const commit = () => {
        git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "c");
        return git("rev-parse", "HEAD");
      };
      git("init", "-q");
      const first = commit();
      const head = commit();
      git("checkout", "-q", "--detach", first);
      git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "off");
      const off = git("rev-parse", "HEAD");
      const go = (COMMIT: string) => {
        const out = path.join(cwd, "out");
        writeFileSync(out, "");
        const r = spawnSync("bash", ["-c", run], {
          cwd,
          env: {
            ...process.env,
            COMMIT,
            GITHUB_SHA: head,
            GITHUB_REF: "refs/heads/release/0.32",
            GITHUB_REF_NAME: "release/0.32",
            GITHUB_OUTPUT: out,
          },
        });
        return [r.status, readFileSync(out, "utf8")];
      };
      expect(go("")).toEqual([0, `sha=${head}\n`]);
      expect(go(first)).toEqual([0, `sha=${first}\n`]);
      for (const bad of [off, first.slice(0, 10), "main", "f".repeat(40)])
        expect(go(bad)).toEqual([1, ""]);
    },
  );

  it("never runs the platform suites on a pull request's push, labelled or not", () => {
    const wf = doc("cross-platform-nightly.yml");
    expect(on("cross-platform-nightly.yml").pull_request.types).not.toContain(
      "labeled",
    );
    const cond = String(wf.jobs.cross_platform_test.if).replace(/\s+/g, " ");
    expect(cond).not.toContain("pull_request");
    expect(cond).not.toContain("labels");
    // The label is display only: a person's removal opts nothing out.
    expect(JSON.stringify(wf.jobs.select.steps)).not.toContain("unlabeled");
  });

  it("dispatches the nightly platform suites on each open release branch", () => {
    expect(on("cross-platform-nightly.yml").schedule).toBeDefined();
    const jobs = doc("cross-platform-nightly.yml").jobs;
    const script = jobs.release_branches
      .steps!.map((s) => s.run ?? "")
      .join("\n");
    // Off until the repository variable turns it on.
    expect(jobs.release_branches.if).toBe(
      "github.event_name == 'schedule' && vars.NIGHTLY_CROSS_PLATFORM == 'true'",
    );
    expect(script).toContain("^release/[0-9]+[.][0-9]+$");
    expect(script).toContain("gh workflow run cross-platform-nightly.yml");
    // Only a tip with no platform run that ran since it changed: a cancelled,
    // timed-out or never-started run is dispatched again.
    expect(script).toContain(
      '[.check_runs[] | select(.status != "completed" or .conclusion == "success" or .conclusion == "failure" or .conclusion == "neutral")] | length',
    );
    // The schedule never runs the suite itself (on main).
    expect(jobs.cross_platform_test.if).not.toContain("schedule");
    expect(jobs.cross_platform_test.if).toContain(
      "github.event_name == 'workflow_dispatch'",
    );
  });
});

// The landing dry run (docs/release-process.md, "The landing dry run"): on each
// push to a release branch, the landing report against main, reading the
// branch's own runs and gate record; it runs no suite and dispatches nothing.
describe("the landing dry run", () => {
  type Step = { name?: string; run?: string; uses?: string };
  const dry = Bun.YAML.parse(
    readFileSync(path.join(WORKFLOWS, "landing-dry-run.yml"), "utf8"),
  ) as {
    concurrency: { group: string; "cancel-in-progress": unknown };
    jobs: Record<
      string,
      { name: string; permissions: Record<string, string>; steps: Step[] }
    >;
  };

  it("runs on each push to a release branch, a minor's or a patch line's, and nothing else", () => {
    expect(on("landing-dry-run.yml")).toEqual({
      push: { branches: ["release/[0-9]*"] },
    });
  });

  it("keeps one group per branch and never cancels a started run", () => {
    expect(dry.concurrency).toEqual({
      group: "landing-dry-run-${{ github.ref_name }}",
      "cancel-in-progress": false,
    });
  });

  it("runs only the report: no suite, no gate dispatch, no write permission", () => {
    expect(Object.keys(dry.jobs)).toEqual(["report"]);
    const job = dry.jobs.report;
    expect(Object.values(job.permissions).every((p) => p === "read")).toBe(
      true,
    );
    const script = job.steps.map((s) => s.run ?? "").join("\n");
    expect(script).not.toContain("workflow run");
    expect(script).not.toContain("bun test");
    expect(
      job.steps.every(
        (s) => !s.uses || /^actions\/(checkout|setup-node)@/.test(s.uses),
      ),
    ).toBe(true);
    expect(script).toContain(
      'git update-ref "refs/remotes/origin/$GITHUB_REF_NAME" "$GITHUB_SHA"',
    );
    expect(script).toContain(
      'landing-report.mjs "$line" --dry-run \\\n  --skip-run "$GITHUB_RUN_ID"',
    );
    expect(script).toContain('>>"$GITHUB_STEP_SUMMARY"');
    // Exit 3 (gaps, or flagged for the maintainer) passes; 1 and 2 fail.
    expect(script).toContain("0 | 3) exit 0 ;;");
  });

  // Runs the step as the runner does (bash -e), with the report replaced by a
  // stub that exits with the given code.
  const runStep = (exit: number) => {
    const step = dry.jobs.report.steps.find((s) =>
      s.run?.includes("landing-report.mjs"),
    )!;
    const dir = mkdtempSync(path.join(tmpdir(), "landing-dry-run-"));
    const bin = path.join(dir, "bin");
    mkdirSync(bin);
    writeFileSync(
      path.join(bin, "node"),
      `#!/bin/sh\necho report-body\necho "report-line-${exit}" >&2\nexit ${exit}\n`,
    );
    writeFileSync(path.join(bin, "git"), "#!/bin/sh\nexit 0\n");
    chmodSync(path.join(bin, "node"), 0o755);
    chmodSync(path.join(bin, "git"), 0o755);
    const summary = path.join(dir, "summary.md");
    const r = spawnSync("bash", ["-e", "-c", step.run!], {
      encoding: "utf8",
      env: {
        PATH: `${bin}:${process.env.PATH}`,
        GITHUB_REF_NAME: "release/0.29",
        GITHUB_SHA: "0123456789abcdef",
        GITHUB_RUN_ID: "1",
        RUNNER_TEMP: dir,
        GITHUB_STEP_SUMMARY: summary,
      },
    });
    return {
      status: r.status,
      stdout: r.stdout,
      summary: existsSync(summary) ? readFileSync(summary, "utf8") : "",
    };
  };

  // The step only runs on ubuntu-latest, and the stubs need a POSIX PATH.
  it.skipIf(process.platform === "win32")(
    "publishes the summary under bash -e and maps the report's exit",
    () => {
      for (const exit of [0, 3]) {
        const r = runStep(exit);
        expect(r.status).toBe(0);
        expect(r.summary).toContain("report-body");
        expect(r.summary).toContain(`report-line-${exit}`);
      }
      for (const exit of [1, 2]) {
        const r = runStep(exit);
        expect(r.status).toBe(1);
        expect(r.summary).toContain(`report-line-${exit}`);
        expect(r.stdout).toContain("::error::");
      }
    },
  );

  it("is advisory: the watcher and merge-when-green leave its check out", async () => {
    const { IGNORED } = await import("./branch-watch.mjs");
    const ignored = (name: string) =>
      (IGNORED as RegExp[]).some((re) => re.test(name));
    expect(ignored(dry.jobs.report.name)).toBe(true);
    expect(ignored(`${MAC_TESTS} / Platform: (macOS)`)).toBe(true);
    expect(ignored("Build")).toBe(false);
    expect(ignored("Cross Platform Tests / Platform: (macOS, Windows)")).toBe(
      false,
    );
  });
});
