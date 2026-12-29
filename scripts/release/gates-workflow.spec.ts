// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { evaluate } from "./actions-expression";
import { GATE_CHECKS } from "./merge-when-green.mjs";
import { GATES } from "./statuses.mjs";
import { MAC_START } from "./unavailable-macs.mjs";

// The release requires every context in GATES, and only release-gates.yml's
// `mark` posts them, judging each gate by job names it spells out. A context,
// job id or job name renamed in one place and not the other would hold every
// release, so they are read side by side here.

const ROOT = path.resolve(import.meta.dir, "..", "..");

// A native temp dir, with forward slashes so it can also be written into a
// shell script: mktemp on Windows answers an MSYS /tmp path node:fs cannot open.
const scratch = (prefix: string) =>
  mkdtempSync(path.join(tmpdir(), prefix)).replaceAll("\\", "/");

type Job = {
  name?: string;
  uses?: string;
  needs?: string[];
  steps?: { run?: string; env?: Record<string, string> }[];
};
const workflow = (file: string) =>
  Bun.YAML.parse(readFileSync(path.join(ROOT, file), "utf8")) as {
    jobs: Record<string, Job>;
  };

const doc = workflow(".github/workflows/release-gates.yml");
const step = (doc.jobs.mark?.steps ?? []).find((s) =>
  s.run?.includes("statuses.mjs set"),
);
// Each `mark <context> "$(verdict "$VAR" "<prefix>" "<job>"...)"`, or the
// verdict kept in a shell variable first (`v="$(verdict ...)"`) and marked
// with `mark <context> "$v" ...`. Either may continue over lines.
const script = (step?.run ?? "").replace(/\\\n\s*/g, " ");
const VERDICT = String.raw`"\$\(verdict "\$(\w+)" "([^"]+)"((?:\s+"[^"]+")+)\)"`;
const kept = new Map(
  [...script.matchAll(new RegExp(String.raw`^\s*(\w+)=${VERDICT}`, "gm"))].map(
    ([, name, ...rest]) => [name, rest],
  ),
);
const marks = [
  ...[
    ...script.matchAll(
      new RegExp(String.raw`^\s*mark (publisher\/[\w-]+) ${VERDICT}`, "gm"),
    ),
  ].map(([, context, ...rest]) => [context, ...rest]),
  ...[...script.matchAll(/^\s*mark (publisher\/[\w-]+) "\$(\w+)"/gm)].flatMap(
    ([, context, name]) =>
      kept.has(name) ? [[context, ...kept.get(name)!]] : [],
  ),
].map(([context, variable, prefix, rest]) => ({
  context,
  variable,
  prefix,
  required: [...rest.matchAll(/"([^"]+)"/g)].map((m) => m[1]),
}));

/** The gate job (id and job) whose name the prefix carries. */
const gateOf = (prefix: string) =>
  Object.entries(doc.jobs).find(
    ([id, job]) =>
      doc.jobs.mark.needs?.includes(id) && `${job.name} / ` === prefix,
  );

describe("release-gates.yml and GATES", () => {
  it("finds the mark step", () => {
    expect(step?.run).toBeDefined();
  });

  it("marks exactly the contexts a release requires", () => {
    expect(marks.map((m) => m.context).sort()).toEqual([...GATES].sort());
  });

  it("judges each gate by its own gate job, one to one", () => {
    const ids = marks.map((m) => gateOf(m.prefix)?.[0]);
    expect(ids.every(Boolean)).toBe(true);
    expect(new Set(ids).size).toBe(GATES.length);
    // `reuse` (gate-reuse.mjs) is the one need of mark's that is no gate.
    expect(
      doc.jobs.mark.needs?.filter((n: string) => n !== "reuse").length,
    ).toBe(GATES.length);
  });

  it("reads each gate's result from that gate job", () => {
    for (const m of marks) {
      const [id] = gateOf(m.prefix)!;
      expect(step?.env?.[m.variable]).toBe(`\${{ needs.${id}.result }}`);
    }
  });

  it("requires jobs the called workflow actually has", () => {
    for (const m of marks) {
      const [, job] = gateOf(m.prefix)!;
      const called = workflow(job.uses!.replace(/^\.\//, ""));
      // A name chosen by inputs is read with what the gate passes, else their defaults.
      const declared = (called as any).on.workflow_call.inputs as Record<
        string,
        { default?: unknown }
      >;
      const inputs = {
        ...Object.fromEntries(
          Object.entries(declared).map(([k, v]) => [k, v.default]),
        ),
        ...(job as any).with,
      };
      const names = Object.values(called.jobs).map((j) => {
        const name = String(j.name).trim();
        const said = /^\$\{\{.*\}\}$/s.test(name)
          ? evaluate(name, { inputs })
          : name;
        return `${job.name} / ${said}`;
      });
      expect(m.required.length).toBeGreaterThan(0);
      for (const name of m.required) expect(names).toContain(name);
    }
  });

  it("names the upgrade gate's baseline in its mark, for a reuse to check", () => {
    expect(step?.env?.UPGRADE_FROM).toBe(
      "${{ needs.upgrade.outputs.from_version }}",
    );
    expect(script).toMatch(
      /mark publisher\/upgrade "\$\w+" "\$\w+\$\{UPGRADE_FROM:\+ from \$UPGRADE_FROM\}\$\{UPGRADE_DOWNGRADE:\+; downgrade \$UPGRADE_DOWNGRADE\}"/,
    );
    expect(step?.env?.UPGRADE_DOWNGRADE).toBe(
      "${{ needs.upgrade.outputs.downgrade }}",
    );
    const called = Bun.YAML.parse(
      readFileSync(
        path.join(ROOT, ".github/workflows/upgrade-test.yml"),
        "utf8",
      ),
    ) as {
      on: { workflow_call: { outputs: Record<string, { value: string }> } };
    };
    expect(called.on.workflow_call.outputs.from_version.value).toBe(
      "${{ jobs.upgrade.outputs.from_version }}",
    );
    expect(called.on.workflow_call.outputs.downgrade.value).toBe(
      "${{ jobs.upgrade.outputs.downgrade }}",
    );
  });
});

describe("the upgrade gate on a release branch", () => {
  type Wf = {
    on: Record<
      string,
      { branches?: string[]; "paths-ignore"?: string[] } | null
    >;
    jobs: Record<string, Job & { steps?: { name?: string; run?: string }[] }>;
  };
  const read = (file: string) =>
    Bun.YAML.parse(readFileSync(path.join(ROOT, file), "utf8")) as Wf;
  const upgrade = read(".github/workflows/upgrade-test.yml");

  it("runs on a push to a minor's release branch, skipping what ships nothing", () => {
    expect(upgrade.on.push?.branches).toEqual(["release/[0-9]*"]);
    // The list release-gates.yml's push trigger had, before the gates moved
    // to release candidates: all of hammer/ but upgrade/ and lib/, which the
    // upgrade test runs.
    expect(upgrade.on.push?.["paths-ignore"]).toEqual([
      "e2e/**",
      "hammer/*",
      "hammer/mixed-version/**",
      "hammer/scenarios/**",
      "hammer/store/**",
      ".github/**",
      ".claude/**",
      ".changeset/**",
      "docs/**",
      "changelog/**",
      "*.md",
    ]);
  });

  it("passes the branch's minor as --target, and nothing elsewhere", () => {
    const run =
      upgrade.jobs.upgrade.steps?.find((s) => s.name === "Run the upgrade test")
        ?.run ?? "";
    const block = /^\s*if \[\[ "\$REF_NAME" =~ .*?^\s*fi$/ms.exec(run)?.[0];
    expect(block).toBeDefined();
    const target = (ref: string) =>
      Bun.spawnSync(
        ["bash", "-c", `args=(); ${block}\nprintf '%s ' "\${args[@]}"`],
        { env: { REF_NAME: ref } },
      )
        .stdout.toString()
        .trim();
    expect(target("release/0.30")).toBe("--target 0.30.0");
    expect(target("release/1.2")).toBe("--target 1.2.0");
    expect(target("main")).toBe("");
    expect(target("release/sdk-0.0.191")).toBe("");
  });

  it("marks nothing: the marks come from release-gates.yml on main alone", () => {
    expect(
      readFileSync(
        path.join(ROOT, ".github/workflows/upgrade-test.yml"),
        "utf8",
      ),
    ).not.toContain("statuses.mjs");
  });
});

// The gates run on release candidates only (docs/process-decisions.md,
// 2026-12-21): dispatched, never on a push or a schedule, and on the commit
// the dispatch names, which is the one every gate checks out and `mark` marks.
describe("release-gates.yml runs on release candidates", () => {
  type Wf = {
    "run-name"?: string;
    on: Record<string, { inputs?: Record<string, { type?: string }> } | null>;
    concurrency: { group: string; "cancel-in-progress": boolean };
    jobs: Record<
      string,
      Job & {
        if?: string;
        with?: Record<string, unknown>;
        outputs?: Record<string, string>;
        steps?: {
          id?: string;
          name?: string;
          run?: string;
          env?: Record<string, string>;
          with?: Record<string, unknown>;
        }[];
      }
    >;
  };
  const text = readFileSync(
    path.join(ROOT, ".github/workflows/release-gates.yml"),
    "utf8",
  );
  const gates = Bun.YAML.parse(text) as Wf;
  const SHA = "${{ needs.reuse.outputs.sha }}";
  const gateIds = ["cross-platform", "main-thread", "upgrade"];

  it("starts only on a dispatch, with a commit input", () => {
    expect(Object.keys(gates.on)).toEqual(["workflow_dispatch"]);
    expect(gates.on.workflow_dispatch?.inputs?.commit?.type).toBe("string");
  });

  it("names each run, and keys its concurrency group, by the commit it tests", () => {
    expect(gates["run-name"]).toBe(
      "Release gates on ${{ inputs.commit || github.sha }}",
    );
    expect(gates.concurrency.group).toContain(
      "${{ inputs.commit || github.sha }}",
    );
    expect(gates.concurrency["cancel-in-progress"]).toBe(false);
  });

  it("resolves the dispatched commit once, in reuse, refusing one off the ref's history", () => {
    expect(gates.jobs.reuse.outputs?.sha).toBe(
      "${{ steps.commit.outputs.sha }}",
    );
    const step = gates.jobs.reuse.steps?.find((s) => s.id === "commit");
    expect(step?.env?.COMMIT).toBe("${{ inputs.commit }}");
    const run = step?.run ?? "";
    expect(run).toContain('sha="${COMMIT:-$GITHUB_SHA}"');
    expect(run).toContain('git merge-base --is-ancestor "$sha" "$GITHUB_SHA"');
    const find = gates.jobs.reuse.steps?.find((s) => s.id === "find");
    expect(find?.env?.SHA).toBe("${{ steps.commit.outputs.sha }}");
    expect(find?.run).toContain('--sha "$SHA"');
  });

  // Many git and bash starts, which a Windows runner is slow at.
  it("refuses a commit that is not a full sha, or not on the ref's history", () => {
    const run =
      gates.jobs.reuse.steps?.find((s) => s.id === "commit")?.run ?? "";
    const dir = scratch("gates-commit-");
    const git = (...args: string[]) =>
      Bun.spawnSync(["git", "-C", dir, ...args], {
        env: {
          ...process.env,
          GIT_AUTHOR_NAME: "t",
          GIT_AUTHOR_EMAIL: "t@t",
          GIT_COMMITTER_NAME: "t",
          GIT_COMMITTER_EMAIL: "t@t",
        },
      })
        .stdout.toString()
        .trim();
    git("init", "-q");
    git("commit", "-q", "--allow-empty", "-m", "a");
    const a = git("rev-parse", "HEAD");
    git("commit", "-q", "--allow-empty", "-m", "b");
    const b = git("rev-parse", "HEAD");
    git("checkout", "-q", "-b", "side", a);
    git("commit", "-q", "--allow-empty", "-m", "c");
    const c = git("rev-parse", "HEAD");
    const resolve = (commit: string, ref = "main") => {
      const out = `${dir}/out-${Math.random()}`;
      const r = Bun.spawnSync(["bash", "-c", run], {
        cwd: dir,
        env: {
          ...process.env,
          COMMIT: commit,
          GITHUB_SHA: b,
          GITHUB_REF: `refs/heads/${ref}`,
          GITHUB_REF_NAME: ref,
          GITHUB_OUTPUT: out,
        },
      });
      return r.exitCode === 0
        ? readFileSync(out, "utf8").trim()
        : `exit ${r.exitCode}`;
    };
    expect(resolve("")).toBe(`sha=${b}`);
    expect(resolve(a)).toBe(`sha=${a}`);
    expect(resolve(c)).toBe("exit 1");
    expect(resolve(a.slice(0, 10))).toBe("exit 1");
    expect(resolve("main")).toBe("exit 1");
    // Off main only the ref's head: its check runs are what a landing reads.
    expect(resolve("", "release/0.29")).toBe(`sha=${b}`);
    expect(resolve(b, "release/0.29")).toBe(`sha=${b}`);
    expect(resolve(a, "release/0.29")).toBe("exit 1");
  }, 30_000);

  it("tests a commit off main only when older-line.mjs allows it, from its line's last release", () => {
    const run =
      gates.jobs.reuse.steps?.find((s) => s.id === "commit")?.run ?? "";
    expect(run).toContain(
      '! node scripts/release/older-line.mjs gate --commit "$sha"',
    );
    expect(gates.jobs.reuse.outputs?.upgrade_from).toBe(
      "${{ steps.commit.outputs.upgrade_from }}",
    );
    expect(gates.jobs.upgrade.with?.from).toBe(
      "${{ needs.reuse.outputs.upgrade_from }}",
    );
    // Only such a commit drops the quarantine and the report its tree lacks.
    expect(gates.jobs["cross-platform"].with?.older_line).toBe(
      "${{ needs.reuse.outputs.upgrade_from != '' }}",
    );
  });

  it("has every gate check out that commit", () => {
    for (const id of gateIds) {
      const job = gates.jobs[id];
      expect(job.with?.ref).toBe(SHA);
      expect(job.if).toContain("needs.reuse.result == 'success'");
      const called = Bun.YAML.parse(
        readFileSync(path.join(ROOT, job.uses!.replace(/^\.\//, "")), "utf8"),
      ) as {
        on: { workflow_call: { inputs: Record<string, { type: string }> } };
        jobs: Record<
          string,
          { steps?: { uses?: string; with?: Record<string, string> }[] }
        >;
      };
      expect(called.on.workflow_call.inputs.ref?.type).toBe("string");
      const checkouts = Object.values(called.jobs).flatMap((j) =>
        (j.steps ?? []).filter((s) => s.uses?.startsWith("actions/checkout")),
      );
      expect(checkouts.length).toBeGreaterThan(0);
      for (const c of checkouts)
        expect(c.with?.ref ?? "").toContain("inputs.ref");
    }
  });

  it("marks nothing when reuse refused the commit", () => {
    expect(gates.jobs.mark.if).toBe(
      "${{ always() && needs.reuse.result == 'success' }}",
    );
  });

  // The mark step itself, run with a gh that answers the run's jobs, and the
  // jobs of the Mac tests of `tested`, the commit gate run 1 or 2 names.
  const OWN = "a".repeat(40);
  const EARLIER = "b".repeat(40);
  const markWith = (
    macs: Record<string, object[]> | null,
    env: Record<string, string> = {},
    passed = GATE_CHECKS,
  ) => {
    const bin = scratch("gates-mark-");
    const answer = (name: string, rows: object[] | string[]) => {
      const text = rows.map((r) =>
        typeof r === "string" ? r : JSON.stringify(r),
      );
      writeFileSync(`${bin}/${name}`, text.join("\n") + "\n");
      return `cat "${bin}/${name}"`;
    };
    const shas = Object.keys(macs ?? {});
    writeFileSync(
      `${bin}/gh`,
      `#!/bin/sh
case "$*" in
  */runs/1/jobs*) ${answer(
    "latest",
    passed.map((n, i) => `${i}\tsuccess\t${n}`),
  )} ;;
  ${macs ? "" : "*) exit 1 ;;"}
  */workflows/release-macs.yml/runs*) ${answer(
    "runs",
    shas.map((sha, i) => ({
      id: 70 + i,
      title: `Release Mac tests on ${sha}`,
      url: "",
    })),
  )} ;;
${shas.map((sha, i) => `  */runs/${70 + i}/jobs*) ${answer(`macs${i}`, macs![sha])} ;;`).join("\n")}
  */runs/1" "*) echo "Release gates on ${OWN}" ;;
  */runs/2" "*) echo "Release gates on ${EARLIER}" ;;
  *) exit 1 ;;
esac
`,
      { mode: 0o755 },
    );
    const run = (gates.jobs.mark.steps ?? []).find((s) =>
      s.run?.includes("statuses.mjs set"),
    )!.run!;
    const r = Bun.spawnSync(["bash", "-c", run], {
      cwd: ROOT,
      env: {
        ...process.env,
        PATH: `${bin}${path.delimiter}${process.env.PATH}`,
        GITHUB_REPOSITORY: "o/r",
        GITHUB_RUN_ID: "1",
        RUN_TOKEN: "t",
        SHA: OWN,
        CROSS_PLATFORM: "success",
        MAIN_THREAD: "success",
        UPGRADE: "success",
        UPGRADE_FROM: "0.29.0",
        UPGRADE_DOWNGRADE: "passed",
        REUSED: "{}",
        MARKS: `${bin}/marks.tsv`,
        ON_MAIN: "false",
        RUN_URL: "https://example.test/runs/1",
        ...env,
      },
    });
    expect(r.exitCode).toBe(0);
    return Object.fromEntries(
      readFileSync(`${bin}/marks.tsv`, "utf8")
        .trim()
        .split("\n")
        .map((l) => l.split("\t"))
        .map(([context, state, description, url]) => [
          context,
          [state, description, url],
        ]),
    );
  };
  const mac = (n: number, status: string, conclusion: string | null) => ({
    name: `Release Mac tests / Platform: (macos-latest) server (${n}/3)`,
    status,
    conclusion,
  });
  const ok = [1, 2, 3].map((n) => mac(n, "completed", "success"));
  const open = [
    mac(1, "in_progress", null),
    mac(2, "completed", "failure"),
    ok[2],
  ];
  const PLATFORM = "publisher/cross-platform";
  const NAMED =
    "success; Macs not passed: server (1/3) running, server (2/3) failed";

  // Not on Windows: node cannot start the shell script that stands in for gh.
  const posix = it.skipIf(process.platform === "win32");

  posix("marks once the gates end, and names each Mac job not passed", () => {
    // Nothing that marks waits for the Mac tests, whose start is best effort.
    expect(gates.jobs.mark.needs).not.toContain("macs");
    const some = markWith({ [OWN]: open });
    expect(some[PLATFORM].slice(0, 2)).toEqual(["success", NAMED]);
    expect(some["publisher/main-thread"][1]).toBe("success");
    expect(some["publisher/upgrade"][1]).toBe(
      "success from 0.29.0; downgrade passed",
    );
    expect(markWith({ [OWN]: ok })[PLATFORM][1]).toBe("success");
    // None started for this commit; and none could be read.
    expect(markWith({ [EARLIER]: ok })[PLATFORM][1]).toBe(
      "success; Macs not passed: server (1/3) missing, server (2/3) missing, server (3/3) missing",
    );
    expect(markWith(null)[PLATFORM][1]).toBe("success; Macs not read");
  });

  posix("says of a reused gate what its Mac tests have not passed now", () => {
    const url = "https://github.com/o/r/actions/runs/2";
    const reused = (description: string) => ({
      CROSS_PLATFORM: "skipped",
      REUSED: JSON.stringify({ [PLATFORM]: { url, description } }),
    });
    const was = "success; Macs not passed: server (3/3) waiting";
    expect(
      markWith({ [EARLIER]: open, [OWN]: ok }, reused(was))[PLATFORM],
    ).toEqual(["success", NAMED, url]);
    expect(markWith({ [EARLIER]: ok }, reused(was))[PLATFORM][1]).toBe(
      "success",
    );
  });

  posix("lets no Mac pass a Windows failure", () => {
    const failed = markWith({ [OWN]: ok }, { CROSS_PLATFORM: "failure" }, [
      ...GATE_CHECKS.slice(1),
    ]);
    expect(failed[PLATFORM].slice(0, 2)).toEqual(["failure", "failure"]);
    // Nor a run whose Windows roll-up never passed.
    expect(
      markWith({ [OWN]: ok }, {}, [...GATE_CHECKS.slice(1)])[PLATFORM][0],
    ).toBe("failure");
  });

  posix("starts the Mac tests once per commit, on the ref it gates", () => {
    const job = gates.jobs.macs as any;
    // On the step too, so a failed start leaves the job and the run passed.
    expect(job["continue-on-error"]).toBe(true);
    expect(job.steps).toHaveLength(1);
    expect(job.steps[0]["continue-on-error"]).toBe(true);
    expect(job.name).toBe(MAC_START);
    expect(job.permissions).toEqual({ actions: "write" });
    expect(job.if).toBe(gates.jobs["cross-platform"].if!);
    const go = (started: number) => {
      const bin = scratch("gates-macs-");
      writeFileSync(
        `${bin}/gh`,
        `#!/bin/sh\necho "$@" >> "${bin}/calls"\n[ "$1" = api ] && echo ${started}\nexit 0\n`,
        { mode: 0o755 },
      );
      const r = Bun.spawnSync(["bash", "-c", job.steps[0].run], {
        env: {
          ...process.env,
          PATH: `${bin}${path.delimiter}${process.env.PATH}`,
          GITHUB_REPOSITORY: "o/r",
          GITHUB_REF_NAME: "release/0.32",
          SHA: OWN,
          OLDER_LINE: "false",
        },
      });
      expect(r.exitCode).toBe(0);
      return readFileSync(`${bin}/calls`, "utf8");
    };
    expect(go(0)).toContain(
      `workflow run release-macs.yml --repo o/r --ref release/0.32 -f commit=${OWN} -f older_line=false`,
    );
    expect(go(1)).not.toContain("workflow run");
  });

  // Three bash starts, which took up to 1.9 s on a Windows runner.
  it("posts a reused gate's roll-up on the commit, under the names a landing reads", () => {
    const step = (gates.jobs.mark.steps ?? []).find(
      (s) => s.name === "Post the reused gates' roll-ups",
    );
    // Off main only: on main the marks are the record.
    expect((step as { if?: string })?.if).toBe(
      "${{ github.ref != 'refs/heads/main' }}",
    );
    const run = step?.run ?? "";
    const names = [
      ...run.matchAll(/^rollup publisher\/[\w-]+ "\$\w+" "([^"]+)"$/gm),
    ].map((m) => m[1]);
    expect(names.sort()).toEqual([...GATE_CHECKS].sort());
    // Each is the roll-up the mark step requires for that gate.
    for (const m of marks) expect(names).toContain(m.required[0]);
    // Run it with a gh that records its calls.
    const bin = scratch("gates-gh-");
    const log = `${bin}/calls`;
    writeFileSync(`${bin}/gh`, `#!/bin/sh\necho "$@" >> "${log}"\n`, {
      mode: 0o755,
    });
    const url = "https://example.test/runs/1";
    const go = (env: Record<string, string>) => {
      writeFileSync(log, "");
      const r = Bun.spawnSync(["bash", "-c", run], {
        env: {
          ...process.env,
          PATH: `${bin}${path.delimiter}${process.env.PATH}`,
          GITHUB_REPOSITORY: "o/r",
          SHA: "s".repeat(40),
          CROSS_PLATFORM: "success",
          MAIN_THREAD: "success",
          UPGRADE: "success",
          REUSED: "{}",
          ...env,
        },
      });
      expect(r.exitCode).toBe(0);
      return readFileSync(log, "utf8");
    };
    const reused = JSON.stringify({
      "publisher/upgrade": { url, description: "d" },
    });
    const posted = go({ UPGRADE: "skipped", REUSED: reused });
    expect(posted).toContain("name=Gate (upgrade) / upgrade test");
    expect(posted).toContain(`head_sha=${"s".repeat(40)}`);
    expect(posted).toContain("conclusion=success");
    expect(posted).toContain(`details_url=${url}`);
    expect(posted.trim().split("\n")).toHaveLength(1);
    // A gate that ran posts nothing; nor does one skipped without a reuse.
    expect(go({ REUSED: reused })).toBe("");
    expect(go({ MAIN_THREAD: "skipped", REUSED: reused })).toBe("");
  }, 30_000);

  it("marks and records that commit, never github.sha", () => {
    const steps = gates.jobs.mark.steps ?? [];
    const markStep = steps.find((s) => s.run?.includes("statuses.mjs set"));
    expect(markStep?.env?.SHA).toBe(SHA);
    expect(markStep?.run).toContain('statuses.mjs set --sha "$SHA"');
    const record = steps.find((s) => s.run?.includes("gate-reuse.mjs record"));
    expect(record?.env?.SHA).toBe(SHA);
    expect(record?.run).toContain('record --sha "$SHA"');
    expect(text).not.toMatch(/--sha "\$GITHUB_SHA"/);
  });

  it("no longer has a catch-up: nothing is left to catch up on", () => {
    expect(
      existsSync(
        path.join(ROOT, ".github/workflows/release-gates-catchup.yml"),
      ),
    ).toBe(false);
  });
});

// rerun-preempted.yml holds a gate rerun back only for another run of the same
// commit: the run's name names it, and the group is that commit's.
describe("rerun-preempted.yml and the gates", () => {
  const doc = Bun.YAML.parse(
    readFileSync(
      path.join(ROOT, ".github/workflows/rerun-preempted.yml"),
      "utf8",
    ),
  ) as {
    jobs: {
      rerun: { steps: { run?: string; env?: Record<string, string> }[] };
    };
  };
  const step = doc.jobs.rerun.steps.find((s) => s.run?.includes("IS_GATE"))!;
  const filter =
    /--jq "(\[\.workflow_runs\[\] \| select\(.*?\)\] \| length)"/.exec(
      step.run!.slice(step.run!.indexOf('if [ "$IS_GATE" = "true" ]; then')),
    )?.[1];

  it("reads the run's name", () => {
    expect(step.env?.TITLE).toBe(
      "${{ github.event.workflow_run.display_title }}",
    );
    expect(filter).toBeDefined();
  });

  it("counts only another unfinished run of the same commit", () => {
    const jq = filter!.replaceAll('\\"', '"').replace("$RUN_ID", "1");
    const count = (runs: unknown[]) =>
      Bun.spawnSync(["jq", jq], {
        stdin: Buffer.from(JSON.stringify({ workflow_runs: runs })),
        env: { ...process.env, TITLE: "Release gates on aaa" },
      })
        .stdout.toString()
        .trim();
    const r = (id: number, status: string, display_title: string) => ({
      id,
      status,
      display_title,
    });
    expect(count([r(2, "queued", "Release gates on aaa")])).toBe("1");
    expect(count([r(2, "queued", "Release gates on bbb")])).toBe("0");
    expect(count([r(2, "completed", "Release gates on aaa")])).toBe("0");
    expect(count([r(1, "in_progress", "Release gates on aaa")])).toBe("0");
  });
});
