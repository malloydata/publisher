// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { GATES } from "./statuses.mjs";

// The release requires every context in GATES, and only release-gates.yml's
// `mark` posts them, judging each gate by job names it spells out. A context,
// job id or job name renamed in one place and not the other would hold every
// release, so they are read side by side here.

const ROOT = path.resolve(import.meta.dir, "..", "..");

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
      const names = Object.values(called.jobs).map(
        (j) => `${job.name} / ${j.name}`,
      );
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

  it("runs on every push to a minor's release branch, with no path filter", () => {
    expect(upgrade.on.push?.branches).toEqual(["release/[0-9]*"]);
    // The gates have no push trigger left to share a filter with, so a
    // release branch's upgrade run covers every push.
    expect(upgrade.on.push?.["paths-ignore"]).toBeUndefined();
    expect(upgrade.on.push).not.toHaveProperty("paths");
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

  it("refuses a commit that is not a full sha, or not on the ref's history", () => {
    const run =
      gates.jobs.reuse.steps?.find((s) => s.id === "commit")?.run ?? "";
    const dir = Bun.spawnSync(["mktemp", "-d"]).stdout.toString().trim();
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
    const resolve = (commit: string) => {
      const out = `${dir}/out-${Math.random()}`;
      const r = Bun.spawnSync(["bash", "-c", run], {
        cwd: dir,
        env: {
          ...process.env,
          COMMIT: commit,
          GITHUB_SHA: b,
          GITHUB_REF_NAME: "main",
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
