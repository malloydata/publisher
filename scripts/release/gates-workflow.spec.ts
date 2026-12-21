// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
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
  const gates = read(".github/workflows/release-gates.yml");

  it("runs on a push to a minor's release branch, skipping what the gates skip", () => {
    expect(upgrade.on.push?.branches).toEqual(["release/[0-9]*"]);
    expect(upgrade.on.push?.["paths-ignore"]).toEqual(
      gates.on.push?.["paths-ignore"],
    );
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
