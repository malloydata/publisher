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
// Each `mark <context> "$(verdict "$VAR" "<prefix>" "<job>"...)"`, which may
// continue over lines.
const script = (step?.run ?? "").replace(/\\\n\s*/g, " ");
const marks = [
  ...script.matchAll(
    /^\s*mark (publisher\/[\w-]+) "\$\(verdict "\$(\w+)" "([^"]+)"((?:\s+"[^"]+")+)\)"/gm,
  ),
].map(([, context, variable, prefix, rest]) => ({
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
    expect(doc.jobs.mark.needs?.length).toBe(GATES.length);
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
});
