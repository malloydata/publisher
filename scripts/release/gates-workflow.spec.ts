// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import { GATES } from "./statuses.mjs";

// The release requires every context in GATES, and only release-gates.yml's
// `mark` posts them. A context renamed in one place and not the other would
// hold every release without a word, so the two are read side by side here.

const WORKFLOW = path.resolve(
  import.meta.dir,
  "..",
  "..",
  ".github",
  "workflows",
  "release-gates.yml",
);

type Job = { name?: string; needs?: string[]; steps?: { run?: string }[] };
const doc = Bun.YAML.parse(readFileSync(WORKFLOW, "utf8")) as {
  jobs: Record<string, Job>;
};
const script = (doc.jobs.mark.steps ?? []).map((s) => s.run ?? "").join("\n");

/** Each `mark <context> "$(verdict "$X" "<prefix>" ...)"` call in the step. */
const marks = [
  ...script.matchAll(
    /mark (publisher\/[\w-]+) "\$\(verdict "\$\w+" "([^"]+)"/g,
  ),
].map(([, context, prefix]) => ({ context, prefix }));

describe("release-gates.yml and GATES", () => {
  it("marks exactly the contexts a release requires", () => {
    expect(marks.map((m) => m.context).sort()).toEqual([...GATES].sort());
  });

  it("judges each gate by the jobs of a gate job that mark waits for", () => {
    const gateJobs = Object.entries(doc.jobs).filter(([id]) =>
      doc.jobs.mark.needs?.includes(id),
    );
    expect(gateJobs.length).toBe(GATES.length);
    for (const { prefix } of marks) {
      expect(gateJobs.some(([, job]) => `${job.name} / ` === prefix)).toBe(
        true,
      );
    }
  });
});
