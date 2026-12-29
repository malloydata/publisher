// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import path from "node:path";
import { AREAS, HUB, RULES_FILE } from "./close-specs.mjs";
import { RULES_FILE as READ_RULES } from "./read-specs.mjs";
import { ALWAYS, derive } from "./review-tier.mjs";

const S = "packages/server/src";
const T = "packages/server/tests";
const modified = (file: string) => ({ file, status: "modified", patch: "" });
const spec = (f: string) => `spec:${f}`;

/** A tree with this rule in it, unless `without`. */
function repo(files: Record<string, string>, { without = false } = {}) {
  const tree: Record<string, string> = {
    [READ_RULES]: "",
    ...(without ? {} : { [RULES_FILE]: "" }),
    ...files,
  };
  return {
    exists: (f: string) => f in tree,
    read: (f: string) => tree[f],
    files: () => Object.keys(tree),
    grep: (w: string) =>
      Object.keys(tree).filter((f) => f.endsWith(".ts") && tree[f].includes(w)),
  };
}

/** `n` specs that import run/hub.ts: the first beside it, the rest in another folder. */
const importers = (n: number) => ({
  [`${S}/run/hub.ts`]: "",
  [`${S}/run/beside.spec.ts`]: 'import { a } from "./hub";',
  ...Object.fromEntries(
    Array.from({ length: n - 1 }, (_, i) => [
      `${S}/far/s${i}.spec.ts`,
      'import { a } from "../run/hub";',
    ]),
  ),
});

describe("the specs close to a change", () => {
  it("are every importer of a module, up to the limit", () => {
    const r = derive([modified(`${S}/run/hub.ts`)], repo(importers(HUB)));
    expect(r.checks).toHaveLength(ALWAYS.length + HUB);
    expect(r.left).toEqual([]);
  });

  it("are the importers in its own folder, and its own spec, for a module that more specs import", () => {
    const files = { ...importers(HUB + 1), [`${S}/run/hub.spec.ts`]: "" };
    const r = derive([modified(`${S}/run/hub.ts`)], repo(files));
    expect(r.checks).toEqual([
      ...ALWAYS,
      spec(`${S}/run/beside.spec.ts`),
      spec(`${S}/run/hub.spec.ts`),
    ]);
    expect(r.left).toHaveLength(HUB);
  });

  it("keep a far importer that the change touches, and do not name it as left", () => {
    const far = `${S}/far/s0.spec.ts`;
    const r = derive(
      [modified(`${S}/run/hub.ts`), modified(far)],
      repo(importers(HUB + 1)),
    );
    expect(r.checks).toContain(spec(far));
    expect(r.left).not.toContain(far);
  });

  it("leave out a spec that only may read a changed file, and name it", () => {
    const files = {
      "docs/a.md": "",
      [`${S}/a.spec.ts`]:
        'for (const f of readdirSync(join(ROOT, "docs"))) readFileSync(f)',
    };
    expect(derive([modified("docs/a.md")], repo(files))).toEqual({
      checks: ALWAYS,
      undecided: [`${S}/a.spec.ts`],
      left: [],
    });
  });

  it("are the whole area for a change to the store, the access rules or the secrets", () => {
    const specs = [
      `${S}/storage/a.spec.ts`,
      `${T}/integration/store_migrations/b.integration.spec.ts`,
      `${S}/service/governance/c.spec.ts`,
      `${T}/component/authorize/d.component.spec.ts`,
      `${T}/integration/connection_secrets/e.integration.spec.ts`,
      `${S}/other/f.spec.ts`,
    ];
    const tree = repo(Object.fromEntries(specs.map((f) => [f, ""])));
    const run = (file: string, over = {}) =>
      derive([{ ...modified(file), ...over }], tree).checks.slice(
        ALWAYS.length,
      );
    expect(run(`${S}/storage/duckdb/x.ts`)).toEqual(
      [specs[0], specs[1]].map(spec),
    );
    expect(run(`${S}/service/governance/x.ts`)).toEqual(
      [specs[2], specs[3]].map(spec),
    );
    expect(run(`${S}/redaction.ts`)).toEqual([spec(specs[4])]);
    expect(run(`${S}/other/x.ts`)).toEqual([]);
    // A removed or a moved file changes its area too; a spec there is only itself.
    expect(run(`${S}/storage/x.ts`, { status: "removed" })).toEqual(
      [specs[0], specs[1]].map(spec),
    );
    expect(
      run(`${S}/other/x.ts`, {
        status: "renamed",
        previous: `${S}/redaction.ts`,
      }),
    ).toEqual([spec(specs[4])]);
    expect(run(specs[0])).toEqual([spec(specs[0])]);
  });

  it("are all of them, as before, at a head without the rule", () => {
    const files = {
      ...importers(HUB + 1),
      "docs/a.md": "",
      [`${S}/a.spec.ts`]: 'readdirSync(join(ROOT, "docs"))',
    };
    const r = derive(
      [modified(`${S}/run/hub.ts`), modified("docs/a.md")],
      repo(files, { without: true }),
    );
    expect(r.checks).toHaveLength(ALWAYS.length + HUB + 2);
    expect(r.left).toEqual([]);
  });

  it("name folders that hold specs", () => {
    const tracked = execFileSync("git", ["ls-files", "*.spec.ts"], {
      cwd: path.resolve(import.meta.dir, "..", ".."),
      encoding: "utf8",
    }).split("\n");
    for (const d of AREAS.flatMap((a) => a.run))
      expect([d, tracked.some((f) => f.startsWith(d))]).toEqual([d, true]);
  });
});
