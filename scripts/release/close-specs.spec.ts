// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  HUB,
  isStoreSpec,
  RULES_FILE,
  START_SPECS,
  STORE,
} from "./close-specs.mjs";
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
const specsOf = (r: { checks: string[] }) => r.checks.slice(ALWAYS.length);

/** `n` specs that import `hub`: the first beside it, the rest in another folder. */
function importers(n: number, hub = `${S}/run/hub.ts`) {
  const { dir, name } = path.posix.parse(hub);
  const far = `${S}/far`;
  const from = `${path.posix.relative(far, dir)}/${name}`;
  return {
    [hub]: "",
    [`${dir}/beside.spec.ts`]: `import { a } from "./${name}";`,
    ...Object.fromEntries(
      Array.from({ length: n - 1 }, (_, i) => [
        `${far}/s${i}.spec.ts`,
        `import { a } from "${from}";`,
      ]),
    ),
  };
}

describe("the specs close to a change", () => {
  it("are every importer of a module, up to the limit", () => {
    const r = derive([modified(`${S}/run/hub.ts`)], repo(importers(HUB)));
    expect(specsOf(r)).toHaveLength(HUB);
    expect(r.left).toEqual([]);
  });

  it("are the importers in its own folder, and its own spec, for a module that more specs import", () => {
    const files = { ...importers(HUB + 1), [`${S}/run/hub.spec.ts`]: "" };
    const r = derive([modified(`${S}/run/hub.ts`)], repo(files));
    expect(specsOf(r)).toEqual([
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

  it("leave out a spec that only may read a page of docs, and name it", () => {
    const reads = {
      [`${S}/a.spec.ts`]:
        'for (const f of readdirSync(join(ROOT, "docs"))) readFileSync(f)',
    };
    const page = derive(
      [modified("docs/a.md")],
      repo({ "docs/a.md": "", ...reads }),
    );
    expect(specsOf(page)).toEqual([]);
    expect(page.left).toEqual([`${S}/a.spec.ts`]);
    // A security path is no ordinary page.
    // Built from its name: checked-docs.spec.ts reads a whole path as a page this spec opens.
    const guarded = `docs/${"security-posture"}.md`;
    const wide = derive([modified(guarded)], repo({ [guarded]: "", ...reads }));
    expect(specsOf(wide)).toEqual([spec(`${S}/a.spec.ts`)]);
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
    expect(specsOf(r)).toHaveLength(HUB + 2);
    expect(r.left).toEqual([]);
    expect(r.minimum).toEqual([]);
  });
});

describe("nothing is narrowed", () => {
  it.each([
    ["a security path", `${S}/service/duckdb/duckdb_lockdown.ts`],
    ["a helper of the specs", `${T}/helpers/temp.ts`],
    ["a fixture", `${S}/run/__fixtures__/model.ts`],
  ])("for %s", (_, file) => {
    const r = derive([modified(file)], repo(importers(HUB + 5, file)));
    expect(specsOf(r).length).toBeGreaterThanOrEqual(HUB + 5);
    expect(r.left).toEqual([]);
  });

  it("for a file moved from a security path", () => {
    const to = `${S}/run/hub.ts`;
    const moved = {
      file: to,
      previous: `${S}/service/duckdb/duckdb_lockdown.ts`,
      status: "renamed",
      patch: "",
    };
    expect(derive([moved], repo(importers(HUB + 5))).left).toEqual([]);
  });

  it("in a change that deletes a security path, whatever else it changes", () => {
    const gone = `${S}/service/duckdb/duckdb_lockdown.ts`;
    const files = {
      ...importers(HUB + 5),
      "docs/a.md": "",
      [`${S}/a.spec.ts`]: 'readdirSync(join(ROOT, "docs"))',
    };
    const change = [modified(`${S}/run/hub.ts`), modified("docs/a.md")];
    const removed = { file: gone, status: "removed", patch: "" };
    const r = derive([...change, removed], repo(files));
    expect(specsOf(r)).toHaveLength(HUB + 6);
    expect(r.left).toEqual([]);
    expect(derive(change, repo(files)).left).not.toEqual([]);
  });

  it("for a module that many specs import and none in its folder", () => {
    const files: Record<string, string> = importers(HUB + 5);
    delete files[`${S}/run/beside.spec.ts`];
    const r = derive([modified(`${S}/run/hub.ts`)], repo(files));
    expect(specsOf(r)).toHaveLength(HUB + 4);
  });

  it("for a file that is no page of docs, where a spec may read it", () => {
    const files = {
      "config/a.yaml": "",
      [`${S}/a.spec.ts`]: 'readdirSync(join(ROOT, "config"))',
    };
    const r = derive([modified("config/a.yaml")], repo(files));
    expect(specsOf(r)).toEqual([spec(`${S}/a.spec.ts`)]);
  });
});

describe("a file that no spec imports", () => {
  const start = START_SPECS.map((d) => (d.endsWith("/") ? `${d}a.spec.ts` : d));
  const tree = repo(
    Object.fromEntries(
      [...start, `${S}/load/beside.spec.ts`, "packages/sdk/src/a/x.ts"].map(
        (f) => [f, ""],
      ),
    ),
  );

  it("gets the specs in its folder, or the ones that start the server, and is named", () => {
    for (const [file, status, want] of [
      [`${S}/load/worker.ts`, "modified", [`${S}/load/beside.spec.ts`]],
      [`${S}/load/gone.ts`, "removed", [`${S}/load/beside.spec.ts`]],
      [`${S}/boot/entry.ts`, "modified", start],
      ["packages/sdk/src/a/x.ts", "modified", []],
    ] as [string, string, string[]][]) {
      const r = derive([{ file, status, patch: "" }], tree);
      expect([file, specsOf(r)]).toEqual([file, [...want].sort().map(spec)]);
      expect(r.minimum).toEqual([file]);
    }
  });

  it.each([
    "bun.lock",
    "tsconfig.json",
    "packages/server/build.ts",
    "packages/server/bunfig.toml",
    "packages/server/package.json",
  ])("starts the server for %s, which decides how it is built", (file) => {
    const r = derive([modified(file)], tree);
    for (const s of start) expect(r.checks).toContain(spec(s));
  });
});

describe("the store", () => {
  const ROOT = path.resolve(import.meta.dir, "..", "..");
  const tracked = execFileSync("git", ["ls-files"], {
    cwd: ROOT,
    encoding: "utf8",
    maxBuffer: 64 << 20,
  })
    .split("\n")
    .filter(Boolean);
  const read = (f: string) => readFileSync(path.join(ROOT, f), "utf8");

  it("runs all its specs for a change to one of its files, a moved or removed one included", () => {
    const own = `${S}/storage/a.spec.ts`;
    const far = `${T}/component/x_migration.component.spec.ts`;
    const tree = repo(
      Object.fromEntries(
        [own, far, `${S}/other/f.spec.ts`].map((f) => [f, ""]),
      ),
    );
    const run = (file: string, over = {}) =>
      specsOf(derive([{ ...modified(file), ...over }], tree));
    const all = [own, far].map(spec);
    expect(run(`${S}/storage/x.ts`)).toEqual(all);
    expect(run(`${S}/storage/x.ts`, { status: "removed" })).toEqual(all);
    expect(
      run(`${S}/elsewhere/x.ts`, {
        status: "renamed",
        previous: `${S}/storage/x.ts`,
      }),
    ).toEqual(all);
    expect(run(`${S}/elsewhere/x.ts`)).toEqual([]);
    expect(run(own)).toEqual([spec(own)]);
  });

  it("names paths that hold specs", () => {
    for (const d of [...STORE.specs, ...START_SPECS])
      expect([
        d,
        tracked.some((f) => f.startsWith(d) && f.endsWith(".spec.ts")),
      ]).toEqual([d, true]);
  });

  /** The titles of a spec's outermost describes, and of all its describes and tests. */
  function titlesOf(text: string) {
    const all = (re: RegExp) => [...text.matchAll(re)].map((m) => m[2]);
    return {
      top: all(/^describe(?:\.\w+)*(?:\([^)]*\))?\(\s*(["'`])(.*?)\1/gms),
      every: all(
        /\b(?:describe|it|test)(?:\.\w+)*(?:\([^)]*\))?\(\s*(["'`])(.*?)\1/gs,
      ),
    };
  }
  const isAbout = (text: string) => {
    const { top, every } = titlesOf(text);
    const hits = every.filter((t) => STORE.about.test(t)).length;
    return (
      top.some((t) => STORE.about.test(t)) ||
      (hits > 0 && hits * 3 >= every.length)
    );
  };

  it("holds every server spec whose titles are about it. Name a new one for what it tests, or add it to STORE.specs", () => {
    const missed = tracked.filter(
      (f) =>
        f.startsWith("packages/server/") &&
        f.endsWith(".spec.ts") &&
        !isStoreSpec(f) &&
        isAbout(read(f)),
    );
    expect(missed).toEqual([]);
  });

  it("would miss a new spec, so the check above fails for it", () => {
    expect(isStoreSpec(`${S}/other/new.spec.ts`)).toBe(false);
    expect(isAbout('describe("a migration", () => {\n  it("x", f);\n});')).toBe(
      true,
    );
    expect(
      isAbout('describe("rows", () => {\n  it("opens publisher.db", f);\n});'),
    ).toBe(true);
    expect(isAbout('describe("rows", () => {\n  it("x", f);\n});')).toBe(false);
  });
});
