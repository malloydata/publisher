// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readSpecs, RULES_FILE, stringsOf } from "./read-specs.mjs";
import { ALWAYS, derive, deriveChecks, gitRepo } from "./review-tier.mjs";

const S = "packages/server/src";
const TREE: Record<string, string> = {
  [RULES_FILE]: "",
  "api-doc.yaml": "",
  "packages/app/public/api-doc.yaml": "", // so the name is shared
  "docs/sample.md": "",
  "docs/other.md": "",
  [`${S}/inputs/NOTES.md`]: "",
  [`${S}/query/NOTES.md`]: "",
  [`${S}/mcp/testdata/tools.golden.json`]: "",
};

function repo(over: Record<string, string>) {
  const files = { ...TREE, ...over };
  return {
    exists: (f: string) => f in files,
    read: (f: string) => files[f],
    files: () => Object.keys(files),
    // As git grep with SPECS and HELPERS: every module here is one or the other.
    grep: (w: string) => Object.keys(files).filter((f) => f.endsWith(".ts") && files[f].includes(w)),
  };
}
const modified = (file: string) => ({ file, status: "modified", patch: "" });
const read = (file: string, over: Record<string, string>) => readSpecs([modified(file)], repo(over));
const one = (file: string, text: string) => {
  const r = read(file, { [`${S}/a.spec.ts`]: text });
  return r.named.length ? "named" : r.undecided.length ? "undecided" : null;
};

describe("the specs that read a changed file from disk", () => {
  it("are the ones that name it", () => {
    const cases: [string, string, string | null][] = [
      // The case that got past two reviews: a contract spec that imports no changed module.
      ["api-doc.yaml", 'const R = resolve(import.meta.dir, "../../..");\nschemasOf("api-doc.yaml");', "named"],
      ["api-doc.yaml", 'readFileSync("../../../api-doc.yaml")', "named"],
      ["packages/app/public/api-doc.yaml", 'read("public/api-doc.yaml")', "named"],
      ["api-doc.yaml", 'read("packages/app/public/api-doc.yaml")', null],
      ["api-doc.yaml", 'read(R, "../..", "admin-api-doc.yaml")', null],
      ["api-doc.yaml", 'classify("/other"); // resolve("../..", "api-doc.yaml")', null],
      ["docs/sample.md", 'readFileSync(join(ROOT, "docs", "sample.md"))', "named"],
      [`${S}/mcp/testdata/tools.golden.json`, 'path.join(HERE, "testdata", "tools.golden.json")', "named"],
      // A name other files share needs the file's folder beside it.
      [`${S}/inputs/NOTES.md`, 'write(join(tmp, "NOTES.md"))', null],
      [`${S}/inputs/NOTES.md`, 'readFileSync(join(SRC, "inputs", "NOTES.md"))', "named"],
    ];
    for (const [file, text, want] of cases) expect([file, text, one(file, text)]).toEqual([file, text, want]);
  });

  it("are undecided, and included, when the path is built and may be the file's", () => {
    const cases: [string, string, string | null][] = [
      ["docs/sample.md", 'for (const f of readdirSync(join(ROOT, "docs"))) readFileSync(f)', "undecided"],
      ["docs/sample.md", "readFileSync(`${ROOT}/docs/${name}.md`)", "undecided"],
      ["api-doc.yaml", "readFileSync(`../../../api-doc${v}.yaml`)", "undecided"],
      [`${S}/inputs/NOTES.md`, 'readdirSync(SRC).map((d) => readFileSync(join(d, "NOTES.md")))', "undecided"],
      // Another file of the folder, by its name.
      ["docs/sample.md", 'readFileSync(join(ROOT, "docs", "other.md"))', null],
      // A folder that holds most of the repository says nothing.
      ["docs/sample.md", 'readdirSync(join(ROOT, "packages", "server"))', null],
      [`${S}/inputs/NOTES.md`, 'readdirSync(join("packages", "server"))', null],
      // It lists a folder of its own.
      [`${S}/inputs/NOTES.md`, 'readdirSync(mkdtempSync("a")); write("NOTES.md")', null],
      ["docs/sample.md", "readFileSync(`${name}`)", null],
    ];
    for (const [file, text, want] of cases) expect([file, text, one(file, text)]).toEqual([file, text, want]);
  });

  it("are found through the helpers that read it", () => {
    expect(
      read("api-doc.yaml", {
        [`${S}/test_helpers/spec_doc.ts`]: 'export const doc = read("../../../../api-doc.yaml");',
        [`${S}/test_helpers/schemas.ts`]: 'import { doc } from "./spec_doc";',
        [`${S}/a.spec.ts`]: 'import { schemas } from "./test_helpers/schemas";',
        [`${S}/b.spec.ts`]: 'import { other } from "./test_helpers/other";',
      }).named,
    ).toEqual([`${S}/a.spec.ts`]);
  });

  it("are read for a removed or moved file too, and not for a module or on an older head", () => {
    const files = { [`${S}/a.spec.ts`]: 'read(ROOT, "docs/sample.md")' };
    const gone = { file: "docs/sample.md", status: "removed", patch: "" };
    const moved = { file: "docs/b.md", previous: "docs/sample.md", status: "renamed", patch: "" };
    for (const f of [gone, moved]) expect(readSpecs([f], repo(files)).named).toEqual([`${S}/a.spec.ts`]);
    expect(read(`${S}/x.ts`, { [`${S}/a.spec.ts`]: 'read("x.ts")' }).named).toEqual([]);
    const older = repo(files);
    expect(readSpecs([gone], { ...older, exists: (f: string) => f !== RULES_FILE && older.exists(f) })).toEqual({ named: [], undecided: [] });
  });

  it("are derived checks, with the undecided ones named apart", () => {
    const r = repo({
      [`${S}/a.spec.ts`]: 'read(ROOT, "docs/sample.md")',
      [`${S}/b.spec.ts`]: 'readdirSync(join(ROOT, "docs"))',
    });
    const checks = [...ALWAYS, `spec:${S}/a.spec.ts`, `spec:${S}/b.spec.ts`];
    expect(derive([modified("docs/sample.md")], r)).toEqual({ checks, undecided: [`${S}/b.spec.ts`] });
    expect(deriveChecks([modified("docs/sample.md")], r)).toEqual(checks);
  });
});

it("reads the strings, not the comments, and what follows one", () => {
  expect(stringsOf('// "a.md"\n/* "b.md" */ join("../docs", "c.md"); it("has spaces")')).toEqual([
    { value: "docs", up: true, then: true },
    { value: "c.md", up: false, then: false },
  ]);
});

it("reads many files of a commit at once as it reads one", () => {
  const files = ["scripts/release/read-specs.spec.ts", "scripts/release/golden-specs.mjs"];
  const [one, many] = [gitRepo("HEAD"), gitRepo("HEAD")];
  const there = files.filter((f) => one.exists(f));
  many.load(there);
  for (const f of there) expect(many.read(f)).toBe(one.read(f));
});
