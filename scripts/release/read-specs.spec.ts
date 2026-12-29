// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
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

  it("are undecided for a glob, a copied folder, and a list of folders, and a snapshot's is its own", () => {
    expect(one("docs/sample.md", 'new Glob("docs/*.md")')).toBe("undecided");
    expect(one("docs/sample.md", 'cpSync(join(ROOT, "docs"), tmp)')).toBe("undecided");
    expect(one("docs/sample.md", 'for (const d of ["docs", "examples"]) readdirSync(d)')).toBe("undecided");
    expect(one(`${S}/__snapshots__/a.spec.ts.snap`, "")).toBe("named");
    expect(one(`${S}/__snapshots__/b.spec.ts.snap`, "")).toBeNull();
  });

  it("are not the ones that climb only to import, for a shared name at the root", () => {
    expect(one("api-doc.yaml", 'import { x } from "../x"; write(tmp, "api-doc.yaml")')).toBeNull();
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
    expect(derive([modified("docs/sample.md")], r)).toEqual({ checks, undecided: [`${S}/b.spec.ts`], left: [], minimum: [] });
    expect(deriveChecks([modified("docs/sample.md")], r)).toEqual(checks);
  });
});

it("reads the strings, not the comments, and what follows one", () => {
  expect(stringsOf('// "a.md"\n/* "b.md" */ join("../..", "c.md"); it("has spaces"); ["d", "../e/f.md"]')).toEqual([
    { value: "..", up: true, then: true },
    { value: "c.md", up: false, then: false },
    { value: "d", up: false, then: false },
    { value: "e/f.md", up: false, then: false },
  ]);
});

it("derives one list for --run and for the merge, whatever the user's git grep settings", () => {
  const dir = mkdtempSync(path.join(tmpdir(), "read-specs-"));
  try {
    const git = (cwd: string, ...args: string[]) =>
      execFileSync("git", ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "core.autocrlf=false", ...args], { cwd, encoding: "utf8" }).trim();
    const origin = path.join(dir, "origin");
    const files: Record<string, string> = {
      [RULES_FILE]: "",
      "docs/sample.md": "a\n",
      [`${S}/test_helpers/page.ts`]: 'export const page = read(ROOT, "docs/sample.md");\n',
      [`${S}/a.spec.ts`]: 'import { page } from "./test_helpers/page";\n',
      [`${S}/b.spec.ts`]: 'readdirSync(join(ROOT, "docs"));\n',
    };
    for (const [f, text] of Object.entries(files)) {
      mkdirSync(path.dirname(path.join(origin, f)), { recursive: true });
      writeFileSync(path.join(origin, f), text);
    }
    git(origin, "init", "-q");
    git(origin, "add", "-A");
    git(origin, "commit", "-q", "-m", "a");
    const sha = git(origin, "rev-parse", "HEAD");
    const clone = path.join(dir, "clone");
    git(dir, "clone", "-q", origin, clone);
    for (const [k, v] of [["grep.lineNumber", "true"], ["grep.column", "true"], ["color.grep", "always"], ["color.ui", "always"]]) git(clone, "config", k, v);
    const at = (f: string) => JSON.stringify(pathToFileURL(path.join(import.meta.dir, f)).href);
    const script = `
      const { deriveChecks, gitRepo } = await import(${at("review-tier.mjs")});
      const { defaultRepoAt } = await import(${at("merge-when-green.mjs")});
      const files = [{ file: "docs/sample.md", status: "modified" }];
      console.log(JSON.stringify([gitRepo, defaultRepoAt].map((of) => deriveChecks(files, of("${sha}")))));`;
    const lists = JSON.parse(execFileSync("node", ["--input-type=module", "-e", script], { cwd: clone, encoding: "utf8" }));
    const want = [...ALWAYS, `spec:${S}/a.spec.ts`, `spec:${S}/b.spec.ts`];
    expect(lists).toEqual([want, want]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("the reader of a commit", () => {
  const REV = "a".repeat(40);

  it("searches a file name that starts with a dash as text, and derives its specs", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "read-specs-"));
    try {
      const git = (args: string[]) => execFileSync("git", args, { cwd: dir, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
      const files: Record<string, string> = {
        [RULES_FILE]: "",
        "docs/-page.md": "",
        "src/-mod.ts": "",
        "src/a.spec.ts": 'read(ROOT, "docs/-page.md");\n',
        "src/b.spec.ts": 'import { m } from "./-mod";\n',
      };
      for (const [f, text] of Object.entries(files)) {
        mkdirSync(path.dirname(path.join(dir, f)), { recursive: true });
        writeFileSync(path.join(dir, f), text);
      }
      git(["init", "-q"]);
      git(["add", "-A"]);
      git(["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "a"]);
      const repo = gitRepo("HEAD", git);
      expect(deriveChecks([modified("docs/-page.md"), modified("src/-mod.ts")], repo)).toEqual([...ALWAYS, "spec:src/a.spec.ts", "spec:src/b.spec.ts"]);
      expect(repo.grep("-absent")).toEqual([]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("reads exit code 1 as no match, and any other failure as an error", () => {
    const failing = (error: Error) => gitRepo(REV, () => { throw error; });
    for (const none of [Object.assign(new Error("Command failed"), { status: 1 }), new Error("git exited 1"), new Error("git grep: exited 1")]) {
      expect(failing(none).grep("a")).toEqual([]);
    }
    for (const failure of [Object.assign(new Error("Command failed"), { status: 128 }), new Error("git exited 128"), new Error("fatal: exited 1")]) {
      expect(() => failing(failure).grep("a")).toThrow(failure.message);
    }
  });

  it("keeps only the rows of the files it asked for, at that commit", () => {
    const asked: string[][] = [];
    const repo = gitRepo(REV, (args: string[]) => {
      asked.push(args);
      if (args[0] === "show") return "read alone";
      return [`${REV}:a.ts\0one`, `${REV}:a.ts\0two`, `${REV}:b.ts\0not asked for`, "c.ts\0another commit", ""].join("\n");
    });
    repo.load(["a.ts", "c.ts"]);
    expect(repo.read("a.ts")).toBe("one\ntwo\n");
    expect([repo.read("b.ts"), repo.read("c.ts")]).toEqual(["read alone", "read alone"]);
    expect(asked[0][0]).toBe("--literal-pathspecs");
  });
});
