// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The drift tier's Windows-hazard lint (windows-hazards.mjs): the tree has no
// hit it does not allow, and each rule catches what it is for.

import { describe, expect, it } from "bun:test";
import { check, inScope, scan, staleAllowed } from "./windows-hazards.mjs";

// error_wire_reach.spec.ts before #2918: path.relative yields "src\\..." on
// Windows, so the "src/" filter kept nothing and the spec failed there.
const BEFORE_2918 = `
      const files = Object.keys(built.metafile!.inputs)
         .map((f) => path.relative(SERVER, path.resolve(f)))
         .filter((f) => f.startsWith("src/") && !f.endsWith(".spec.ts"));
      for (const file of files) {
         for (const line of fs
            .readFileSync(path.join(SERVER, file), "utf8")
            .split("\\n")) {
`;
const AFTER_2918 = `
      const files = Object.keys(built.metafile!.inputs)
         .map((f) =>
            path.relative(SERVER, path.resolve(f)).split(path.sep).join("/"),
         )
         .filter((f) => f.startsWith("src/") && !f.endsWith(".spec.ts"));
      for (const file of files) {
         for (const line of fs
            .readFileSync(path.join(SERVER, file), "utf8")
            .split(/\\r?\\n/)) {
`;

const rules = (text: string) => scan(text).map((h) => h.rule);

describe("windows hazards", () => {
  // Reads every source and spec file: over the default 5 s on a busy Linux test machine.
  it("has no hit in the tree it does not allow, and no stale allowance", () => {
    const hits = check();
    expect(
      hits
        .filter((h) => !h.allowed)
        .map((h) => `${h.file}:${h.line} ${h.rule}`),
    ).toEqual([]);
    expect(staleAllowed(hits)).toEqual([]);
  }, 30_000);

  it("catches the #2918 break, and passes its fix", () => {
    expect(rules(BEFORE_2918)).toEqual(["path-slash", "split-newline"]);
    expect(rules(AFTER_2918)).toEqual([]);
  });

  it("catches a path variable compared with a '/' string later", () => {
    const text = `const rel = path.relative(root, file);\nif (rel.startsWith("src/")) keep();`;
    expect(rules(text)).toEqual(["path-slash"]);
    const fixed = `const rel = path.relative(root, file).split(path.sep).join("/");\nif (rel.startsWith("src/")) keep();`;
    expect(rules(fixed)).toEqual([]);
  });

  it("catches a path.resolve or path.dirname result compared with a '/' string", () => {
    expect(
      rules(`if (path.resolve(root, f).startsWith("/repo/src/")) keep();`),
    ).toEqual(["path-slash"]);
    expect(
      rules(
        `if (path.resolve(root, f).split(path.sep).join("/").startsWith("/repo/src/")) keep();`,
      ),
    ).toEqual([]);
    const dir = `const dir = path.dirname(file);\nif (dir.endsWith("/fixtures")) keep();`;
    expect(rules(dir)).toEqual(["path-slash"]);
    const dirFixed = `const dir = path.dirname(file).split(path.sep).join("/");\nif (dir.endsWith("/fixtures")) keep();`;
    expect(rules(dirFixed)).toEqual([]);
  });

  it("catches a fileURLToPath result compared with or split on '/'", () => {
    expect(
      rules(`const parts = fileURLToPath(import.meta.url).split("/");`),
    ).toEqual(["path-slash"]);
    const here = `const here = fileURLToPath(new URL(".", import.meta.url));\nif (here.includes("/dist/")) built();`;
    expect(rules(here)).toEqual(["path-slash"]);
    expect(
      rules(`const parts = fileURLToPath(import.meta.url).split(path.sep);`),
    ).toEqual([]);
    expect(
      rules(
        `const here = fileURLToPath(import.meta.url).replaceAll("\\\\", "/");\nif (here.includes("/dist/")) built();`,
      ),
    ).toEqual([]);
  });

  it("leaves a '/' path split into path.join alone", () => {
    expect(rules(`const p = path.join(root, ...rel.split("/"));`)).toEqual([]);
  });

  it("flags a newline split only on file or process output", () => {
    expect(
      rules(
        `const out = child.stdout.toString();\nconst lines = out.split("\\n");`,
      ),
    ).toEqual(["split-newline"]);
    expect(rules(`const parts = "a\\nb".split("\\n");`)).toEqual([]);
    expect(
      rules(
        `const l = fs.readFileSync(f, "utf8").replace(/\\r\\n/g, "\\n").split("\\n");`,
      ),
    ).toEqual([]);
  });

  it("flags a newline split on output read more than three lines above", () => {
    const far = [
      `const out = execFileSync("git", ["log"], { encoding: "utf8" });`,
      `const a = 1;`,
      `const b = 2;`,
      `const c = 3;`,
      `const d = 4;`,
      `const lines = out.split("\\n");`,
    ].join("\n");
    expect(rules(far)).toEqual(["split-newline"]);
    expect(rules(far.replace(`split("\\n")`, "split(/\\r?\\n/)"))).toEqual([]);
    expect(
      rules(
        far.replace(
          `const lines = out.split("\\n");`,
          `const lines = out\n  .split("\\n");`,
        ),
      ),
    ).toEqual(["split-newline"]);
    // Reassigned to text that is not output: the split is on that text.
    expect(rules(far.replace("const d = 4;", `out = "a\\nb";`))).toEqual([]);
  });

  it("flags a newline split on a helper's output", () => {
    const helper = [
      `function readLog(file: string) {`,
      `  return fs.readFileSync(file, "utf8");`,
      `}`,
      `const text = readLog(f);`,
      `const lines = text.split("\\n");`,
      `const first = readLog(g).split("\\n")[0];`,
    ].join("\n");
    expect(rules(helper)).toEqual(["split-newline", "split-newline"]);
    const arrow = [
      `const git = (args: string[]) => execFileSync("git", args).toString();`,
      `const x = 1;`,
      `const y = 2;`,
      `const z = 3;`,
      `const files = git(["ls-files"]).split("\\n");`,
    ].join("\n");
    expect(rules(arrow)).toEqual(["split-newline"]);
    const notOutput = [
      `function label(n: number) {`,
      `  return "a\\nb".repeat(n);`,
      `}`,
      `const a = 1;`,
      `const b = 2;`,
      `const c = 3;`,
      `const parts = label(2).split("\\n");`,
    ].join("\n");
    expect(rules(notOutput)).toEqual([]);
  });

  it("sees a typed declaration, a trimmed split and a self-transform", () => {
    expect(
      rules(
        `const p: string = path.resolve(root, f);\nif (p.startsWith("/repo/")) keep();`,
      ),
    ).toEqual(["path-slash"]);
    const typed = [
      `const docs: string = readFileSync(f, "utf8");`,
      `const a = 1;`,
      `const b = 2;`,
      `const c = 3;`,
      `const lines = docs.trim().split("\\n");`,
    ].join("\n");
    expect(rules(typed)).toEqual(["split-newline"]);
    expect(
      rules(typed.replace("const b = 2;", `docs = docs.replace("x", "y");`)),
    ).toEqual(["split-newline"]);
  });

  it("leaves a parameter that shadows a name assigned output alone", () => {
    const shadowed = [
      `const text = fs.readFileSync(f, "utf8");`,
      `use(text);`,
      `export function slice(`,
      `  text: string,`,
      `  range: Range,`,
      `): string {`,
      `  const lines = text.split("\\n");`,
    ].join("\n");
    expect(rules(shadowed)).toEqual([]);
    expect(
      rules(shadowed.replace("  text: string,", "  other: string,")),
    ).toEqual(["split-newline"]);
  });

  it("flags a /tmp handed to the filesystem, not one that is only data", () => {
    expect(rules(`fs.mkdirSync("/tmp/x", { recursive: true });`)).toEqual([
      "tmp",
    ]);
    expect(rules(`const dir = path.join("/tmp", "x");`)).toEqual(["tmp"]);
    expect(rules(`expect(msg).toContain("/tmp/gone.parquet");`)).toEqual([]);
  });

  it("reads packages' src and specs only", () => {
    expect(inScope("packages/server/src/a.ts")).toBe(true);
    expect(inScope("packages/server/tests/x/a.spec.ts")).toBe(true);
    expect(inScope("packages/server/tests/x/helper.ts")).toBe(false);
    expect(inScope("scripts/release/a.mjs")).toBe(false);
  });
});
