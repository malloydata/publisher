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
  it("has no hit in the tree it does not allow, and no stale allowance", () => {
    const hits = check();
    expect(
      hits
        .filter((h) => !h.allowed)
        .map((h) => `${h.file}:${h.line} ${h.rule}`),
    ).toEqual([]);
    expect(staleAllowed(hits)).toEqual([]);
  });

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

  it("catches a path.resolve or path.dirname result compared with '/'", () => {
    const dirname = `const dir = path.dirname(file);\nif (dir.endsWith("/fixtures")) keep();`;
    expect(rules(dirname)).toEqual(["path-slash"]);
    const dirnameFixed = `const dir = path.dirname(file).split(path.sep).join("/");\nif (dir.endsWith("/fixtures")) keep();`;
    expect(rules(dirnameFixed)).toEqual([]);
    const resolved = `if (path.resolve(root, f).startsWith("src/")) keep();`;
    expect(rules(resolved)).toEqual(["path-slash"]);
    const resolvedFixed = `if (path.resolve(root, f).split(path.sep).join("/").startsWith("src/")) keep();`;
    expect(rules(resolvedFixed)).toEqual([]);
  });

  it("catches a fileURLToPath result compared with or split on '/'", () => {
    const split = `const here = fileURLToPath(import.meta.url);\nconst parts = here.split("/");`;
    expect(rules(split)).toEqual(["path-slash"]);
    const splitFixed = `const here = fileURLToPath(import.meta.url).split(path.sep).join("/");\nconst parts = here.split("/");`;
    expect(rules(splitFixed)).toEqual([]);
    const compared = `if (fileURLToPath(url).includes("/node_modules/")) skip();`;
    expect(rules(compared)).toEqual(["path-slash"]);
    expect(
      rules(
        `if (fileURLToPath(url).includes(\`\${path.sep}node_modules\${path.sep}\`)) skip();`,
      ),
    ).toEqual([]);
  });

  it("flags a newline split on output read further up, or by a helper", () => {
    const farRead = [
      `const text = fs.readFileSync(`,
      `   path.join(dir, "a.malloy"),`,
      `   "utf8",`,
      `);`,
      `const tag = text`,
      `   .split("\\n")`,
      `   .find((l) => l.startsWith("##"));`,
    ].join("\n");
    expect(rules(farRead)).toEqual(["split-newline"]);
    expect(rules(farRead.replace('"\\n"', "/\\r?\\n/"))).toEqual([]);
    const helper = [
      `function ignoreFile(): string {`,
      `   return fs.readFileSync(path.join(tmp, ".gitignore"), "utf8");`,
      `}`,
      ``,
      `function rules(): string[] {`,
      `   return ignoreFile()`,
      `      .split("\\n")`,
      `      .filter(Boolean);`,
      `}`,
    ].join("\n");
    expect(rules(helper)).toEqual(["split-newline"]);
    expect(rules(helper.replace('"\\n"', "/\\r?\\n/"))).toEqual([]);
  });

  it("does not follow a read's name out of its block, or a RegExp's exec", () => {
    const otherScope = [
      `function a() {`,
      `   const text = fs.readFileSync(f, "utf8");`,
      `   use(text);`,
      `}`,
      `function b(text: string) {`,
      `   return text.split("\\n");`,
      `}`,
    ].join("\n");
    expect(rules(otherScope)).toEqual([]);
    const regexExec = [
      `const match = /^(\\w+)$/.exec(command);`,
      ``,
      ``,
      ``,
      `const words = match.split("\\n");`,
    ].join("\n");
    expect(rules(regexExec)).toEqual([]);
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
