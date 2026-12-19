// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The reorg script on a small tree: a file move and a directory move, and
// every kind of reference it re-resolves. Run: bun test scripts/reorg

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const SCRIPT = path.join(__dirname, "reorg.mjs");
let root: string;

const write = (rel: string, text: string) => {
  fs.mkdirSync(path.join(root, path.dirname(rel)), { recursive: true });
  fs.writeFileSync(path.join(root, rel), text);
};
const read = (rel: string) => fs.readFileSync(path.join(root, rel), "utf8");
const git = (...args: string[]) =>
  execFileSync("git", args, { cwd: root, encoding: "utf8" });
const run = (...args: string[]) =>
  execFileSync(
    "node",
    [SCRIPT, ...args, "--root", root, "--map", path.join(root, "map.json")],
    { cwd: root, encoding: "utf8" },
  );

beforeAll(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), "reorg-spec-"));
  git("init", "-q");
  git("config", "user.email", "reorg@example.com");
  git("config", "user.name", "Reorg Spec");
  const S = "packages/server/src";
  write(`${S}/service/model.ts`, "export const m = 1;\n");
  write(
    `${S}/service/governance/ir/walk.ts`,
    'import { m } from "../../model";\nexport const w = m;\n',
  );
  write(
    `${S}/controller/x.ts`,
    'import { m } from "../service/model.js";\nimport { w } from "../service/governance/ir/walk";\nexport { m, w };\n',
  );
  write(
    `${S}/service/model.spec.ts`,
    'import { mock } from "bun:test";\nmock.module("./model", () => ({}));\nconst SERVER = path.resolve(__dirname, "../..");\nconst K = { "service/model.ts:fn": 1 };\nconst R = /^service\\/model\\.ts$/;\nconst p = [\n   "service/aaa.ts",\n   "service/model.ts",\n   "service/nnn.ts",\n];\n',
  );
  write(`${S}/service/model.golden.json`, "{}\n");
  write(
    `${S}/routes/g.ts`,
    'const G = path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "service", "model.golden.json");\n',
  );
  write(
    "packages/server/tests/h.ts",
    'const E = path.join(SERVER_DIR, "src", "service", "model.ts");\n',
  );
  write(
    `${S}/import_direction.spec.ts`,
    'const code = `import { m } from "./service/model";`;\n',
  );
  write(
    ".github/workflows/w.yml",
    'paths:\n  - "packages/server/src/service/*.ts"\n',
  );
  write(
    "packages/server/eslint.config.mjs",
    'const R3 = (m) => m === "service/model";\nconst IR = /^service\\/governance\\/ir(\\/|$)/;\nconst A = {\n   "controller/x.ts -> service/model": "SD-P7",\n};\n',
  );
  write(
    "docs/a.md",
    "See [model](../packages/server/src/service/model.ts) and `packages/server/src/service/governance/ir/**`.\n",
  );
  write(
    "RELEASE_NOTES.md",
    "Moved from packages/server/src/service/model.ts.\n",
  );
  write(
    "map.json",
    JSON.stringify({
      dirMoves: [
        {
          phase: "M3",
          from: "service/governance/ir/",
          to: "service/model/ir/",
        },
      ],
      files: [
        {
          phase: "M2",
          kind: "file",
          from: "service/model.ts",
          to: "service/package/model.ts",
        },
        {
          phase: "M2",
          kind: "spec-named",
          from: "service/model.spec.ts",
          to: "service/package/model.spec.ts",
        },
      ],
    }),
  );
  git("add", "-A");
  git("commit", "-q", "-m", "base");
});

afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

const S = "packages/server/src";

describe("reorg.mjs", () => {
  it("plans the moves", () => {
    const out = run("plan", "--phase", "M2,M3");
    expect(out).toContain("M2: 3 files move");
    expect(out).toContain("M3: 1 files move");
  });

  it("applies them and re-resolves every reference", () => {
    const out = run(
      "apply",
      "--phase",
      "M2,M3",
      "--commit",
      "--trailer",
      "X-Test: yes",
    );
    // A glob that no longer covers a moved file is reported.
    expect(out).toContain(
      "glob narrowed: src/service/*.ts no longer covers 2: service/package/model.spec.ts, service/package/model.ts",
    );
    // A data file named after a moved file goes with it, and a here-relative
    // join to it follows.
    expect(
      fs.existsSync(path.join(root, S, "service/package/model.golden.json")),
    ).toBe(true);
    expect(read(`${S}/routes/g.ts`)).toContain(
      '"../service/package/model.golden.json"',
    );
    // A path built from segments.
    expect(read("packages/server/tests/h.ts")).toContain(
      '"src", "service", "package", "model.ts"',
    );
    // A lint fixture is left alone.
    expect(read(`${S}/import_direction.spec.ts`)).toContain(
      'from "./service/model"',
    );
    expect(read(`${S}/service/model/ir/walk.ts`)).toContain(
      'from "../../package/model"',
    );
    const x = read(`${S}/controller/x.ts`);
    expect(x).toContain('from "../service/package/model.js"');
    expect(x).toContain('from "../service/model/ir/walk"');
    const spec = read(`${S}/service/package/model.spec.ts`);
    expect(spec).toContain('mock.module("./model"');
    // Re-resolved once, not twice.
    expect(spec).toContain('path.resolve(__dirname, "../../..")');
    expect(spec).toContain('"service/package/model.ts:fn"');
    expect(spec).toContain("/^service\\/package\\/model\\.ts$/");
    // A sorted list stays sorted after its entries move.
    expect(spec).toContain(
      '   "service/aaa.ts",\n   "service/nnn.ts",\n   "service/package/model.ts",\n',
    );
    const cfg = read("packages/server/eslint.config.mjs");
    expect(cfg).toContain('m === "service/package/model"');
    expect(cfg).toContain("/^service\\/model\\/ir(\\/|$)/");
    expect(cfg).toContain('"controller/x.ts -> service/package/model"');
    const doc = read("docs/a.md");
    expect(doc).toContain("(../packages/server/src/service/package/model.ts)");
    expect(doc).toContain("packages/server/src/service/model/ir/**");
    expect(read("RELEASE_NOTES.md")).toContain("src/service/model.ts");
    const log = git("log", "--format=%B", "-2");
    expect(log).toContain("Signed-off-by: Reorg Spec <reorg@example.com>");
    expect(log).toContain("X-Test: yes");
  });

  it("check finds nothing left, then finds a stale path", () => {
    expect(run("check")).toContain("0 problem(s)");
    write("docs/b.md", "packages/server/src/service/model.ts\n");
    git("add", "-A");
    let out = "";
    try {
      run("check");
    } catch (e) {
      out = String((e as { stdout?: string }).stdout);
    }
    expect(out).toContain("stale path: docs/b.md: src/service/model.ts");
  });

  it("apply refuses a --phase that names nothing or an unknown phase, before moving", () => {
    for (const args of [["--phase"], ["--phase", "MX"], ["--phase", "M1,MX"]]) {
      let err = "";
      try {
        run("apply", ...args);
      } catch (e) {
        err = String((e as { stderr?: string }).stderr);
      }
      expect(err).toContain("--phase takes a list of");
    }
  });

  it("a rerun with --commit after the phases are done makes no empty commit", () => {
    git("rm", "-qf", "docs/b.md");
    const before = git("rev-parse", "HEAD");
    run("apply", "--phase", "M2", "--commit");
    expect(git("rev-parse", "HEAD")).toBe(before);
  });
});
