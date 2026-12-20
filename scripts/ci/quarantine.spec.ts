// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ignoreArgs, readQuarantine, suiteFiles } from "./quarantine.mjs";

const made: string[] = [];
afterEach(() => {
  for (const dir of made.splice(0))
    rmSync(dir, { recursive: true, force: true });
});

function fixture(files: unknown[]): { list: string; server: string } {
  const server = mkdtempSync(join(tmpdir(), "quarantine-"));
  made.push(server);
  for (const dir of ["src/service", "tests/component", "tests/integration"]) {
    mkdirSync(join(server, dir), { recursive: true });
  }
  writeFileSync(join(server, "src/service/a.spec.ts"), "");
  writeFileSync(join(server, "tests/component/b.spec.ts"), "");
  writeFileSync(join(server, "tests/integration/c.spec.ts"), "");
  const list = join(server, "quarantine.json");
  writeFileSync(list, JSON.stringify({ files }));
  return { list, server };
}

describe("the checked-in quarantine list", () => {
  it("is valid", () => {
    expect(() => readQuarantine()).not.toThrow();
  });
});

describe("quarantine.mjs", () => {
  const entries = [
    { path: "src/service/a.spec.ts", issue: 1 },
    { path: "tests/component/b.spec.ts", issue: 2 },
    { path: "tests/integration/c.spec.ts", issue: 3 },
  ];

  it("skips every listed file in the required runs, and runs each in its own suite", () => {
    const { list, server } = fixture(entries);
    const files = readQuarantine(list, server);
    expect(ignoreArgs(files)).toBe(
      "--path-ignore-patterns=src/service/a.spec.ts --path-ignore-patterns=tests/component/b.spec.ts --path-ignore-patterns=tests/integration/c.spec.ts",
    );
    expect(suiteFiles(files, "unit")).toBe("./src/service/a.spec.ts");
    expect(suiteFiles(files, "component")).toBe("./tests/component/b.spec.ts");
    expect(suiteFiles(files, "integration")).toBe(
      "./tests/integration/c.spec.ts",
    );
  });

  it("prints nothing for an empty list", () => {
    const { list, server } = fixture([]);
    const files = readQuarantine(list, server);
    expect(ignoreArgs(files)).toBe("");
    expect(suiteFiles(files, "unit")).toBe("");
  });

  it("refuses a malformed list rather than skipping the wrong tests", () => {
    for (const bad of [
      [{ path: "src/service/missing.spec.ts", issue: 1 }],
      [{ path: "src/service/a.spec.ts" }],
      [{ path: "src/service/a.spec.ts; rm -rf /", issue: 1 }],
      [{ path: "../x/a.spec.ts", issue: 1 }],
      [{ path: "src/service/a.ts", issue: 1 }],
      [{ path: "tests/harness/a.spec.ts", issue: 1 }],
      [entries[0], entries[0]],
    ]) {
      const { list, server } = fixture(bad);
      expect(() => readQuarantine(list, server), JSON.stringify(bad)).toThrow();
    }
    expect(() => suiteFiles([], "nightly")).toThrow();
  });
});
