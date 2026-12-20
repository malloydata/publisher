// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  ignoreArgs,
  inForce,
  isExpired,
  readQuarantine,
  securityPathOf,
  suiteFiles,
} from "./quarantine.mjs";

const made: string[] = [];
afterEach(() => {
  for (const dir of made.splice(0))
    rmSync(dir, { recursive: true, force: true });
});

function fixture(files: unknown[]): { list: string; server: string } {
  const server = mkdtempSync(join(tmpdir(), "quarantine-"));
  made.push(server);
  for (const dir of [
    "src/service/governance",
    "tests/component",
    "tests/integration",
  ]) {
    mkdirSync(join(server, dir), { recursive: true });
  }
  writeFileSync(join(server, "src/service/a.spec.ts"), "");
  writeFileSync(join(server, "tests/component/b.spec.ts"), "");
  writeFileSync(join(server, "tests/integration/c.spec.ts"), "");
  writeFileSync(join(server, "src/service/governance/g.spec.ts"), "");
  writeFileSync(join(server, "src/redaction.spec.ts"), "");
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
  const held = {
    test: "a > b",
    owner: "patch-agent",
    quarantinedAt: "2026-12-20",
    expiresAt: "2026-12-27",
  };
  const entries = [
    { path: "src/service/a.spec.ts", issue: 1, ...held },
    { path: "tests/component/b.spec.ts", issue: 2, ...held },
    { path: "tests/integration/c.spec.ts", issue: 3, ...held },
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
      [{ ...held, path: "src/service/missing.spec.ts", issue: 1 }],
      [{ ...held, path: "src/service/a.spec.ts" }],
      [{ ...held, path: "src/service/a.spec.ts; rm -rf /", issue: 1 }],
      [{ ...held, path: "../x/a.spec.ts", issue: 1 }],
      [{ ...held, path: "src/service/a.ts", issue: 1 }],
      [{ ...held, path: "tests/harness/a.spec.ts", issue: 1 }],
      [entries[0], entries[0]],
      // No owner, no test, no dates, a bad date, or an expiry past 7 days.
      [{ ...entries[0], owner: "" }],
      [{ ...entries[0], test: undefined }],
      [{ ...entries[0], quarantinedAt: undefined }],
      [{ ...entries[0], expiresAt: "2026-13-40" }],
      [{ ...entries[0], expiresAt: "2026-12-28" }],
      [{ ...entries[0], expiresAt: "2026-12-20" }],
    ]) {
      const { list, server } = fixture(bad);
      expect(() => readQuarantine(list, server), JSON.stringify(bad)).toThrow();
    }
    expect(() => suiteFiles([], "nightly")).toThrow();
  });
});

describe("quarantine expiry", () => {
  const entry = {
    path: "tests/component/b.spec.ts",
    test: "b",
    issue: 2,
    owner: "patch-agent",
    quarantinedAt: "2026-12-20",
    expiresAt: "2026-12-27",
  };

  it("holds an entry until its expiry date, then the required runs stop skipping it", () => {
    const before = new Date("2026-12-26T23:59:00Z");
    const on = new Date("2026-12-27T00:00:00Z");
    expect(isExpired(entry, before)).toBe(false);
    expect(isExpired(entry, on)).toBe(true);
    expect(ignoreArgs(inForce([entry], before))).toBe(
      "--path-ignore-patterns=tests/component/b.spec.ts",
    );
    expect(ignoreArgs(inForce([entry], on))).toBe("");
    expect(suiteFiles(inForce([entry], on), "component")).toBe("");
  });
});

describe("quarantine security paths", () => {
  it("refuses a spec on a security path, or one that tests a security-path file", () => {
    const held = {
      test: "t",
      owner: "patch-agent",
      quarantinedAt: "2026-12-20",
      expiresAt: "2026-12-27",
    };
    for (const path of [
      "src/service/governance/g.spec.ts",
      "src/redaction.spec.ts",
    ]) {
      const { list, server } = fixture([{ ...held, path, issue: 9 }]);
      expect(() => readQuarantine(list, server)).toThrow(/security path/);
    }
  });

  it("matches the patterns as CODEOWNERS globs", () => {
    expect(
      securityPathOf("packages/server/src/service/governance/x/y.spec.ts"),
    ).toBe("/packages/server/src/service/governance/");
    expect(
      securityPathOf(
        "packages/server/src/service/model/annotation_gate.spec.ts",
      ),
    ).toBe("/packages/server/src/service/model/annotation_*.ts");
    expect(securityPathOf("packages/server/src/redaction.spec.ts")).toBe(
      "/packages/server/src/redaction.ts",
    );
    expect(
      securityPathOf("packages/server/src/service/model/model.spec.ts"),
    ).toBe(null);
    expect(
      securityPathOf("packages/server/tests/component/redaction.spec.ts"),
    ).toBe(null);
  });
});
