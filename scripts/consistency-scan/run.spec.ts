// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The consistency scan against this checkout: its fixtures give the findings
// recorded in fixtures/expected.txt, each checked against a real package load,
// and the bundled examples are clean. A rule that changes on the server and
// not in its scanner fails here.
//
// Run as a subprocess: the runner's argv, its report and its exit code are
// what an operator uses. Skipped on Windows, where the scan is not run.

import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";

const HERE = import.meta.dir;
const CHECKOUT = path.resolve(HERE, "../..");

function run(...args: string[]) {
  const result = spawnSync(
    process.execPath,
    [path.join(HERE, "run.ts"), CHECKOUT, ...args, "--json"],
    { encoding: "utf8" },
  );
  if (result.status === 2) throw new Error(result.stderr);
  return { status: result.status, report: JSON.parse(result.stdout) };
}

type Report = {
  packages: {
    package: string;
    verdict: string;
    findings: { file: string; line: number; code: string }[];
  }[];
};

function compact(report: Report): string {
  return report.packages
    .flatMap((p) => [
      `${p.verdict} ${p.package}`,
      ...p.findings.map((f) => `  ${f.file}:${f.line} ${f.code}`),
    ])
    .join("\n");
}

describe.skipIf(process.platform === "win32")("consistency scan", () => {
  it("reports the recorded findings on its fixtures, and exits 1", () => {
    const { status, report } = run(path.join(HERE, "fixtures"));
    expect(compact(report)).toBe(
      readFileSync(path.join(HERE, "fixtures/expected.txt"), "utf8").trim(),
    );
    expect(status).toBe(1);
  }, 60_000);

  it("lists a retired #@ persist key in a Markdown example on its own", () => {
    const result = spawnSync(
      process.execPath,
      [
        path.join(HERE, "old-key-forms.ts"),
        CHECKOUT,
        path.join(HERE, "fixtures/markdown.md"),
        "--md",
        "--json",
      ],
      { encoding: "utf8" },
    );
    expect(
      JSON.parse(result.stdout).map(
        (f: { line: number; code: string }) => `${f.line} ${f.code}`,
      ),
    ).toEqual(["10 persist-retired-key"]);
    expect(result.status).toBe(1);
  }, 60_000);

  it("exits 2 from a scanner that cannot run, never 1 as though it found something", () => {
    // A directory that is no Publisher checkout: the server's rules do not load.
    for (const scanner of ["persist-keys.ts", "freshness.ts"]) {
      const result = spawnSync(
        process.execPath,
        [path.join(HERE, scanner), HERE, path.join(HERE, "fixtures")],
        { encoding: "utf8" },
      );
      expect([scanner, result.status]).toEqual([scanner, 2]);
    }
  }, 60_000);

  it("finds the bundled examples clean, and exits 0", () => {
    const { status, report } = run(
      path.join(CHECKOUT, "examples"),
      "--depth",
      "1",
    );
    expect(report.packages.length).toBeGreaterThan(0);
    expect(
      report.packages.filter((p: { verdict: string }) => p.verdict !== "CLEAN"),
    ).toEqual([]);
    expect(status).toBe(0);
  }, 60_000);
});
