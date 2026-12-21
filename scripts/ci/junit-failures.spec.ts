// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  annotations,
  GITHUB_ANNOTATION_LIMIT,
  MAX_SPEC_ANNOTATIONS,
  collect,
  parseJunit,
  summarize,
} from "./junit-failures.mjs";

// What `bun test --reporter=junit` writes for a failure and a timeout.
const XML = `<?xml version="1.0" encoding="UTF-8"?>
<testsuites name="bun test" tests="4" failures="2">
  <testsuite name="a.spec.ts" file="a.spec.ts" tests="4" failures="2">
    <testcase name="ok" classname="" file="a.spec.ts" line="2" />
    <testcase name="bad &amp; one" classname="" file="src/a.spec.ts" line="3">
      <failure type="AssertionError" message="expect(received).toBe(expected)&#10;&#10;Expected: 2">AssertionError: x</failure>
    </testcase>
    <testcase name="hang" classname="" file="src/a.spec.ts" line="4">
      <failure type="TimeoutError" message="test timed out" />
    </testcase>
    <testcase name="sk" classname="" file="a.spec.ts" line="5"><skipped /></testcase>
  </testsuite>
</testsuites>`;

describe("parseJunit", () => {
  it("lists the failed and timed-out cases with file, line and first message line", () => {
    const { tests, failures } = parseJunit(XML);
    expect(tests).toBe(4);
    expect(failures).toEqual([
      {
        file: "src/a.spec.ts",
        line: "3",
        name: "bad & one",
        type: "AssertionError",
        message: "expect(received).toBe(expected)",
      },
      {
        file: "src/a.spec.ts",
        line: "4",
        name: "hang",
        type: "TimeoutError",
        message: "test timed out",
      },
    ]);
  });

  it("finds nothing in a clean run", () => {
    expect(
      parseJunit(`<testsuites><testcase name="a" /></testsuites>`).failures,
    ).toEqual([]);
  });
});

describe("collect and summarize", () => {
  const dir = mkdtempSync(join(tmpdir(), "junit-failures-"));
  writeFileSync(join(dir, "unit.xml"), XML);

  it("names each failed spec and a layer that wrote no report", () => {
    const found = collect(dir, ["unit", "component"]);
    expect(found.missing).toEqual(["component"]);
    const md = summarize(found);
    expect(md).toContain(
      "`src/a.spec.ts:4` **hang** (unit, TimeoutError): test timed out",
    );
    expect(md).toContain("No JUnit report from: component");
  });

  it("is empty for a clean job and for a missing directory", () => {
    expect(summarize(collect(join(dir, "nope")))).toBe("");
  });

  it("emits one ::error per failure with the file and line escaped", () => {
    const [first] = annotations(collect(dir));
    expect(first).toBe(
      "::error title=unit%3A failed spec,file=src/a.spec.ts,line=3::bad & one: AssertionError expect(received).toBe(expected)",
    );
  });

  it("emits the no-report lines first, so GitHub's per-step limit never drops them", () => {
    const lines = annotations(collect(dir, ["unit", "component"]));
    expect(lines[0]).toBe(
      "::error title=no JUnit report::component: the bun-test process wrote no report (a load failure, a crash, or a hang until the job timed out)",
    );
    expect(annotations(collect(dir, ["unit"])).some((l) => l.includes("no JUnit report"))).toBe(false);
  });

  it("caps the spec lines at MAX_SPEC_ANNOTATIONS, the truncation line before them, within GitHub's limit", () => {
    const many = {
      layers: [{ layer: "unit", tests: 30, failures: Array.from({ length: 12 }, (_, i) => ({ file: `src/s${i}.spec.ts`, line: "1", name: `t${i}`, type: "E", message: "m" })) }],
      missing: ["component", "integration"],
    };
    const lines = annotations(many);
    expect(lines.length).toBeLessThanOrEqual(GITHUB_ANNOTATION_LIMIT);
    expect(lines.slice(0, 3).map((l) => l.split("::")[1])).toEqual([
      "error title=no JUnit report", "error title=no JUnit report", "error title=more failed specs",
    ]);
    expect(lines.filter((l) => l.includes("failed spec,")).length).toBeLessThanOrEqual(MAX_SPEC_ANNOTATIONS);
    const eight = { layers: [{ ...many.layers[0], failures: many.layers[0].failures.slice(0, 8) }], missing: [] };
    expect(annotations(eight).some((l) => l.includes("more failed specs"))).toBe(false);
    expect(annotations({ ...eight, layers: [{ ...many.layers[0], failures: many.layers[0].failures.slice(0, 9) }] })[0]).toContain("more failed specs");
  });
});
