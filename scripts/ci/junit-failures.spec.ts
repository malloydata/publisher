// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  annotations,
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
});
