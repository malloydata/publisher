// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  annotations,
  collect,
  parseJunit,
  progress,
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

  it("says how far a layer came that died before it wrote a report", () => {
    const temp = mkdtempSync(join(tmpdir(), "junit-crash-"));
    const junit = join(temp, "junit");
    mkdirSync(junit);
    writeFileSync(join(junit, "unit-1.xml"), "<testsuites />");
    writeFileSync(
      join(temp, "server-unit-2-tests.log"),
      `--shard=4/6: running 5/9 test files

::group::src/a.spec.ts:
(pass) ok [1.00ms]
(fail) a > breaks [2.00ms]
::endgroup::
::group::src/b.spec.ts:
panic(main thread): Trap instruction at address 0x1
`,
    );
    const found = collect(junit, ["unit-1", "unit-2", "component"]);
    expect(found.missing).toEqual(["unit-2", "component"]);
    const far =
      "The last file it started was src/b.spec.ts; 3 more never ran. Failed before that: a > breaks [2.00ms].";
    expect(summarize(found)).toContain(`- **unit-2**: ${far}`);
    expect(annotations(found)).toEqual([
      `::error title=unit-2%3A no JUnit report::It did not finish, or ran no test. ${far}`,
      "::error title=component%3A no JUnit report::It did not finish, or ran no test.",
    ]);
    expect(progress("error: script not found")).toBeUndefined();
  });

  it("tells a layer that died before its first file from one that had none", () => {
    const temp = mkdtempSync(join(tmpdir(), "junit-no-file-"));
    const junit = join(temp, "junit");
    mkdirSync(junit);
    writeFileSync(
      join(temp, "server-unit-1-tests.log"),
      "--shard=1/6: running 2/12 test files\n\npanic(main thread): Trap\n",
    );
    writeFileSync(
      join(temp, "server-unit-2-tests.log"),
      "--shard=2/6: running 0/1 test file\n\n 0 pass\n",
    );
    const found = collect(junit, ["unit-1", "unit-2"]);
    expect(annotations(found)).toEqual([
      "::error title=unit-1%3A no JUnit report::It did not finish, or ran no test. It started no file; 2 never ran.",
      "::error title=unit-2%3A no JUnit report::It did not finish, or ran no test. It had no file to run.",
    ]);
    expect(summarize(found)).toContain(
      "- **unit-1**: It started no file; 2 never ran.",
    );
  });

  it("emits one ::error per failure with the file and line escaped", () => {
    const [first] = annotations(collect(dir));
    expect(first).toBe(
      "::error title=unit%3A failed spec,file=src/a.spec.ts,line=3::bad & one: AssertionError expect(received).toBe(expected)",
    );
  });
});
