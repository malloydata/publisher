// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { logUnread } from "./check_failures";
import type { InputName, Reading } from "./read_inputs";

const input = (asked: string, kind: InputName["kind"] = "table") => ({
   connectionName: "wh",
   kind,
   asked,
});
let lines: unknown[][];
let warn: ReturnType<typeof spyOn>;
beforeEach(() => {
   lines = [];
   warn = spyOn(logger, "warn").mockImplementation(((...args: unknown[]) => {
      lines.push(args);
      return logger;
   }) as never);
});
afterEach(() => warn.mockRestore());
const log = (...readings: [InputName, Reading][]) =>
   logUnread(
      "e",
      "wh",
      readings.map(([one, reading]) => ({ input: one, reading })),
   );
const OF = { environmentId: "e", connectionName: "wh" };

it("tells the error of each input that a check could not read, and of no other", () => {
   log(
      [input("a"), { notFinished: "deadlock detected" }],
      [input("b"), { columns: [], refused: "permission denied" }],
      [input("c"), { columns: [] }],
      [input("d"), { gone: true, detail: "no such table" }],
   );
   expect(lines).toEqual([
      [
         "A check of inputs did not finish",
         {
            ...OF,
            inputCount: 1,
            kind: "table",
            table: "a",
            error: "deadlock detected",
         },
      ],
      [
         "A check of inputs got only a part of what it asked for",
         {
            ...OF,
            inputCount: 1,
            kind: "table",
            table: "b",
            error: "permission denied",
         },
      ],
   ]);
});

it("writes one line, with their number, for an outage that hits many", () => {
   log(
      ...Array.from({ length: 40 }, (_, i): [InputName, Reading] => [
         input(`t${i}`),
         { notFinished: "connect ETIMEDOUT" },
      ]),
   );
   expect(lines).toHaveLength(1);
   expect(lines[0][1]).toMatchObject({ inputCount: 40, table: "t0" });
});

it("writes no secret and no statement", () => {
   log(
      [
         input("s3://b/x.parquet?X-Amz-Signature=abc123"),
         { notFinished: "postgres://u:hunter2@h/db refused" },
      ],
      [
         input("SELECT 'a patient' AS name", "sql"),
         {
            notFinished:
               "Parser Error: syntax error at end of input\n\nLINE 1: SELECT 'a patient' AS name\n        ^",
         },
      ],
   );
   expect(lines).toHaveLength(2);
   expect(JSON.stringify(lines)).not.toMatch(/abc123|hunter2|patient/);
   expect(lines[1][1]).toMatchObject({
      kind: "sql",
      error: "Parser Error: syntax error at end of input",
   });
});
