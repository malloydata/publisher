// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Which tables a run keeps for the files that it goes without, and who declares them. */

import { describe, expect, it } from "bun:test";
import { COMPILE_ROOT } from "../../core/compile_root";
import type { ManifestEntry } from "../domain/types";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   keptForLeftOut,
   runFilesOf,
   tableOwnersIn,
   nothingBuiltWithout,
   tableOwnersOf,
   toldOf,
} from "./left_out";

const entry = (physicalTableName: string, of: object = {}): ManifestEntry => ({
   sourceEntityId: physicalTableName,
   physicalTableName,
   connectionName: "warehouse",
   ...of,
});
const FILES = runFilesOf({
   leftOut: [
      { path: "a.malloy", why: "", doesNotCompile: false, canRetry: true },
      { path: "report.malloy", why: "", doesNotCompile: false, canRetry: true },
   ],
   built: {
      files: {
         "a.malloy": { texts: "1", storesTables: true },
         "b.malloy": { texts: "2", storesTables: true },
         "report.malloy": { texts: "3", storesTables: false },
      },
   },
});
const A = { file: "a.malloy", texts: "1" };

it("counts only a file that declares a stored table as left out", () => {
   expect(FILES.leftOut.map(({ path }) => path)).toEqual(["a.malloy"]);
});

describe("what a run records of a file that it goes without", () => {
   const of = (doesNotCompile: boolean, isPublished: boolean) =>
      nothingBuiltWithout([
         toldOf(
            {
               path: "a.malloy",
               why: "Table t is gone: postgres://u:FAKEPW9@h/db",
               doesNotCompile,
               canRetry: false,
            },
            isPublished,
         ),
      ]).replace(/^.*could not use: /, "");

   it("names a published file, and says what it reads that is away", () => {
      expect(of(false, true)).toBe(
         "the file a.malloy: Table t is gone: postgres://u:***@h/db",
      );
   });

   it("leaves a compile message to the server's log", () => {
      expect(of(true, true)).toBe(
         "the file a.malloy: It does not compile. The server's log gives the message.",
      );
   });

   it("names neither a hidden file nor what it reads", () => {
      expect([of(true, false), of(false, false)]).toEqual([
         "a file that the package does not publish: It does not compile. The server's log gives the message.",
         "a file that the package does not publish: It reads what could not be read.",
      ]);
   });
});

describe("an entry of the manifest in force", () => {
   const keeps = (
      owner: object | undefined,
      placed: Parameters<typeof keptForLeftOut>[3] = [],
      of: object = {},
   ) =>
      "t" in
      keptForLeftOut(
         { t: entry("s.t", of) },
         tableOwnersIn({ tableOwners: { t: owner } }),
         FILES,
         placed,
      );

   it.each([
      ["of a file left out, with its text", A, true],
      ["of a file left out, with another text", { ...A, texts: "0" }, false],
      ["of a file that is used", { file: "b.malloy", texts: "2" }, false],
      ["of a file that is gone", { file: "c.malloy", texts: "1" }, false],
      [
         "of a file left out that declares none",
         { file: "report.malloy", texts: "3" },
         false,
      ],
      ["with no owner recorded", undefined, false],
      ["with an owner of another shape", { file: "a.malloy" }, false],
   ])("%s: kept %#", (_, owner, isKept) => {
      expect(keeps(owner)).toBe(isKept);
   });

   it.each([
      ["the same table", entry("S.T"), {}, false],
      [
         "its name on another connection",
         entry("s.t", { connectionName: "x" }),
         {},
         true,
      ],
      [
         "its name in a destination",
         entry("s.t", { storageDestinationName: "lake" }),
         {},
         true,
      ],
      [
         "the same table of a destination",
         entry("s.t", { storageDestinationName: "lake" }),
         { storageDestinationName: "lake" },
         false,
      ],
   ])("where the plan names %s: kept %#", (_, placed, of, isKept) => {
      expect(keeps(A, [placed], of)).toBe(isKept);
   });
});

it("gives a generated source to its author's file, and an extract to its own", () => {
   const url = (file: string) =>
      pathToFileURL(path.join(COMPILE_ROOT, file)).href;
   expect(
      tableOwnersOf(
         [
            [`s@${url("a.malloy")}`, "source"],
            [`r@${url("a.malloy.preaggregate.malloy")}`, "rollup"],
            [`v@${url("a.malloy.2.materialize-level.malloy")}`, "view"],
            ["x@b.malloy", "extract"],
            ["y@unknown", "none"],
         ],
         FILES,
      ),
   ).toEqual({
      source: A,
      rollup: A,
      view: A,
      extract: { file: "b.malloy", texts: "2" },
   });
});
