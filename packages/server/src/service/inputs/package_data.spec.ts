// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import type { VersionContract } from "./contract";
import {
   folderOfPackageFiles,
   knownForNextLoad,
   namesPackageFile,
   packageDataNames,
} from "./package_data";

const reads = (input: object) =>
   packageDataNames(
      {
         inputs: [{ connectionName: "duckdb", handle: "", ...input }],
      } as unknown as VersionContract,
      [],
   );

it.each([
   [{ handle: "data/a.csv" }],
   [{ handle: "./data/a.csv" }],
   [{ handle: "data/*.csv" }],
   [{ handle: "data/[ab].csv" }],
   [{ selectStr: "SELECT * FROM 'data/a.csv'" }],
   [{ selectStr: 'SELECT * FROM "data/a.csv"' }],
   [{ selectStr: "SELECT * FROM read_csv($$data/a.csv$$)" }],
   [{ selectStr: "SELECT * FROM read_csv(['data/b.csv', 'data/a.csv'])" }],
])("reads data/a.csv by %j", (input) => {
   expect(namesPackageFile(reads(input), "data/a.csv")).toBe(true);
   expect(namesPackageFile(reads(input), "data/deep/a.csv")).toBe(false);
});

it("reads nothing of the package on another connection", () => {
   expect(reads({ connectionName: "wh", handle: "data/a.csv" })).toEqual([]);
});

it("names the folder that holds what a pattern matches", () => {
   expect(
      ["a.csv", "data/a.csv", "data/*/a.csv", "**/a.csv"].map(
         folderOfPackageFiles,
      ),
   ).toEqual([".", "data", "data", "."]);
});

it("has the next load read again what lacks its types, and a file of the package", () => {
   const input = (connectionName: string, handle: string) => ({
      connectionName,
      handle,
      kind: "table",
      columns: [],
   });
   const { inputs } = knownForNextLoad(
      {
         inputs: [
            input("wh", "whole"),
            input("wh", "typeless"),
            input("other", "typeless"),
            input("duckdb", "data/a.csv"),
         ],
      } as unknown as VersionContract,
      [
         {
            connectionName: "wh",
            kind: "table",
            asked: "typeless",
            lacks: "types",
            reason: "not_finished",
         },
      ],
   );
   expect(inputs.map((i) => [i.connectionName, i.handle])).toEqual([
      ["wh", "whole"],
      ["other", "typeless"],
   ]);
});
