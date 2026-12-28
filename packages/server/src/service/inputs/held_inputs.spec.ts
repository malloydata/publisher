// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   CONTRACT_FORMAT_VERSION,
   type InputContract,
   type VersionContract,
} from "./contract";
import { HeldInputs } from "./held_inputs";

const input = (
   handle: string,
   columns: string[],
   rest: Partial<InputContract> = {},
): InputContract => ({
   connectionName: "wh",
   handle,
   kind: "table",
   origin: "inferred",
   columns: columns.map((name) => ({
      name,
      type: "number",
      nativeType: "BIGINT",
   })),
   schema: {
      type: "table",
      dialect: "duckdb",
      tablePath: handle,
      fields: columns.map((name) => ({ name, type: "number" })),
   },
   ...rest,
});

const contract = (...inputs: InputContract[]): VersionContract => ({
   formatVersion: CONTRACT_FORMAT_VERSION,
   capturedAt: "2026-01-01T00:00:00.000Z",
   inputs,
});

const version = (versionId: string, environmentId = "e") => ({
   environmentId,
   packageName: "p",
   versionId,
});

const table = (asked: string) => ({
   connectionName: "wh",
   kind: "table" as const,
   asked,
});

describe("HeldInputs", () => {
   it("knows nothing of a version before it is held, nor after it is released", () => {
      const held = new HeldInputs();
      expect(held.of(version("1"))).toBeUndefined();
      held.hold(version("1"), contract(input("t", ["a"])));
      expect(held.of(version("1"))?.inputs).toHaveLength(1);
      expect(held.of(version("1", "other"))).toBeUndefined();
      held.release(version("1"));
      expect(held.of(version("1"))).toBeUndefined();
      expect(held.on("e", "wh")).toEqual([]);
   });

   it("holds an empty contract, which is not the same as none", () => {
      const held = new HeldInputs();
      held.hold(version("1"), contract());
      expect(held.of(version("1"))?.inputs).toEqual([]);
   });

   it("joins a table's columns over the versions, and drops those of a released one", () => {
      const held = new HeldInputs();
      held.hold(version("1"), contract(input("t", ["a", "b"])));
      held.hold(version("2"), contract(input("t", ["b", "c"])));
      held.hold(version("3"), contract(input("u", ["d"])));
      const names = () => held.columns("e", table("t")).map((c) => c.name);
      expect(names().sort()).toEqual(["a", "b", "c"]);
      held.release(version("1"));
      expect(names()).toEqual(["b", "c"]);
   });

   it("shares an equal input between versions, until the last lets it go", () => {
      const held = new HeldInputs();
      for (const id of ["1", "2"]) {
         held.hold(version(id), contract(input("t", ["a"])));
      }
      const [one] = held.of(version("1"))!.inputs;
      expect(held.of(version("2"))!.inputs[0]).toBe(one);
      expect(held.on("e", "wh")).toHaveLength(1);
      // Held again, as after a capture, and the other one gone.
      held.hold(version("1"), contract(input("t", ["a"])));
      held.release(version("2"));
      expect(held.of(version("1"))!.inputs[0]).toBe(one);
   });

   it("asks for a virtual() handle by the table of its name, and for a .sql() by its text", () => {
      const held = new HeldInputs();
      held.hold(
         version("1"),
         contract(
            input("h", ["a"], { kind: "virtual" }),
            input("sql:s", ["a"], { kind: "sql", selectStr: "SELECT 1 a" }),
         ),
      );
      expect(held.on("e", "wh").map(({ name }) => name)).toEqual([
         table("h"),
         { connectionName: "wh", kind: "sql", asked: "SELECT 1 a" },
      ]);
   });

   it("keeps the schema, by which types are compared, and not the other handles", () => {
      const held = new HeldInputs();
      const { alsoAskedAs: _, ...whole } = input("t", ["a"]);
      held.hold(version("1"), contract({ ...whole, alsoAskedAs: ["T"] }));
      expect(held.of(version("1"))!.inputs).toEqual([whole]);
   });
});
