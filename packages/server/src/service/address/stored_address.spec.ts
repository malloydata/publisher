// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   DIALECT_EPOCHS,
   type StoredAddressInput,
   storedTextAddress,
   upstreamFold,
} from "./stored_address";

const BASE: StoredAddressInput = {
   environmentName: "prod",
   packageName: "sales",
   connectionName: "pg",
   connectionIdentity: '["storedIdentity/1","connectionDefaults/1",{}]',
   dialect: "postgres",
   text: {
      kind: "source",
      body: "is pg . table ( 'orders' ) extend { primary_key: id }",
      ancestors: [],
      aliases: [],
      givens: [],
      flags: [],
   },
   upstream: [],
};

const address = (change: Partial<StoredAddressInput>) =>
   storedTextAddress({ ...BASE, ...change });

describe("storedTextAddress (publisher-stored/1)", () => {
   it("is 64 lowercase hex characters, and the same for the same inputs", () => {
      expect(storedTextAddress(BASE)).toMatch(/^[0-9a-f]{64}$/);
      expect(storedTextAddress(structuredClone(BASE))).toBe(
         storedTextAddress(BASE),
      );
   });

   it("moves with each input", () => {
      const base = storedTextAddress(BASE);
      const moved: Partial<StoredAddressInput>[] = [
         { environmentName: "staging" },
         { packageName: "other" },
         { connectionName: "pg2" },
         { connectionIdentity: "digest:abc" },
         { text: { ...BASE.text, body: `${BASE.text.body} ` + "x" } },
         { text: { ...BASE.text, ancestors: [["orders", "source: x"]] } },
         { text: { ...BASE.text, aliases: ["source: a is b"] } },
         { text: { ...BASE.text, givens: ["REGION :: string is 'x'"] } },
         { text: { ...BASE.text, flags: ["##! experimental.x"] } },
         { tableFold: "name=a.b" },
         { upstream: [["pg", "table", "orders", [["id", "INTEGER"]]]] },
         { packageFiles: [{ path: "data/o.csv" }] },
         { versionId: "1.0.0" },
      ];
      const all = moved.map(address);
      for (const a of all) expect(a).not.toBe(base);
      expect(new Set(all).size).toBe(all.length);
   });

   it("hashes a rollup's grain and measures", () => {
      const rollup = (grain: string[], measures: string[]) =>
         address({
            text: { ...BASE.text, kind: "rollup", rollup: { grain, measures } },
         });
      expect(rollup(["a"], ["m"])).toBe(rollup(["a"], ["m"]));
      expect(rollup(["a"], ["m"])).not.toBe(rollup(["b"], ["m"]));
      expect(rollup(["a"], ["m"])).not.toBe(rollup(["a"], ["n"]));
   });

   it("hashes a package file by its content when it has it", () => {
      const file = (sha256: string) =>
         address({ packageFiles: [{ path: "data/o.csv", size: 3, sha256 }] });
      expect(file("aa")).toBe(file("aa"));
      expect(file("aa")).not.toBe(file("bb"));
   });

   it("starts with every dialect at its default epoch", () => {
      expect(Object.keys(DIALECT_EPOCHS)).toEqual([]);
      expect(Object.isFrozen(DIALECT_EPOCHS)).toBe(true);
   });
});

describe("upstreamFold", () => {
   const reading = {
      columns: [
         { name: "id", nativeType: "int4" },
         { name: "at", nativeType: "timestamp with time zone" },
         { name: "beside", nativeType: "text" },
      ],
      dialect: "postgres",
   };

   it("folds the columns read, each type spelled by addressSpelling/1", () => {
      const fold = upstreamFold(
         [
            {
               connectionName: "pg",
               kind: "table",
               handle: "orders",
               columns: ["at", "id"],
            },
         ],
         () => reading,
      );
      expect(fold).toEqual([
         [
            "pg",
            "table",
            "orders",
            [
               ["at", "TIMESTAMPTZ"],
               ["id", "INTEGER"],
            ],
         ],
      ]);
   });

   it("folds every column for an unattributable read, and marks an unread input", () => {
      const all = upstreamFold(
         [{ connectionName: "pg", kind: "table", handle: "t", columns: "all" }],
         () => reading,
      );
      expect((all[0] as unknown[])[3]).toHaveLength(3);
      expect(
         upstreamFold(
            [{ connectionName: "pg", kind: "table", handle: "t", columns: [] }],
            () => undefined,
         ),
      ).toEqual([["pg", "table", "t", "unread"]]);
   });

   it("is unchanged by a respelled type or a column beside the read set", () => {
      const read = [
         {
            connectionName: "pg",
            kind: "table" as const,
            handle: "orders",
            columns: ["at"],
         },
      ];
      const respelled = {
         dialect: "postgres",
         columns: [
            { name: "at", nativeType: "TIMESTAMPTZ" },
            { name: "added", nativeType: "text" },
         ],
      };
      expect(upstreamFold(read, () => respelled)).toEqual(
         upstreamFold(read, () => reading),
      );
   });
});
