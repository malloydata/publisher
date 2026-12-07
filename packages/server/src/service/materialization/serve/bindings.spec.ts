// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Serve bindings from manifest entries, and how serving reads a bound table.

import { describe, expect, it } from "bun:test";

import { buildVirtualMap, optsOutOfPersist, sqlReadsTable } from "./bindings";
import type { DerivedSourceDef } from "../text/author_model";
import { planSourceIds } from "../domain/source_aliases";

describe("optsOutOfPersist", () => {
   const withNote = (text: string) =>
      optsOutOfPersist({
         annotations: { blockNotes: [{ text }] },
      } as unknown as DerivedSourceDef);

   it("reads `#@ -persist` and the glued `#@-persist` as the opt-out", () => {
      expect(withNote("#@ -persist")).toBe(true);
      expect(withNote("#@-persist")).toBe(true);
      expect(withNote("  #@\t-persist name=x")).toBe(true);
   });

   it("never reads `#@ - persist`, a key after another, or another key", () => {
      expect(withNote("#@ - persist")).toBe(false);
      expect(withNote("#@- persist")).toBe(false);
      expect(withNote('#@ name="t" -persist')).toBe(false);
      expect(withNote("#@ -persisted")).toBe(false);
      expect(withNote("#@ persist")).toBe(false);
   });
});

describe("sqlReadsTable", () => {
   it("reads a table named after FROM or JOIN, never a result column of the same name", () => {
      expect(sqlReadsTable('SELECT 1 FROM "orders" as base', '"orders"')).toBe(
         true,
      );
      expect(
         sqlReadsTable('SELECT 1 FROM t LEFT JOIN "orders" AS j', '"orders"'),
      ).toBe(true);
      expect(
         sqlReadsTable(
            'SELECT 1 FROM (SELECT * FROM "s"."orders") x',
            '"s"."orders"',
         ),
      ).toBe(true);
      expect(
         sqlReadsTable(
            'SELECT count(1) as "orders" FROM "ev" as base',
            '"orders"',
         ),
      ).toBe(false);
      // Only a whole name: not the leading part of a longer path.
      expect(sqlReadsTable('SELECT 1 FROM "orders"."x"', '"orders"')).toBe(
         false,
      );
   });
});

describe("buildVirtualMap", () => {
   it("groups handles by connection, pasting each table path as written", () => {
      const map = buildVirtualMap([
         {
            kind: "persist",
            tier: "database",
            sourceName: "a",
            connectionName: "duckdb",
            virtualHandle: "h1",
            tablePath: '"analytics"."a"',
            schema: [],
         },
         {
            kind: "persist",
            tier: "database",
            sourceName: "b",
            connectionName: "duckdb",
            virtualHandle: "h2",
            tablePath: "b_tbl",
            schema: [],
         },
      ]);
      expect(map.get("duckdb")?.get("h1")).toBe('"analytics"."a"');
      expect(map.get("duckdb")?.get("h2")).toBe("b_tbl");
   });

   it("passes an already-quoted path through unchanged (no double-quoting)", () => {
      // Mirrors #904's quoteManifestTablePath: an author-quoted `name=` is
      // canonical SQL and must not be re-quoted into `""foo""`.
      const map = buildVirtualMap([
         {
            kind: "persist",
            tier: "database",
            sourceName: "a",
            connectionName: "duckdb",
            virtualHandle: "h",
            tablePath: '"My Table"',
            schema: [],
         },
      ]);
      expect(map.get("duckdb")?.get("h")).toBe('"My Table"');
   });
});

describe("serve binding source identity", () => {
   const plan = {
      "daily@file:///p/a.malloy": { name: "daily", sourceEntityId: "addr_a" },
      "daily@file:///p/b.malloy": { name: "daily", sourceEntityId: "addr_b" },
      "daily_ext@file:///p/a.malloy": {
         name: "daily_ext",
         sourceEntityId: "addr_a",
      },
   };
   it("planSourceIds names the plan sources with that name at that address", () => {
      const ids = planSourceIds(plan);
      expect(ids("daily", "addr_a")).toEqual(["daily@file:///p/a.malloy"]);
      expect(ids("daily", "addr_b")).toEqual(["daily@file:///p/b.malloy"]);
      expect(ids("nope", "addr_a")).toEqual([]);
   });

   it("planSourceIds names no plan source when no address matches, however few share the name", () => {
      // An entry at another address was built from another definition of a
      // same-named source (an edit, a restored manifest, an older release):
      // its table holds that definition's rows.
      expect(planSourceIds(plan)("daily_ext", "other_addr")).toEqual([]);
      expect(planSourceIds(plan)("daily", "other_addr")).toEqual([]);
   });
});
