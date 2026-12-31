// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Serve bindings from manifest entries, and how serving reads a bound table.

import { describe, expect, it } from "bun:test";

import { buildVirtualMap, optsOutOfPersist } from "./bindings";
import { sqlReadsTable } from "../../model/compile_facts";
import type { DerivedSourceDef } from "../text/author_model";
import { planSourceIds } from "../domain/source_aliases";

describe("optsOutOfPersist", () => {
   const withNotes = (blockNotes: string[], notes: string[] = []) =>
      optsOutOfPersist({
         annotations: {
            blockNotes: blockNotes.map((text) => ({ text })),
            notes: notes.map((text) => ({ text })),
         },
      } as unknown as DerivedSourceDef);
   const withNote = (text: string) => withNotes([text]);

   it("reads a deletion of persist wherever the @ route writes it, as Malloy does", () => {
      expect(withNote("#@ -persist")).toBe(true);
      expect(withNote("  #@\t-persist name=x")).toBe(true);
      expect(withNote('#@ name="t" -persist')).toBe(true);
      expect(withNote("#|@ -persist")).toBe(true);
      expect(withNotes([], ["#@ -persist"])).toBe(true);
   });

   it("never reads the glued `#@-persist`, which Malloy routes nowhere, or another key", () => {
      expect(withNote("#@-persist")).toBe(false);
      expect(withNote("#@ - persist")).toBe(false);
      expect(withNote("#@- persist")).toBe(false);
      expect(withNote("#@ -persisted")).toBe(false);
      expect(withNote("#(materialize)")).toBe(false);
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
