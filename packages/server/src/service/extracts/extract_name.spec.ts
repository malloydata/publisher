// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   extractPhysicalName,
   scrubPhysicalNames,
   type ExtractNameInput,
} from "./extract_name";

const BASE: ExtractNameInput = {
   environmentName: "prod",
   packageName: "sales",
   declaration: {
      connection: "credible",
      target: "orders",
      queryText:
         "orders_extract is pg . table ( 'public.orders' ) -> { select: id , name }",
      ancestors: [],
      readsConnections: ["pg"],
   },
   connectionIdentities: { pg: "postgres:abc" },
};

const name = (change: (i: ExtractNameInput) => ExtractNameInput) =>
   extractPhysicalName(change(structuredClone(BASE)));

describe("an extract's physical name", () => {
   it("is the target and a hash, readable in a catalog listing", () => {
      expect(extractPhysicalName(BASE)).toMatch(/^orders__x[0-9a-f]{16}$/);
   });

   it("does not depend on the package version, so a new version with the same query reuses the table", () => {
      // The version is not an input at all: two loads of two versions of the
      // package name the same table while the query is unchanged.
      expect(name((i) => i)).toBe(extractPhysicalName(BASE));
   });

   it("is a new table when the query, an ancestor, or a connection it reads changes", () => {
      const same = extractPhysicalName(BASE);
      expect(
         name((i) => ({
            ...i,
            declaration: {
               ...i.declaration,
               queryText: i.declaration.queryText.replace("name", "amount"),
            },
         })),
      ).not.toBe(same);
      expect(
         name((i) => ({
            ...i,
            declaration: {
               ...i.declaration,
               ancestors: [
                  { name: "b", modelPath: "b.malloy", text: "b is x" },
               ],
            },
         })),
      ).not.toBe(same);
      expect(
         name((i) => ({
            ...i,
            connectionIdentities: { pg: "postgres:moved" },
         })),
      ).not.toBe(same);
   });

   it("does not depend on where an ancestor is declared", () => {
      const at = (modelPath: string) =>
         name((i) => ({
            ...i,
            declaration: {
               ...i.declaration,
               ancestors: [{ name: "b", modelPath, text: "b is x" }],
            },
         }));
      expect(at("b.malloy")).toBe(at("lib/b.malloy"));
   });

   it("is private to its package and environment", () => {
      const same = extractPhysicalName(BASE);
      expect(name((i) => ({ ...i, packageName: "other" }))).not.toBe(same);
      expect(name((i) => ({ ...i, environmentName: "dev" }))).not.toBe(same);
   });

   it("is its target's, in any case", () => {
      const same = extractPhysicalName(BASE);
      expect(
         name((i) => ({
            ...i,
            declaration: { ...i.declaration, target: "ORDERS" },
         })),
      ).toBe(same);
      expect(
         name((i) => ({
            ...i,
            declaration: { ...i.declaration, target: "orders2" },
         })),
      ).not.toBe(same);
   });
});

describe("a text scrubbed of physical extract names", () => {
   const own = {
      address: "orders__x0123456789abcdef",
      declared: "credible.orders",
   };
   const theirs = "orders__xfedcba9876543210";

   it("names this package's extract by its declared target, at its address or any generation", () => {
      expect(
         scrubPhysicalNames(
            `"tablePath":"credible.extracts.${own.address}__g3" FROM extracts.${own.address} JOIN ${own.address}__g12`,
            [own],
         ),
      ).toBe(
         '"tablePath":"credible.orders" FROM credible.orders JOIN credible.orders',
      );
   });

   it("names another package's extract by no name, its address, a generation or a refused one", () => {
      for (const table of [
         `credible.extracts.${theirs}`,
         `extracts.${theirs}__g2`,
         theirs,
         "credible.extracts.orders__xrefused",
      ]) {
         const shown = scrubPhysicalNames(`SELECT * FROM ${table}`, [own]);
         expect(shown, table).toBe(
            "SELECT * FROM a table that is not one of this package's extracts",
         );
         expect(shown).not.toContain("orders");
      }
   });

   it("names no table when an address runs into more name", () => {
      for (const [table, own_] of [
         [`orders__x0123456789abcdef__g`, [own]],
         [`extracts.${theirs}_tmp`, [own]],
         [`${theirs}__g3_x`, [own]],
         [`${own.address}_tmp`, [own]],
      ] as const) {
         const shown = scrubPhysicalNames(`SELECT * FROM ${table}`, own_);
         expect(shown, table).not.toMatch(/__x[0-9a-f]{16}/);
         expect(shown, table).not.toContain("__g");
      }
   });

   it("leaves a name that is no extract's as it is", () => {
      const text = "SELECT tax__xfee, orders FROM credible.main.orders";
      expect(scrubPhysicalNames(text, [own])).toBe(text);
   });
});
