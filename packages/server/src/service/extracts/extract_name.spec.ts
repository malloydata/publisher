// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { extractPhysicalName, type ExtractNameInput } from "./extract_name";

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
