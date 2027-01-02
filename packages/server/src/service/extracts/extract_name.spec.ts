// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   extractPhysicalName,
   type ExtractNameInput,
} from "../address/extract_name";
import { scrubPhysicalNames } from "./extract_name";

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

   it("takes in the address of each extract it reads, in no order, and only when it reads one", () => {
      const same = extractPhysicalName(BASE);
      expect(name((i) => ({ ...i, upstreams: [] }))).toBe(same);
      const up = { target: "credible.up", address: "up__x0000000000000001" };
      const other = { target: "credible.z", address: "z__x0000000000000002" };
      const over = name((i) => ({ ...i, upstreams: [up, other] }));
      expect(over).not.toBe(same);
      expect(name((i) => ({ ...i, upstreams: [other, up] }))).toBe(over);
      expect(name((i) => ({ ...i, upstreams: [up] }))).not.toBe(over);
      expect(
         name((i) => ({
            ...i,
            upstreams: [{ ...up, address: "up__x0000000000000003" }, other],
         })),
      ).not.toBe(over);
      expect(
         name((i) => ({
            ...i,
            upstreams: [{ ...up, address: "up__xrefused" }, other],
         })),
      ).not.toBe(over);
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

   it("names each of two extracts written one after the other by its own target", () => {
      const next = {
         address: "items__xaaaaaaaaaaaaaaaa",
         declared: "credible.items",
      };
      expect(
         scrubPhysicalNames(`a.b.${own.address}.${next.address}`, [own, next]),
      ).toBe("credible.orders.credible.items");
   });
});

/** The scan per extract that `scrubPhysicalNames` replaced, kept to hold it to the same text. */
function scanPerExtract(
   text: string,
   own: readonly { address: string; declared: string }[],
): string {
   let out = text;
   for (const t of own) {
      out = out.replace(
         new RegExp(
            `(?:[A-Za-z0-9_]+\\.){0,2}${t.address}(?:__g[0-9]+)?\\b`,
            "g",
         ),
         () => t.declared,
      );
   }
   return out
      .replace(
         /(?:[A-Za-z0-9_]+\.){0,2}[A-Za-z0-9_]+__x(?:[0-9a-f]{16}|refused)(?:__g[0-9]+)?\b/g,
         "a table that is not one of this package's extracts",
      )
      .replace(
         /(?:[A-Za-z0-9_]+\.){0,2}[A-Za-z0-9_]+__x(?:[0-9a-f]{16}|refused)(?:__g[0-9]*)?[A-Za-z0-9_]*/g,
         "a table that is not one of this package's extracts",
      );
}

describe("a text scrubbed in one scan", () => {
   const orders = {
      address: "orders__x0123456789abcdef",
      declared: "credible.orders",
   };
   const bigOrders = {
      address: "big_orders__xaaaaaaaaaaaaaaaa",
      declared: "credible.big_orders",
   };
   const x = { address: "x__xbbbbbbbbbbbbbbbb", declared: "lake.x" };
   // A refused extract's address, as the binder writes it.
   const refused = { address: "legacy__xrefused", declared: "credible.legacy" };
   // Two addresses with one hash, one the other's ending: no real package has them, the lookup must still pick as the scan did.
   const a = { address: "a__xcccccccccccccccc", declared: "lake.a" };
   const ba = { address: "ba__xcccccccccccccccc", declared: "lake.ba" };
   const owns = [
      [],
      [orders],
      [orders, bigOrders, x, refused],
      [refused],
      [a, ba],
      [ba, a],
   ];

   const pieces = [
      orders.address,
      bigOrders.address,
      x.address,
      refused.address,
      a.address,
      ba.address,
      "orders__xfedcba9876543210",
      "items__xdddddddddddddddd",
      "orders__xrefused",
      "tax__xfee",
      "__x",
      "0123456789abcdef",
      "__g3",
      "__g12",
      "__g",
      "_tmp",
      "x",
      "a",
      "p.",
      "_",
      "credible.",
      "extracts.",
      "credible.extracts.",
      ".",
      " ",
      '"',
      ",",
      "\n",
      "FROM ",
   ];
   // mulberry32: a small fixed generator, so a failure names an input that comes back.
   let seed = 12345;
   const next = () => {
      seed = (seed + 0x6d2b79f5) | 0;
      let r = Math.imul(seed ^ (seed >>> 15), 1 | seed);
      r = (r + Math.imul(r ^ (r >>> 7), 61 | r)) ^ r;
      return ((r ^ (r >>> 14)) >>> 0) / 4294967296;
   };
   const texts: string[] = [];
   for (let i = 0; i < 20000; i++) {
      let t = "";
      const n = 1 + Math.floor(next() * 10);
      for (let j = 0; j < n; j++)
         t += pieces[Math.floor(next() * pieces.length)];
      texts.push(t);
   }

   it("is held to texts that are mostly distinct", () => {
      // One or two pieces repeat by chance; a generator caught in a cycle gives far fewer.
      expect(new Set(texts).size).toBeGreaterThan(texts.length * 0.8);
   });

   it("gives the text the scan per extract gave, wherever that did not depend on the extracts' order", () => {
      let compared = 0;
      for (const own of owns) {
         for (const text of texts) {
            const before = scanPerExtract(text, own);
            if (before !== scanPerExtract(text, [...own].reverse())) continue;
            compared++;
            expect(
               scrubPhysicalNames(text, own),
               JSON.stringify({ text, own }),
            ).toBe(before);
         }
      }
      expect(compared).toBeGreaterThan(owns.length * texts.length * 0.95);
   });

   it("gives the text the scan per extract gave for an address the binder does not make", () => {
      const odd = {
         address: "orders__x0123456789ABCDEF",
         declared: "lake.odd",
      };
      for (const text of texts) {
         const withOdd = text.replaceAll(orders.address, odd.address);
         expect(scrubPhysicalNames(withOdd, [odd, x]), withOdd).toBe(
            scanPerExtract(withOdd, [odd, x]),
         );
      }
   });

   it("leaves no address once the replaces for other packages' extracts have run", () => {
      for (const own of owns) {
         for (const text of texts) {
            // An address is a name and its hash: `__x` with no name before it names nothing.
            expect(scrubPhysicalNames(text, own), text).not.toMatch(
               /[A-Za-z0-9_]__x(?:[0-9a-f]{16}|refused)/,
            );
         }
      }
   });
});
