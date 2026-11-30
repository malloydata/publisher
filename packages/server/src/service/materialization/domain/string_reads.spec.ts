// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `unboundStringReadsRefusal`: a `storage=` build over a `#(materialize)`
 * upstream whose table is not bound yet is judged at plan by how that
 * upstream's source compares each string it reads live, mapped to the
 * contract's terms as the build's contract records them (`liveCompare`):
 * binary compares `exact`, deterministic `equality`, anything else `none`.
 * A capability not read yet, and a field it does not list, refuse.
 */

import { describe, expect, it } from "bun:test";
import type { Collation } from "./collation";
import { liveCompare } from "./column_contract";
import {
   capabilityFingerprint,
   type StringReads,
   stringReadsVerdict,
   unboundStringReadsRefusal,
   type UpstreamStringCapability,
   warehouseReachRefusal,
} from "./string_reads";

const DROP =
   "drop storage= here and on the upstreams it reads so the chain builds in " +
   "the warehouse";

describe("warehouseReachRefusal", () => {
   it("names a named warehouse table and the source reaching it", () => {
      expect(
         warehouseReachRefusal([{ leaf: "regions", via: "daily_regional" }]),
      ).toBe(
         "reads 'regions' from the warehouse through 'daily_regional', which " +
            "nothing stores in its storage= destination, so no stored table " +
            "can stand in for it; materialize 'regions' in the same storage= " +
            `destination, or ${DROP}`,
      );
   });

   it("calls a table its reaching source declares, or an unnamed one, inline", () => {
      const inline =
         "which nothing stores in its storage= destination, so no stored " +
         "table can stand in for it; declare that table as a named source, " +
         "materialize it in the same storage= destination and read it from " +
         `there, or ${DROP}`;
      expect(warehouseReachRefusal([{ leaf: "orders", via: "orders" }])).toBe(
         `reads a warehouse table that 'orders' declares inline, ${inline}`,
      );
      expect(warehouseReachRefusal([{ leaf: "(unnamed)", via: "w" }])).toBe(
         `reads a warehouse table that 'w' declares inline, ${inline}`,
      );
      expect(
         warehouseReachRefusal([
            { leaf: "a", via: "a" },
            { leaf: "(unnamed)", via: "b" },
         ]),
      ).toBe(
         "reads warehouse tables that 'a' and 'b' declare inline, which " +
            "nothing stores in its storage= destination, so no stored table " +
            "can stand in for them; declare each as a named source, " +
            "materialize it in the same storage= destination and read it " +
            `from there, or ${DROP}`,
      );
   });

   it("judges a leaf inline only by the source of its own path", () => {
      // `d_raw is conn.table('t') extend { join_one: x is conn.table('y') }`,
      // read by `root`: `d_raw` is a named table reached through `root`, and
      // the join's table is one `d_raw` declares inline.
      expect(
         warehouseReachRefusal([
            { leaf: "d_raw", via: "root" },
            { leaf: "d_raw", via: "d_raw" },
         ]),
      ).toBe(
         "reads 'd_raw' from the warehouse through 'root', and a warehouse " +
            "table that 'd_raw' declares inline, which nothing stores in its " +
            "storage= destination, so no stored table can stand in for them; " +
            "materialize 'd_raw', and each inline table declared as a named " +
            `source, in the same storage= destination, or ${DROP}`,
      );
   });
});

describe("stringReadsVerdict's reads Publisher missed", () => {
   it("says reads never recorded may come from a dot-directory, else to report them", () => {
      expect(stringReadsVerdict(undefined, new Map())).toEqual({
         refused:
            "Publisher did not record the strings it compares when its build " +
            "was planned, so nothing shows they compare there as live does; a " +
            "source in a file under a dot-directory gets none, so move the " +
            "file out of it; otherwise report it, and until it is fixed, " +
            "dropping storage= here and on the upstreams it reads builds the " +
            "chain in the warehouse",
      });
   });
});

const reads = (
   need: "exact" | "equality",
   names: string[] = ["cat"],
   upstream = "m",
): StringReads => ({ reads: [{ upstream, names, need }] });

const read = (fields: Record<string, Collation>): UpstreamStringCapability => ({
   fields: new Map(Object.entries(fields)),
});

const unbound = (capability: UpstreamStringCapability) =>
   new Map([["m", { name: "m", capability }]]);

describe("liveCompare", () => {
   it("maps a live collation to the compare a byte-exact table records", () => {
      expect(liveCompare("binary")).toBe("exact");
      expect(liveCompare("deterministic")).toBe("equality");
      expect(liveCompare("unknown")).toBe("none");
      expect(liveCompare(undefined)).toBe("none");
   });
});

describe("unboundStringReadsRefusal", () => {
   it("keeps an order or a group of a binary column", () => {
      const binary = unbound(read({ cat: "binary" }));
      expect(unboundStringReadsRefusal(reads("exact"), binary)).toBeUndefined();
      expect(
         unboundStringReadsRefusal(reads("equality"), binary),
      ).toBeUndefined();
   });

   it("keeps a group of a deterministic column, and refuses its order", () => {
      const det = unbound(read({ cat: "deterministic" }));
      expect(unboundStringReadsRefusal(reads("equality"), det)).toBeUndefined();
      expect(unboundStringReadsRefusal(reads("exact"), det)).toBe(
         "it orders 'cat' from 'm', whose table is not bound yet and whose source compares it by equality only, so the destination would order its rows otherwise than live does; give that column the C collation in Postgres (on the table's column, or a COLLATE \"C\" in 'm''s SQL) and rebuild 'm', or drop storage= here and on the upstreams it reads so the chain builds in the warehouse",
      );
   });

   it("refuses any read of a nondeterministic or unlisted column", () => {
      expect(
         unboundStringReadsRefusal(
            reads("equality"),
            unbound(read({ cat: "unknown" })),
         ),
      ).toBe(
         "it groups or compares 'cat' from 'm', whose table is not bound yet and whose source compares it unlike byte order, so the destination would hold other groups or rows than live computes; give that column the C collation in Postgres (on the table's column, or a COLLATE \"C\" in 'm''s SQL) and rebuild 'm', or drop storage= here and on the upstreams it reads so the chain builds in the warehouse",
      );
      expect(
         unboundStringReadsRefusal(reads("equality"), unbound(read({}))),
      ).toContain("compares it unlike byte order");
   });

   it("refuses while the capability has not been read", () => {
      expect(
         unboundStringReadsRefusal(reads("equality"), unbound("unread")),
      ).toBe(
         "it groups or compares 'cat' from 'm', whose table is not bound yet and whose source's collation for it has not been read yet (or its read failed), so nothing shows it compares there as live does; once that read lands or 'm' is built and bound, the plan is derived again: build this source then",
      );
   });

   it("reads a column by the last name it goes by that the source lists", () => {
      const cap = unbound(read({ cat: "binary" }));
      expect(
         unboundStringReadsRefusal(reads("exact", ["cat", "label"]), cap),
      ).toBeUndefined();
   });

   it("judges only reads from an upstream it names, and nothing refused", () => {
      expect(
         unboundStringReadsRefusal(
            reads("exact", ["cat"], "other"),
            unbound("unread"),
         ),
      ).toBeUndefined();
      expect(
         unboundStringReadsRefusal({ refused: "x" }, unbound("unread")),
      ).toBeUndefined();
   });
});

describe("capabilityFingerprint", () => {
   it("is stable under field order, and differs when a judgement would", () => {
      const a = capabilityFingerprint(
         read({ cat: "deterministic", cc: "binary" }),
      );
      expect(
         capabilityFingerprint(read({ cc: "binary", cat: "deterministic" })),
      ).toBe(a);
      expect(
         capabilityFingerprint(read({ cat: "binary", cc: "binary" })),
      ).not.toBe(a);
      expect(capabilityFingerprint("unread")).not.toBe(a);
      expect(capabilityFingerprint("bound")).not.toBe(
         capabilityFingerprint("unread"),
      );
   });
});
