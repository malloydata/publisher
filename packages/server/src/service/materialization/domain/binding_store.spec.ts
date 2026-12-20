// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The binding store a snapshot holds and a pin resolves: one handle per
// table (`stored:<address>` for a stored table, the address for an
// extract), one resolution per handle at the pin, the relation map built
// from them, and the compiler keys whose tables it resolves in conflict,
// which the filed manifest never gives to any of them.

import { describe, expect, it } from "bun:test";

import {
   type Binding,
   extractEntriesOf,
   makeSnapshot,
   pin,
   refusingAt,
   storedHandle,
   underCompilerKeys,
   withExtracts,
   type RefusingTable,
} from "./binding";
import type { FreshnessManifest, ManifestEntry } from "./types";

const NOW = new Date("2026-07-07T12:00:00.000Z");

const asOf = (ageSeconds: number) =>
   new Date(NOW.getTime() - ageSeconds * 1000).toISOString();

function binding(name: string, over: Partial<Binding> = {}): Binding {
   return {
      kind: "persist",
      tier: "database",
      sourceName: name,
      sourceIDs: [`${name}@m`],
      connectionName: "warehouse",
      virtualHandle: `h_${name}`,
      tablePath: `main.${name}`,
      schema: [{ name: "x", type: "INTEGER" }],
      ...over,
   };
}

/** A database entry on `table`, `ageSeconds` old, in a 1h window. */
const entry = (table: string, ageSeconds = 60) => ({
   tableName: table,
   dataAsOf: asOf(ageSeconds),
   freshnessWindowSeconds: 3600,
});

const refusing = (name: string, built: boolean): RefusingTable => ({
   sourceName: name,
   sourceIDs: [`${name}@m`],
   built,
});

const extract = (target: string, address: string): ManifestEntry =>
   ({
      sourceEntityId: address,
      extract: { target, address, generation: 1, snapshot: 1 },
   }) as unknown as ManifestEntry;

describe("the binding store's handles", () => {
   it("holds each stored table under stored:<address>, and each extract under its address", () => {
      const snapshot = makeSnapshot(
         [binding("a")],
         { e1: entry("t1") } as unknown as FreshnessManifest,
         undefined,
         undefined,
         undefined,
         [extract("lake.x", "x__x1")],
         new Map([["r1", refusing("r", false)]]),
      );
      expect([...snapshot.handles.keys()]).toEqual([
         storedHandle("r1"),
         storedHandle("h_a"),
         storedHandle("e1"),
         "x__x1",
      ]);
      expect(storedHandle("e1")).toBe("stored:e1");
      expect(refusingAt(snapshot, "r1")?.sourceName).toBe("r");
      expect(refusingAt(snapshot, "e1")).toBeUndefined();
      expect(
         extractEntriesOf(snapshot)?.map((e) => e.extract?.address),
      ).toEqual(["x__x1"]);
   });

   it("holds a stored table and an extract in one shape, each entry naming its generation", () => {
      const snapshot = makeSnapshot(
         [binding("a", { virtualHandle: "e1" })],
         {
            e1: { ...entry("t1"), builtAddress: "e1", generation: 3 },
         } as unknown as FreshnessManifest,
         undefined,
         undefined,
         undefined,
         [extract("lake.x", "x__x1")],
      );
      const stored = snapshot.handles.get(storedHandle("e1"))!;
      const lake = snapshot.handles.get("x__x1")!;
      expect(Object.keys(stored).sort()).toEqual(
         ["address", "bindings", "entries", "kind"].sort(),
      );
      expect(Object.keys(lake).sort()).toEqual(Object.keys(stored).sort());
      expect(stored.entries.map((e) => e.generation)).toEqual([3]);
      expect(lake.kind).toBe("extract");
      expect(lake.bindings).toEqual([]);
      if (lake.kind === "extract") {
         expect(lake.entries.map((e) => e.extract?.generation)).toEqual([1]);
      }
      // A stored table with no entry bound holds none.
      const unbound = makeSnapshot([binding("b")]);
      expect(unbound.handles.get(storedHandle("h_b"))?.entries).toEqual([]);
   });

   it("tells a snapshot that holds no extract generations from one that holds none bound", () => {
      expect(extractEntriesOf(makeSnapshot([]))).toBeUndefined();
      const held = makeSnapshot([], {}, undefined, undefined, undefined, []);
      expect(extractEntriesOf(held)).toEqual([]);
   });

   it("replaces a snapshot's extract generations, keeping its stored handles", () => {
      const before = makeSnapshot(
         [binding("a")],
         {},
         undefined,
         undefined,
         undefined,
         [extract("lake.x", "x__x1")],
      );
      const after = withExtracts(before, [extract("lake.y", "y__x2")]);
      expect(after.bindings).toBe(before.bindings);
      expect(after.handles.has(storedHandle("h_a"))).toBe(true);
      expect(after.handles.has("x__x1")).toBe(false);
      expect(extractEntriesOf(after)?.map((e) => e.extract?.target)).toEqual([
         "lake.y",
      ]);
      // The snapshot it was made from is not moved.
      expect(extractEntriesOf(before)?.map((e) => e.extract?.target)).toEqual([
         "lake.x",
      ]);
   });

   it("builds the snapshot past an extract whose address is not a string, and keeps the entry for the resolver", () => {
      // An address no String() can coerce: its toString and valueOf are no
      // functions, as JSON can produce.
      const unreadable = {
         sourceEntityId: "x",
         extract: {
            target: "lake.bad",
            address: { toString: 1, valueOf: 1 },
            generation: 1,
            snapshot: 1,
         },
      } as unknown as ManifestEntry;
      const good = extract("lake.x", "x__x1");
      const bound = makeSnapshot(
         [binding("a")],
         {},
         undefined,
         undefined,
         undefined,
         [unreadable, good],
      );
      expect(bound.handles.has(storedHandle("h_a"))).toBe(true);
      expect(bound.handles.has("x__x1")).toBe(true);
      expect(extractEntriesOf(bound)).toEqual([unreadable, good]);
      const swapped = withExtracts(makeSnapshot([binding("a")]), [unreadable]);
      expect(extractEntriesOf(swapped)).toEqual([unreadable]);
   });

   it("never lets an extract whose address is a stored handle replace that table's refusal", () => {
      const refusals = new Map([["r1", refusing("r", false)]]);
      const clash = extract("lake.x", storedHandle("r1"));
      const bound = makeSnapshot(
         [],
         {},
         undefined,
         undefined,
         undefined,
         [clash],
         refusals,
      );
      expect(refusingAt(bound, "r1")?.sourceName).toBe("r");
      // The commit-time swap holds it apart too.
      const swapped = withExtracts(
         makeSnapshot([], {}, undefined, undefined, undefined, [], refusals),
         [clash],
      );
      expect(refusingAt(swapped, "r1")?.sourceName).toBe("r");
      // The extract resolver still reads the entry, and refuses it.
      expect(extractEntriesOf(bound)).toEqual([clash]);
      expect(extractEntriesOf(swapped)).toEqual([clash]);
   });
});

describe("one resolution per handle at the pin", () => {
   it("binds a table within its bound, refuses a refusing one no table serves, and answers any other live", () => {
      const snapshot = makeSnapshot(
         [
            binding("fresh", {
               freshAsOf: asOf(60),
               freshnessWindowSeconds: 3600,
            }),
            binding("stale", {
               freshAsOf: asOf(5400),
               freshnessWindowSeconds: 3600,
            }),
         ],
         {
            expired: entry("t_expired", 9000),
         } as unknown as FreshnessManifest,
         undefined,
         undefined,
         undefined,
         undefined,
         new Map([
            ["unbuilt", refusing("u", false)],
            ["expired", refusing("e", true)],
            ["gone", { ...refusing("g", true), withdrawn: true }],
         ]),
      );
      const { store } = pin(snapshot, NOW);
      expect(store.resolve("h_fresh")).toEqual({
         state: "bind",
         freshness: "fresh",
      });
      expect(store.resolve("h_stale")).toEqual({
         state: "bind",
         freshness: "stale",
      });
      expect(store.resolve("unbuilt")).toEqual({
         state: "refused",
         code: "load-table-unbuilt",
      });
      expect(store.resolve("expired")).toEqual({
         state: "refused",
         code: "load-table-expired",
      });
      expect(store.resolve("gone")).toEqual({
         state: "refused",
         code: "load-table-withdrawn",
      });
      expect(store.resolve("nowhere")).toEqual({ state: "live" });
      // What read admission refuses, in the order the plan names them.
      expect(store.refused.map((r) => [r.address, r.code])).toEqual([
         ["unbuilt", "load-table-unbuilt"],
         ["expired", "load-table-expired"],
         ["gone", "load-table-withdrawn"],
      ]);
   });

   it("refuses a binding whose own fallback refuses, past its bound", () => {
      const snapshot = makeSnapshot([
         binding("over", {
            freshAsOf: asOf(9000),
            freshnessWindowSeconds: 3600,
            freshnessFallback: "refuse",
         }),
      ]);
      const { store } = pin(snapshot, NOW);
      expect(store.refused).toEqual([
         {
            address: "h_over",
            code: "load-table-expired",
            sourceName: "over",
            sourceIDs: ["over@m"],
            built: true,
         },
      ]);
   });
});

describe("the relation map", () => {
   it("keys a stored table's sources by source:, never by a build hash", () => {
      const snapshot = makeSnapshot(
         [
            binding("a", { sourceIDs: ["a@m", "a2@m"] }),
            binding("old", {
               freshAsOf: asOf(9000),
               freshnessWindowSeconds: 3600,
            }),
         ],
         {},
         { h_a: "build-1" },
         undefined,
         undefined,
         undefined,
         new Map([["unbuilt", refusing("u", false)]]),
      );
      const { relations } = pin(snapshot, NOW).store;
      expect(Object.fromEntries(relations.entries())).toEqual({
         "source:u@m": { kind: "refused", code: "load-table-unbuilt" },
         "source:a@m": {
            kind: "table",
            table: "main.a",
            connection: "warehouse",
         },
         "source:a2@m": {
            kind: "table",
            table: "main.a",
            connection: "warehouse",
         },
         "source:old@m": { kind: "live" },
      });
      expect(relations.get("source:build-1" as never)).toBeUndefined();
   });

   it("keeps a query's extract decision under table:<connection>:<address>", () => {
      const { relations } = pin(makeSnapshot([]), NOW).store;
      const key = "table:lake:x__x1" as const;
      expect(relations.decided(key)).toBeUndefined();
      relations.decide(
         key,
         { state: "bound" },
         {
            kind: "table@snapshot",
            table: "x__x1__g1",
            snapshot: 4,
         },
      );
      expect(relations.decided(key)).toEqual({ state: "bound" });
      expect(relations.get(key)).toEqual({
         kind: "table@snapshot",
         table: "x__x1__g1",
         snapshot: 4,
      });
   });
});

describe("compiler keys in conflict", () => {
   // a1 and a2 are two tables of one build, which Malloy files under K.
   const KEYS = { a1: "K", a2: "K" };

   it("never files a key two sources of one build bind to different tables", () => {
      const snapshot = makeSnapshot(
         [],
         {
            a1: entry("t1"),
            a2: entry("t2"),
         } as unknown as FreshnessManifest,
         KEYS,
      );
      const { store, compilerManifest } = pin(snapshot, NOW);
      expect([...store.conflicts.keys()]).toEqual(["K"]);
      expect(store.conflicts.get("K")?.addresses).toEqual(["a1", "a2"]);
      expect(store.file(compilerManifest)?.entries.K).toBeUndefined();
      // Outside a pin, the first in plan order still fills it.
      expect(underCompilerKeys(compilerManifest, KEYS).entries.K).toEqual({
         tableName: "t1",
      });
   });

   it("never files a key one source of a build binds while another is refused", () => {
      const snapshot = makeSnapshot(
         [],
         { a1: entry("t1") } as unknown as FreshnessManifest,
         KEYS,
         undefined,
         undefined,
         undefined,
         new Map([["a2", refusing("twin", false)]]),
      );
      const { store, compilerManifest } = pin(snapshot, NOW);
      expect([...store.conflicts.keys()]).toEqual(["K"]);
      expect(store.conflicts.get("K")?.sourceName).toBe("twin");
      expect(store.file(compilerManifest)?.entries.K).toBeUndefined();
   });

   it("files a key one source binds beside a live one, as before", () => {
      const snapshot = makeSnapshot(
         [],
         { a1: entry("t1") } as unknown as FreshnessManifest,
         KEYS,
      );
      const { store, compilerManifest } = pin(snapshot, NOW);
      expect(store.conflicts.size).toBe(0);
      expect(store.file(compilerManifest)?.entries.K).toEqual({
         tableName: "t1",
      });
      // A read under the key is a read of the address that filled it.
      expect([...store.readsOf(new Set(["K"]), compilerManifest)]).toEqual([
         "a1",
      ]);
   });

   it("files a key two sources bind to one table, as before", () => {
      const snapshot = makeSnapshot(
         [],
         {
            a1: entry("t"),
            a2: entry("t"),
         } as unknown as FreshnessManifest,
         KEYS,
      );
      const { store, compilerManifest } = pin(snapshot, NOW);
      expect(store.conflicts.size).toBe(0);
      expect(store.file(compilerManifest)?.entries.K).toEqual({
         tableName: "t",
      });
   });

   it("counts the key's own address among the tables filed under it", () => {
      // Sources placed apart where one keeps the build's address: K is a1's
      // own address, and a2 is filed under it.
      const snapshot = makeSnapshot(
         [],
         {
            K: entry("t1"),
            a2: entry("t2"),
         } as unknown as FreshnessManifest,
         { a2: "K" },
      );
      const { store } = pin(snapshot, NOW);
      expect(store.conflicts.get("K")?.addresses).toEqual(["K", "a2"]);
   });

   it("reads a table past its bound as no table, so no conflict", () => {
      const snapshot = makeSnapshot(
         [],
         {
            a1: entry("t1"),
            a2: entry("t2", 9000),
         } as unknown as FreshnessManifest,
         KEYS,
      );
      expect(pin(snapshot, NOW).store.conflicts.size).toBe(0);
   });
});

describe("the pin's stale set and covering refusals", () => {
   it("names each table read past its window, binding or entry, once at the pin", () => {
      const snapshot = makeSnapshot(
         [
            binding("a", {
               freshAsOf: asOf(7200),
               freshnessWindowSeconds: 3600,
            }),
            binding("b", {
               freshAsOf: asOf(60),
               freshnessWindowSeconds: 3600,
            }),
         ],
         {
            e1: entry("t1", 7200),
            e2: entry("t2", 60),
         } as unknown as FreshnessManifest,
      );
      const pinned = pin(snapshot, NOW);
      expect([...pinned.store.stale].sort()).toEqual(["e1", "h_a"]);
      expect(pinned.store.stale).toBe(pinned.store.stale);
   });

   it("refuses a declined covering table its plan or fallback refuses", () => {
      const snapshot = makeSnapshot(
         [binding("a", { freshnessFallback: "refuse" })],
         {} as FreshnessManifest,
         undefined,
         undefined,
         undefined,
         undefined,
         new Map([["r1", refusing("r", false)]]),
      );
      const store = pin(snapshot, NOW).store;
      expect(store.refusalAt("r1")).toEqual({
         sourceName: "r",
         code: "load-table-unbuilt",
      });
      expect(store.refusalAt("h_a")).toEqual({
         sourceName: "a",
         code: "load-table-expired",
      });
      expect(store.refusalAt("nothing")).toBeUndefined();
   });
});
