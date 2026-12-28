// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   CorruptObjectGraphError,
   decodeObjectGraph,
   encodeObjectGraph,
   graphDifference,
   NotEncodableError,
   OBJECTS_PER_STEP,
} from "./object_graph";

const decode = (text: string): { value: unknown; stops: number } => {
   const steps = decodeObjectGraph(JSON.parse(text));
   for (let stops = 0; ; stops++) {
      const step = steps.next();
      if (step.done) return { value: step.value, stops };
   }
};

const roundTrip = (value: unknown): unknown =>
   decode(encodeObjectGraph(value)).value;

const expectSameGraph = (value: unknown): void =>
   expect(graphDifference(value, roundTrip(value))).toBeUndefined();

describe("an object graph as text", () => {
   it("keeps plain values", () => {
      for (const value of [
         null,
         undefined,
         true,
         0,
         -1.5,
         1e300,
         "",
         // A line separator, an emoji and half of a surrogate pair.
         String.fromCodePoint(0x2028, 0x1f600, 0xd800),
         [],
         {},
         [[], {}],
         { a: [1, "two", null], b: { c: false } },
      ]) {
         expectSameGraph(value);
      }
   });

   it("keeps a key whose value is undefined", () => {
      const read = roundTrip({ a: undefined, b: [undefined] }) as object;
      expect(Object.hasOwn(read, "a")).toBe(true);
      expectSameGraph({ a: undefined, b: [undefined] });
   });

   it("gives back one object for one object, and two for two that are equal", () => {
      const gate = { text: "#(authorize) $role = 'admin'" };
      const twin = { text: "#(authorize) $role = 'admin'" };
      const read = roundTrip({
         source: { notes: [gate] },
         joined: { notes: [gate] },
         other: { notes: [twin] },
      }) as Record<string, { notes: object[] }>;
      expect(read.joined!.notes[0]).toBe(read.source!.notes[0]!);
      expect(read.other!.notes[0]).not.toBe(read.source!.notes[0]!);
      expect(read.other!.notes[0]).toEqual(read.source!.notes[0]!);
   });

   it("keeps cycles, the root's included", () => {
      const root: Record<string, unknown> = { name: "root" };
      const child = { parent: root };
      root.list = [child, child, root];
      root.self = root;
      expectSameGraph(root);
   });

   it("writes a shared object once", () => {
      const big = { text: "x".repeat(10_000) };
      const text = encodeObjectGraph(Array.from({ length: 50 }, () => big));
      expect(text.length).toBeLessThan(11_000);
   });

   it("stays within the stack, however deep the value", () => {
      let deep: unknown = "end";
      for (let i = 0; i < 200_000; i++) {
         deep = i % 2 === 0 ? [deep] : { next: deep };
      }
      expectSameGraph(deep);
   });

   it("keeps data that looks like its own marks", () => {
      const shared = { $: 1 };
      expectSameGraph({ $: "undefined" });
      expectSameGraph({ $: ["object", { $: 0 }] });
      expectSameGraph({ $: undefined });
      expectSameGraph({ $: 1, a: 2 });
      expectSameGraph([shared, shared, { $: shared }]);
   });

   it("keeps a key named __proto__ as a key", () => {
      const shared = { a: 1 };
      const value = { b: 1 };
      Object.defineProperty(value, "__proto__", {
         value: shared,
         enumerable: true,
         configurable: true,
         writable: true,
      });
      const read = roundTrip([value, shared]) as [object, object];
      expect(Object.keys(read[0])).toEqual(["b", "__proto__"]);
      expect(Object.getPrototypeOf(read[0])).toBe(Object.prototype);
      expectSameGraph([value, shared]);
   });

   it("refuses what the text could not give back", () => {
      const holes = [1, 2, 3];
      delete holes[1];
      // As many keys as its length, but not its indexes.
      const holeAndName = Object.assign([1, 2, 3], { name: "x" });
      delete holeAndName[1];
      const hidden = (target: object) =>
         Object.defineProperty(target, "hidden", { value: 1 });
      for (const value of [
         NaN,
         Infinity,
         -0,
         1n,
         Symbol("s"),
         () => 1,
         new Date(0),
         new Map(),
         new Set(),
         new Uint8Array(1),
         new (class Model {})(),
         Object.assign([1], { name: "x" }),
         holes,
         holeAndName,
         hidden([1]),
         hidden({ a: 1 }),
         { [Symbol("s")]: 1 },
         Object.assign([1], { [Symbol("s")]: 1 }),
      ]) {
         expect(() => encodeObjectGraph({ a: [value] })).toThrow(
            NotEncodableError,
         );
      }
   });

   it("throws on text it did not write", () => {
      for (const text of [
         "{}",
         "[]",
         "1",
         '[{"$": 0}]',
         '[{"a": {"$": 1}}]',
         '[{"a": {"$": -1}}]',
         '[{"a": {"$": 0.5}}]',
         '[{"a": {"$": "other"}}]',
         '[{"a": {"$": ["object"]}}]',
         '[{"a": {"$": null}}]',
      ]) {
         expect(() => decode(text)).toThrow(CorruptObjectGraphError);
      }
   });

   it("stops on the way through many objects, and gives back the same", () => {
      const shared = { note: "one object" };
      // Each has one object of its own, and the array is one more.
      const large = Array.from({ length: 3 * OBJECTS_PER_STEP }, (_, id) => ({
         id,
         shared,
      }));
      const { value, stops } = decode(encodeObjectGraph(large));
      expect(stops).toBe(3);
      expect(graphDifference(large, value)).toBeUndefined();
      expect(decode(encodeObjectGraph(large.slice(0, 10))).stops).toBe(0);
   });
});

describe("the difference between two graphs", () => {
   const one = { a: 1 };

   it("is none for the same values, shared alike", () => {
      expect(graphDifference([one, one], [{ a: 1 }, {}])).toBeDefined();
      const other = { a: 1 };
      expect(graphDifference([one, one], [other, other])).toBeUndefined();
   });

   it("is found in a value, a kind, a key, the order of keys, and sharing", () => {
      for (const [left, right] of [
         [1, 2],
         [0, -0],
         [null, undefined],
         [{ a: 1 }, 1],
         [[], {}],
         [{ a: undefined }, {}],
         [{}, { a: undefined }],
         [{ a: 1 }, { b: 1 }],
         [
            { a: 1, b: 2 },
            { b: 2, a: 1 },
         ],
         // Keys that read alike once joined.
         [
            { "a,b": 1, c: 1 },
            { a: 1, "b,c": 1 },
         ],
         [
            [one, one],
            [{ a: 1 }, { a: 1 }],
         ],
         [
            [{ a: 1 }, { a: 1 }],
            [one, one],
         ],
      ]) {
         expect({ left, right, found: graphDifference(left, right) }).toEqual({
            left,
            right,
            found: expect.any(String),
         });
      }
   });
});
