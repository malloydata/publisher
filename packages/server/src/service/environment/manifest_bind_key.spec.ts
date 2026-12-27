// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What "the same manifest" is ({@link manifestBindKey}): its location, the
 * version, and every entry it holds.
 */
import { describe, expect, it } from "bun:test";
import { manifestBindKey } from "./environment";

describe("manifestBindKey", () => {
   const entry = { physicalTableName: "t", dataAsOf: "2026-12-01T00:00:00Z" };
   const key = (
      over: {
         location?: string;
         versionId?: string | undefined;
         database?: Record<string, unknown>;
         storage?: Record<string, unknown>;
      } = {},
   ) =>
      manifestBindKey(
         over.location ?? "gs://b/m.json",
         "versionId" in over ? over.versionId : "1.0.0",
         over.database ?? { a: entry },
         over.storage ?? { s: { ...entry, x: 1 } },
      );

   it("is the same for the same location, version and entries, whatever their key order", () => {
      expect(key()).toBe(key());
      expect(
         key({
            database: {
               a: { dataAsOf: entry.dataAsOf, physicalTableName: "t" },
            },
         }),
      ).toBe(key());
   });

   it("differs by location", () => {
      expect(key({ location: "gs://b/other.json" })).not.toBe(key());
   });

   it("differs by version, and an unversioned package is a version of its own", () => {
      expect(key({ versionId: "1.0.1" })).not.toBe(key());
      expect(key({ versionId: undefined })).not.toBe(key());
   });

   it("differs by any field of any entry, on either tier", () => {
      expect(
         key({ database: { a: { ...entry, dataAsOf: "later" } } }),
      ).not.toBe(key());
      expect(key({ storage: { s: { ...entry, x: 2 } } })).not.toBe(key());
   });

   it("differs by the configuration of a storage destination the entries name", () => {
      const lake = (catalog: string) => ({
         lake: { name: "lake", type: "ducklake", catalog },
      });
      const withLake = (catalog: string) =>
         manifestBindKey(
            "gs://b/m.json",
            "1.0.0",
            { a: entry },
            { s: { ...entry, storageDestinationName: "lake" } },
            lake(catalog),
         );
      expect(withLake("a")).toBe(withLake("a"));
      expect(withLake("b")).not.toBe(withLake("a"));
      expect(
         manifestBindKey(
            "gs://b/m.json",
            "1.0.0",
            { a: entry },
            { s: { ...entry, storageDestinationName: "lake" } },
            { lake: null },
         ),
      ).not.toBe(withLake("a"));
   });

   it("differs by an entry added, removed, or moved to the other tier", () => {
      expect(key({ database: { a: entry, b: entry } })).not.toBe(key());
      expect(key({ database: {} })).not.toBe(key());
      expect(
         key({ database: {}, storage: { s: { ...entry, x: 1 }, a: entry } }),
      ).not.toBe(key());
   });
});
