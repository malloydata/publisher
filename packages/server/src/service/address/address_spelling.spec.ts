// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { mkdirSync, readFileSync, writeFileSync } from "fs";
import { dirname, resolve } from "path";
import { spelledType } from "../materialization/domain/column_contract";
import { releaseSpelling } from "../materialization/domain/native_synonyms";
import { addressSpelling } from "./address_spelling";

/**
 * `addressSpelling/1` over the release-skew fixtures (inputs/testdata/
 * release_skew): every native type each dialect's catalog, an earlier
 * release's contract or an earlier reader spelled there.
 */

const SKEW = resolve(import.meta.dir, "../inputs/testdata/release_skew");
const GOLDEN = resolve(
   import.meta.dir,
   "../../../tests/goldens/address/address_spelling.json",
);

const json = (file: string): unknown =>
   JSON.parse(readFileSync(resolve(SKEW, file), "utf8"));

/** Every `nativeType` string under `value`. */
function nativeTypes(value: unknown, out: string[] = []): string[] {
   if (Array.isArray(value)) for (const v of value) nativeTypes(v, out);
   else if (value && typeof value === "object") {
      for (const [k, v] of Object.entries(value)) {
         if (k === "nativeType" && typeof v === "string") out.push(v);
         else nativeTypes(v, out);
      }
   }
   return out;
}

/** Each fixture type once, as `[dialect, nativeType]`, sorted. */
function fixtureTypes(): [string, string][] {
   const pairs: [string, string][] = [];
   const catalog = json("catalog.json") as Record<string, unknown>;
   for (const [dialect, table] of Object.entries(catalog)) {
      for (const t of nativeTypes(table)) pairs.push([dialect, t]);
   }
   const contracts = json("contracts.v0.25.0.json") as Record<string, unknown>;
   for (const [dialect, contract] of Object.entries(contracts)) {
      for (const t of nativeTypes(contract)) pairs.push([dialect, t]);
   }
   for (const t of nativeTypes(json("duckdb/contract.v0.25.0.json"))) {
      pairs.push(["duckdb", t]);
   }
   const earlier = json("earlier_spellings.json") as {
      cases: { dialect: string; captured: unknown; read: unknown }[];
   };
   for (const c of earlier.cases) {
      for (const t of nativeTypes([c.captured, c.read])) {
         pairs.push([c.dialect, t]);
      }
   }
   const unique = new Map(pairs.map((p) => [JSON.stringify(p), p]));
   return [...unique.keys()].sort().map((k) => unique.get(k)!);
}

/**
 * Fixture types on which the address deliberately spells otherwise than the
 * contract, each `"<dialect> <nativeType>"` with a one-line reason. Empty:
 * add an entry only for a contract change addresses must not follow.
 */
const INTENDED_DIVERGENCES: Readonly<Record<string, string>> = {};

describe("addressSpelling/1", () => {
   const types = fixtureTypes();

   it("reads a fixture set that covers every dialect", () => {
      expect(new Set(types.map(([d]) => d))).toEqual(
         new Set([
            "postgres",
            "duckdb",
            "standardsql",
            "snowflake",
            "trino",
            "mysql",
            "databricks",
            "sqlserver",
         ]),
      );
   });

   it("is pinned over the skew fixtures", () => {
      const actual = types.map(([dialect, nativeType]) => ({
         dialect,
         nativeType,
         spelled: addressSpelling(nativeType, dialect),
      }));
      // eslint-disable-next-line no-restricted-syntax
      if (process.env.UPDATE_GOLDENS === "1") {
         mkdirSync(dirname(GOLDEN), { recursive: true });
         writeFileSync(GOLDEN, `${JSON.stringify(actual, null, 3)}\n`);
      }
      // A change here moves stored addresses: it is a new addressSpelling
      // version and an epoch bump (docs/addressing-design.md §2), never an
      // edit of this golden.
      expect(actual).toEqual(JSON.parse(readFileSync(GOLDEN, "utf8")));
   });

   it("spells each earlier reader's spelling of a type as the type", () => {
      const earlier = json("earlier_spellings.json") as {
         cases: {
            dialect: string;
            column: string;
            captured: { nativeType: string };
            read: { nativeType: string };
         }[];
      };
      for (const c of earlier.cases) {
         expect(
            `${c.dialect} ${c.column} ${addressSpelling(c.read.nativeType, c.dialect)}`,
         ).toBe(
            `${c.dialect} ${c.column} ${addressSpelling(c.captured.nativeType, c.dialect)}`,
         );
      }
   });

   it("spells TIMESTAMPTZ and TIMESTAMP WITH TIME ZONE alike", () => {
      for (const dialect of ["postgres", "duckdb"]) {
         expect(addressSpelling("timestamp with time zone", dialect)).toBe(
            addressSpelling("TIMESTAMPTZ", dialect),
         );
      }
      expect(addressSpelling("TIMESTAMP", "postgres")).not.toBe(
         addressSpelling("TIMESTAMPTZ", "postgres"),
      );
   });

   it("keeps an enum label's case and spacing, which are its value", () => {
      for (const dialect of ["mysql", "duckdb", undefined]) {
         expect(addressSpelling("ENUM('a')", dialect)).not.toBe(
            addressSpelling("ENUM('A')", dialect),
         );
         expect(addressSpelling("ENUM('a  b')", dialect)).not.toBe(
            addressSpelling("ENUM('a b')", dialect),
         );
         expect(addressSpelling("enum( 'a' , 'b' )", dialect)).toBe(
            addressSpelling("ENUM('a','b')", dialect),
         );
      }
   });

   it("imports nothing, so no edit to native_synonyms.ts can change it", () => {
      const text = readFileSync(
         resolve(import.meta.dir, "address_spelling.ts"),
         "utf8",
      );
      expect(text).not.toMatch(/^\s*import\b/m);
      expect(text).not.toMatch(/\brequire\(/);
   });

   it("agrees with the contract's spelling on every fixture type", () => {
      const disagree = types
         .filter(([dialect, nativeType]) => {
            if (INTENDED_DIVERGENCES[`${dialect} ${nativeType}`]) return false;
            const contract = releaseSpelling(
               spelledType(nativeType, dialect),
               dialect,
            );
            return contract !== addressSpelling(nativeType, dialect);
         })
         .map(([dialect, nativeType]) => `${dialect} ${nativeType}`);
      if (disagree.length > 0) {
         throw new Error(
            `The contract's spelling (releaseSpelling with spelledType) and addressSpelling/1 disagree on: ${disagree.join("; ")}. ` +
               "Decide whether stored addresses follow the change: either bump the address epoch (docs/addressing-design.md §2) with a new addressSpelling version, " +
               "or record each type in INTENDED_DIVERGENCES with a one-line reason.",
         );
      }
      for (const key of Object.keys(INTENDED_DIVERGENCES)) {
         expect(types.map(([d, t]) => `${d} ${t}`)).toContain(key);
      }
   });
});
