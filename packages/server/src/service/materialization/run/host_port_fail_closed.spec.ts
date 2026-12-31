// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host object without one of the port's safety methods (built against
 * older types, or plain JS) is read fail-closed: a run rebuilds every table
 * it would carry. (The drops it would allow are refused instead:
 * drop_connection_table.spec.ts, drop_destination_table.spec.ts,
 * materialization_reclaim.spec.ts.)
 */

import { describe, expect, it } from "bun:test";
import type { ManifestEntry } from "../domain/types";
import type { MaterializationPackage } from "../host";
import { incompatibleTablesOf } from "./materialization_service";

const prior = {
   a: {} as ManifestEntry,
   b: {} as ManifestEntry,
};

describe("a host without incompatibleTables", () => {
   it("has every table it would carry rebuilt", () => {
      const pkg = {} as MaterializationPackage;
      expect([...incompatibleTablesOf(pkg, prior)]).toEqual(["a", "b"]);
      expect([...incompatibleTablesOf(pkg, undefined)]).toEqual([]);
   });

   it("is asked when it has one", () => {
      const pkg = {
         incompatibleTables: () => new Set(["b"]),
      } as unknown as MaterializationPackage;
      expect([...incompatibleTablesOf(pkg, prior)]).toEqual(["b"]);
   });
});
