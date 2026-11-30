// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A refusal code no other spec reaches: `public_surface_unknown`, a
 * `storage=` build whose public columns cannot be read, refused with that
 * reason before any SQL runs.
 */

import type { PersistSource } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { MaterializationEligibilityError } from "../../../errors";
import { projectToStoredColumns } from "./build_plan";

describe("public_surface_unknown", () => {
   it("refuses a storage= build whose field list cannot be read, with that reason", () => {
      const unreadable = {
         name: "daily",
         dialectName: "duckdb",
         _explore: {
            get intrinsicFields(): never {
               throw new Error("shape changed");
            },
         },
      } as unknown as PersistSource;
      let caught: unknown;
      try {
         projectToStoredColumns(unreadable, "SELECT 1 AS a");
      } catch (err) {
         caught = err;
      }
      expect(caught).toBeInstanceOf(MaterializationEligibilityError);
      expect((caught as MaterializationEligibilityError).reason).toBe(
         "public_surface_unknown",
      );
      expect((caught as Error).message).toContain("'daily'");
      expect((caught as Error).message).toContain("shape changed");
   });
});
