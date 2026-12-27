// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../../api";
import { isSameCatalog } from "../../materialization/domain/same_catalog_build";
import { passthroughBuildOf } from "../../materialization/run/passthrough_build";

/**
 * A type string that names an `Object.prototype` member, or none at all, is
 * no connection type: it has no passthrough build and is never the same
 * catalog as anything. The types decide this for a registered type; these
 * strings reach the lookups at runtime.
 */

type ApiConnection = components["schemas"]["Connection"];

const PROTOTYPE_KEYS = ["constructor", "__proto__", "toString", ""];

const catalog = (type: string) =>
   ({
      name: "c",
      type,
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "pg", port: 5432, databaseName: "c" },
         },
      },
   }) as ApiConnection;

describe("a prototype-key type string", () => {
   it("has no passthrough build", () => {
      for (const t of PROTOTYPE_KEYS) {
         expect({ t, build: passthroughBuildOf(t) }).toEqual({
            t,
            build: undefined,
         });
      }
      expect(passthroughBuildOf("bigquery")).toBeDefined();
   });

   it("is never the same catalog, as itself or as a DuckLake one", () => {
      for (const t of PROTOTYPE_KEYS) {
         expect({ t, same: isSameCatalog(catalog(t), catalog(t)) }).toEqual({
            t,
            same: false,
         });
         expect({
            t,
            same: isSameCatalog(catalog(t), catalog("ducklake")),
         }).toEqual({ t, same: false });
      }
      expect(isSameCatalog(catalog("ducklake"), catalog("ducklake"))).toBe(
         true,
      );
   });
});
