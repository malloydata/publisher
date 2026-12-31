// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package warnings' fields a client branches on: the bounded `reason` a
 * materialization warning carries.
 */

import { describe, expect, it } from "bun:test";
import {
   asOfBuildWarnings,
   dataInliningWarnings,
   incrementalCheckStates,
   PERSIST_READS_CURRENT_TIME_CODE,
   verdictWarnings,
} from "./package_warnings";
import type { BuildPlan } from "./domain/types";

describe("a materialization warning's reason", () => {
   it("is the serve verdict's reason on a verdict warning", () => {
      const [w] = verdictWarnings([
         {
            sourceName: "orders",
            sourceID: "orders@file:///m.malloy",
            origin: "materialize",
            tier: "database",
            verdict: "live",
            reason: "connection_cannot_hold_table",
            message: "cannot hold a table.",
         },
      ]);
      expect(w).toMatchObject({
         code: "materialization-connection-cannot-hold-table",
         reason: "connection_cannot_hold_table",
      });
   });
});

describe("a table stored as of its build", () => {
   it("warns once per table, naming the source, view or query and where it reads the clock", () => {
      const warnings = asOfBuildWarnings(
         {
            "recent@file:///m.malloy": {
               name: "recent",
               modelPath: "m.malloy",
               reads: ["`where: ts ~ f'last 7 days'`"],
            },
            "orders__last7__view@file:///m.malloy": {
               name: "orders__last7__view",
               modelPath: "m.malloy",
               reads: [],
            },
            "daily__query@file:///m.malloy.persist-view.malloy": {
               name: "daily__query",
               reads: ["the field `today`"],
            },
         },
         {
            "orders__last7__view@file:///m.malloy": {
               sourceName: "orders",
               viewName: "last7",
            },
         },
      );
      expect(
         warnings.map((w) => [w.code, w.subject, w.severity, w.model]),
      ).toEqual([
         [PERSIST_READS_CURRENT_TIME_CODE, "recent", "warn", "m.malloy"],
         [
            PERSIST_READS_CURRENT_TIME_CODE,
            "orders -> last7",
            "warn",
            "m.malloy",
         ],
         [PERSIST_READS_CURRENT_TIME_CODE, "daily", "warn", undefined],
      ]);
      expect(warnings[0].message).toContain(
         "reads the current time (`where: ts ~ f'last 7 days'`)",
      );
      expect(warnings[0].message).toContain("as of its last build");
      expect(warnings[0].message).toContain("rebuilt on every run");
      expect(warnings[0].message).toContain("own extend block");
      expect(warnings[1].message).toContain('view "last7" of source "orders"');
      expect(warnings[2].message).toContain('query "daily"');
   });
});

describe("ducklake-data-inlining-on", () => {
   const plan = {
      graphs: [],
      sources: {
         "items@file:///m.malloy": {
            name: "items",
            modelPath: "m.malloy",
            connectionName: "managed_db",
         },
         "users@file:///m.malloy": {
            name: "users",
            modelPath: "m.malloy",
            connectionName: "warehouse",
         },
      },
   } as unknown as BuildPlan;

   it("warns for each source stored where the catalog records inlining on, naming the limit", () => {
      const limits: Record<string, number> = { managed_db: 5 };
      const found = dataInliningWarnings(plan, (name) => limits[name]);
      expect(found.map((w) => [w.subject, w.code, w.severity])).toEqual([
         ["items", "ducklake-data-inlining-on", "warn"],
      ]);
      expect(found[0].message).toContain(
         "connection `managed_db`, whose DuckLake catalog records data_inlining_row_limit 5",
      );
   });

   it("warns nothing where no catalog was found recording a limit above 0", () => {
      expect(dataInliningWarnings(plan, () => undefined)).toEqual([]);
      expect(dataInliningWarnings(null, () => 10)).toEqual([]);
   });
});

describe("the incremental checks a package warns of", () => {
   const notUnique = { check: "merge_key", outcome: "not_unique" } as const;
   const failed = (check: "merge_key" | "delta_types") =>
      ({ check, outcome: "failed", errorCode: "E1" }) as const;

   it("takes a repeated key from the bound manifest, never from this server's memory", () => {
      // Bound by any replica: warned of, whatever this server ran.
      expect(incrementalCheckStates(new Map(), new Map([["a", {}]]))).toEqual(
         new Map([["a", { merge_key: notUnique }]]),
      );
      // Only in memory (a run whose manifest is not bound here): left to
      // the manifest, which clears it once a later check passes.
      expect(
         incrementalCheckStates(
            new Map([["a", { merge_key: notUnique }]]),
            new Map(),
         ),
      ).toEqual(new Map());
   });

   it("keeps a check that could not run from memory, a bound repeat standing over a merge-key one", () => {
      expect(
         incrementalCheckStates(
            new Map([
               ["a", { merge_key: failed("merge_key") }],
               ["b", { delta_types: failed("delta_types") }],
            ]),
            new Map([["b", {}]]),
         ),
      ).toEqual(
         new Map([
            ["a", { merge_key: failed("merge_key") }],
            ["b", { delta_types: failed("delta_types"), merge_key: notUnique }],
         ]),
      );
      expect(
         incrementalCheckStates(
            new Map([["a", { merge_key: failed("merge_key") }]]),
            new Map([["a", {}]]),
         ),
      ).toEqual(new Map([["a", { merge_key: notUnique }]]));
   });
});
