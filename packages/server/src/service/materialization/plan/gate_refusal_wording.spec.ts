// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A declaration refused for a gate is named by the gate's kind
 * (`domain/gate_refusal.ts`), and its warning's words name the same kind: a
 * refusal whose `reason` is `access_filter` never calls the gate an
 * `#(authorize)` one, and one whose reason is `authorize` never calls it an
 * `#(access_filter)` one. Each mechanism that refuses for a gate is driven
 * through `Package.create`: a `#@ persist` source joining a gated source, a
 * persisted view and a persisted query over one, and a rollup over a base
 * that inherits its gate.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../../../package_load/package_load_pool";
import { installSettings } from "../../../test_helpers/settings_env";
import { writeTempPackage } from "../../../test_helpers/temp_package";
import { Package } from "../../package";

const ROWS = `duckdb.sql("select * from (values (1,'east','A',10.0),(2,'west','B',20.0)) as t(id, region, category, amount)")`;

const MODEL = `##! experimental.givens
given: REGION :: string
given: ROLE :: string

#(access_filter) region = $REGION
source: gated_stations is ${ROWS} extend {
  primary_key: id
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}

#(authorize) $ROLE = 'analyst'
source: locked_stations is ${ROWS} extend {
  primary_key: id
}

source: trips is duckdb.sql("select 1 as trip_id, 1 as station") extend {
  join_one: s is gated_stations with station
}

source: locked_trips is duckdb.sql("select 1 as trip_id, 1 as station") extend {
  join_one: l is locked_stations with station
}

#@ persist name="via_join"
source: via_join is trips -> { group_by: s.region; aggregate: c is count() }

#@ persist name="via_lock"
source: via_lock is locked_trips -> { group_by: l.region; aggregate: c is count() }

source: gated_viewed is gated_stations extend {
  #@ persist
  view: top is { group_by: category; aggregate: n is count(); limit: 1 }
}

#@ persist
query: by_category is gated_stations -> { group_by: category }

#@ persist
query: by_lock is locked_stations -> { group_by: category }

source: inherits is gated_stations extend {
  #(rollup) grain=["category"]
  measure: n is count()
}
`;

/** The gate each refusal reason names. */
const KIND = {
   access_filter: "#(access_filter)",
   authorize: "#(authorize)",
} as const;

describe("a gate refusal's words name the gate kind its reason carries", () => {
   let tempDir: string;
   let pool: PackageLoadPool;
   let duckdb: DuckDBConnection;
   let restore: () => void;
   let pkg: Package;

   beforeAll(async () => {
      pool = new PackageLoadPool(1);
      await __setPackageLoadPoolForTests(pool);
      restore = installSettings({ env: {} }).restore;
      tempDir = writeTempPackage(
         {},
         {
            prefix: "publisher-gate-refusal-wording-",
            manifest: { name: "pkg", description: "gate refusal wording" },
         },
      ).dir;
      fs.writeFileSync(path.join(tempDir, "m.malloy"), MODEL);
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      pkg = await Package.create("env", "pkg", tempDir, config);
   });

   afterAll(async () => {
      restore();
      await duckdb.close();
      await __setPackageLoadPoolForTests(null);
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   /** Each gate refusal's warning, by subject. */
   function gateWarnings(): Map<string, { reason: string; message: string }> {
      return new Map(
         (pkg.getPackageMetadata().warnings ?? []).flatMap((w) =>
            w.reason === "access_filter" || w.reason === "authorize"
               ? [
                    [
                       w.subject ?? "",
                       { reason: w.reason, message: w.message ?? "" },
                    ] as const,
                 ]
               : [],
         ),
      );
   }

   it("words a persisted source joining an #(access_filter)-gated source as protected by an #(access_filter) gate", () => {
      const w = gateWarnings().get("via_join");
      expect(w?.reason).toBe("access_filter");
      expect(w?.message).toContain(
         "it is protected by an #(access_filter) gate (its own, a joined source's",
      );
   });

   it("words a persisted source joining an #(authorize)-locked source as protected by an #(authorize) gate", () => {
      const w = gateWarnings().get("via_lock");
      expect(w?.reason).toBe("authorize");
      expect(w?.message).toContain("it is protected by an #(authorize) gate");
   });

   it("words a persisted query over each kind by that kind", () => {
      const warnings = gateWarnings();
      expect(warnings.get("by_category")).toMatchObject({
         reason: "access_filter",
      });
      expect(warnings.get("by_category")?.message).toContain(
         "it reaches a row-level gate (#(access_filter))",
      );
      expect(warnings.get("by_lock")).toMatchObject({ reason: "authorize" });
      expect(warnings.get("by_lock")?.message).toContain(
         "it reaches a row-level gate (#(authorize))",
      );
   });

   it("never names the other kind, on any mechanism", () => {
      const warnings = gateWarnings();
      // Every mechanism above refuses for a gate.
      expect(warnings.size).toBeGreaterThanOrEqual(5);
      for (const [subject, w] of warnings) {
         const other =
            KIND[w.reason === "access_filter" ? "authorize" : "access_filter"];
         expect({ subject, names: w.message.includes(other) }).toEqual({
            subject,
            names: false,
         });
      }
   });
});
