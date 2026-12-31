// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A declaration refused for a gate is named by the gate's kind
 * (`domain/gate_refusal.ts`), and its warning's words name the same kind: a
 * refusal whose `reason` is `access_filter` never calls the gate an
 * `#(authorize)` one, and one whose reason is `authorize` never calls it an
 * `#(access_filter)` one. Each mechanism that refuses for a gate is driven
 * through `Package.create`: a `#(materialize)` source joining a gated source, a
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
} from "../../package/load/package_load_pool";
import { installSettings } from "../../../test_helpers/settings_env";
import { writeTempPackage } from "../../../test_helpers/temp_package";
import { packageFromFolder } from "../../../test_helpers/package_from_folder";
import type { Package } from "../../package/package";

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

#(materialize) name="via_join"
source: via_join is trips -> { group_by: s.region; aggregate: c is count() }

#(materialize) name="via_lock"
source: via_lock is locked_trips -> { group_by: l.region; aggregate: c is count() }

source: gated_viewed is gated_stations extend {
  #(materialize)
  view: top is { group_by: category; aggregate: n is count(); limit: 1 }
}

#(materialize)
query: by_category is gated_stations -> { group_by: category }

#(materialize)
query: by_lock is locked_stations -> { group_by: category }

source: inherits is gated_stations extend {
  #(rollup) grain=["category"]
  measure: n is count()
}

source: locked_viewed is locked_stations extend {
  #(materialize)
  view: top is { group_by: category; aggregate: n is count(); limit: 1 }
}

#(authorize) $ROLE = 'analyst'
source: lock_joins_lock is ${ROWS} extend {
  primary_key: id
  join_one: l is locked_stations with id
  #(rollup) grain=["category"]
  measure: m is count()
}

#(authorize) $ROLE = 'analyst'
source: both_gated is gated_stations extend {}

#(materialize)
query: by_both is both_gated -> { group_by: category }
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
      pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "pkg",
         packagePath: tempDir,
         connections: config,
      });
   });

   afterAll(async () => {
      restore();
      await duckdb.close();
      await __setPackageLoadPoolForTests(null);
      fs.rmSync(tempDir, { recursive: true, force: true });
   });

   /** Every gate refusal's warning, by subject, none overwritten. */
   function allGateWarnings(): Map<
      string,
      { reason: string; message: string }[]
   > {
      const out = new Map<string, { reason: string; message: string }[]>();
      for (const w of pkg.getPackageMetadata().warnings ?? []) {
         if (w.reason !== "access_filter" && w.reason !== "authorize") continue;
         const subject = w.subject ?? "";
         out.set(subject, [
            ...(out.get(subject) ?? []),
            { reason: w.reason, message: w.message ?? "" },
         ]);
      }
      return out;
   }

   /** The one gate refusal's warning for each subject. */
   function gateWarnings(): Map<string, { reason: string; message: string }> {
      const out = new Map<string, { reason: string; message: string }>();
      for (const [subject, ws] of allGateWarnings()) {
         expect({ subject, count: ws.length }).toEqual({ subject, count: 1 });
         out.set(subject, ws[0]);
      }
      return out;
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
         "it reaches an #(access_filter) gate",
      );
      expect(warnings.get("by_lock")).toMatchObject({ reason: "authorize" });
      expect(warnings.get("by_lock")?.message).toContain(
         "it reaches an #(authorize) gate",
      );
   });

   it("words a persisted view over an #(authorize) lock as an #(authorize) gate", () => {
      const w = gateWarnings().get("locked_viewed -> top");
      expect(w?.reason).toBe("authorize");
      expect(w?.message).toContain(
         "its source carries an #(authorize) gate, which a view with limit: cannot keep",
      );
   });

   it("words a rollup over a source joining an #(authorize) lock as an #(authorize) gate", () => {
      const [w] = [...allGateWarnings()]
         .filter(([subject]) => subject.includes("lock_joins_lock"))
         .flatMap(([, ws]) => ws);
      expect(w?.reason).toBe("authorize");
      expect(w?.message).toContain(
         "a source it joins has an `#(authorize)` gate, which a rollup cannot re-apply to its rows",
      );
   });

   it("names both kinds where a source carries both", () => {
      const w = gateWarnings().get("by_both");
      expect(w?.reason).toBe("access_filter");
      expect(w?.message).toContain(
         "it reaches an #(access_filter) and an #(authorize) gate",
      );
   });

   it("never names a kind the source does not carry, on any mechanism", () => {
      const warnings = allGateWarnings();
      // Every mechanism above refuses for a gate.
      expect(warnings.size).toBeGreaterThanOrEqual(8);
      for (const [subject, ws] of warnings) {
         if (subject === "by_both") continue;
         for (const w of ws) {
            const other =
               KIND[
                  w.reason === "access_filter" ? "authorize" : "access_filter"
               ];
            expect({ subject, names: w.message.includes(other) }).toEqual({
               subject,
               names: false,
            });
         }
      }
   });
});
