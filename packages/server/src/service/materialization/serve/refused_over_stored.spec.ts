// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table that is never built, because the table it would be built from does not
 * hold what it reads (`upstream_table_unusable`), while that other table is good. Declared
 * `refuse`, its own queries answer 409, but for those on an extension which the good table
 * can answer. A rollup leaves its queries to the stored source, and a query that this
 * source's good table cannot answer is answered live.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { SourceRefusedError } from "../../../errors";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../../test_helpers/saved_version";
import { unrecordedAudit } from "../../governance/access_record";

const AGAIN = "extend { except: a } extend { dimension: a is 100 }";

/** `s` is stored and good. The others are built over it, and their plan refuses each. */
const model = (fallback: string, base: string) => {
   const KEYS = `freshness.window=1h freshness.fallback=${fallback}`;
   return `##! experimental { persistence }
source: d is duckdb.table("d") extend { primary_key: k }
#(materialize) inline=["d"] freshness.window=1h freshness.fallback=${base}
source: s is duckdb.sql("SELECT * FROM f") extend {
  primary_key: id
  join_one: d with k
  dimension: own is d.v, a is q, b is a + 1
}
#(materialize) ${KEYS}
source: sum_source is s -> { group_by: o; aggregate: z is own.sum() }
source: sum_view is s extend {
  #(materialize) ${KEYS}
  view: v is { group_by: o; aggregate: z is own.sum() }
}
#(materialize) ${KEYS}
query: sum_query is s -> { group_by: o; aggregate: z is own.sum() }
source: sum_rollup is s extend {
  #(rollup) grain=[o] ${KEYS}
  measure: z is own.sum()
}
#(materialize) ${KEYS}
source: over_sum is sum_source -> { aggregate: y is sum(z) }
#(materialize) ${KEYS}
source: again_source is s ${AGAIN} -> { group_by: b }
#(materialize) ${KEYS}
source: again_wide is s ${AGAIN}
source: again_view is s ${AGAIN} extend {
  #(materialize) ${KEYS}
  view: v is { group_by: b }
}
#(materialize) ${KEYS}
query: again_query is s ${AGAIN} -> { group_by: b }
source: again_rollup is s ${AGAIN} extend {
  #(rollup) grain=[b] ${KEYS}
  measure: n is count()
}
#(materialize) ${KEYS}
source: over_again is again_source -> { aggregate: y is count() }
`;
};

const HELD: Record<string, string> = {
   "a source that sums": "sum_source -> { select: * }",
   "a view that sums": "sum_view -> v",
   "a query that sums": "sum_query",
   "a source over the one that sums": "over_sum -> { select: * }",
   "a source over a name declared again": "again_source -> { select: * }",
   "an extension over a name declared again": "again_wide -> { group_by: b }",
   "a view over a name declared again": "again_view -> v",
   "a query over a name declared again": "again_query",
   "a source over that source": "over_again -> { select: * }",
};
const LIVE: Record<string, string> = {
   "a rollup that sums": "sum_rollup -> { group_by: o; aggregate: z }",
   "a rollup over a name declared again":
      "again_rollup -> { group_by: b; aggregate: n }",
   "a sum that no table is declared for": "s -> { aggregate: z is own.sum() }",
   "a field over a name that the query declares again": `s ${AGAIN} -> { group_by: b }`,
};

describe("a table refused over a good one", () => {
   let root: string;
   let database: DuckDBConnection;
   const served: Record<string, ServedVersion> = {};

   beforeAll(async () => {
      root = fs.mkdtempSync(path.join(os.tmpdir(), "refused-over-stored-"));
      database = new DuckDBConnection("duckdb", path.join(root, "d.duckdb"));
      await database.runSQL(
         "CREATE TABLE f AS SELECT * FROM (VALUES (1, 1, 0, 5), (2, 1, 0, 6), (3, 2, 1, 7)) t(id, k, o, q)",
      );
      await database.runSQL(
         "CREATE TABLE d AS SELECT * FROM (VALUES (1, 10), (2, 11)) t(k, v)",
      );
      for (const [name, fallback, base] of [
         ["refuse", "refuse", "live"],
         ["live", "live", "live"],
         ["both refuse", "refuse", "refuse"],
      ]) {
         const at = path.join(root, name);
         const made = await makeVersion(
            {
               folder: path.join(at, "files"),
               directory: path.join(at, "saves"),
            },
            { "m.malloy": model(fallback, base) },
            database,
         );
         const plan = made.storedTables.plan.plan!;
         expect(Object.values(plan.sources).map((s) => s.name)).toEqual(["s"]);
         const refused = Object.values(plan.refusedSources ?? {});
         expect(refused).toHaveLength(11);
         expect(new Set(refused.map((r) => r.reason as string))).toEqual(
            new Set(["upstream_table_unusable", "unreadable_measure"]),
         );
         served[name] = await servedVersion(
            made,
            {
               s: "SELECT f.*, v AS own, q AS a, q + 1 AS b, d.k AS d__k, d.v AS d__v FROM f LEFT JOIN d USING (k)",
            },
            {
               entries: {
                  s: {
                     dataAsOf: new Date().toISOString(),
                     freshnessFallback: base as "refuse" | "live",
                  },
               },
            },
         );
      }
   }, 60_000);

   afterAll(async () => {
      await database?.close();
      fs.rmSync(root, { recursive: true, force: true });
   });

   async function answer(fallback: string, query: string) {
      const file = await served[fallback].model("m.malloy");
      try {
         const { servedFrom } = await file.runQuery(unrecordedAudit(), {
            query: `run: ${query}`,
         });
         return servedFrom ?? "live";
      } catch (error) {
         if (!(error instanceof SourceRefusedError)) throw error;
         return `409 ${error.finding.code}`;
      }
   }

   for (const [what, query] of Object.entries(HELD))
      it(`${what} answers 409 under refuse, and live under live`, async () => {
         expect(await answer("refuse", query)).toBe("409 load-table-unbuilt");
         expect(await answer("live", query)).toBe("live");
      });

   for (const [what, query] of Object.entries(LIVE))
      it(`${what} is answered live under both, also where the stored source says refuse`, async () => {
         expect(await answer("refuse", query)).toBe("live");
         expect(await answer("live", query)).toBe("live");
         expect(await answer("both refuse", query)).toBe("live");
      });

   it("the good table still answers what it can, also on a refused extension of its source", async () => {
      expect(await answer("refuse", "s -> { group_by: b }")).toBe("database");
      expect(await answer("refuse", "again_wide -> { group_by: o }")).toBe(
         "database",
      );
   });
});
