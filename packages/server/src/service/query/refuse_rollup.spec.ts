// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A refused `#(rollup)` whose freshness.fallback is `refuse` holds the queries
// that it would have answered, where its source is live: 409 SOURCE_REFUSED, and no
// other query of that source. One over a stored source leaves its queries to that
// source, whose own fallback decides (docs/freshness.md, 2.1).
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { SourceRefusedError } from "../../errors";
import {
   makeVersion,
   type ServedVersion,
   servedVersion,
} from "../../test_helpers/saved_version";
import { unrecordedAudit } from "../governance/access_record";

const HEAD = `##! experimental.givens
given: role :: string
source: raw is duckdb.table("raw")
`;
const REFUSE = "freshness.window=1h freshness.fallback=refuse";
const LIVE = "freshness.window=1h freshness.fallback=live";

/** `o`, live, with a rollup of `total` that no plan makes a table for. */
const NEVER_BUILT = {
   "whose table was planned, and reads a given": {
      reason: "reads_given",
      text: (keys: string) => `source: o is raw extend {
   measure: n is count()
   dimension: mine is category = $role
   #(rollup) grain=[mine] ${keys}
   measure: total is amount.sum()
}`,
   },
   "refused before it had a table, for the current time": {
      reason: "current_time",
      text: (keys: string) => `source: o is raw extend {
   where: seen > now - 10 years
   measure: n is count()
   #(rollup) grain=[category] ${keys}
   measure: total is amount.sum()
}`,
   },
} as const;

let root: string;
let duckdb: DuckDBConnection;

beforeEach(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "refuse-rollup-"));
   duckdb = new DuckDBConnection("duckdb", path.join(root, "data.duckdb"));
   await duckdb.runSQL(
      "CREATE TABLE raw AS SELECT *, now()::TIMESTAMP AS seen FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) t(id, category, amount)",
   );
});

afterEach(async () => {
   await duckdb.close();
   fs.rmSync(root, { recursive: true, force: true });
});

let made = 0;

async function version(
   texts: Record<string, string>,
   packageFallback?: "refuse",
) {
   const at = path.join(root, `v${++made}`);
   const one = await makeVersion(
      { folder: path.join(at, "files"), directory: path.join(at, "saves") },
      texts,
      duckdb,
      packageFallback
         ? { freshness: { window: "1h", fallback: packageFallback } }
         : null,
   );
   expect(one.version.files.map(({ state }) => state)).toEqual(
      Object.keys(texts).map(() => "saved"),
   );
   const records = Object.values(
      one.storedTables.plan.plan?.refusedSources ?? {},
   );
   return {
      made: one,
      reasons: records.map(({ reason }) => reason as string),
      messages: records.map(({ message }) => message),
   };
}

const HOW = [undefined, "compiling"] as const;

async function answer(
   served: ServedVersion,
   query: string,
   how?: "compiling",
): Promise<string> {
   const model = await served.model("m.malloy", how);
   try {
      const { compactResult, servedFrom } = await model.runQuery(
         unrecordedAudit(),
         { query, givens: { role: "a" } },
      );
      const rows = JSON.stringify(compactResult, (_key, v) =>
         typeof v === "bigint" ? Number(v) : v,
      );
      return `${servedFrom ?? "live"} ${rows}`;
   } catch (error) {
      if (!(error instanceof SourceRefusedError)) throw error;
      return `409 ${error.sourceName} ${error.finding.code}${error.neverBuilt ? " for good" : ""}`;
   }
}

const HELD = "409 o load-table-unbuilt for good";

describe("a refused rollup over a live source", () => {
   for (const [kind, { reason, text }] of Object.entries(NEVER_BUILT)) {
      it(`declared refuse, ${kind}: holds the queries that it would have answered, and no other`, async () => {
         const { made, reasons, messages } = await version({
            "m.malloy": `${HEAD}${text(REFUSE)}
source: longer is o extend { dimension: twice is amount * 2 }
source: other is raw extend { measure: total is amount.sum() }
source: joining is raw extend { join_one: o on id = o.id; join_one: other on id = other.id }
`,
         });
         expect(reasons).toEqual([reason]);
         expect(messages[0]).not.toMatch(/(answered|served) live[:.,]/);
         const served = await servedVersion(made, {});
         for (const how of HOW) {
            for (const query of [
               "run: o -> { aggregate: total }",
               // The cover test of a rollup with a table in the plan is for its own source.
               ...(reason === "current_time"
                  ? ["run: longer -> { aggregate: total }"]
                  : []),
            ]) {
               expect(await answer(served, query, how)).toStartWith("409 ");
            }
            expect(
               await answer(served, "run: o -> { aggregate: total }", how),
            ).toBe(HELD);
            for (const query of [
               "run: o -> { aggregate: n }",
               "run: o -> { select: id; limit: 1; order_by: id }",
               "run: other -> { aggregate: total }",
               "run: joining -> { aggregate: s is other.total }",
            ]) {
               expect(
                  `${query}: ${await answer(served, query, how)}`,
               ).toStartWith(`${query}: live `);
            }
         }
      });

      it(`declared live, ${kind}: holds nothing`, async () => {
         for (const keys of [LIVE, ""]) {
            const { made } = await version({
               "m.malloy": `${HEAD}${text(keys)}\n`,
            });
            const served = await servedVersion(made, {});
            for (const how of HOW) {
               expect(
                  await answer(served, "run: o -> { aggregate: total }", how),
               ).toStartWith("live ");
            }
         }
      });

      it(`with no freshness of its own, ${kind}: takes the package's fallback`, async () => {
         const { made } = await version(
            { "m.malloy": `${HEAD}${text("")}\n` },
            "refuse",
         );
         const served = await servedVersion(made, {});
         for (const how of HOW) {
            expect(
               await answer(served, "run: o -> { aggregate: total }", how),
            ).toBe(HELD);
         }
      });
   }

   it("refused before it had a table: holds a query that aggregates its measure through a join, a view, another measure or a nest", async () => {
      const text =
         NEVER_BUILT[
            "refused before it had a table, for the current time"
         ].text(REFUSE);
      const { made } = await version({
         "m.malloy": `${HEAD}${text}
source: more is o extend { measure: half is total / 2; view: v is { aggregate: total } }
source: joining is raw extend { join_one: o on id = o.id }
`,
      });
      const served = await servedVersion(made, {});
      for (const how of HOW) {
         for (const query of [
            "run: joining -> { aggregate: s is o.total }",
            "run: more -> v",
            "run: more -> { aggregate: half }",
            "run: o -> { group_by: category; nest: by_id is { group_by: id; aggregate: total } }",
         ]) {
            expect(await answer(served, query, how)).toStartWith("409 ");
         }
      }
   });
});

describe("a refused rollup over a stored source", () => {
   const text = (fallback: string) => `${HEAD}
#(materialize) ${fallback}
source: o is raw extend {
   primary_key: id
   measure: n is count()
   dimension: mine is category = $role
   #(rollup) grain=[mine]
   measure: total is amount.sum()
}
`;
   const QUERY = "run: o -> { aggregate: total }";
   const good = (fallback: "refuse" | "live") => ({
      entries: {
         o: { dataAsOf: new Date().toISOString(), freshnessFallback: fallback },
      },
   });
   const TABLE = {
      o: "SELECT id, category, amount + 100 AS amount, seen FROM raw",
   };

   it("leaves its queries to that source: its table, else what its fallback says, whatever the package's is", async () => {
      for (const packageFallback of [undefined, "refuse"] as const) {
         for (const [keys, fallback, absent] of [
            [REFUSE, "refuse", "409 o load-table-unbuilt"],
            [LIVE, "live", 'live [{"total":7}]'],
         ] as const) {
            const { made, reasons } = await version(
               { "m.malloy": text(keys) },
               packageFallback,
            );
            expect(reasons).toEqual(["upstream_table_unusable"]);
            const built = await servedVersion(made, TABLE, good(fallback));
            const unbuilt = await servedVersion(made, {});
            for (const how of HOW) {
               expect(await answer(built, QUERY, how)).toBe(
                  'database [{"total":307}]',
               );
               expect(await answer(unbuilt, QUERY, how)).toBe(absent);
            }
         }
      }
   });
});
