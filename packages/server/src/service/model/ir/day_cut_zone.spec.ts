import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { dayCutZone } from "./compiled_model";

/**
 * The zones Malloy runs a query's stages in, read off the SQL it writes.
 * {@link dayCutZone} derives them from the compiled source, so a Malloy
 * upgrade that changes one must fail here.
 */

const connection = new DuckDBConnection("duckdb");
const runtime = new SingleConnectionRuntime({ connection });
afterAll(() => connection.close());

const TOKYO = "timezone: 'Asia/Tokyo'";
const PARIS = "timezone: 'Europe/Paris'";
const NEW_YORK = "timezone: 'America/New_York'";

const BASES = {
   unset: "source: base is raw",
   tokyo: `source: base is raw extend { ${TOKYO} }`,
   inherited: `source: given_tokyo is raw extend { ${TOKYO} }
source: base is given_tokyo extend { dimension: k is 1 }`,
   query: `source: base is raw -> { ${TOKYO} select: * }`,
};

/** The model that cuts a week in `view` over a base. */
const modelOf = (base: keyof typeof BASES, view: string) =>
   `source: raw is duckdb.sql("SELECT 1 AS id, TIMESTAMP '2025-01-01 00:00:00' AS ts")
${BASES[base]}
source: read is base -> ${view}`;

/** The one zone the generated SQL cuts the week in. */
async function weekZone(model: string): Promise<string> {
   const sql = await runtime
      .loadModel(model)
      .loadQuery("run: read -> { select: * }")
      .getSQL();
   const cuts = sql.split("\n").filter((l) => l.includes("DATE_TRUNC('week'"));
   expect(cuts).toHaveLength(1);
   const zones = [...cuts[0].matchAll(/AT TIME ZONE '([^']+)'/g)]
      .map((m) => m[1])
      .filter((z) => z !== "UTC");
   return zones[0] ?? "UTC";
}

const WEEK = "wk is ts.week";

// [what runs, the view, its week's zone over a base with no zone, and over
// one in Tokyo]
const CASES: [string, string, string, string][] = [
   [
      "a nest with no zone, in its source's",
      `{ ${PARIS} group_by: id; nest: n is { group_by: ${WEEK} } }`,
      "Europe/Paris",
      "Asia/Tokyo",
   ],
   [
      "a nest in a nest with no zone, in its source's",
      `{ ${PARIS} group_by: id; nest: n is { group_by: i is id; nest: m is { group_by: ${WEEK} } } }`,
      "Europe/Paris",
      "Asia/Tokyo",
   ],
   [
      "a nest in a nest that sets one, in its source's",
      `{ ${PARIS} group_by: id; nest: n is { ${NEW_YORK} group_by: i is id; nest: m is { group_by: ${WEEK} } } }`,
      "America/New_York",
      "Asia/Tokyo",
   ],
   [
      "a nest in a later stage, in the zone of the stage before",
      `{ ${NEW_YORK} group_by: id, ts } -> { ${PARIS} group_by: id; nest: n is { group_by: ${WEEK} } }`,
      "America/New_York",
      "America/New_York",
   ],
   [
      "a nest in a later stage, the stage before with no zone",
      `{ group_by: id, ts } -> { ${PARIS} group_by: id; nest: n is { group_by: ${WEEK} } }`,
      "Europe/Paris",
      "Asia/Tokyo",
   ],
   [
      "a nest's own later stage, in UTC",
      `{ ${PARIS} group_by: id; nest: n is { ${NEW_YORK} group_by: ts } -> { group_by: ${WEEK} } }`,
      "UTC",
      "UTC",
   ],
   [
      "a later stage with no zone, in that of the stage before",
      `{ ${PARIS} group_by: id, ts } -> { group_by: id, ${WEEK} }`,
      "Europe/Paris",
      "Europe/Paris",
   ],
   [
      "a third stage with no zone, in that of the second",
      `{ ${PARIS} group_by: id, ts } -> { ${NEW_YORK} group_by: id, ts } -> { group_by: id, ${WEEK} }`,
      "America/New_York",
      "America/New_York",
   ],
   [
      "a later stage, neither with a zone",
      `{ group_by: id, ts } -> { group_by: id, ${WEEK} }`,
      "UTC",
      "Asia/Tokyo",
   ],
];

describe("the zone Malloy runs a stage in, and dayCutZone's", () => {
   for (const [name, view, unset, tokyo] of CASES) {
      const expected = { unset, tokyo, inherited: tokyo, query: unset };
      for (const base of Object.keys(BASES) as (keyof typeof BASES)[]) {
         it(`${name}: over a base ${base}`, async () => {
            const model = modelOf(base, view);
            expect(await weekZone(model)).toBe(expected[base]);
            const { _modelDef } = await runtime.loadModel(model).getModel();
            const found = dayCutZone(_modelDef.contents["read"]);
            // One zone is the SQL's; none leaves the read to live.
            if (found !== undefined) {
               expect(found.zone ?? "UTC").toBe(expected[base]);
            }
         });
      }
   }

   it("one zone in the source, the stages and the nests is that zone", async () => {
      const view = `{ ${TOKYO} group_by: id, cut_day is ts.day; nest: n is { group_by: ${WEEK} } } -> { group_by: id, cut_day }`;
      const { _modelDef } = await runtime
         .loadModel(modelOf("tokyo", view))
         .getModel();
      expect(dayCutZone(_modelDef.contents["read"])).toEqual({
         zone: "Asia/Tokyo",
      });
   });

   it("a nest whose stages cannot be read has no zone", () => {
      const def = (nest: object) => ({
         query: {
            structRef: { queryTimezone: "Asia/Tokyo" },
            pipeline: [{ queryFields: [{ type: "turtle", ...nest }] }],
         },
      });
      expect(dayCutZone(def({ pipeline: [{ queryFields: [] }] }))).toEqual({
         zone: "Asia/Tokyo",
      });
      expect(dayCutZone(def({}))).toBeUndefined();
      expect(dayCutZone(def({ pipeline: [] }))).toBeUndefined();
   });
});
