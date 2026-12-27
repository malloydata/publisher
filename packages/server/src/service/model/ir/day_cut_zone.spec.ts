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
      "a stage with an extend: block and no zone, in UTC",
      `{ extend: { dimension: one is 1 } group_by: id, ${WEEK} }`,
      "UTC",
      "UTC",
   ],
   [
      "a later stage with an extend: block and no zone, in UTC",
      `{ ${PARIS} group_by: id, ts } -> { extend: { dimension: one is 1 } group_by: id, ${WEEK} }`,
      "UTC",
      "UTC",
   ],
   [
      "a nest with an extend: block, as one without",
      `{ ${PARIS} group_by: id; nest: n is { extend: { dimension: one is 1 } group_by: ${WEEK} } }`,
      "Europe/Paris",
      "Asia/Tokyo",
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

/**
 * Random models in which every stage and every nest cuts a week, so that the
 * SQL shows the zone of each. Set STAGE_ZONE_MODELS and STAGE_ZONE_SEED to
 * run more of them, as on a Malloy upgrade.
 */
function modelGenerator(seed: number) {
   let state = seed;
   const random = () => {
      state = (state + 0x6d2b79f5) | 0;
      let t = Math.imul(state ^ (state >>> 15), 1 | state);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
   };
   const pick = <T>(from: readonly T[]): T =>
      from[Math.floor(random() * from.length)]!;
   const POOLS = [
      [""],
      ["", "UTC"],
      ["Asia/Tokyo"],
      ["Asia/Tokyo", "Asia/Tokyo", "Asia/Tokyo", "Asia/Tokyo", "Europe/Paris"],
      ["Asia/Tokyo", "", "", ""],
      ["Asia/Tokyo", "Asia/Tokyo", "Asia/Tokyo", ""],
      ["", "", "", "UTC"],
      ["Asia/Tokyo", "", "Europe/Paris"],
      ["Asia/Tokyo", "", "Europe/Paris", "UTC", "America/New_York"],
   ];

   return () => {
      const pool = pick(POOLS);
      let names = 0;
      const tz = () => {
         const zone = pick(pool);
         return zone ? `timezone: '${zone}' ` : "";
      };
      /** An `extend:` block, or none, and the week a join in it offers. */
      const block = (top: boolean): { text: string; week?: string } => {
         if (random() < 0.7) return { text: "" };
         const name = `x${names++}`;
         if (!top || random() < 0.5) {
            return { text: `extend: { dimension: ${name} is 1 } ` };
         }
         const joined = pick(["raw", "beside"]);
         return {
            text: `extend: { join_one: ${name} is ${joined} on id = ${name}.id } `,
            ...(joined === "beside" ? { week: `${name}.beside_week` } : {}),
         };
      };
      /** A pipeline over `ts`, and the paths of the weeks it outputs. */
      const pipeline = (
         top: boolean,
         depth: number,
         given: string[] = [],
      ): { text: string; weeks: string[] } => {
         let weeks = given;
         const stages = Array.from({ length: pick([1, 1, 2, 3]) }, () => {
            const week = `w${names++}`;
            const fields = [`${week} is ts.week`, "ts"];
            if (top) fields.push("id");
            const out = [week];
            const extend = block(top);
            if (extend.week) {
               const offered = `w${names++}`;
               fields.push(`${offered} is ${extend.week}`);
               out.push(offered);
            }
            if (weeks.length > 0 && random() < 0.6) {
               const lifted = `w${names++}`;
               fields.push(`${lifted} is ${pick(weeks)}`);
               out.push(lifted);
            }
            let nest = "";
            if (depth > 0 && random() < 0.5) {
               const inner = pipeline(false, depth - 1);
               const name = `n${names++}`;
               nest = ` nest: ${name} is ${inner.text}`;
               out.push(...inner.weeks.map((w) => `${name}.${w}`));
            }
            weeks = out;
            return `{ ${tz()}${extend.text}group_by: ${fields.join(", ")}${nest} }`;
         });
         return { text: stages.join(" -> "), weeks };
      };

      const lines = [
         "##! experimental { sql_functions }",
         `source: raw is duckdb.sql("SELECT 1 AS id, TIMESTAMP '2025-01-01 00:00:00' AS ts")`,
         `source: beside_base is raw extend { ${tz()}}`,
         `source: beside is beside_base -> { ${tz()}group_by: id, beside_week is ts.week }`,
      ];
      const model = (read: string, shape: string) => ({
         model: [...lines, `source: read is ${read}`].join("\n"),
         // No zone, or 'UTC' in places, is one zone too.
         oneZone: pool.length === 1 || pool.every((z) => !z || z === "UTC"),
         shape,
      });
      const shape = pick([
         "set",
         "inherited",
         "sql",
         "query",
         "over",
         "chain",
         "named query",
         "join",
         "inline join",
         "view",
         "nested view",
         "refined view",
      ]);
      if (shape === "sql") {
         lines.push(
            `source: base is duckdb.sql("""SELECT * FROM (%{ raw -> { ${tz()}select: * } }) AS q""") extend { ${tz()}}`,
         );
      } else if (shape === "inherited") {
         lines.push(
            `source: given is raw extend { ${tz()}}`,
            `source: passed is given extend { ${tz()}dimension: two is 2 }`,
            "source: base is passed extend { dimension: three is 3 }",
         );
      } else {
         lines.push(`source: base is raw extend { ${tz()}}`);
      }
      if (shape.endsWith("view")) {
         const view = pipeline(shape !== "nested view", 1).text;
         lines.push(
            `source: viewed is base extend { ${tz()}view: v is ${view} }`,
         );
         const more = `${tz()}${block(true).text}group_by:`;
         if (shape === "view") return model("viewed -> v", shape);
         return shape === "nested view"
            ? model(`viewed -> { ${more} id, own is ts.week nest: v }`, shape)
            : model(`viewed -> v + { ${more} own is ts.week }`, shape);
      }
      let from = "base";
      let weeks: string[] = [];
      if (!["set", "inherited", "sql"].includes(shape)) {
         const under = pipeline(true, 2);
         weeks = under.weeks;
         if (shape === "inline join") {
            lines.push(
               `source: joins is raw extend { ${tz()}join_one: under is base -> ${under.text} on id = under.id }`,
            );
         } else if (shape === "named query") {
            lines.push(
               `query: named is base -> ${under.text}`,
               `source: under is named extend { ${tz()}}`,
            );
         } else {
            const own = shape === "query" ? "" : tz();
            lines.push(
               `source: under is base -> ${under.text} extend { ${own}dimension: lifted is ${pick(weeks)} }`,
            );
            weeks = [...weeks, "lifted"];
         }
         from = "under";
      }
      if (shape === "chain") {
         const next = pipeline(true, 1, weeks);
         lines.push(`source: over is under -> ${next.text} extend { ${tz()}}`);
         weeks = next.weeks;
         from = "over";
      }
      if (shape === "join") {
         lines.push(
            `source: joins is raw extend { ${tz()}join_one: under on id = under.id }`,
         );
      }
      if (shape.endsWith("join")) {
         weeks = weeks.map((w) => `under.${w}`);
         from = "joins";
      }
      return model(`${from} -> ${pipeline(true, 2, weeks).text}`, shape);
   };
}

/** Every zone the generated SQL cuts a week in. */
function weekZonesOf(sql: string): string[] {
   const cuts = sql.split("DATE_TRUNC('week'").slice(1);
   const zones = cuts.map((cut) => {
      const zone = /AT TIME ZONE '([^']+)'/.exec(cut.split(/\r?\n/)[0]);
      return zone?.[1] ?? "UTC";
   });
   return [...new Set(zones)];
}

describe("the zone Malloy runs a stage in, and dayCutZone's", () => {
   it("is the SQL's in every stage of random models, or none", async () => {
      const count = Number(process.env.STAGE_ZONE_MODELS ?? 400);
      const next = modelGenerator(Number(process.env.STAGE_ZONE_SEED ?? 1));
      const seen = { zoned: 0, utc: 0, none: 0 };
      const byShape: Record<string, { compared: number; refused: number }> = {};
      for (let i = 0; i < count; i++) {
         const { model, oneZone, shape } = next();
         const tally = (byShape[shape] ??= { compared: 0, refused: 0 });
         const loaded = runtime.loadModel(model);
         let def: unknown;
         try {
            def = (await loaded.getModel())._modelDef.contents["read"];
         } catch (error) {
            // Malloy refuses some refinements of a view of several stages.
            expect([model, String(error), shape]).toEqual([
               model,
               String(error),
               "refined view",
            ]);
            tally.refused++;
            continue;
         }
         tally.compared++;
         const zones = weekZonesOf(
            await loaded.loadQuery("run: read -> { select: * }").getSQL(),
         );
         expect(zones.length).toBeGreaterThan(0);
         const found = dayCutZone(def);
         if (found === undefined) {
            seen.none++;
            // One zone everywhere is never an unknown one.
            expect([model, oneZone]).toEqual([model, false]);
            continue;
         }
         const zone = found.zone ?? "UTC";
         seen[zone === "UTC" ? "utc" : "zoned"]++;
         expect([model, zones]).toEqual([model, [zone]]);
      }
      if (process.env.STAGE_ZONE_MODELS)
         console.log(`STAGE_ZONES ${JSON.stringify({ seen, byShape })}`);
      // It compares some of each, in every shape.
      expect(Math.min(...Object.values(seen))).toBeGreaterThan(count / 50);
      expect(Object.keys(byShape)).toHaveLength(12);
      for (const { compared } of Object.values(byShape)) {
         expect(compared).toBeGreaterThan(count / 100);
      }
   }, 600_000);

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

   it("a later stage with no zone keeps the one before it", async () => {
      const view = `{ ${PARIS} group_by: id, ${WEEK} } -> { group_by: id, wk }`;
      const { _modelDef } = await runtime
         .loadModel(modelOf("unset", view))
         .getModel();
      expect(dayCutZone(_modelDef.contents["read"])).toEqual({
         zone: "Europe/Paris",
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
