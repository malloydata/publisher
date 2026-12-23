// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The served copy's answer-time checks (served_copy_checks.ts), characterized
 * as they decide today, one check at a time over a model Malloy compiles on
 * DuckDB: the gate-column check (a row-level gate reading a column the copy
 * leaves out), the zone checks (the zones a query reads in, a table read in
 * another zone than it was built in, the source's own zone, zoned columns),
 * the opt-out check, the re-rooted-table check and the record-join checks.
 * Each decline is pinned by its reason and code, which the path report and
 * the route metric carry.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { readPreparedQuery } from "../../model/ir/prepared_query";
import type { Binding } from "../domain/binding";
import { SourceMap } from "../text/source_map";
import {
   chainZoneOf,
   checkGateColumnsKept,
   checkOptOut,
   checkRecordJoins,
   checkSourceZone,
   checkZonedColumns,
   inlineBaseZoneOf,
   leftAsWritten,
   optOutDeclineOf,
   readsInAnotherZone,
   readsOptOuts,
   readsRerootedTables,
   readZonesOf,
   recordJoinsRead,
   SOURCE_ZONE_DECLINE,
   sourceZoneDiffers,
   ZONED_TRUNCATION_REASON,
} from "./served_copy_checks";
import type { AnswerAttempt, Compiled } from "./served_copy_types";

const MODEL = `##! experimental { givens }
given: REGION :: string

#(access_filter) region = $REGION
source: gated is duckdb.sql("""
  SELECT 'a' AS region, 1 AS id, TIMESTAMP '2026-01-01 10:00:00' AS ts, 2 AS other
""") extend {
  dimension: dday is ts.day
}

#(access_filter) region = $REGION and ts >= @2000-01-01
source: gated_two is duckdb.sql("""
  SELECT 'a' AS region, 1 AS id, TIMESTAMP '2026-01-01 10:00:00' AS ts
""")

source: plain is duckdb.sql("""
  SELECT 'a' AS region, 1 AS id, TIMESTAMP '2026-01-01 10:00:00' AS ts
""")

source: ny is plain extend { timezone: 'America/New_York' }

source: ny_child is ny extend { dimension: d2 is ts.day }

source: with_join is duckdb.sql("SELECT 1 AS id, 1 AS plain_id") extend {
  join_one: p is plain on plain_id = p.id
}

source: shaped is plain extend { timezone: 'Europe/Paris' } -> {
  group_by: region
}
`;

/** Why the check declined, as thrown by the fake attempt's `decline`. */
class Declined extends Error {
   constructor(
      readonly reason: string,
      readonly code: string,
      readonly detail?: string,
      readonly tableIds?: readonly string[],
   ) {
      super(`${code}: ${reason}`);
   }
}

let connection: DuckDBConnection;
let model: ReturnType<SingleConnectionRuntime["loadModel"]>;
let modelDef: {
   contents: Record<
      string,
      { sourceID?: string; queryTimezone?: string; query?: unknown }
   >;
};
const idOf = (name: string): string => {
   const id = modelDef.contents[name]?.sourceID;
   if (!id) throw new Error(`no sourceID for ${name}`);
   return id;
};

beforeAll(async () => {
   connection = new DuckDBConnection("duckdb", ":memory:");
   const runtime = new SingleConnectionRuntime({ connection });
   model = runtime.loadModel(MODEL);
   modelDef = (
      (await model.getModel()) as unknown as { _modelDef: typeof modelDef }
   )._modelDef;
});

afterAll(async () => {
   await connection.close();
});

function binding(name: string, over: Partial<Binding> = {}): Binding {
   return {
      sourceName: name,
      sourceIDs: [idOf(name)],
      virtualHandle: `${name}_handle`,
      tablePath: `${name}_table`,
      tier: "database",
      ...over,
   } as unknown as Binding;
}

function compiledWith(over: Partial<Compiled> = {}): Compiled {
   return {
      key: "k",
      generation: 0,
      over: [],
      lane: 0,
      rerooted: [],
      problems: [],
      modelDef,
      ...over,
   } as unknown as Compiled;
}

/** One answer attempt for `query` on `compiled`; `prepared` counts its reads. */
function attemptFor(
   compiled: Compiled,
   query: string,
   sql = "",
): AnswerAttempt & { preparedReads: () => number } {
   let reads = 0;
   return {
      compiled,
      queryString: query,
      givens: undefined,
      runnable: {
         getPreparedResult: async () => ({
            sql,
            resultExplore: {},
            connectionName: "duckdb",
         }),
      } as never,
      virtualMap: new Map() as never,
      decline(reason, code, detail, tableIds) {
         throw new Declined(reason, code, detail, tableIds);
      },
      compiling: (work) => work(),
      prepared: () => {
         reads++;
         return readPreparedQuery(model.loadQuery(query));
      },
      preparedReads: () => reads,
   };
}

/** The decline `work` throws, or undefined when it passes. */
async function declineOf(
   work: () => Promise<unknown>,
): Promise<Declined | undefined> {
   try {
      await work();
      return undefined;
   } catch (e) {
      if (e instanceof Declined) return e;
      throw e;
   }
}

const GATE_LEFT_OUT =
   "a row-level gate reads a column the served copy leaves out of a stored table's type";

describe("checkGateColumnsKept", () => {
   it("passes without reading the query when the copy leaves no column out", async () => {
      const attempt = attemptFor(
         compiledWith(),
         "run: gated -> { select: id }",
      );
      expect(
         await declineOf(() =>
            checkGateColumnsKept(attempt, [binding("gated")]),
         ),
      ).toBeUndefined();
      expect(attempt.preparedReads()).toBe(0);
   });

   it("declines served_copy_not_served when the gate reads a left-out column", async () => {
      const compiled = compiledWith({
         leftOutColumns: new Map([[idOf("gated"), ["region"]]]),
      } as Partial<Compiled>);
      const d = await declineOf(() =>
         checkGateColumnsKept(
            attemptFor(compiled, "run: gated -> { select: id }"),
            [binding("gated")],
         ),
      );
      expect({ reason: d?.reason, code: d?.code }).toEqual({
         reason: GATE_LEFT_OUT,
         code: "served_copy_not_served",
      });
   });

   it("declines served_copy_time_zone when every gate column left out is a zoned truncation", async () => {
      const compiled = compiledWith({
         leftOutColumns: new Map([[idOf("gated"), ["region"]]]),
         zonedLeftOut: new Map([[idOf("gated"), new Set(["region"])]]),
      } as Partial<Compiled>);
      const d = await declineOf(() =>
         checkGateColumnsKept(
            attemptFor(compiled, "run: gated -> { select: id }"),
            [binding("gated")],
         ),
      );
      expect({ reason: d?.reason, code: d?.code }).toEqual({
         reason: ZONED_TRUNCATION_REASON,
         code: "served_copy_time_zone",
      });
   });

   it("declines served_copy_not_served when a zoned column left out is one the gate does not read", async () => {
      // The gate reads only `region`; `other` is not read, so the zoned
      // `other` does not make the read all-zoned.
      const compiled = compiledWith({
         leftOutColumns: new Map([[idOf("gated"), ["region", "other"]]]),
         zonedLeftOut: new Map([[idOf("gated"), new Set(["other"])]]),
      } as Partial<Compiled>);
      const d = await declineOf(() =>
         checkGateColumnsKept(
            attemptFor(compiled, "run: gated -> { select: id }"),
            [binding("gated")],
         ),
      );
      expect(d?.code).toBe("served_copy_not_served");
   });

   it("declines served_copy_not_served when only some gate columns left out are zoned", async () => {
      // The gate reads `region` and `ts`, both left out; only `ts` is a zoned
      // truncation, so the read is not all-zoned.
      const compiled = compiledWith({
         leftOutColumns: new Map([[idOf("gated_two"), ["region", "ts"]]]),
         zonedLeftOut: new Map([[idOf("gated_two"), new Set(["ts"])]]),
      } as Partial<Compiled>);
      const d = await declineOf(() =>
         checkGateColumnsKept(
            attemptFor(compiled, "run: gated_two -> { select: id }"),
            [binding("gated_two")],
         ),
      );
      expect({ reason: d?.reason, code: d?.code }).toEqual({
         reason: GATE_LEFT_OUT,
         code: "served_copy_not_served",
      });
   });

   it("declines served_copy_time_zone when both gate columns left out are zoned", async () => {
      const compiled = compiledWith({
         leftOutColumns: new Map([[idOf("gated_two"), ["region", "ts"]]]),
         zonedLeftOut: new Map([
            [idOf("gated_two"), new Set(["region", "ts"])],
         ]),
      } as Partial<Compiled>);
      const d = await declineOf(() =>
         checkGateColumnsKept(
            attemptFor(compiled, "run: gated_two -> { select: id }"),
            [binding("gated_two")],
         ),
      );
      expect(d?.code).toBe("served_copy_time_zone");
   });

   it("passes when the left-out columns are ones the gate does not read", async () => {
      const compiled = compiledWith({
         leftOutColumns: new Map([[idOf("gated"), ["other"]]]),
      } as Partial<Compiled>);
      expect(
         await declineOf(() =>
            checkGateColumnsKept(
               attemptFor(compiled, "run: gated -> { select: id }"),
               [binding("gated")],
            ),
         ),
      ).toBeUndefined();
   });

   it("passes on an ungated source, whatever it leaves out", async () => {
      const compiled = compiledWith({
         leftOutColumns: new Map([[idOf("plain"), ["region"]]]),
      } as Partial<Compiled>);
      expect(
         await declineOf(() =>
            checkGateColumnsKept(
               attemptFor(compiled, "run: plain -> { select: id }"),
               [binding("plain")],
            ),
         ),
      ).toBeUndefined();
   });

   it("reads left-out columns only off the tables the answer read, by their first sourceID", async () => {
      const compiled = compiledWith({
         leftOutColumns: new Map([[idOf("gated"), ["region"]]]),
      } as Partial<Compiled>);
      const attempt = attemptFor(compiled, "run: gated -> { select: id }");
      expect(
         await declineOf(() =>
            checkGateColumnsKept(attempt, [
               binding("plain"),
               binding("gated", { sourceIDs: [] } as Partial<Binding>),
            ]),
         ),
      ).toBeUndefined();
   });

   it("fails closed: a query whose gates cannot be read counts every left-out column as read", async () => {
      // The copy's model does not hold the queried source: its gates cannot
      // be read, so every left-out column is a gate read.
      const compiled = compiledWith({
         modelDef: { contents: {} },
         leftOutColumns: new Map([[idOf("gated"), ["other"]]]),
      } as Partial<Compiled>);
      const d = await declineOf(() =>
         checkGateColumnsKept(
            attemptFor(compiled, "run: gated -> { select: id }"),
            [binding("gated")],
         ),
      );
      expect(d?.code).toBe("served_copy_not_served");
   });
});

describe("readZonesOf and the zone it reads in", () => {
   const view = async (query: string) =>
      readPreparedQuery(model.loadQuery(query));

   it("reads in the default zone, with no stage zone set, on a plain table source", async () => {
      const zones = readZonesOf(
         compiledWith(),
         await view("run: plain -> { select: id }"),
      );
      expect(zones?.read).toBeUndefined();
      expect(zones?.set).toEqual([]);
      expect(zones?.chain.size).toBeGreaterThanOrEqual(0);
      expect(zones?.stage).toEqual({ zone: undefined });
   });

   it("reads in the zone a source sets, inherited through an extend", async () => {
      const own = readZonesOf(
         compiledWith(),
         await view("run: ny -> { select: id }"),
      );
      expect(own?.read).toBe("America/New_York");
      const child = readZonesOf(
         compiledWith(),
         await view("run: ny_child -> { select: id }"),
      );
      expect(child?.read).toBe("America/New_York");
      expect(child?.chain.has(idOf("ny"))).toBe(true);
   });

   it("reads in the query's own zone over the source's, and lists every zone the query sets", async () => {
      const zones = readZonesOf(
         compiledWith(),
         await view("run: ny -> { timezone: 'Asia/Tokyo'; select: id }"),
      );
      expect(zones?.read).toBe("Asia/Tokyo");
      expect(zones?.set).toContain("Asia/Tokyo");
      expect(zones?.stage).toEqual({ zone: "Asia/Tokyo" });
   });

   it("gives no stage zone for a query-shaped source", async () => {
      const zones = readZonesOf(
         compiledWith(),
         await view("run: shaped -> { select: region }"),
      );
      expect(zones).toBeDefined();
      expect(zones?.stage).toBeUndefined();
   });

   it("falls back to the author's zone when the copy's re-root dropped it", async () => {
      // The copy's `ny` is the plain table, its zone gone; the author's keeps it.
      const copyDef = {
         ...modelDef,
         contents: { ...modelDef.contents, ny: modelDef.contents.plain },
      };
      const zones = readZonesOf(
         compiledWith({ modelDef: copyDef, authorModelDef: modelDef }),
         await view("run: ny -> { select: id }"),
      );
      expect(zones?.read).toBe("America/New_York");
   });

   it("is undefined when the source cannot be resolved", async () => {
      expect(
         readZonesOf(
            compiledWith({ modelDef: { contents: {} } }),
            await view("run: plain -> { select: id }"),
         ),
      ).toBeUndefined();
   });

   it("chainZoneOf reads a source's own zone, else one up its chain; inlineBaseZoneOf an inline base's", () => {
      const map = SourceMap.of(modelDef);
      expect(chainZoneOf(map, modelDef.contents.ny)).toBe("America/New_York");
      expect(chainZoneOf(map, modelDef.contents.ny_child)).toBe(
         "America/New_York",
      );
      expect(chainZoneOf(map, modelDef.contents.plain)).toBeUndefined();
      expect(inlineBaseZoneOf(modelDef.contents.shaped)).toBe("Europe/Paris");
      expect(inlineBaseZoneOf(modelDef.contents.plain)).toBeUndefined();
      expect(inlineBaseZoneOf(undefined)).toBeUndefined();
   });
});

describe("readsInAnotherZone", () => {
   const zones = (read: string | undefined, set: string[] = []) => ({
      read,
      set,
      chain: new Set<string>(),
   });
   const built = (zone: string | undefined) =>
      compiledWith({
         builtZones: new Map([[idOf("plain"), zone]]),
      } as Partial<Compiled>);

   it.each([
      ["the same zone", undefined, zones(undefined), false],
      ["an explicit UTC as the default", undefined, zones("UTC"), false],
      ["another read zone", undefined, zones("America/New_York"), true],
      [
         "a zone the query sets elsewhere",
         "America/New_York",
         zones("America/New_York", ["Asia/Tokyo"]),
         true,
      ],
   ] as const)("%s", (_label, builtZone, z, expected) => {
      expect(readsInAnotherZone(built(builtZone), z, binding("plain"))).toBe(
         expected,
      );
   });

   it("fails closed on unknown zones, an unknown table, or a table with no sourceID", () => {
      expect(
         readsInAnotherZone(built(undefined), undefined, binding("plain")),
      ).toBe(true);
      expect(
         readsInAnotherZone(compiledWith(), zones(undefined), binding("plain")),
      ).toBe(true);
      expect(
         readsInAnotherZone(
            built(undefined),
            zones(undefined),
            binding("plain", { sourceIDs: [] } as Partial<Binding>),
         ),
      ).toBe(true);
   });
});

describe("the source's own zone (checkSourceZone, sourceZoneDiffers)", () => {
   const structRef = async (query: string) =>
      (await readPreparedQuery(model.loadQuery(query))).structRef;

   it("does not differ when the copy is the author's model, nor without an author model", async () => {
      const ref = await structRef("run: ny_child -> { select: id }");
      expect(
         sourceZoneDiffers(compiledWith({ authorModelDef: modelDef }), ref),
      ).toBe(false);
      expect(sourceZoneDiffers(compiledWith(), ref)).toBe(false);
   });

   it("differs when the copy's source dropped the zone the author's carries", async () => {
      const copyDef = {
         ...modelDef,
         contents: { ...modelDef.contents, ny: modelDef.contents.plain },
      };
      expect(
         sourceZoneDiffers(
            compiledWith({ modelDef: copyDef, authorModelDef: modelDef }),
            await structRef("run: ny -> { select: id }"),
         ),
      ).toBe(true);
   });

   it("fails closed on a source the copy cannot resolve", async () => {
      expect(
         sourceZoneDiffers(
            compiledWith({
               modelDef: { contents: {} },
               authorModelDef: modelDef,
            }),
            await structRef("run: ny -> { select: id }"),
         ),
      ).toBe(true);
   });

   it("checkSourceZone declines with SOURCE_ZONE_DECLINE, and skips a copy with no author model", async () => {
      const copyDef = {
         ...modelDef,
         contents: { ...modelDef.contents, ny: modelDef.contents.plain },
      };
      const d = await declineOf(() =>
         checkSourceZone(
            attemptFor(
               compiledWith({ modelDef: copyDef, authorModelDef: modelDef }),
               "run: ny -> { select: id }",
            ),
         ),
      );
      expect({ reason: d?.reason, code: d?.code }).toEqual(SOURCE_ZONE_DECLINE);
      expect(SOURCE_ZONE_DECLINE.code).toBe("served_copy_time_zone");
      const skipped = attemptFor(compiledWith(), "run: ny -> { select: id }");
      expect(await declineOf(() => checkSourceZone(skipped))).toBeUndefined();
      expect(skipped.preparedReads()).toBe(0);
   });
});

const ZONED_COLUMN_REASON =
   "the query reads a value stored in another time zone than the one it reads it in (a computed dimension or a timestamp truncation)";

describe("checkZonedColumns", () => {
   const zonedOn = (name: string, built: string | undefined) =>
      compiledWith({
         zonedColumns: new Map([[idOf(name), new Set(["dday"])]]),
         builtZones: new Map([[idOf(name), built]]),
      } as Partial<Compiled>);

   it("passes without reading the query when no table read stores a zoned column", async () => {
      const attempt = attemptFor(
         compiledWith(),
         "run: gated -> { select: id }",
      );
      expect(
         await declineOf(() => checkZonedColumns(attempt, [binding("gated")])),
      ).toBeUndefined();
      expect(attempt.preparedReads()).toBe(0);
   });

   it("passes a query reading the zoned column in the zone it was built in", async () => {
      expect(
         await declineOf(() =>
            checkZonedColumns(
               attemptFor(
                  zonedOn("gated", undefined),
                  "run: gated -> { group_by: dday }",
               ),
               [binding("gated")],
            ),
         ),
      ).toBeUndefined();
   });

   it("declines a query reading the zoned column in another zone", async () => {
      const d = await declineOf(() =>
         checkZonedColumns(
            attemptFor(
               zonedOn("gated", undefined),
               "run: gated -> { timezone: 'Asia/Tokyo'; group_by: dday }",
            ),
            [binding("gated")],
         ),
      );
      expect({ reason: d?.reason, code: d?.code }).toEqual({
         reason: ZONED_COLUMN_REASON,
         code: "served_copy_time_zone",
      });
   });

   it("passes a query in another zone that reads none of the zoned columns", async () => {
      expect(
         await declineOf(() =>
            checkZonedColumns(
               attemptFor(
                  zonedOn("plain", undefined),
                  "run: plain -> { timezone: 'Asia/Tokyo'; select: id }",
               ),
               [binding("plain")],
            ),
         ),
      ).toBeUndefined();
   });

   it("declines in another zone when the entry point's gate reads a zoned column", async () => {
      // `region` stands for a stored truncation the gate compares.
      const compiled = compiledWith({
         zonedColumns: new Map([[idOf("gated"), new Set(["region"])]]),
         builtZones: new Map([[idOf("gated"), undefined]]),
      } as Partial<Compiled>);
      const d = await declineOf(() =>
         checkZonedColumns(
            attemptFor(
               compiled,
               "run: gated -> { timezone: 'Asia/Tokyo'; select: id }",
            ),
            [binding("gated")],
         ),
      );
      expect(d?.code).toBe("served_copy_time_zone");
   });

   it("reads a stored truncation's internal name as the column", async () => {
      const compiled = compiledWith({
         zonedColumns: new Map([[idOf("plain"), new Set(["id"])]]),
         builtZones: new Map([[idOf("plain"), "Europe/Paris"]]),
      } as Partial<Compiled>);
      // `id` read in the default zone, built in Paris: declined.
      expect(
         (
            await declineOf(() =>
               checkZonedColumns(
                  attemptFor(compiled, "run: plain -> { select: id }"),
                  [binding("plain")],
               ),
            )
         )?.code,
      ).toBe("served_copy_time_zone");
   });

   it("declines a query-shaped re-root's staged truncation read in another stage zone", async () => {
      const compiled = compiledWith({
         stageZonedTruncations: new Map([
            [idOf("plain"), { zone: "Europe/Paris", names: new Set(["ts"]) }],
         ]),
      } as Partial<Compiled>);
      const d = await declineOf(() =>
         checkZonedColumns(
            attemptFor(compiled, "run: plain -> { select: ts }"),
            [binding("plain")],
         ),
      );
      expect(d?.code).toBe("served_copy_time_zone");
      // Read in the zone it was truncated in: kept.
      expect(
         await declineOf(() =>
            checkZonedColumns(
               attemptFor(
                  compiled,
                  "run: plain -> { timezone: 'Europe/Paris'; select: ts }",
               ),
               [binding("plain")],
            ),
         ),
      ).toBeUndefined();
   });

   it("reads a joined table's column only by a path through the join", async () => {
      const compiled = compiledWith({
         zonedColumns: new Map([[idOf("plain"), new Set(["id"])]]),
         builtZones: new Map([[idOf("plain"), "Europe/Paris"]]),
      } as Partial<Compiled>);
      // `with_join`'s own `id` is not the joined table's.
      expect(
         await declineOf(() =>
            checkZonedColumns(
               attemptFor(compiled, "run: with_join -> { select: id }"),
               [binding("plain")],
            ),
         ),
      ).toBeUndefined();
      expect(
         (
            await declineOf(() =>
               checkZonedColumns(
                  attemptFor(compiled, "run: with_join -> { select: p.id }"),
                  [binding("plain")],
               ),
            )
         )?.code,
      ).toBe("served_copy_time_zone");
   });
});

/**
 * A source that reads a stored day in a query of its own (issue #3103), as
 * each database's SQL is generated, with no connection: the copy restates the
 * day over the stored value, so the reader's stage truncates it again in its
 * own zone, which the check declines unless it is the zone it was cut in.
 */
describe("checkZonedColumns over a source with a query of its own", () => {
   const COPY = `##! experimental { virtual_source }
type: visits__served is { id::number, visit_day::timestamp }
source: visits is w.virtual('visits_handle')::visits__served extend {
  rename: visit_day__stored is visit_day
  dimension: visit_day is visit_day__stored.day
}
source: by_day is visits -> { group_by: visit_day }
source: by_day_paris is visits -> { timezone: 'Europe/Paris'; group_by: visit_day }
source: by_id is visits -> { group_by: id }
source: joins_unread is visits extend {
  join_one: by_day on visit_day__stored = by_day.visit_day
}
`;
   const virtualMap = new Map([
      ["w", new Map([["visits_handle", "visits_table"]])],
   ]);

   for (const [dialectName, cutInUTC] of [
      ["standardsql", "DATETIME(base.`visit_day`, 'UTC')"],
      ["snowflake", "DATE_TRUNC('day', base.\"visit_day\")"],
      ["postgres", "DATE_TRUNC('day', base.\"visit_day\")"],
   ] as const) {
      it(`${dialectName}: declines a stage in another zone, and no other`, async () => {
         const copy = new SingleConnectionRuntime({
            connection: {
               name: "w",
               dialectName,
               getDigest: () => "w",
            } as never,
         }).loadModel(COPY);
         const def = (
            (await copy.getModel()) as unknown as { _modelDef: typeof modelDef }
         )._modelDef;
         const id = def.contents.visits.sourceID!;
         const compiled = compiledWith({
            modelDef: def,
            stageZonedTruncations: new Map([
               [id, { zone: "Europe/Paris", names: new Set(["visit_day"]) }],
            ]),
         } as Partial<Compiled>);
         const codeOf = async (query: string) =>
            (
               await declineOf(() =>
                  checkZonedColumns(
                     {
                        ...attemptFor(compiled, query),
                        prepared: () =>
                           readPreparedQuery(copy.loadQuery(query)),
                     },
                     [
                        {
                           sourceIDs: [id],
                           virtualHandle: "visits_handle",
                        } as unknown as Binding,
                     ],
                  ),
               )
            )?.code;
         const wrong = "run: by_day -> { select: * }";
         expect(await copy.loadQuery(wrong).getSQL({ virtualMap })).toContain(
            cutInUTC,
         );
         expect(await codeOf(wrong)).toBe("served_copy_time_zone");
         expect(
            await codeOf(
               "run: by_day -> { timezone: 'Europe/Paris'; select: * }",
            ),
         ).toBe("served_copy_time_zone");
         // Cut again in its own zone, but named in a query over a reader.
         expect(
            await codeOf("run: by_day_paris -> { group_by: visit_day }"),
         ).toBe("served_copy_time_zone");
         for (const kept of [
            "run: by_day_paris -> { select: * }",
            "run: by_id -> { select: * }",
            // The reader is joined and not read.
            "run: joins_unread -> { group_by: id }",
         ]) {
            expect([kept, await codeOf(kept)]).toEqual([kept, undefined]);
         }
      });
   }
});

describe("opt-outs and unsafe sources", () => {
   it("readsOptOuts: any opted-out or unsafe sourceID", () => {
      expect(readsOptOuts(compiledWith())).toBe(false);
      expect(
         readsOptOuts(
            compiledWith({ optOutIDs: new Set(), unsafeIDs: new Set() }),
         ),
      ).toBe(false);
      expect(readsOptOuts(compiledWith({ optOutIDs: new Set(["x"]) }))).toBe(
         true,
      );
      expect(readsOptOuts(compiledWith({ unsafeIDs: new Set(["x"]) }))).toBe(
         true,
      );
   });

   it("optOutDeclineOf: unsafe beats opt-out, each read through the chain", () => {
      const ref = "ny_child";
      expect(optOutDeclineOf(compiledWith(), ref)).toBeUndefined();
      expect(
         optOutDeclineOf(
            compiledWith({ optOutIDs: new Set([idOf("ny")]) }),
            ref,
         ),
      ).toEqual({
         reason: "the query reads a source that opts out of persist",
         code: "served_copy_opt_out",
      });
      expect(
         optOutDeclineOf(
            compiledWith({
               optOutIDs: new Set([idOf("ny")]),
               unsafeIDs: new Set([idOf("plain")]),
            }),
            ref,
         ),
      ).toEqual({
         reason:
            "the query reads a source whose served copy exposes a field the compile of record does not classify or carry",
         code: "served_copy_not_served",
      });
   });

   it("checkOptOut declines through the attempt, and reads nothing when there are none", async () => {
      const d = await declineOf(() =>
         checkOptOut(
            attemptFor(
               compiledWith({ optOutIDs: new Set([idOf("ny")]) }),
               "run: ny_child -> { select: id }",
            ),
         ),
      );
      expect(d?.code).toBe("served_copy_opt_out");
      const none = attemptFor(
         compiledWith(),
         "run: ny_child -> { select: id }",
      );
      expect(await declineOf(() => checkOptOut(none))).toBeUndefined();
      expect(none.preparedReads()).toBe(0);
   });
});

describe("readsRerootedTables and leftAsWritten", () => {
   it("returns the compiled SQL's facts and the re-rooted tables it reads", async () => {
      const b = binding("plain");
      const out = await readsRerootedTables(
         attemptFor(
            compiledWith({ rerooted: [b] }),
            "run: plain -> { select: id }",
            "SELECT id FROM plain_table AS base",
         ),
      );
      expect(out.tablesRead).toEqual([b]);
      expect(out.compiledSql.sqlIncludes("FROM plain_table AS base")).toBe(
         true,
      );
      expect(out.compiledSql.tableReadCount(b.tablePath)).toBe(1);
   });

   it("declines served_copy_not_served when it reads none, naming the tables left as written", async () => {
      const kept = binding("plain");
      const asWritten = binding("gated");
      const d = await declineOf(() =>
         readsRerootedTables(
            attemptFor(
               compiledWith({
                  rerooted: [kept],
                  over: [kept, asWritten],
                  problems: [
                     { sourceID: idOf("gated"), reason: "compile_failed" },
                  ],
               } as unknown as Partial<Compiled>),
               "run: plain -> { select: id }",
               "SELECT 1",
            ),
         ),
      );
      expect(d?.reason).toBe("the query reads no re-rooted table");
      expect(d?.code).toBe("served_copy_not_served");
      expect(d?.tableIds).toEqual(["gated_handle"]);
      expect(d?.detail).toBe(
         "the served copy leaves the table's source as written (compile_failed), as the package's served-copy-not-served warning says",
      );
   });

   it("leftAsWritten skips re-rooted and problem-free tables", () => {
      const db = binding("plain");
      const quiet = binding("ny");
      const problems = [
         { sourceID: idOf("plain"), reason: "b_reason" },
         { sourceID: idOf("gated"), reason: "a_reason" },
      ];
      expect(
         leftAsWritten({
            over: [db, quiet],
            rerooted: [db],
            problems,
         } as never),
      ).toBeUndefined();
      expect(
         leftAsWritten({
            over: [db, quiet, binding("ny_child")],
            rerooted: [],
            problems: [
               ...problems,
               { sourceID: idOf("ny_child"), reason: "a_reason" },
            ],
         } as never),
      ).toEqual({
         tableIds: ["plain_handle", "ny_child_handle"],
         detail:
            "the served copy leaves the table's source as written (a_reason, b_reason), as the package's served-copy-not-served warning says",
      });
   });
});

describe("the record-join checks", () => {
   it("recordJoinsRead: the inlined joins of the tables read, and every pair's annotated fields", () => {
      const read = binding("plain");
      const compiled = compiledWith({
         inlinedJoins: new Map([
            ["plain_table", new Map([["p", new Set(["note"])]])],
            ["other_table", new Map([["q", new Set<string>()]])],
         ]),
      } as Partial<Compiled>);
      const out = recordJoinsRead(compiled, [read], [
         {
            pair: { join: "items" },
            annotatedChildFields: new Set(["sku"]),
         },
      ] as never);
      expect([...out.inlined]).toEqual(["p"]);
      expect([...out.annotated].map(([k, v]) => [k, [...v]])).toEqual([
         ["p", ["note"]],
         ["items", ["sku"]],
      ]);
   });

   const check = (query: string, inlined: string[], annotated = new Map()) =>
      declineOf(() =>
         checkRecordJoins({
            inlined: new Set(inlined),
            annotated,
            prepared: () => readPreparedQuery(model.loadQuery(query)),
            modelDef,
            queryString: query,
            decline: (reason, code, detail) => {
               throw new Declined(reason, code, detail);
            },
         }),
      );

   it("declines count_semantics for an aggregate at an inlined join's grain, and for a join star", async () => {
      const grain = await check(
         "run: with_join -> { aggregate: n is p.count() }",
         ["p"],
      );
      expect(grain?.code).toBe("served_copy_count_semantics");
      expect(grain?.reason).toBe(
         "the query aggregates at the grain of a join the served copy answers from stored columns",
      );
      const star = await check("run: with_join -> { select: p.* }", ["p"]);
      expect(star?.code).toBe("served_copy_count_semantics");
   });

   it("passes a row-level read through an inlined join, and anything with no record join", async () => {
      expect(
         await check("run: with_join -> { select: id, p.region }", ["p"]),
      ).toBeUndefined();
      expect(
         await check("run: with_join -> { aggregate: n is p.count() }", []),
      ).toBeUndefined();
   });

   it("declines joined_annotations for an annotated joined field returned without its notes", async () => {
      const d = await check(
         "run: with_join -> { select: p.region }",
         [],
         new Map([["p", new Set(["region"])]]),
      );
      expect(d?.code).toBe("served_copy_joined_annotations");
      expect(d?.reason).toBe(
         "the query returns p.region without the annotations live's column carries, as a view the served copy compiled before its record of stored columns was given them does",
      );
      expect(
         await check(
            "run: with_join -> { select: p.id }",
            [],
            new Map([["p", new Set(["region"])]]),
         ),
      ).toBeUndefined();
   });
});
