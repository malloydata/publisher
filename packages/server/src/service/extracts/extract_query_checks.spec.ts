// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The two query-time refusals of a query an extract's copy answers
 * differently from live, decided from compiled queries:
 *
 * - a refinement's `where:` on a target's call names only plain projections
 *   of same-named source fields (`EXTRACT_REFINEMENT_REFUSED` otherwise);
 * - a `timezone:` query that reads a stored zone-dependent truncation, by
 *   any route (a field, a dimension over it, a join, a reader source), is
 *   `EXTRACT_TIMEZONE_REFUSED`, naming the field.
 *
 * Two DuckDB connections stand in for the origin (`pg`) and the managed
 * database (`credible`); the served model reads each target's copy as the
 * binding re-roots it, `credible.table('<target>')`.
 */

import { compileFacts } from "../model/compile_facts";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   API,
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
} from "@malloydata/malloy";
import { parseTag } from "@malloydata/malloy-tag";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   ExtractRefinementRefusedError,
   ExtractTimezoneRefusedError,
   internalErrorToHttpError,
} from "../../errors";
import {
   assertNoCallerRerootMarker,
   assertRefinementWhere,
   assertTimezoneReads,
   type ExtractQueryTarget,
} from "./extract_query_checks";
import {
   queryRefinementRefused,
   refinedQueryCall,
} from "./extract_reroot_query";
import {
   liveCallOf,
   restoreTargetOutputMetadata,
   type LiveCall,
} from "./extract_result_metadata";
import { testFileURL } from "../../test_helpers/test_file_url";
import { extractQueryShape } from "./extract_target_shape";

/** The extract queries, as the author wrote them over the origin. */
const ORIGINAL = `
source: s is pg.table('qc_t') extend {
  measure: total is amount.sum()
  dimension: dbl is amount * 2
  dimension: d_month is ts.month
  view: by_name is {
    group_by: name, d is ts.day
    aggregate: total
  }
}
query: q is s -> {
  group_by: name, account_id, dbl, renamed is name, dt_month is dt.month
  aggregate: total, n is count()
  calculate: r is rank()
  limit: 10
}
query: z is s -> { select: id, name, ts, d_month, c is ts::date }
query: zny is s -> { timezone: 'America/New_York'; select: id, d_month }
`;

/** The served model: each target re-rooted on its copy. */
const SERVED_URL = testFileURL("pkg", "m.malloy");
const SERVED = `source: base is credible.table('qc_base_copy')
query: q is credible.table('qc_q_copy') -> { select: name, account_id, dbl, renamed, dt_month, total, n, r; where: 'publisher-extract-reroot credible.qc_q_copy' = 'publisher-extract-reroot credible.qc_q_copy' }
query: z is credible.table('qc_z_copy') -> { select: id, name, ts, d_month, c; where: 'publisher-extract-reroot credible.qc_z_copy' = 'publisher-extract-reroot credible.qc_z_copy' }
query: __publisher_x_by_name is credible.table('qc_v_copy') -> { select: name, d, total; where: 'publisher-extract-reroot credible.qc_v_copy' = 'publisher-extract-reroot credible.qc_v_copy' }
source: reader is z extend {
  dimension: m2 is d_month
}
source: joined is credible.table('qc_base_copy') extend {
  join_many: zz is z on zz.id = id
}
query: q_alias is q
query: v_alias is __publisher_x_by_name
source: zoned is z extend { timezone: 'America/New_York' }
source: zoned_stage is z -> { timezone: 'America/New_York'; group_by: d_month }
query: zny is credible.table('qc_zny_copy') -> { select: id, d_month; where: 'publisher-extract-reroot credible.qc_zny_copy' = 'publisher-extract-reroot credible.qc_zny_copy' }
source: zny_stage is zny -> { timezone: 'Europe/Paris'; group_by: d_month }
source: joins_zoned_stage is credible.table('qc_base_copy') extend {
  join_cross: zs is zoned_stage
}
`;

let runtime: Runtime;
let targets: ExtractQueryTarget[];
const connections: DuckDBConnection[] = [];

beforeAll(async () => {
   const pg = new DuckDBConnection("pg", ":memory:");
   const credible = new DuckDBConnection("credible", ":memory:");
   connections.push(pg, credible);
   await pg.runSQL(
      "CREATE OR REPLACE TABLE qc_t AS SELECT 1 AS id, 7 AS account_id, 'a' AS name, TIMESTAMP '2024-01-01 03:00:00' AS ts, DATE '2024-01-01' AS dt, 5.0 AS amount",
   );
   await credible.runSQL(
      "CREATE OR REPLACE TABLE qc_base_copy AS SELECT 1 AS id; " +
         "CREATE OR REPLACE TABLE qc_q_copy AS SELECT 'a' AS name, 7 AS account_id, 10.0 AS dbl, 'a' AS renamed, DATE '2024-01-01' AS dt_month, 5.0 AS total, 1 AS n, 1 AS r; " +
         "CREATE OR REPLACE TABLE qc_z_copy AS SELECT 1 AS id, 'a' AS name, TIMESTAMP '2024-01-01 03:00:00' AS ts, TIMESTAMP '2024-01-01' AS d_month, DATE '2024-01-01' AS c; " +
         "CREATE OR REPLACE TABLE qc_v_copy AS SELECT 'a' AS name, TIMESTAMP '2024-01-01' AS d, 5.0 AS total; " +
         "CREATE OR REPLACE TABLE qc_zny_copy AS SELECT 1 AS id, TIMESTAMP '2024-01-01' AS d_month",
   );
   runtime = new Runtime({
      urlReader: new InMemoryURLReader(new Map([[SERVED_URL, SERVED]])),
      connections: new FixedConnectionMap(
         new Map([
            ["pg", pg],
            ["credible", credible],
         ]),
         "pg",
      ),
   });
   const original = (await runtime.loadModel(ORIGINAL).getModel())._modelDef;
   const view = (
      await runtime
         .loadModel(`${ORIGINAL}\nquery: vq is s -> by_name`)
         .getModel()
   )._modelDef;
   const shapeOf = (def: ModelDef, name: string) =>
      extractQueryShape(def.contents[name] as never, def);
   targets = [
      {
         declaredBy: {
            target: "credible.qc_q_copy",
            queryName: "q",
            modelPath: "m.malloy",
         },
         connection: "credible",
         table: "qc_q_copy",
         kind: "query",
         shape: shapeOf(original, "q"),
      },
      {
         declaredBy: {
            target: "credible.qc_z_copy",
            queryName: "z",
            modelPath: "m.malloy",
         },
         connection: "credible",
         table: "qc_z_copy",
         kind: "query",
         shape: shapeOf(original, "z"),
      },
      {
         declaredBy: {
            target: "credible.qc_v_copy",
            sourceName: "s",
            viewName: "by_name",
            modelPath: "m.malloy",
         },
         connection: "credible",
         table: "qc_v_copy",
         kind: "view",
         shape: shapeOf(view, "vq"),
      },
      {
         declaredBy: {
            target: "credible.qc_zny_copy",
            queryName: "zny",
            modelPath: "m.malloy",
         },
         connection: "credible",
         table: "qc_zny_copy",
         kind: "query",
         shape: shapeOf(original, "zny"),
      },
   ];
});

afterAll(async () => {
   for (const c of connections) await c.close();
});

async function compiled(query: string) {
   const prepared = (await runtime
      .loadModel(new URL(SERVED_URL))
      .loadQuery(query)
      .getPreparedQuery()) as unknown as {
      _query: unknown;
      _modelDef: ModelDef;
   };
   return prepared;
}

async function refusalOf(
   query: string,
   check: typeof assertRefinementWhere,
   among: readonly ExtractQueryTarget[] = targets,
): Promise<Error | undefined> {
   const { _query, _modelDef } = await compiled(query);
   try {
      check(_query, _modelDef, among);
   } catch (error) {
      return error as Error;
   }
   return undefined;
}

describe("an extract query's shape", () => {
   it("reads the plain projections a refinement's where: may name", () => {
      const q = targets[0].shape!;
      expect([...q.whereable].sort()).toEqual(["account_id", "dbl", "name"]);
      expect(q.outputs).toEqual([
         "name",
         "account_id",
         "dbl",
         "renamed",
         "dt_month",
         "total",
         "n",
         "r",
      ]);
   });

   it("names its output-filtering constructs in first-use order", () => {
      expect(targets[0].shape!.filtersOutput).toEqual(["limit", "calculate"]);
      expect(targets[1].shape!.filtersOutput).toEqual([]);
   });

   it("reads zone-dependent outputs through dimensions, never a date's truncation or a raw timestamp", () => {
      expect([...targets[1].shape!.zoneDependent].sort()).toEqual([
         "c",
         "d_month",
      ]);
      expect([...targets[2].shape!.zoneDependent]).toEqual(["d"]);
      expect(targets[0].shape!.zoneDependent.has("dt_month")).toBe(false);
   });

   it("reads all() and exclude(), and a nest, as filtering the output", async () => {
      const def = (
         await runtime
            .loadModel(
               `${ORIGINAL}\nquery: w is s -> { group_by: name; aggregate: pct is total / all(total); nest: by_name }`,
            )
            .getModel()
      )._modelDef;
      expect(
         extractQueryShape(def.contents.w as never, def).filtersOutput,
      ).toEqual(["all()", "nest"]);
   });
});

describe("a refinement's where: on a target's call", () => {
   it("admits a where: on plain projections, and a refinement with no where:", async () => {
      for (const query of [
         "run: q + { where: name = 'a' and account_id > 0 }",
         "run: q + { where: dbl > 1 }",
         "run: q + { limit: 3 }",
         "run: q -> { where: total > 1; select: * }",
         "run: q",
         "run: __publisher_x_by_name + { where: name = 'a' }",
      ]) {
         expect([query, await refusalOf(query, assertRefinementWhere)]).toEqual(
            [query, undefined],
         );
      }
   });

   it("refuses a where: on a measure output, a renamed output, or a computed one", async () => {
      for (const [query, field] of [
         ["run: q + { where: total > 1 }", "total"],
         ["run: q + { where: n > 1 }", "n"],
         ["run: q + { where: renamed = 'a' }", "renamed"],
         ["run: q + { where: name = 'a' or r = 1 }", "r"],
         ["run: q + { where: dt_month = @2024-01 }", "dt_month"],
         ["run: __publisher_x_by_name + { where: d = @2024-01-01 }", "d"],
         ["run: __publisher_x_by_name + { where: total > 0 }", "total"],
      ] as const) {
         const refusal = await refusalOf(query, assertRefinementWhere);
         expect([query, refusal?.constructor]).toEqual([
            query,
            ExtractRefinementRefusedError,
         ]);
         expect(refusal!.message).toContain(`names ${field},`);
      }
   });

   it("answers in the contract's words, with the target's form in the body", async () => {
      const refusal = (await refusalOf(
         "run: q + { where: total > 1 }",
         assertRefinementWhere,
      )) as ExtractRefinementRefusedError;
      expect(refusal.message).toBe(
         "EXTRACT_REFINEMENT_REFUSED: the extract into credible.qc_q_copy (query q in m.malloy) cannot answer: a refinement of it cannot be answered from its stored copy (its where: names total, which q outputs as something other than s's total (a measure, its own definition, or another value under that name), so it would filter the stored output where live filters s's rows; filter in a later stage (q -> { where: … }) instead). Its readers are answered only from its own table, never from its origin or from another table of credible.",
      );
      const answer = internalErrorToHttpError(refusal, { log: false });
      expect([answer.status, answer.json.reason, answer.json.extract]).toEqual([
         400,
         "EXTRACT_REFINEMENT_REFUSED",
         {
            target: "credible.qc_q_copy",
            queryName: "q",
            modelPath: "m.malloy",
         },
      ]);
      const view = (await refusalOf(
         "run: __publisher_x_by_name + { where: d = @2024-01-01 }",
         assertRefinementWhere,
      )) as ExtractRefinementRefusedError;
      expect(view.message).toContain("(view s.by_name in m.malloy)");
      expect(view.details()).toEqual({
         target: "credible.qc_v_copy",
         sourceName: "s",
         viewName: "by_name",
         modelPath: "m.malloy",
      });
   });

   it("follows a call through an alias, in the model or the caller's text, by what it compiled to", async () => {
      for (const [query, field] of [
         ["run: q_alias + { where: total > 1 }", "total"],
         ["query: al is q\nrun: al + { where: n > 1 }", "n"],
         ["query: al2 is q + { where: total > 1 }\nrun: al2", "total"],
         ["run: v_alias + { where: total > 0 }", "total"],
         // A first stage that adds an output still merges into the re-root.
         [
            "query: al is q + { select: n2 is n }\nrun: al + { where: n > 1 }",
            "n",
         ],
         [
            "query: al is q + { calculate: r2 is rank() }\nrun: al + { where: total > 1 }",
            "total",
         ],
         [
            "query: al is v_alias + { select: t2 is total }\nrun: al + { where: total > 1 }",
            "total",
         ],
         // A later stage after the refinement does not hide it.
         ["run: q + { where: total > 1 } -> { select: * }", "total"],
         // Nor does a source built on it.
         [
            "source: sx is q + { where: total > 1 }\nrun: sx -> { select: * }",
            "total",
         ],
      ] as const) {
         const refusal = await refusalOf(query, assertRefinementWhere);
         expect([query, refusal?.constructor]).toEqual([
            query,
            ExtractRefinementRefusedError,
         ]);
         expect(refusal!.message).toContain(`names ${field},`);
      }
      for (const query of [
         "run: q_alias + { where: name = 'a' }",
         "run: q_alias -> { where: total > 1; select: * }",
      ]) {
         expect([query, await refusalOf(query, assertRefinementWhere)]).toEqual(
            [query, undefined],
         );
      }
   });

   it("reads every marked stage, and refuses one whose marker names no target of the package, or more than one", async () => {
      const fake = (t: string) =>
         `'publisher-extract-reroot ${t}' = 'publisher-extract-reroot ${t}'`;
      for (const query of [
         // A fake marker after the real stage does not hide it, nor pass itself.
         `source: qs is q + { where: total > 1 }\nrun: qs -> { where: ${fake("credible.zzz")}, name = 'a'; select: * }`,
         `run: q -> { where: ${fake("credible.zzz")}; select: * }`,
         // Inside a nest.
         `source: qs is q + { where: total > 1 }\nrun: qs -> { group_by: name; nest: x is { where: ${fake("credible.zzz")}; group_by: n } }`,
         // The view form.
         `source: vs is v_alias + { where: total > 0 }\nrun: vs -> { where: ${fake("credible.zzz")}; select: * }`,
         // A fake marker in the real stage, before or after the real one.
         `run: q + { where: ${fake("credible.zzz")} }`,
         `run: q + { where: ${fake("credible.qc_z_copy")} }`,
      ]) {
         expect([
            query,
            (await refusalOf(query, assertRefinementWhere))?.constructor,
         ]).toEqual([query, ExtractRefinementRefusedError]);
      }
      // A fake marker naming a real target holds its stage to that target's rule.
      expect(
         await refusalOf(
            `run: q -> { where: ${fake("credible.qc_q_copy")}, total > 1; select: * }`,
            assertRefinementWhere,
         ),
      ).toBeInstanceOf(ExtractRefinementRefusedError);
      expect(
         await refusalOf(
            `run: q -> { where: ${fake("credible.qc_q_copy")}, name = 'a'; select: * }`,
            assertRefinementWhere,
         ),
      ).toBeUndefined();
   });

   it("fails closed when the target's shape could not be read", async () => {
      const unread = targets.map((t) => ({ ...t, shape: undefined }));
      expect(
         await refusalOf(
            "run: q + { where: name = 'a' }",
            assertRefinementWhere,
            unread,
         ),
      ).toBeInstanceOf(ExtractRefinementRefusedError);
   });

   it("is told by what the query compiled to: a query of other outputs over the same copy is its own", async () => {
      expect(
         await refusalOf(
            "run: credible.table('qc_q_copy') -> { select: name, total; where: total > 1 }",
            assertRefinementWhere,
         ),
      ).toBeUndefined();
   });
});

describe("a timezone: query over a stored truncation", () => {
   it("refuses one that reads a zone-dependent output, by any route", async () => {
      for (const [query, field] of [
         ["run: z + { timezone: 'America/New_York' }", "d_month"],
         ["run: z -> { timezone: 'Europe/Paris'; group_by: c }", "c"],
         [
            "run: reader -> { timezone: 'America/New_York'; group_by: m2 }",
            "d_month",
         ],
         [
            "run: joined -> { timezone: 'America/New_York'; group_by: zz.d_month }",
            "d_month",
         ],
         ["run: __publisher_x_by_name + { timezone: 'America/New_York' }", "d"],
         // A source built on the copy that sets its own zone: a storage=
         // source over a head, rewritten, reads the head's truncations so.
         ["run: zoned -> { group_by: d_month }", "d_month"],
         // A source built on a stage that sets its own zone, and a join of it.
         ["run: zoned_stage -> { group_by: d_month }", "d_month"],
         ["run: joins_zoned_stage -> { group_by: zs.d_month }", "d_month"],
      ] as const) {
         const refusal = await refusalOf(query, assertTimezoneReads);
         expect([query, refusal?.constructor]).toEqual([
            query,
            ExtractTimezoneRefusedError,
         ]);
         expect((refusal as ExtractTimezoneRefusedError).field).toBe(field);
      }
   });

   it("admits one that reads no zone-dependent output, one in the zone the copy was built in, and any query without timezone:", async () => {
      for (const query of [
         // Built with no timezone:, in UTC.
         "run: z -> { timezone: 'UTC'; group_by: c, d_month }",
         "run: z -> { timezone: 'America/New_York'; group_by: id, name, ts }",
         "run: z -> { group_by: d_month }",
         "run: reader -> { group_by: m2 }",
         "run: q + { timezone: 'America/New_York' }",
      ]) {
         expect([query, await refusalOf(query, assertTimezoneReads)]).toEqual([
            query,
            undefined,
         ]);
      }
   });

   it("admits a query in the zone the copy was built in, and refuses another, through a source built on a stage too", async () => {
      expect(targets[3].shape!.buildZone).toEqual({
         zone: "America/New_York",
      });
      expect(targets[1].shape!.buildZone).toEqual({ zone: undefined });
      expect(
         await refusalOf(
            "run: zny -> { timezone: 'America/New_York'; group_by: d_month }",
            assertTimezoneReads,
         ),
      ).toBeUndefined();
      for (const query of [
         "run: zny -> { timezone: 'UTC'; group_by: d_month }",
         "run: zny_stage -> { group_by: d_month }",
      ]) {
         const refusal = await refusalOf(query, assertTimezoneReads);
         expect([query, refusal?.constructor]).toEqual([
            query,
            ExtractTimezoneRefusedError,
         ]);
      }
   });

   it("answers in the contract's words, with extract.field", async () => {
      const refusal = (await refusalOf(
         "run: z -> { timezone: 'Europe/Paris'; group_by: c }",
         assertTimezoneReads,
      )) as ExtractTimezoneRefusedError;
      expect(refusal.message).toBe(
         "EXTRACT_TIMEZONE_REFUSED: the extract into credible.qc_z_copy (query z in m.malloy) cannot answer: a timezone: query reads a stored truncation its copy holds in the build's zone (c). Its readers are answered only from its own table, never from its origin or from another table of credible.",
      );
      const answer = internalErrorToHttpError(refusal, { log: false });
      expect([answer.status, answer.json.reason, answer.json.extract]).toEqual([
         400,
         "EXTRACT_TIMEZONE_REFUSED",
         {
            target: "credible.qc_z_copy",
            queryName: "z",
            modelPath: "m.malloy",
            field: "c",
         },
      ]);
   });

   it("holds every column zone-dependent when the target's shape could not be read", async () => {
      const unread = targets.map((t) => ({ ...t, shape: undefined }));
      expect(
         await refusalOf(
            "run: z -> { timezone: 'UTC'; group_by: id }",
            assertTimezoneReads,
            unread,
         ),
      ).toBeInstanceOf(ExtractTimezoneRefusedError);
   });
});

describe("a refinement of a named query target that its copy cannot compile", () => {
   /** The refusal of `query`'s refined call, compiled on its own over the served model. */
   async function refusalOfCall(query: string) {
      const model = await runtime.loadModel(new URL(SERVED_URL)).getModel();
      const refined = refinedQueryCall(
         query,
         model._modelDef.contents,
         targets,
      );
      if (!refined) return undefined;
      const error = await runtime
         .loadModel(new URL(SERVED_URL))
         .loadQuery(`run: ${refined.call}`)
         .getPreparedQuery()
         .then(
            () => undefined,
            (e: unknown) => e as Error,
         );
      return error && queryRefinementRefused(refined, error);
   }

   it("is EXTRACT_REFINEMENT_REFUSED, naming what it needs in the target's names", async () => {
      const refusal = await refusalOfCall("run: q + { where: amount > 1 }");
      expect(refusal).toBeInstanceOf(ExtractRefinementRefusedError);
      const answer = internalErrorToHttpError(refusal!, { log: false });
      expect([answer.status, answer.json.reason, answer.json.extract]).toEqual([
         400,
         "EXTRACT_REFINEMENT_REFUSED",
         {
            target: "credible.qc_q_copy",
            queryName: "q",
            modelPath: "m.malloy",
         },
      ]);
      expect(refusal!.message).toContain(
         "it does not compile against q's outputs:",
      );
      expect(refusal!.message).toContain("'amount' is not defined");
   });

   it("refuses a refinement that aggregates the copy, which live would aggregate over the source's rows", async () => {
      expect(
         await refusalOfCall("run: q + { aggregate: c is count() }"),
      ).toBeInstanceOf(ExtractRefinementRefusedError);
   });

   it("reads the call alone, so a later stage's own error is not the call's", async () => {
      const model = await runtime.loadModel(new URL(SERVED_URL)).getModel();
      const contents = model._modelDef.contents;
      expect(
         refinedQueryCall(
            "run: q + { limit: 1 } -> { select: no_such }",
            contents,
            targets,
         )?.call,
      ).toBe("q + { limit: 1 }");
      expect(
         await refusalOfCall("run: q + { limit: 1 } -> { select: no_such }"),
      ).toBeUndefined();
      expect(
         refinedQueryCall(
            "run: q -> { where: amount > 1; select: name }",
            contents,
            targets,
         ),
      ).toBeUndefined();
      expect(
         refinedQueryCall("run: base + { limit: 1 }", contents, targets),
      ).toBeUndefined();
   });
});

describe("a call of a view or named query target, answered from its copy", () => {
   /** Each output's annotations, and the result's, as a client receives them, but each compile's reference_id. */
   async function wrapped(
      text: string | URL,
      query: string,
      among?: readonly ExtractQueryTarget[],
      viewCall?: LiveCall,
   ) {
      const result = await runtime.loadModel(text).loadQuery(query).run();
      if (among) restoreTargetOutputMetadata(result, among, viewCall);
      const stable = API.util.wrapResult(result);
      return {
         fields: (
            stable.schema.fields as { annotations?: { value: string }[] }[]
         ).map((f) =>
            (f.annotations ?? []).map((a) =>
               // Unique to each compile.
               a.value.replace(/reference_id = "[^"]*" /, ""),
            ),
         ),
         annotations: (stable.annotations ?? []).map((a) => a.value),
      };
   }

   /** `query`'s drill metadata over the original model. */
   async function liveCallFor(query: string) {
      return liveCallOf(
         await compileFacts(runtime.loadModel(ORIGINAL).loadQuery(query)),
      );
   }

   it("answers with each output's drill and measure metadata as live gives it, never the re-root's marker", async () => {
      const read = [
         { ...targets[0], liveCall: await liveCallFor("run: q") },
         targets[2],
      ];
      for (const [live, served] of [
         ["run: q", "run: q"],
         ["run: q + { limit: 1 }", "run: q + { limit: 1 }"],
         ["run: s -> by_name", "run: __publisher_x_by_name"],
         [
            "run: s -> by_name + { where: name = 'a' }",
            "run: __publisher_x_by_name + { where: name = 'a' }",
         ],
      ]) {
         // A view call's own live metadata, as the query route compiles it.
         const copy = await wrapped(
            new URL(SERVED_URL),
            served,
            read,
            live.includes("by_name") ? await liveCallFor(live) : undefined,
         );
         expect([live, copy.fields]).toEqual([
            live,
            (await wrapped(ORIGINAL, live)).fields,
         ]);
         expect(copy.annotations.join("\n")).not.toContain(
            "publisher-extract-reroot",
         );
      }
      // The calculation marker on the aggregate, the view's path on its
      // drill expression.
      const view = await wrapped(
         new URL(SERVED_URL),
         "run: __publisher_x_by_name",
         read,
         await liveCallFor("run: s -> by_name"),
      );
      expect(view.fields[2].join()).toContain("calculation");
      expect(view.fields[0].join()).toContain("path = [by_name]");
   });

   it("is not drillable when live's metadata was not read", async () => {
      const copy = await wrapped(new URL(SERVED_URL), "run: q", targets);
      expect(copy.annotations.join("\n")).not.toContain("drillable");
      expect(copy.annotations.join("\n")).not.toContain(
         "publisher-extract-reroot",
      );
      const marked = await wrapped(new URL(SERVED_URL), "run: q");
      expect(marked.annotations.join("\n")).toContain("drillable");
   });

   it("drills from a view with its own where: to the rows live drills to", async () => {
      const original = `source: dsrc is pg.table('qc_drill') extend {
  measure: total is amount.sum()
  view: big is { where: amount > 1; group_by: region; aggregate: total }
}
`;
      const marker =
         "'publisher-extract-reroot credible.qc_drill_copy' = 'publisher-extract-reroot credible.qc_drill_copy'";
      const served = `${original}query: __publisher_x_big is credible.table('qc_drill_copy') -> { select: region, total; where: ${marker} }
`;
      const [pg, credible] = connections;
      await pg.runSQL(
         "CREATE OR REPLACE TABLE qc_drill AS SELECT * FROM (VALUES ('a', 1.0), ('a', 5.0), ('b', 3.0)) t(region, amount)",
      );
      // The copy, as a build of the view writes it.
      await credible.runSQL(
         "CREATE OR REPLACE TABLE qc_drill_copy AS SELECT * FROM (VALUES ('a', 5.0), ('b', 3.0)) t(region, total)",
      );
      const target: ExtractQueryTarget = {
         declaredBy: {
            target: "credible.qc_drill_copy",
            sourceName: "dsrc",
            viewName: "big",
            modelPath: "m.malloy",
         },
         connection: "credible",
         table: "qc_drill_copy",
         kind: "view",
      };
      /**
       * The rows a client's drill on `region = 'a'` returns, built from
       * `query`'s answer over `text`: its source, its drill filters and the
       * value's code; none when the answer is not drillable.
       */
      const drillRows = async (
         text: string,
         query: string,
         viewCall?: LiveCall,
      ) => {
         const result = await runtime.loadModel(text).loadQuery(query).run();
         restoreTargetOutputMetadata(result, [target], viewCall);
         const stable = API.util.wrapResult(result);
         const tags = (stable.annotations ?? []).map(
            (a) => parseTag(a.value.replace(/^#\(malloy\)\s*/, "")).tag,
         );
         if (!tags.some((t) => t.has("drillable"))) return undefined;
         const source = tags
            .find((t) => t.has("source"))
            ?.text("source", "name");
         const filters = tags
            .flatMap((t) => t.array("drill_filters") ?? [])
            .map((f) => f.text("code"));
         const field = (stable.schema.fields[0].annotations ?? []).map(
            (a) => parseTag(a.value.replace(/^#\(malloy\)\s*/, "")).tag,
         );
         const code = field
            .find((t) => t.has("drill_expression"))
            ?.text("drill_expression", "code");
         const drill = `run: ${source} -> { where: ${[...filters, `${code} = 'a'`].join(" and ")}; select: * }`;
         return (
            await runtime.loadModel(original).loadQuery(drill).run()
         ).data.toObject();
      };
      const live = await drillRows(original, "run: dsrc -> big");
      expect(live).toEqual([{ region: "a", amount: 5 }]);
      expect(
         await drillRows(
            served,
            "run: __publisher_x_big",
            liveCallOf(
               await compileFacts(
                  runtime.loadModel(original).loadQuery("run: dsrc -> big"),
               ),
            ),
         ),
      ).toEqual(live);
      // Without live's metadata, no drill is offered.
      expect(await drillRows(served, "run: __publisher_x_big")).toBeUndefined();
   });
});

describe("a caller's re-root marker", () => {
   it("is refused however the string spells it, and nothing else is", () => {
      for (const literal of [
         "'publisher-extract-reroot credible.qc_q_copy'",
         '"publisher-extract-reroot credible.qc_q_copy"',
         "'publisher-e\\xtract-reroot credible.qc_q_copy'",
         "'publisher\\u002Dextract-reroot credible.qc_q_copy'",
         "'Publisher-Extract-Reroot credible.qc_q_copy'",
         '"""publisher-extract-reroot credible.qc_q_copy"""',
      ]) {
         expect(() =>
            assertNoCallerRerootMarker(
               `run: base -> { where: ${literal} = ${literal}; select: id }`,
            ),
         ).toThrow(ExtractRefinementRefusedError);
      }
      // Unbalanced text is read whole.
      expect(() =>
         assertNoCallerRerootMarker(
            "run: base -> { where: 'publisher-extract-reroot",
         ),
      ).toThrow(ExtractRefinementRefusedError);
      for (const query of [
         "run: q",
         "run: q + { where: name = 'publisher' }",
         "run: base -> { select: id } // publisher-extract-reroot in a comment",
      ]) {
         expect(() => assertNoCallerRerootMarker(query)).not.toThrow();
      }
   });
});
