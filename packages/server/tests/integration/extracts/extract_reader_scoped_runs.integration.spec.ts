// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Stored tables over an extract's reader, and standalone runs of named
 * sources, over a real Postgres origin and a DuckLake extract catalog
 * (extract_runner.ts):
 *
 * - a `#(materialize)` view over a reader, or inside one, is refused as
 *   `extract_reader_stored`, as a `#(materialize)` view is;
 * - a stored named query that calls a view target at its head is refused
 *   the same way, with the view target as the read; a persisted query
 *   refused after planning is warned under its own code, named as written;
 * - a run of named sources (`sourceNames`) carries forward every entry it
 *   does not rebuild, extracts included, so nothing that served stops; a
 *   name the package does not declare is refused (400).
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL, for the managed catalog.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";

setDefaultTimeout(300_000);

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const HEAD = "##! experimental.persistence\n";

/** `name stores a table over reader, …`, as extract_reader_stored says it. */
const overReader = (name: string, reader: string, target: string) =>
   `${name} stores a table over ${reader}, which reads the extract into ${target}: an extract's refresh would not rebuild it. Query ${reader} itself, which is answered from the extract, or store over the extract query's own source`;

describe.skipIf(!URL)("stored tables over an extract's reader", () => {
   let x: ExtractEnvironment;

   beforeAll(async () => {
      x = await openExtractEnvironment({
         postgresUrl: URL!,
         postgresOrigin: true,
      });
      await x.origin(
         "CREATE TABLE public.orders (id bigint primary key, name text, amount numeric(12,2))",
         "INSERT INTO public.orders VALUES (1, 'a', 10.00), (2, 'b', 20.00)",
      );
   });

   afterAll(async () => {
      await x?.close();
   });

   it("refuses a #(materialize) view over a reader, or inside one, as extract_reader_stored", async () => {
      for (const [pkg, model, subject, line, reader, target] of [
         [
            "mv_over",
            `${HEAD}#(extract) into="credible.mv_over_q"
query: mv_over_q is pg.table('public.orders') -> { select: id, name, amount }
source: reader is mv_over_q extend { measure: revenue is amount.sum() }
source: r2 is reader extend {
  #(materialize) name="r2_v"
  view: v is { group_by: name }
}
`,
            "r2",
            5,
            "reader",
            "credible.mv_over_q",
         ],
         [
            "mv_inside",
            `${HEAD}#(extract) into="credible.mv_inside_q"
query: mv_inside_q is pg.table('public.orders') -> { select: id, name, amount }
source: reader is mv_inside_q extend {
  measure: revenue is amount.sum()
  #(materialize) name="reader_v"
  view: v is { group_by: name }
}
`,
            "reader",
            4,
            "mv_inside_q",
            "credible.mv_inside_q",
         ],
      ] as const) {
         expect(await x.addPackage(pkg, { "m.malloy": model })).toBe(undefined);
         const message = overReader(subject, reader, target);
         expect([pkg, await x.refusals(pkg)]).toEqual([
            pkg,
            {
               refused: [
                  [
                     `${subject}__v__view`,
                     "extract_reader_stored",
                     "view",
                     message,
                  ],
               ],
               warnings: [
                  [
                     subject,
                     "materialize-view-not-built",
                     "extract_reader_stored",
                     `m.malloy:${line}: [materialize-view-not-built] ${message}`,
                  ],
               ],
            },
         ]);
      }
   });

   it("refuses a stored query that calls a view target at its head as one over the target, and warns a refused query under its own code", async () => {
      expect(
         await x.addPackage("vt_call", {
            "m.malloy": `${HEAD}source: s is pg.table('public.orders') extend {
  #(extract) into="credible.vt_call_v"
  view: v is { group_by: name }
}
#(materialize) name="vt_mq"
query: mq is s -> v
`,
         }),
      ).toBe(undefined);
      const message = overReader("mq", "s -> v", "credible.vt_call_v");
      expect(await x.refusals("vt_call")).toEqual({
         refused: [["mq__query", "extract_reader_stored", "query", message]],
         warnings: [
            [
               "mq",
               "materialize-query-not-built",
               "extract_reader_stored",
               `m.malloy:7: [materialize-query-not-built] ${message}`,
            ],
         ],
      });
      // Refused after planning (its container is missing): the query's own
      // code and name, never persist-not-built on its build source.
      expect(
         await x.addPackage("q_container", {
            "m.malloy": `${HEAD}#(materialize) name="nosuch.mq_t"
query: mq is pg.table('public.orders') -> { group_by: name }
`,
         }),
      ).toBe(undefined);
      const { refused, warnings } = await x.refusals("q_container");
      expect(refused.map((r) => r.slice(0, 3))).toEqual([
         ["mq__query", "container_not_found", "query"],
      ]);
      expect(warnings.map((w) => w.slice(0, 3))).toEqual([
         ["mq", "materialize-query-not-built", "container_not_found"],
      ]);
      expect(warnings[0][3]).toStartWith(
         '#(materialize) on query "mq" is not built, so the query is answered live',
      );
   });
});

/** The scoped package's model; `locked` puts an #(authorize) lock on the source its rollup joins. */
const SCOPED = (
   locked: boolean,
) => `${HEAD}#(extract) into="credible.sc_q" freshness.window="1h"
query: sc_q is pg.table('public.orders') -> { select: id, name, amount }
source: reader is sc_q extend { measure: revenue is amount.sum() }
#(materialize) name="sc_other"
source: other is pg.table('public.orders') extend { measure: total is amount.sum() }
#(materialize) name="sc_two"
source: two is pg.table('public.orders') extend { measure: total is amount.sum() }
#(materialize) name="sc_refused"
source: refusedmat is reader extend { measure: total is amount.sum() }
#(materialize) name="sc_mq"
query: mq is pg.table('public.orders') -> { group_by: name }
${locked ? "#(authorize) false\n" : ""}source: lockme is pg.table('public.orders')
source: joiner is pg.table('public.orders') extend {
  join_one: l is lockme on id = l.id
  #(rollup) grain=["name"]
  measure: total is amount.sum()
}
`;

describe.skipIf(!URL)("a standalone run of named sources", () => {
   let x: ExtractEnvironment;
   const PKG = "scoped";

   beforeAll(async () => {
      x = await openExtractEnvironment({
         postgresUrl: URL!,
         postgresOrigin: true,
      });
      await x.origin(
         "CREATE TABLE public.orders (id bigint primary key, name text, amount numeric(12,2))",
         "INSERT INTO public.orders VALUES (1, 'a', 10.00), (2, 'b', 20.00)",
      );
      expect(await x.addPackage(PKG, { "m.malloy": SCOPED(false) })).toBe(
         undefined,
      );
      expect((await x.build(PKG)).status).toBe("MANIFEST_FILE_READY");
   });

   afterAll(async () => {
      await x?.close();
   });

   /** How each source answers now: its row count and what served it. */
   const answers = async () => {
      const out: Record<string, unknown> = {};
      for (const source of ["reader", "other", "two"]) {
         const outcome = await x.run(
            PKG,
            "m.malloy",
            `run: ${source} -> { aggregate: c is count() }`,
         );
         out[source] =
            "answer" in outcome && outcome.answer
               ? [
                    Number((outcome.answer.rows as { c: unknown }[])[0]?.c),
                    outcome.answer.servedBy,
                 ]
               : outcome;
      }
      return out;
   };
   const SERVING = {
      reader: [2, "extract"],
      other: [2, "materialized"],
      two: [2, "materialized"],
   };
   /** The source names a run's manifest holds, sorted. */
   const manifested = (run: { manifest?: unknown }) =>
      Object.values(
         (run.manifest as { entries?: Record<string, { sourceName?: string }> })
            ?.entries ?? {},
      )
         .map((e) => e.sourceName)
         .sort();

   it("serves the extract and the stored tables after a full run", async () => {
      expect(await answers()).toEqual(SERVING);
   });

   it("keeps the extract's readers and every unnamed stored table serving after a run of one source", async () => {
      const before = manifested(await x.build(PKG));
      const run = await x.build(PKG, {
         sourceNames: ["other"],
         forceRefresh: true,
      });
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(manifested(run)).toEqual(before);
      expect(await answers()).toEqual(SERVING);
   });

   it("changes nothing when it names only a refused source", async () => {
      const run = await x.build(PKG, { sourceNames: ["refusedmat"] });
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(await answers()).toEqual(SERVING);
   });

   it("takes a persisted query by the name its author wrote", async () => {
      const run = await x.build(PKG, {
         sourceNames: ["mq"],
         forceRefresh: true,
      });
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(manifested(run)).toContain("mq__query");
      expect(await answers()).toEqual(SERVING);
   });

   it("refuses a name the package does not declare, a 400 naming it", async () => {
      const refused = await x
         .build(PKG, { sourceNames: ["other", "nope"] })
         .then(
            () => undefined,
            (e: unknown) => e as Error,
         );
      expect(refused?.constructor.name).toBe("BadRequestError");
      expect(refused?.message).toBe(
         'sourceNames names a source package scoped does not declare: "nope". Name a persist, #(materialize) or rollup source of its build plan, a persisted view or query as its author wrote it, or an extract\'s query.',
      );
      expect(await answers()).toEqual(SERVING);
   });

   it("one plan: a package whose only tables are extracts refuses a name it does not declare, and its plan names each extract at the address its planner gave it", async () => {
      const ONLY = "extracts_only";
      expect(
         await x.addPackage(ONLY, {
            "m.malloy": `${HEAD}#(extract) into="credible.only_q"
query: only_q is pg.table('public.orders') -> { select: id, name, amount }
`,
         }),
      ).toBe(undefined);
      // No stored entry: before the one plan, a run read this package as
      // planning nothing and let any name through, to build nothing.
      expect(await x.buildPlan(ONLY)).toBeNull();
      const refused = await x.build(ONLY, { sourceNames: ["nope"] }).then(
         () => undefined,
         (e: unknown) => e as Error,
      );
      expect(refused?.constructor.name).toBe("BadRequestError");
      expect(refused?.message).toContain(
         `sourceNames names a source package ${ONLY} does not declare: "nope".`,
      );
      // The one plan carries the extract at the planner's own address.
      const planned = await x.extractPlan(ONLY);
      const plan = await x.onePlan(ONLY);
      expect(
         Object.values(plan.sources).map((s) => [
            s.name,
            s.sourceEntityId,
            s.extract?.address,
         ]),
      ).toEqual(planned.map((p) => [p.queryName, p.sourceEntityId, p.address]));
   });

   it("carries no table the plan now refuses: a rollup refused for an #(authorize) gate it joins", async () => {
      const rollupEntry = (run: { manifest?: unknown }) =>
         Object.entries(
            (
               run.manifest as {
                  entries?: Record<string, { sourceName?: string }>;
               }
            )?.entries ?? {},
         ).find(([, e]) => e.sourceName?.startsWith("joiner__rollup"));
      const built = rollupEntry(await x.build(PKG));
      expect(built).toBeDefined();
      x.writeFile(PKG, "m.malloy", SCOPED(true));
      await x.reload(PKG);
      // Planned at the same address, and refused for the gate it joins.
      const plan = (await x.buildPlan(PKG))!;
      const [sourceID] = Object.entries(plan.sources).find(
         ([, s]) => s.sourceEntityId === built![0],
      )!;
      expect(plan.refusedSources?.[sourceID]?.reason).toBe("authorize");
      const run = await x.build(PKG, {
         sourceNames: ["other"],
         forceRefresh: true,
      });
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(rollupEntry(run)).toBeUndefined();
   });
});
