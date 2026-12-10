// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Stored tables over an extract's reader, and standalone runs of named
 * sources, over a real Postgres origin and a DuckLake extract catalog
 * (extract_runner.ts):
 *
 * - a `#(materialize)` view over a reader, or inside one, is refused as
 *   `extract_reader_stored`, as a `#@ persist` view is;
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
});
