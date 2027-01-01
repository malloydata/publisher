// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The classes of an extract's outputs, as a publish and a query check them:
 * those its own query gives, whatever else its file holds and however many
 * lines the query has.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { parsePackageName } from "../../../src/service/core/identity";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const PEOPLE = `source: people is pg.table('public.people') extend {
  #(classification) "pii"
  # label="Name"
  dimension: who is name
  #(classification) "none"
  dimension: no is id
}
#(extract) into="credible.other"
query: other is people -> { select: no }
`;
const ONE_LINE = "{ group_by: who, no }";
const LINES = `{${"\n".repeat(8)} group_by: who, no }`;
/** Its file holds such a source: the extract's origin and the destination are two connections. */
const JOIN = `source: joined is t extend { join_one: o is credible.table('other') on no = o.no }
`;
const over = (from: string) => `import "m.malloy"
#(carries) ["none"]
source: s is t -> {
  group_by:
    #(classification) "none"
    out is ${from}
}
`;

describe.skipIf(!URL)("the classes of an extract's outputs", () => {
   let x: ExtractEnvironment;
   beforeAll(async () => {
      x = await openExtractEnvironment({
         postgresUrl: URL!,
         postgresOrigin: true,
      });
      await x.origin(
         "CREATE TABLE public.people (id bigint, name text)",
         "INSERT INTO public.people VALUES (1, 'Ann')",
      );
   }, 120_000);
   afterAll(async () => {
      await x?.close();
   });

   for (const [name, body, join] of [
      ["alone", LINES, ""],
      ["short", ONE_LINE, ""],
      ["joined", LINES, JOIN],
      ["joined_short", ONE_LINE, JOIN],
   ]) {
      const model = `${PEOPLE}#(extract) into="credible.t"
source: t is people -> ${body}
${join}`;

      it(`hold a source over it to them: ${name}`, async () => {
         expect(
            await x.addPackage(`copy_${name}`, {
               "m.malloy": model,
               "o.malloy": over("who"),
            }),
         ).toContain("declared none over a plain copy of who (pii)");
      }, 120_000);

      it(`warn of a lower one, and answer: ${name}`, async () => {
         const at = `made_${name}`;
         expect(
            await x.addPackage(at, {
               "m.malloy": model,
               "o.malloy": over("length(who)"),
               "p.malloy": over("no").replace("source: s", "source: p"),
            }),
         ).toBeUndefined();
         const pkg = await x.environment.getPackage(parsePackageName(at));
         expect(
            pkg
               .getPackageMetadata()
               .warnings!.filter((w) => w.code === "classification-downgrade")
               .map((w) => w.subject ?? w.message),
         ).toEqual([expect.stringContaining("s")]);
         expect(await x.refusedCodes(at)).toEqual([]);
         expect((await x.build(at)).status).toBe("MANIFEST_FILE_READY");
         for (const [file, query, rows] of [
            ["o.malloy", "run: s -> { select: out }", [{ out: 3 }]],
            ["p.malloy", "run: p -> { select: out }", [{ out: 1n }]],
            [
               "m.malloy",
               "run: t -> { select: who, no }",
               [{ who: "Ann", no: 1n }],
            ],
         ] as const) {
            const outcome = await x.run(at, file, query);
            if ("error" in outcome) throw new Error(outcome.error);
            expect(outcome.answer.rows as unknown).toEqual(rows);
            expect(outcome.answer.servedBy as string).toBe("extract");
         }
      }, 120_000);
   }
});
