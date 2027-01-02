// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The warning of an access rule over an extract needs the extract plan. Where
 * that plan takes longer than the load waits for it, the warning is written to
 * the server's log once the plan is in force: no read of the package carries it.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../../src/logger";
import { parsePackageName } from "../../../src/service/core/identity";
import { ExtractBinder } from "../../../src/service/extracts/extract_binding";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";
import { linesMentioning } from "../../../src/test_helpers/log_lines";

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const CODE = "access-rule-over-extract";
const PKG = "rules_logged_late";

const MODEL = `##! experimental.givens
#(secure)
given: ORG :: string

source: raw is pg.table('public.late_orders') extend {
  dimension: org_text is lower(org)
}
#(extract) into="credible.late_copied"
query: copied is raw -> {
  select: id, org
    #(column) compare="exact"
    org_text
}
#(access_filter) org_text = $ORG
source: computed_there is credible.table('late_copied')
`;

describe.skipIf(!URL)(
   "the warning of an access rule over an extract whose plan outlasts the load",
   () => {
      let x: ExtractEnvironment;
      beforeAll(async () => {
         x = await openExtractEnvironment({
            postgresUrl: URL!,
            postgresOrigin: true,
         });
         await x.origin(
            "CREATE TABLE public.late_orders (id bigint, org text)",
            "INSERT INTO public.late_orders VALUES (1, 'a'), (2, 'b')",
         );
      }, 120_000);
      afterAll(async () => {
         await x?.close();
      });

      it("is logged once the plan is in force", async () => {
         const warned = spyOn(logger, "warn");
         const plan = ExtractBinder.prototype.planExtracts;
         let release = () => {};
         const held = new Promise<void>((resolve) => (release = resolve));
         const planning = spyOn(
            ExtractBinder.prototype,
            "planExtracts",
         ).mockImplementation(async function (this: ExtractBinder) {
            await held;
            return plan.call(this);
         });
         const logged = () =>
            linesMentioning(warned, PKG)
               .filter(
                  ([message]) =>
                     message === "A warning of an access rule of a package",
               )
               .map(([, fields]) => {
                  const { code, subject } = fields as Record<string, string>;
                  return `${code} ${subject}`;
               });
         /** The sources that the including form of the package's answer warns of. */
         const carried = async () =>
            (
               (
                  await x.environment.getPackage(parsePackageName(PKG))
               ).getPackageMetadata({ accessRuleWarnings: true }).warnings ?? []
            ).flatMap(({ code, subject }) => (code === CODE ? [subject] : []));
         try {
            // The load waits for the plan as long as its bound, then goes on without it.
            expect(
               await x.addPackage(PKG, { "m.malloy": MODEL }),
            ).toBeUndefined();
            expect(logged()).toEqual([]);
            // What an answer given now would carry: the plan is not there yet.
            expect(await carried()).toEqual([]);
            release();
            for (
               const end = Date.now() + 60_000;
               Date.now() < end && logged().length === 0;

            ) {
               await new Promise((resolve) => setTimeout(resolve, 50));
            }
            expect(logged()).toEqual([`${CODE} computed_there`]);
            expect(await carried()).toEqual(["computed_there"]);
         } finally {
            release();
            planning.mockRestore();
            warned.mockRestore();
         }
      }, 180_000);
   },
);
