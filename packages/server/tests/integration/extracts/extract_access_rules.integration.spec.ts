// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The warning of an access rule over an extract (docs/extracts.md, "Gates on an
 * extract's source"): what it names, and that the package's extracts load and build.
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
const CODE = "access-rule-over-extract";

const MODEL = `##! experimental.givens
#(secure)
given: ORG :: string
#(secure)
given: ORGS :: string[]

source: raw is pg.table('public.orders') extend {
  dimension: org_text is lower(org)
}
#(extract) into="credible.copied"
query: copied is raw -> {
  select: id, org, renamed is org, amount
    #(column) compare="exact"
    org_text
}
#(extract) into="credible.summed"
query: summed is credible.table('copied') -> {
  group_by: org, org_text
  aggregate: total is amount.sum()
}
#(extract) into="credible.joined"
query: joined is raw extend {
  join_one: other is raw on other.org = org_text
} -> {
  select: org is other.org, amount
}

#(access_filter) org = $ORG
source: plain is credible.table('copied')
#(access_filter) org = $ORG
source: plain_join is credible.table('copied') extend {
  join_one: other is credible.table('summed') on other.org = org
  where: amount > 1
}
#(access_filter) renamed in $ORGS
source: other_name is credible.table('copied')
source: plain_where is credible.table('copied') extend { where: org = $ORG }
#(access_filter) org = $ORG
source: chained is credible.table('summed')
#(authorize) $ORG = 'a'
source: no_field is credible.table('copied')

#(access_filter) org_text = $ORG
source: computed_there is credible.table('copied')
#(access_filter) org_lower = $ORG
source: computed_here is credible.table('copied') extend {
  dimension: org_lower is lower(org)
}
source: computed_where is credible.table('copied') extend {
  where: lower(org) = $ORG
}
#(access_filter) org_text = $ORG
source: computed_before is credible.table('summed')
#(access_filter) org = $ORG
source: other_condition is credible.table('copied') extend {
  where: amount + 1 > 1
}
#(access_filter) org = $ORG
source: join_here is credible.table('copied') extend {
  join_one: other is credible.table('summed') on other.org = org_text
}
#(access_filter) org = $ORG
source: join_before is credible.table('joined')

#(extract) into="credible.own"
#(access_filter) org_text = $ORG
source: own is raw -> {
  select: id
    #(column) compare="exact"
    org_text
}
`;
const WARNED: Record<string, string> = {
   computed_there: "credible.copied",
   computed_here: "credible.copied",
   computed_where: "credible.copied",
   computed_before: "credible.summed",
   other_condition: "credible.copied",
   join_here: "credible.copied, credible.summed",
   join_before: "credible.joined",
   own: "credible.own",
};
const NOT_WARNED = [
   "plain",
   "plain_join",
   "other_name",
   "plain_where",
   "chained",
   "no_field",
];

describe.skipIf(!URL)("an access rule over an extract", () => {
   let x: ExtractEnvironment;
   beforeAll(async () => {
      x = await openExtractEnvironment({
         postgresUrl: URL!,
         postgresOrigin: true,
      });
      await x.origin(
         "CREATE TABLE public.orders (id bigint, org text, amount numeric(12,2))",
         "INSERT INTO public.orders VALUES (1, 'a', 10.00), (2, 'b', 20.00)",
      );
      expect(
         await x.addPackage("rules", { "m.malloy": MODEL }),
      ).toBeUndefined();
   }, 120_000);
   afterAll(async () => {
      await x?.close();
   });

   it("is warned of where it compares no stored column that is copied unchanged", async () => {
      const pkg = await x.environment.getPackage(parsePackageName("rules"));
      const warnings = pkg
         .getPackageMetadata({ accessRuleWarnings: true })
         .warnings!.filter(({ code }) => code === CODE);
      expect(warnings.map(({ subject }) => subject!).sort()).toEqual(
         Object.keys(WARNED).sort(),
      );
      for (const { subject, ...warning } of warnings) {
         expect(warning).toEqual({
            model: "m.malloy",
            severity: "warn",
            code: CODE,
            message:
               `The access rule of source "${subject}" is applied to the copy of extract ${WARNED[
                  subject!
               ]!.split(", ")
                  .map((one) => `"${one}"`)
                  .join(
                     ", ",
                  )}. The rule, another condition, or a join, of the source or of the extract's query, compares something else than a stored column that is copied unchanged. ` +
               "Compare plain, stored columns of real tables, not of a view and not a computed value, and select them as they are in the extract's query. " +
               "This matters for access control: change it before you rely on the rule. The extract is built and read as before.",
         });
      }
   });

   it("leaves the extracts to load, build and answer as before", async () => {
      expect(await x.refusedCodes("rules")).toEqual([]);
      const run = await x.build("rules");
      expect(run.status).toBe("MANIFEST_FILE_READY");
      for (const name of [...Object.keys(WARNED), ...NOT_WARNED]) {
         const outcome = await x.run(
            "rules",
            "m.malloy",
            `run: ${name} -> { aggregate: n is count() }`,
            { ORG: "a", ORGS: ["a"] },
         );
         if ("error" in outcome) throw new Error(`${name}: ${outcome.error}`);
         const { rows, servedBy } = outcome.answer;
         expect({ name, rows, servedBy }).toEqual({
            name,
            rows: [{ n: name === "no_field" ? 2 : 1 }],
            servedBy: "extract" as never,
         });
      }
   }, 120_000);
});
