// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { writePackageFiles } from "../../test_helpers/temp_package";

const ROWS = `duckdb.sql("select * from (values (1,'east'),(2,'west')) as t(id, region)")`;
const MODEL = `##! experimental { persistence access_modifiers givens }
given: REGION :: string
source: flights is ${ROWS} extend {
  measure: n is count()
  #(materialize)
  view: by_region is { group_by: region; aggregate: n }
}
source: extended is flights extend {}
source: joined is ${ROWS} extend { join_one: flights on id = flights.id }
#(access_filter) region = $REGION
source: ruled is flights extend {}
source: unrelated is ${ROWS}
#(materialize)
query: regions is flights -> { group_by: region; aggregate: n }
`;

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer();
});
afterEach(() => stand.close());

const AWAITS = ["awaiting_build", undefined];

describe("whether the published surface reaches a stored view and a stored query", () => {
   for (const [published, expected] of [
      ["flights", AWAITS],
      ["extended", AWAITS],
      ["joined", AWAITS],
      ["regions", AWAITS],
      ["ruled", AWAITS],
      ["unrelated", ["live", "unreachable"]],
   ] as const) {
      it(`says ${expected[1] ?? expected[0]} with only ${published} published`, async () => {
         const versions = stand.server.environment.getVersionService()!;
         await versions.publish(
            "pkg",
            async (staging) =>
               void writePackageFiles(
                  staging,
                  {
                     "m.malloy": MODEL,
                     "index.malloy": `import "m.malloy"\nexport { ${published} }\n`,
                  },
                  { manifest: { name: "pkg", version: "1.0.0" } },
               ),
            { sourceLocation: "test", promotion: "on-publish" },
         );
         const { loaded } = (await versions.getLoaded("pkg", "1.0.0"))!;
         expect(
            loaded
               .materialization()
               .serveVerdicts()
               .map(({ verdict, reason }) => [verdict, reason]),
         ).toEqual([expected, expected] as never);
         expect(
            (loaded.getPackageMetadata().warnings ?? []).filter(
               ({ code }) => code === "materialization-unreachable",
            ),
         ).toHaveLength(expected[1] === "unreachable" ? 2 : 0);
      });
   }
});
