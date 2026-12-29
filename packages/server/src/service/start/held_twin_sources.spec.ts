// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two stored sources with the same SQL, each with a table of its own: Malloy
 * has one key for both, and no query or build reads one's table for the other.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { withModel } from "../package/load_package";

/** `base` is stored too, and each of `one` and `two` is built from it. */
const modelOf = ({ base = "", one = "", two = "" }) => `
source: orders is warehouse.table('orders') extend { measure: n is count() }
${base}
source: base is orders -> { group_by: region; aggregate: n }
#(materialize) name="one" ${one}
source: one is base -> { group_by: region; aggregate: t is n.sum() }
#(materialize) name="two" ${two}
source: two is base -> { group_by: region; aggregate: t is n.sum() }
source: two_more is two extend { measure: total is t.sum() }
source: both is orders extend {
   join_one: one on region = one.region
   join_one: two on region = two.region
}
query: of_two is two -> { select: t }
#(materialize) name="over_two"
source: over_two is two -> { group_by: region; aggregate: s is t.sum() }`;
const REFUSE = "freshness.window=1h freshness.fallback=refuse";

const ASKED = {
   one: "run: one -> { select: t }",
   two: "run: two -> { select: t }",
   extended: "run: two_more -> { aggregate: total }",
   named: "run: of_two",
   joined:
      'run: both -> { where: region = "east"; group_by: a is one.t, b is two.t }',
   built: "run: over_two -> { select: s }",
};

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer();
});
afterEach(() => stand.close());

/** Publishes `model`, and binds the tables that a host names for `sources`. */
async function bound(model: string, rows: Record<string, number>) {
   const { server, directory } = stand;
   const pkg = await server.publish({ "m.malloy": model });
   const planned = Object.values(pkg.getBuildPlan()!.sources!);
   const entries: Record<string, unknown> = {};
   for (const [sourceName, value] of Object.entries(rows)) {
      const { sourceEntityId } = planned.find((s) => s.name === sourceName)!;
      const measure = sourceName === "base" ? "n" : "t";
      const physicalTableName = `host_${sourceName}`;
      await server.warehouse.runSQL(
         `CREATE TABLE ${physicalTableName} AS SELECT 'east' AS region, ${value}::BIGINT AS ${measure}`,
      );
      entries[sourceEntityId!] = {
         ...withNativeSchema(
            {
               sourceEntityId,
               sourceName,
               physicalTableName,
               connectionName: "warehouse",
            },
            [
               { name: "region", type: "VARCHAR" },
               { name: measure, type: "BIGINT" },
            ],
         ),
         dataAsOf: new Date().toISOString(),
      };
   }
   const file = path.join(directory, "manifest.json");
   fs.writeFileSync(file, JSON.stringify({ strict: false, entries }));
   const versions = server.environment.getVersionService()!;
   await versions.setManifest("pkg", "1.0.0", file);
   const { loaded } = (await versions.getLoaded("pkg", "1.0.0"))!;
   const answers: Record<string, unknown> = {};
   for (const [name, query] of Object.entries(ASKED)) {
      const { rows, refused } = (await withModel(loaded, "m.malloy", (model) =>
         answerTo(model!, query),
      )) as { rows?: string[]; refused?: { message: string } };
      answers[name] = refused?.message.split(".")[0] ?? rows;
   }
   return answers;
}

const unbuilt = (source: string) =>
   `Source ${source} is refused: no stored table of it is built yet`;

describe("two stored sources with the same SQL", () => {
   const TWO = {
      two: ['{"t":222}'],
      extended: ['{"total":222}'],
      named: ['{"t":222}'],
      built: ['{"s":222}'],
   };
   const BOTH = { ...TWO, one: ['{"t":111}'], joined: ['{"a":111,"b":222}'] };

   it("are each answered from the table that a host names for it", async () => {
      expect(await bound(modelOf({}), { one: 111, two: 222 })).toEqual(BOTH);
   }, 60_000);

   it("are each answered so where neither, nor what they are built from, answers live", async () => {
      const model = modelOf({
         base: `#(materialize) name="base" ${REFUSE}`,
         one: REFUSE,
         two: REFUSE,
      });
      expect(await bound(model, { one: 111, two: 222 })).toEqual(BOTH);
   }, 60_000);

   it("lend each other no table where one has none and never answers live", async () => {
      expect(await bound(modelOf({ one: REFUSE }), { two: 222 })).toEqual({
         ...TWO,
         one: unbuilt("one"),
         joined: unbuilt("one"),
      });
   }, 60_000);

   it("are each built, and read by a build, as a table of its own", async () => {
      const { server } = stand;
      await server.publish({ "m.malloy": modelOf({}) });
      const ran = spyOn(server.warehouse, "runSQL");
      expect(await server.build()).toMatchObject({ failures: [] });
      const [built] = ran.mock.calls
         .map(([sql]) => sql)
         .filter(
            (sql) => /CREATE .*over_two/i.test(sql) && /SELECT/i.test(sql),
         );
      expect(built).toMatch(/FROM "?two/);
      expect(built).not.toMatch(/FROM "?one/);
   }, 60_000);
});
