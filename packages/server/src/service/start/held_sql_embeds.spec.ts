// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `.sql()` source with a stored source inside its text, `%{ … }`, in a held
 * version: it reads that source live until its table is built, and from the
 * table afterwards, and is judged as its author wrote it.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { heldServer } from "../../test_helpers/held_server";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { withModel } from "../package/load_package";

const NAME = {
   environmentName: "e1",
   packageName: "pkg",
   versionId: "1.0.0",
};
const MODEL = `##! experimental.sql_functions
source: o is warehouse.table('orders') extend { measure: n is count() }
#(materialize)
source: totals is o -> { group_by: region; aggregate: n }
source: text is warehouse.sql("""SELECT * FROM (%{ totals -> { select: * } }) x""")
source: extended is text extend { measure: total is n.sum() }
source: joined is o extend { join_one: text on region = text.region }
#(materialize)
source: over_text is text -> { group_by: region; aggregate: t is n.sum() }`;

const ALL = "run: text -> { select: region, n; order_by: region }";
const ASKED = {
   text: ALL,
   extended: "run: extended -> { aggregate: total }",
   joined: "run: joined -> { group_by: region, text.n; order_by: region }",
};

let stand: Awaited<ReturnType<typeof heldServer>>;
beforeEach(async () => {
   stand = await heldServer();
});
afterEach(() => stand.close());

const versions = () => stand.server.environment.getVersionService()!;

async function answer(query: string, givens?: Record<string, unknown>) {
   const { loaded } = (await versions().getLoaded("pkg", "1.0.0"))!;
   return withModel(loaded, "m.malloy", (model) =>
      answerTo(model!, query, givens as never),
   );
}

async function answers(): Promise<Record<string, unknown>> {
   const all: Record<string, unknown> = {};
   for (const [name, query] of Object.entries(ASKED)) {
      const { rows, refused, servedFrom } = (await answer(query)) as {
         rows?: string[];
         refused?: unknown;
         servedFrom?: unknown;
      };
      all[name] = refused ?? [
         servedFrom,
         ...rows!.map((r) => r.replaceAll('"', "")),
      ];
   }
   return all;
}

const LIVE = ["{region:east,n:2}", "{region:west,n:1}"];

describe("an SQL text over a stored source", () => {
   it("answers live, then from the table once it is built, and after another load", async () => {
      await stand.server.publish({ "m.malloy": MODEL });
      const answered = (from: string | null) => ({
         text: [from, ...LIVE],
         extended: [from, "{total:3}"],
         joined: [from, ...LIVE],
      });
      expect(await answers()).toEqual(answered(null));

      const run = await stand.server.build();
      expect(run).toMatchObject({ failures: [] });
      expect(run.built).toHaveLength(2);
      expect(await answers()).toEqual(answered("database"));

      const held = async () =>
         (await versions().getLoaded("pkg", "1.0.0"))!.loaded;
      const before = await held();
      stand.held.release(NAME);
      unloadVersion(stand.server.environment, "pkg", "1.0.0");
      expect(await held()).not.toBe(before);
      expect(await answers()).toEqual(answered("database"));
   }, 60_000);

   it("reads the table that a host's manifest names", async () => {
      const { warehouse } = stand.server;
      const pkg = await stand.server.publish({ "m.malloy": MODEL });
      const { sourceEntityId } = Object.values(
         pkg.getBuildPlan()!.sources!,
      ).find(({ name }) => name === "totals")!;
      await warehouse.runSQL(
         "CREATE TABLE theirs AS SELECT 'north' AS region, 7::BIGINT AS n",
      );
      const file = path.join(stand.directory, "manifest.json");
      const entry = withNativeSchema(
         {
            sourceEntityId,
            sourceName: "totals",
            physicalTableName: "theirs",
            connectionName: "warehouse",
         },
         [
            { name: "region", type: "VARCHAR" },
            { name: "n", type: "BIGINT" },
         ],
      );
      fs.writeFileSync(
         file,
         JSON.stringify({
            strict: false,
            entries: {
               [sourceEntityId!]: {
                  ...entry,
                  dataAsOf: new Date().toISOString(),
               },
            },
         }),
      );
      await versions().setManifest("pkg", "1.0.0", file);
      expect(await answers()).toMatchObject({
         text: ["database", "{region:north,n:7}"],
         extended: ["database", "{total:7}"],
      });
   }, 60_000);

   it("gives an extract the table of the source inside it, not that of another with the same SQL", async () => {
      const { warehouse } = stand.server;
      const pkg = await stand.server.publish({
         "m.malloy": MODEL.replace(
            "#(materialize)\nsource: totals is",
            `#(materialize) name="twin"
source: twin is o -> { group_by: region; aggregate: n }
#(materialize) name="totals"
source: totals is`,
         ),
      });
      const planned = Object.values(pkg.getBuildPlan()!.sources!);
      const entries: Parameters<typeof pkg.storedReadOf>[1] = {};
      for (const [sourceName, n] of [
         ["twin", 111],
         ["totals", 222],
      ] as const) {
         const physicalTableName = `their_${sourceName}`;
         await warehouse.runSQL(
            `CREATE TABLE ${physicalTableName} AS SELECT 'east' AS region, ${n}::BIGINT AS n`,
         );
         const sourceEntityId = planned.find(
            ({ name }) => name === sourceName,
         )!.sourceEntityId!;
         entries[sourceEntityId] = {
            ...withNativeSchema(
               {
                  sourceEntityId,
                  sourceName,
                  physicalTableName,
                  connectionName: "warehouse",
               },
               [
                  { name: "region", type: "VARCHAR" },
                  { name: "n", type: "BIGINT" },
               ],
            ),
            dataAsOf: new Date().toISOString(),
         };
      }
      for (const queryExpression of [
         "text -> { select: region, n }",
         "extended -> { group_by: region; aggregate: total }",
         "joined -> { group_by: region, text.n; where: region = 'east' }",
      ]) {
         const read = await pkg.storedReadOf(
            { modelPath: "m.malloy", queryExpression } as never,
            entries,
         );
         expect(read).toHaveProperty("sql");
         const { rows } = await warehouse.runSQL((read as { sql: string }).sql);
         expect(rows.map((row) => Object.values(row!).map(String))).toEqual([
            ["east", "222"],
         ]);
      }
   }, 60_000);

   it("is refused while a source inside it that never answers live has no table", async () => {
      await stand.server.publish({
         "m.malloy": MODEL.replace(
            "#(materialize)",
            "#(materialize) freshness.window=1h freshness.fallback=refuse",
         ),
      });
      const refused = () =>
         answer(ALL) as Promise<{ refused?: { message: string } }>;
      expect((await refused()).refused?.message).toContain("no stored table");
   }, 60_000);

   it("is refused once what its text reads has changed, though the source inside it answers", async () => {
      await stand.server.publish({ "m.malloy": MODEL });
      await stand.server.build();
      await stand.server.warehouse.runSQL(
         "ALTER TABLE orders DROP COLUMN region",
      );
      const { loaded } = (await versions().getLoaded("pkg", "1.0.0"))!;
      await loaded.checkInputs?.();
      expect(await answer(ALL)).toHaveProperty("refused");
      expect(
         (await answer(
            "run: totals -> { select: *; order_by: region }",
         )) as object,
      ).toMatchObject({ servedFrom: "database" });
   }, 60_000);
});
