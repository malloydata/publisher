// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source over a column that fails to compute for a row which the source
 * leaves out: the way its database compares the column's text is read without a row,
 * and the source answers with the same rows from its table as live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { Connection } from "@malloydata/malloy";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { withModel } from "../package/load_package";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

const FILES = {
   "orders.malloy": `source: orders is pg.table('public.first_value_fails')
source: live is orders -> { where: n > 1; group_by: label }
#(materialize)
source: kept is orders -> { where: n > 1; group_by: label }`,
};

describe.skipIf(!url)("a column whose first value fails", () => {
   let stand: HeldServer;
   let run: (sql: string) => Promise<unknown>;
   beforeAll(async () => {
      stand = await heldServer(undefined, undefined, [
         {
            name: "pg",
            type: "postgres",
            postgresConnection: { connectionString: url },
         },
      ]);
      const connection = (await stand.server.environment.getMalloyConnection(
         "pg",
      )) as Connection;
      run = (sql) => connection.runSQL(sql);
      await run(`CREATE VIEW public.first_value_fails AS
         SELECT n, CASE WHEN n = 1 THEN (1 / (n - 1))::text ELSE 'label ' || n END AS label
         FROM generate_series(1, 4) AS t(n)`);
   });
   afterAll(async () => {
      await run?.("DROP VIEW IF EXISTS public.first_value_fails");
      await stand?.close();
   });

   it("gives the same rows from the table as live, filtered and grouped by its text too", async () => {
      await stand.server.publish(FILES);
      expect(await stand.server.build()).toMatchObject({ failures: [] });
      const pkg = await stand.server.loaded();
      for (const query of [
         "{ select: * }",
         "{ where: label = 'label 3'; group_by: label }",
         "{ where: label > 'label 2'; group_by: label }",
         "{ group_by: label; aggregate: c is count() }",
      ]) {
         const [stored, live] = await withModel(
            pkg,
            "orders.malloy",
            async (model) => [
               await answerTo(model!, `run: kept -> ${query}`),
               await answerTo(model!, `run: live -> ${query}`),
            ],
         );
         const { rows } = live as { rows: string[] };
         expect(rows.length).toBeGreaterThan(0);
         expect(stored).toMatchObject({ servedFrom: "database", rows });
         expect(live).toMatchObject({ servedFrom: null });
      }
   }, 60_000);
});
