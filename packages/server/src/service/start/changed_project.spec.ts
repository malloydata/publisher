// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A started server whose BigQuery connection is configured for another project: a table
 * written as a dataset and a table would be read there, so what reads it is refused
 * until the project is set back.
 *
 * No BigQuery is asked: a DuckDB stands in for it, and answers its SQL.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import type { StartingEnvironment } from "../environment/environment";
import { withModel } from "../package/load_package";

const STORED = ["env-1", "pkg", "1.0.0"] as const;

let stand: HeldServer;
/** The project that the connection is configured for. */
let project: string;
let quoted: { mockRestore(): void };
beforeEach(async () => {
   project = "p";
   // The class that defines it.
   const common = Object.getPrototypeOf(
      DuckDBConnection.prototype,
   ) as DuckDBConnection;
   const run = common.runSQL;
   quoted = spyOn(common, "runSQL").mockImplementation(function (
      this: DuckDBConnection,
      sql,
      ...of
   ) {
      const own = sql.replace(/`([^`]+)`/g, (_, name: string) =>
         name
            .split(".")
            .map((part) => `"${part}"`)
            .join("."),
      );
      return run.call(this, own, ...of);
   });
   stand = await heldServer(undefined, () => ({
      connections: () =>
         [
            {
               name: "warehouse",
               type: "bigquery",
               bigqueryConnection: { defaultProjectId: project },
            },
         ] as ReturnType<StartingEnvironment["connections"]>,
   }));
});
afterEach(async () => {
   quoted.mockRestore();
   await stand.close();
});

/** Publishes a version whose contract holds its table as BigQuery has it, in `p`. */
async function publish() {
   const { server } = stand;
   for (const sql of [
      "CREATE SCHEMA d",
      "CREATE TABLE d.users AS SELECT * FROM range(2) t(id)",
      "ATTACH ':memory:' AS p",
      "CREATE SCHEMA p.d",
      "CREATE TABLE p.d.users AS SELECT * FROM range(2) t(id)",
   ]) {
      await server.warehouse.runSQL(sql);
   }
   await server.publish({
      "users.malloy": "source: users is warehouse.table('d.users')",
   });
   const { connections: _, ...contract } = await server.contract();
   const [version] = await server.environment.atStart().versions();
   await server.store.deleteVersionContract(...STORED);
   await server.store.putCapturedVersionContract(...STORED, {
      contentHash: version!.contentHash,
      contract: JSON.stringify({
         ...contract,
         inputs: contract.inputs.map((input) => ({
            ...input,
            handle: "p.d.users",
            schema: {
               ...(input.schema as object),
               dialect: "standardsql",
               tablePath: "p.d.users",
            },
         })),
      }),
   });
}

const ask = async () => {
   const { loaded } = (await stand.server.environment
      .getVersionService()!
      .getLoaded("pkg", "1.0.0"))!;
   return withModel(loaded, "users.malloy", (model) =>
      answerTo(model!, "run: users -> { aggregate: n is count() }", {}),
   );
};

it("refuses what reads the table until the project is set back", async () => {
   await publish();
   await stand.restart();
   expect(await ask()).toMatchObject({ rows: ['{"n":2}'] });

   project = "q";
   expect(await ask()).toMatchObject({
      refused: {
         name: "SourceRefusedError",
         message: expect.stringContaining("leads to another table now"),
      },
   });

   project = "p";
   expect(await ask()).toMatchObject({ rows: ['{"n":2}'] });
}, 60_000);
