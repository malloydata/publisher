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
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";
import type { StartingEnvironment } from "../environment/environment";
import { withModel } from "../package/load_package";
import { packageLoadProblems } from "../server_root/environment_store";
import * as fs from "fs";
import * as path from "path";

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
   stand = await heldServer(undefined, () => ({ connections }));
});
/** The connections as their settings have them. */
const connections = () =>
   [
      {
         name: "warehouse",
         type: "bigquery",
         bigqueryConnection: { defaultProjectId: project },
      },
   ] as ReturnType<StartingEnvironment["connections"]>;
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

it("refuses it in a package with no version, until the project is set back or the package is reloaded", async () => {
   const { environment, warehouse } = stand.server;
   for (const [at, rows] of [
      ["p", 2],
      ["q", 5],
   ] as const) {
      await warehouse.runSQL(`ATTACH ':memory:' AS ${at}`);
      await warehouse.runSQL(`CREATE SCHEMA ${at}.d`);
      await warehouse.runSQL(
         `CREATE TABLE ${at}.d.users AS SELECT * FROM range(${rows}) t(id)`,
      );
   }
   // As BigQuery's client does, it reads a name of two parts in its project, and says so.
   const read = warehouse.fetchSchemaForTables.bind(warehouse);
   const asked = spyOn(warehouse, "fetchSchemaForTables").mockImplementation(
      async (tables, ...rest) => {
         const at = Object.fromEntries(
            Object.keys(tables).map((key) => [key, `${project}.d.users`]),
         );
         const { schemas, errors } = await read(at, ...rest);
         return {
            errors,
            schemas: Object.fromEntries(
               Object.entries(schemas).map(([key, schema]) => [
                  key,
                  { ...schema, dialect: "standardsql" },
               ]),
            ),
         };
      },
   );
   const own = environment.checkedConnections.bind(environment);
   const settings = spyOn(environment, "checkedConnections").mockImplementation(
      () => ({
         ...own(),
         edits: () => project.charCodeAt(0),
         settings: (name) => {
            const config = connections().find((each) => each.name === name);
            return config && { config, editedAt: new Date(0) };
         },
      }),
   );
   try {
      const folder = path.join(fs.realpathSync(stand.directory), "source");
      writePackageFiles(
         folder,
         {
            "users.malloy":
               "source: users is warehouse.table('d.users')\nsource: one is warehouse.sql('SELECT 1 AS id')",
         },
         { manifest: { name: "dev" } },
      );
      await environment.setLiveRoot("dev", folder);
      await environment.addPackage("dev");
      const ask = async (source: string) =>
         withModel(
            await environment.getPackage(parsePackageName("dev")),
            "users.malloy",
            (model) =>
               answerTo(
                  model!,
                  `run: ${source} -> { aggregate: n is count() }`,
                  {},
               ),
         );
      const told = () =>
         packageLoadProblems("e", environment).map(({ message }) => message);
      expect(await ask("users")).toMatchObject({ rows: ['{"n":2}'] });
      expect(told()).toEqual([]);

      project = "q";
      expect(await ask("users")).toMatchObject({
         refused: {
            name: "SourceRefusedError",
            message:
               "Source users is refused: a table name that it uses leads to another table now. The settings of its connection send the name elsewhere than when the package was loaded. Set them back, and the package answers again with no reload. Or reload the package, which then reads the table that the name leads to now.",
         },
      });
      expect(await ask("one")).toMatchObject({ rows: ['{"n":1}'] });
      expect(told()).toEqual([
         expect.stringContaining('Connection "warehouse" changed since'),
      ]);

      project = "p";
      expect(await ask("users")).toMatchObject({ rows: ['{"n":2}'] });
      expect(told()).toEqual([]);

      project = "q";
      await environment.getPackage(parsePackageName("dev"), true, {
         refreshSchemas: true,
      });
      expect(await ask("users")).toMatchObject({ rows: ['{"n":5}'] });
      expect(told()).toEqual([]);
   } finally {
      asked.mockRestore();
      settings.mockRestore();
   }
}, 60_000);
