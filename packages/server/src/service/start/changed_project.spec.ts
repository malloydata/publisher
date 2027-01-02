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
import { SaveStore } from "../compile/saves/save_store";
import { VersionFiles } from "../compile/saves/version_file";
import type { VersionRecord } from "../compile/saves/version_record";
import { managedSchemas } from "../connections/connection_type";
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
/** Runs once, as a load reads the table. */
let onRead: (() => void) | undefined;
beforeEach(async () => {
   project = "p";
   onRead = undefined;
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

const REFUSED = {
   refused: {
      name: "SourceRefusedError",
      message: expect.stringContaining("leads to another table now"),
   },
};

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

it("makes a lost save again at the place in the contract, under its key, and captures nothing", async () => {
   await publish();
   await stand.restart();
   const contract = () =>
      stand.server.store.getWholeVersionContract!(...STORED);
   const before = { contract: await contract(), key: keyHeld() };
   const save = (key: string) => new SaveStore(stand.directory).get(key);

   project = "q";
   for (const loseMore of [false, true]) {
      const { files } = versionHeld();
      await new SaveStore(stand.directory).delete(files[0]!.key!);
      // As in an environment that never held the version: it has the contract alone.
      if (loseMore) {
         await new VersionFiles(stand.directory).store.delete(keyHeld());
      }
      expect(await stand.restart()).toBe(1);
      expect(await ask()).toMatchObject(REFUSED);
      expect(keyHeld()).toBe(before.key);
      expect((await save(files[0]!.key!)).found).toBe(true);
      expect(await contract()).toEqual(before.contract);
   }

   project = "p";
   expect(await ask()).toMatchObject({ rows: ['{"n":2}'] });
}, 60_000);

const versionHeld = () => {
   const [version] = stand.held.all();
   if (version?.state !== "loaded") throw new Error(JSON.stringify(version));
   return (version.record as VersionRecord).current.compiled!.version;
};
const keyHeld = () => {
   const [version] = stand.held.all();
   if (version?.state !== "loaded") throw new Error(JSON.stringify(version));
   return (version.record as VersionRecord).current.compiled!.key;
};

/**
 * Serves `files` as a package with no version, over `d.users` of 2 rows in `p`, and of 5
 * in `q`. As a managed database, `project` is its storage destination, and a run can build.
 */
async function servedWithNoVersion(
   files: Record<string, string>,
   type: "bigquery" | "ducklake" = "bigquery",
) {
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
         onRead?.();
         onRead = undefined;
         return {
            errors,
            schemas: Object.fromEntries(
               Object.entries(schemas).map(([key, schema]) => [
                  key,
                  type === "bigquery"
                     ? { ...schema, dialect: "standardsql" }
                     : schema,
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
            if (!config) return undefined;
            const editedAt = new Date(0);
            if (type === "bigquery") return { config, editedAt };
            return {
               config: { ...config, type },
               editedAt,
               movesTo: () => ({
                  connection: name,
                  destination: project,
                  schemas: managedSchemas(["d"]),
               }),
            };
         },
      }),
   );
   const folder = path.join(fs.realpathSync(stand.directory), "source");
   writePackageFiles(folder, files, { manifest: { name: "dev" } });
   await environment.setLiveRoot("dev", folder);
   await environment.addPackage("dev");
   const name = parsePackageName("dev");
   return {
      pkg: () => environment.getPackage(name),
      reload: () =>
         environment.getPackage(name, true, { refreshSchemas: true }),
      ask: async (source: string) =>
         withModel(
            await environment.getPackage(name),
            "users.malloy",
            (model) =>
               answerTo(
                  model!,
                  `run: ${source} -> { aggregate: n is count() }`,
                  {},
               ),
         ),
      told: () =>
         packageLoadProblems("e", environment).map(({ message }) => message),
      restore() {
         asked.mockRestore();
         settings.mockRestore();
      },
   };
}

it("refuses it in a package with no version, until the project is set back or the package is reloaded", async () => {
   const { ask, told, reload, restore } = await servedWithNoVersion({
      "users.malloy":
         "source: users is warehouse.table('d.users')\nsource: one is warehouse.sql('SELECT 1 AS id')",
   });
   try {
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
      await reload();
      expect(await ask("users")).toMatchObject({ rows: ['{"n":5}'] });
      expect(told()).toEqual([]);
   } finally {
      restore();
   }
}, 60_000);

it("builds nothing of it in a package with no version, and shows no SQL over it, until either is done", async () => {
   const { environment, build } = stand.server;
   const { pkg, ask, reload, restore } = await servedWithNoVersion(
      {
         "users.malloy": `##! experimental.persistence
source: users is warehouse.table('d.users')
#(materialize) name="stored"
source: stored is users -> { group_by: id }
source: text is warehouse.sql("""SELECT * FROM (%{ stored -> { select: id } }) AS x""")
source: live_text is warehouse.sql("""SELECT * FROM (%{ users -> { select: id } }) AS x""")
source: one is warehouse.sql('SELECT 1 AS id')`,
      },
      "ducklake",
   );
   const shown = async (source: string) =>
      (
         await environment.compileSource(
            "dev",
            "users.malloy",
            `run: ${source} -> { select: id }`,
            true,
         )
      ).sql;
   const addresses = async () =>
      Object.values((await pkg()).getBuildPlan()?.sources ?? {}).map(
         ({ sourceEntityId }) => sourceEntityId,
      );
   const TWO = { rows: ['{"n":2}'] };
   try {
      expect(await build("dev")).toMatchObject({
         built: [expect.stringMatching(/^stored /)],
         failures: [],
      });
      expect(await ask("stored")).toMatchObject(TWO);
      expect(await ask("text")).toMatchObject(TWO);
      expect(await shown("users")).toContain("users");
      const loaded = await pkg();
      const planned = await addresses();
      expect(planned).toHaveLength(1);

      project = "q";
      expect(await build("dev")).toMatchObject({
         built: [],
         failures: [expect.stringContaining("leads to another table now")],
      });
      expect(await ask("stored")).toMatchObject(TWO);
      // Its text reads the stored table, which is the one built before.
      expect(await ask("text")).toMatchObject(TWO);
      expect(await ask("live_text")).toMatchObject(REFUSED);
      expect(await shown("users")).toBeUndefined();
      expect(await shown("one")).toContain("SELECT 1");
      // A run that finds other addresses than the plan's loads nothing again.
      expect(
         await loaded
            .replanWhereDefinitionChanged(planned as string[])
            .catch(() => false),
      ).toBe(false);
      expect(await pkg()).toBe(loaded);
      expect(await ask("users")).toMatchObject(REFUSED);

      project = "p";
      expect(await ask("stored")).toMatchObject(TWO);
      expect(await addresses()).toEqual(planned);

      // An edit comes while a run loads it again.
      onRead = () => (project = "q");
      await expect(loaded.loadAgainForRun!()).rejects.toThrow(
         "A connection changed since it was loaded",
      );
      expect(onRead).toBeUndefined();
      expect(await pkg()).toBe(loaded);
      expect(await ask("users")).toMatchObject(REFUSED);
      project = "p";
      expect(await ask("users")).toMatchObject(TWO);

      project = "q";
      await reload();
      expect(await build("dev")).toMatchObject({ failures: [] });
      expect(await ask("stored")).toMatchObject({ rows: ['{"n":5}'] });
   } finally {
      restore();
   }
}, 90_000);
