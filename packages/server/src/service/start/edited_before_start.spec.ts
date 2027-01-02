// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A server starts after its BigQuery connection was edited to another project, with saves
 * lost, or a contract that does not hold every table: what the contract holds for a name
 * stays the table of that name, so what reads it is refused and not built, the contract
 * does not change, and a source that names the new project's table itself is served.
 *
 * No BigQuery is asked: a DuckDB stands in for it, and answers its SQL.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { pollUntil } from "../../test_helpers/poll";
import type { StartingEnvironment } from "../environment/environment";
import {
   connectionConfigOf,
   connectionTypeOf,
} from "../connections/connection_type";
import { setInputCheckModeForTests } from "../inputs/binding_check";
import type { InputContract } from "../inputs/contract";
import { inputRefusalsOf } from "../materialization/run/input_refusals";
import { planForRun } from "../materialization/run/run_plan";
import { sourceDefOf } from "../model/ir/compiled_model";
import { withModel } from "../package/load_package";

const STORED = ["env-1", "pkg", "1.0.0"] as const;

const USERS = `##! experimental.persistence
source: users is warehouse.table('d.users')
#(materialize) name="d.stored_users"
source: stored_users is users -> { group_by: id }
`;
const inFull = (project: string) => `
source: in_full is warehouse.table('${project}.d.users')
#(materialize) name="d.stored_in_full"
source: stored_in_full is in_full -> { group_by: id }
`;

/** Of no table that `users` reads, in its model file and in another. */
const siblingIn = (file: string) =>
   `source: sibling_${file} is warehouse.table('p.d.others')\n`;

/** How Malloy writes the project that a credential alone says. */
const CREDENTIALS = "`{{projectId}}`";

let stand: HeldServer;
/** The project that the connection is configured for. With none, `q` is its credential's. */
let project: string | undefined;
/** The tables that were asked of the connection. */
let reads: string[];
let restores: (() => void)[];

const connections = () =>
   [
      {
         name: "warehouse",
         type: "bigquery",
         bigqueryConnection: { ...(project && { defaultProjectId: project }) },
      },
   ] as ReturnType<StartingEnvironment["connections"]>;

/** `d.users` has 2 rows in project `p`, and 5 in `q`. */
beforeEach(async () => {
   project = "p";
   reads = [];
   restores = [() => setInputCheckModeForTests(undefined)];
   // The class that defines it.
   const common = Object.getPrototypeOf(
      DuckDBConnection.prototype,
   ) as DuckDBConnection;
   const run = common.runSQL;
   const quoted = spyOn(common, "runSQL").mockImplementation(function (
      this: DuckDBConnection,
      sql,
      ...of
   ) {
      const own = sql
         .replaceAll(CREDENTIALS, "q")
         .replace(/`([^`]+)`/g, (_, name: string) =>
            name
               .split(".")
               .map((part) => `"${part}"`)
               .join("."),
         );
      return run.call(this, own, ...of);
   });
   restores.push(() => quoted.mockRestore());
   stand = await heldServer(undefined, () => ({ connections }));

   const { warehouse } = stand.server;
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
   await warehouse.runSQL(
      "CREATE TABLE p.d.others AS SELECT * FROM range(3) t(id)",
   );
   // As BigQuery answers the check of its columns.
   const answer = warehouse.runSQL.bind(warehouse);
   warehouse.runSQL = (async (sql: string, ...of: []) => {
      if (!/information_schema/i.test(sql)) return answer(sql, ...of);
      const rows = ["users", "others"]
         .filter((name) => sql.includes(`'${name}'`))
         .map((table_name) => ({
            table_name,
            column_name: "id",
            data_type: "INT64",
         }));
      return { rows, totalRows: rows.length };
   }) as typeof warehouse.runSQL;
   Object.defineProperty(warehouse, "dialectName", { value: "standardsql" });
   // As BigQuery's client does, it reads a name of two parts in its project, and says so.
   const read = warehouse.fetchSchemaForTables.bind(warehouse);
   warehouse.fetchSchemaForTables = async (tables, ...rest) => {
      reads.push(...Object.values(tables));
      const at = Object.entries(tables).map(([key, table]) => [
         key,
         table.startsWith("d.") ? `${project ?? "q"}.${table}` : table,
      ]);
      const { schemas, errors } = await read(Object.fromEntries(at), ...rest);
      const typed = Object.entries(schemas).map(([key, schema]) => [
         key,
         {
            ...schema,
            dialect: "standardsql",
            ...(!project &&
               tables[key]!.startsWith("d.") && {
                  tablePath: `${CREDENTIALS}.${tables[key]}`,
               }),
         },
      ]);
      return { errors, schemas: Object.fromEntries(typed) };
   };
   await setProject("p");
});
afterEach(async () => {
   for (const restore of restores.reverse()) restore();
   await stand?.close();
});

/** Publishes `model`, and keeps of its contract what `held` gives for each input. */
async function publish(
   model: string,
   publisher: string,
   held: (
      input: InputContract,
   ) => InputContract | InputContract[] | undefined = (input) => input,
   files: Record<string, string> = {},
) {
   const { server } = stand;
   await server.publish({ "users.malloy": model, ...files });
   const { connections: _, ...contract } = await server.contract();
   const [version] = await server.environment.atStart().versions();
   await server.store.deleteVersionContract(...STORED);
   await server.store.putCapturedVersionContract(...STORED, {
      contentHash: version!.contentHash,
      contract: JSON.stringify({
         ...contract,
         capturedBy: { publisher },
         inputs: contract.inputs.flatMap((input) => held(input) ?? []),
      }),
   });
   reads.length = 0;
}

/**
 * The connection names project `to` now, or none. Its settings say so at each lookup, a
 * capture's too, or it would say that it is a DuckDB, whose names nothing leads elsewhere.
 */
async function setProject(to: string | undefined) {
   project = to;
   const lookup = () =>
      stand.server.environment
         .atStart()
         .malloyConfig()
         .connections.lookupConnection("warehouse");
   Object.assign(connectionConfigOf(await lookup())!, connections()[0]);
   expect(connectionTypeOf(await lookup())).toBe("bigquery");
}

/** As on a new server, whose folder holds the packages alone. */
function loseSaves() {
   for (const name of fs.readdirSync(stand.directory)) {
      if (name === "env") continue;
      fs.rmSync(path.join(stand.directory, name), { recursive: true });
   }
}

const loaded = async () =>
   (await stand.server.environment
      .getVersionService()!
      .getLoaded("pkg", "1.0.0"))!.loaded;
const ask = async (source: string, file = "users.malloy") =>
   withModel(await loaded(), file, (model) =>
      answerTo(model!, `run: ${source} -> { aggregate: n is count() }`, {}),
   );
const handles = async () =>
   (await loaded()).getInputContract()?.inputs.map(({ handle }) => handle);

/** What a run builds each table from, and why it may not. */
async function planned() {
   const pkg = await loaded();
   const { runPlan } = await planForRun(pkg as never, undefined, "pkg");
   const ids = Object.keys(runPlan.tables);
   const { sources } = await inputRefusalsOf(
      pkg as never,
      runPlan,
      ids.map((sourceID) => ({
         sourceID,
         sourceEntityId: sourceID,
      })) as never,
      [],
   );
   return Object.fromEntries(
      Object.entries(runPlan.tables).map(([id, { source }]) => {
         const refusal = sources.get(id) as
            | { finding?: { code: string } }
            | undefined;
         const [from] = /\w\.d\.users/.exec(
            JSON.stringify(sourceDefOf(source)),
         )!;
         return [source.name, [from, refusal?.finding?.code]];
      }),
   );
}

/** As a server finds its saves after their files were damaged. */
function damageSaves() {
   for (const entry of fs.readdirSync(stand.directory, {
      withFileTypes: true,
      recursive: true,
   })) {
      if (entry.isFile()) {
         fs.writeFileSync(path.join(entry.parentPath, entry.name), "x");
      }
   }
}

const REFUSED = {
   refused: {
      name: "SourceRefusedError",
      message: expect.stringContaining("leads to another table now"),
   },
};
const ELSEWHERE = "load-table-resolves-elsewhere";

/** Over some restarts, `users` is refused, and the contract holds `tables`. */
async function staysRefused(tables: string[]) {
   for (const _ of [1, 2, 3]) {
      await stand.restart();
      expect(await ask("users")).toMatchObject(REFUSED);
      expect(await handles()).toEqual(tables);
   }
}

describe.each(["enforce", "observe"] as const)("under %s", (mode) => {
   beforeEach(() => setInputCheckModeForTests(mode));

   it.each(["0.30.0", "0.33.0"])(
      "a contract of %s is read, and not the project of now, with the saves lost too",
      async (publisher) => {
         await publish(USERS, publisher);
         await setProject("q");
         await staysRefused(["p.d.users"]);
         damageSaves();
         await staysRefused(["p.d.users"]);
         expect(reads).toEqual([]);
         expect(await planned()).toEqual({
            stored_users: ["p.d.users", ELSEWHERE],
         });

         await setProject("p");
         expect(await ask("users")).toMatchObject({ rows: ['{"n":2}'] });
      },
      60_000,
   );

   it.each(["0.30.0", "0.33.0"])(
      "a table that a contract of %s holds is read while the connection names no project, and with no saves",
      async (publisher) => {
         await publish(USERS, publisher);
         const isRead = async () => {
            for (const source of ["users", "stored_users"]) {
               expect(await ask(source)).toMatchObject({ rows: ['{"n":2}'] });
            }
            expect(await handles()).toEqual(["p.d.users"]);
            expect(await planned()).toEqual({
               stored_users: ["p.d.users", undefined],
            });
            expect(reads).toEqual([]);
         };
         await setProject(undefined);
         loseSaves();
         for (const _ of [1, 2]) {
            await stand.restart();
            await isRead();
         }
         await setProject("p");
         await isRead();
         await stand.restart();
         await isRead();
      },
      60_000,
   );

   describe.each(["0.30.0", "0.33.0"])(
      "a table that a contract of %s holds under two projects",
      (publisher) => {
         const unread = {
            refused: { message: expect.stringContaining("could not be read") },
         };
         const holdsAll = async () =>
            expect((await handles())!.sort()).toEqual([
               "p.d.others",
               "p.d.users",
               "q.d.users",
            ]);
         beforeEach(async () => {
            await publish(
               `${USERS}${siblingIn("users")}`,
               publisher,
               (input) => {
                  if (input.handle !== "p.d.users") return input;
                  const schema = input.schema as object;
                  const handle = "q.d.users";
                  return [
                     input,
                     {
                        ...input,
                        handle,
                        schema: { ...schema, tablePath: handle },
                     },
                  ];
               },
               { "other.malloy": siblingIn("other") },
            );
            await setProject(undefined);
            loseSaves();
         });

         it("keeps its model file from an answer and a plan while the connection names none", async () => {
            for (const _ of [1, 2]) {
               await stand.restart();
               for (const source of [
                  "users",
                  "stored_users",
                  "sibling_users",
               ]) {
                  expect(await ask(source)).toMatchObject(unread);
               }
               expect(await ask("sibling_other", "other.malloy")).toMatchObject(
                  { rows: ['{"n":3}'] },
               );
               expect(await planned()).toEqual({});
               await holdsAll();
            }
            expect(reads).toEqual([]);
         }, 60_000);

         it("is read again once the connection names one", async () => {
            await stand.restart();
            expect(await ask("users")).toMatchObject(unread);
            await setProject("p");
            // As the route tells the versions of a query, which does not wait for the try.
            stand.held.triedByQuery(
               {
                  environmentName: "e1",
                  packageName: "pkg",
                  versionId: "1.0.0",
               },
               new Date(Date.now() + 60 * 60_000),
            );
            expect(await ask("users")).toMatchObject(unread);
            await pollUntil(
               async () => "rows" in ((await ask("users")) as object),
               20_000,
            );
            for (const _ of [1, 2]) {
               for (const source of ["users", "stored_users"]) {
                  expect(await ask(source)).toMatchObject({
                     rows: ['{"n":2}'],
                  });
               }
               expect(await ask("sibling_users")).toMatchObject({
                  rows: ['{"n":3}'],
               });
               expect(await planned()).toEqual({
                  stored_users: ["p.d.users", undefined],
               });
               await holdsAll();
               await stand.restart();
            }
            expect(reads).toEqual([]);
         }, 60_000);
      },
   );

   it("a source that names the new table itself is served and built, beside one that is led there", async () => {
      await publish(`${USERS}${inFull("q")}`, "0.33.0");
      await setProject("q");
      damageSaves();
      await staysRefused(["p.d.users", "q.d.users"]);
      expect(reads).toEqual([]);
      expect(await ask("in_full")).toMatchObject({ rows: ['{"n":5}'] });
      expect(await planned()).toEqual({
         stored_users: ["p.d.users", ELSEWHERE],
         stored_in_full: ["q.d.users", undefined],
      });
   }, 60_000);

   it("a contract that lacks another table is captured for that one alone", async () => {
      await publish(`${USERS}${inFull("q")}`, "0.33.0", (input) =>
         input.handle === "q.d.users" ? undefined : input,
      );
      await setProject("q");
      await staysRefused(["p.d.users", "q.d.users"]);
      expect(new Set(reads)).toEqual(new Set(["q.d.users"]));
      expect(await ask("in_full")).toMatchObject({ rows: ['{"n":5}'] });
      expect(await planned()).toMatchObject({
         stored_users: ["p.d.users", ELSEWHERE],
      });
   }, 60_000);

   it("a name is refused where an old contract has the table in full, and does not say that the name was read there", async () => {
      await publish(`${USERS}${inFull("p")}`, "0.30.0", (input) => {
         const { alsoAskedAs: _, ...rest } = input;
         const schema = {
            ...(input.schema as object),
            name: "warehouse:p.d.users",
         };
         return { ...rest, schema } as InputContract;
      });
      await setProject("q");
      await staysRefused(["p.d.users"]);
      expect(reads).toEqual([]);
   }, 60_000);
});
