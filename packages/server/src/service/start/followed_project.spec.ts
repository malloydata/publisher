// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An environment with `tableMoves: follow` whose BigQuery connection is configured for
 * another project: a published version is compiled again for the tables that its names
 * lead to now, with the columns that it was published with. Nothing of it answers from
 * the project before, nothing is captured, and its contract in the store stays as it is.
 *
 * No BigQuery is asked: a DuckDB stands in for it, and answers its SQL.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../../logger";
import type { TableMoves } from "../../storage/DatabaseInterface";
import { putContractLocation } from "../../test_helpers/contract_location";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { installSettings } from "../../test_helpers/settings_env";
import { connectionConfigOf } from "../connections/connection_type";
import type { StartingEnvironment } from "../environment/environment";
import { setInputCheckModeForTests } from "../inputs/binding_check";
import type { InputContract } from "../inputs/contract";
import * as settingsStep from "../inputs/contract_at_settings";
import { withModel } from "../package/load_package";

const atSettings = settingsStep.contractAtSettings;

const NAME = {
   environmentName: "e1",
   packageName: "pkg",
   versionId: "1.0.0",
};
const STORED = ["env-1", "pkg", "1.0.0"] as const;
const TABLE = /\b[pqr]\.d\.[a-z_]+\b/g;

let stand: HeldServer;
let project: string;
let tableMoves: TableMoves;
let isFolderAway: boolean;
/** The columns that each project's tables have, as their database says. */
let columns: Record<string, { name: string; type: string }[]>;
/** The tables that were asked of the connection, and every SQL that ran on it. */
let reads: string[];
let sent: string[];
let restores: (() => void)[];
/** Called with each SQL before it runs. */
let onSql: (sql: string) => void | Promise<void>;

const connections = () =>
   [
      {
         name: "warehouse",
         type: "bigquery",
         bigqueryConnection: { defaultProjectId: project || undefined },
      },
   ] as ReturnType<StartingEnvironment["connections"]>;

/** `d.users` has 2 rows in project `p`, 5 in `q` and 7 in `r`. */
beforeEach(async () => {
   project = "p";
   tableMoves = "follow";
   isFolderAway = false;
   const same = [
      { name: "id", type: "INT64" },
      { name: "region", type: "STRING" },
   ];
   columns = { p: same, q: same, r: same };
   reads = [];
   sent = [];
   onSql = () => {};
   restores = [() => setInputCheckModeForTests(undefined)];
   const common = Object.getPrototypeOf(
      DuckDBConnection.prototype,
   ) as DuckDBConnection;
   const run = common.runSQL;
   const quoted = spyOn(common, "runSQL").mockImplementation(function (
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
   restores.push(() => quoted.mockRestore());
   stand = await heldServer(undefined, () => ({
      connections,
      tableMoves: () => tableMoves,
      ...(isFolderAway && {
         folderOf: () => Promise.reject(new Error("The folder is away.")),
      }),
   }));

   const { warehouse } = stand.server;
   for (const [at, rows] of [
      ["p", 2],
      ["q", 5],
      ["r", 7],
   ] as const) {
      await warehouse.runSQL(`ATTACH ':memory:' AS ${at}`);
      await warehouse.runSQL(`CREATE SCHEMA ${at}.d`);
      await warehouse.runSQL(
         `CREATE TABLE ${at}.d.users AS SELECT id, 'x' AS region FROM range(${rows}) t(id)`,
      );
   }
   await warehouse.runSQL("CREATE SCHEMA d");
   await warehouse.runSQL("CREATE MACRO generate_uuid() AS uuid()");
   // A dry run is how BigQuery tells the types of an SQL text.
   Object.assign(warehouse, {
      setupSQL: undefined,
      dryRunSQLQuery: async () => ({
         metadata: {
            statistics: {
               query: {
                  statementType: "SELECT",
                  schema: { fields: [{ name: "id", type: "INT64" }] },
               },
            },
         },
      }),
   });
   const answer = warehouse.runSQL.bind(warehouse);
   warehouse.runSQL = (async (sql: string, ...of: []) => {
      if (!sql.includes("VIEW d.users")) sent.push(sql);
      await onSql(sql);
      if (!/information_schema/i.test(sql)) return answer(sql, ...of);
      const [at = project || "p"] = /\b[pqr](?=`?\.)/.exec(sql) ?? [];
      const made = await answer(
         `SELECT table_name, column_name, CASE data_type WHEN 'BIGINT' THEN 'INT64' ELSE 'STRING' END AS data_type
          FROM duckdb_columns() WHERE schema_name = 'd' AND table_name <> 'users'
          AND (database_name = '${at}' OR database_name NOT IN ('p', 'q', 'r'))`,
      );
      const rows = [
         ...columns[at]!.map(({ name, type }) => ({
            table_name: "users",
            column_name: name,
            data_type: type,
         })),
         ...made.rows,
      ].filter(({ table_name }) => sql.includes(`'${table_name}'`));
      return { rows, totalRows: rows.length };
   }) as typeof warehouse.runSQL;
   Object.defineProperty(warehouse, "dialectName", { value: "standardsql" });
   const read = warehouse.fetchSchemaForTables.bind(warehouse);
   warehouse.fetchSchemaForTables = async (tables, ...rest) => {
      reads.push(...Object.values(tables));
      const at = Object.entries(tables).map(([key, table]) => [
         key,
         table.startsWith("d.") ? `${project || "p"}.${table}` : table,
      ]);
      const { schemas, errors } = await read(Object.fromEntries(at), ...rest);
      return {
         errors,
         schemas: Object.fromEntries(
            Object.entries(schemas).map(([key, schema]) => [
               key,
               { ...schema, dialect: "standardsql" },
            ]),
         ),
      };
   };
   await nameProject();
});
afterEach(async () => {
   for (const restore of restores.reverse()) restore();
   await stand?.close();
});

async function nameProject() {
   // Where a text that names no project is read.
   await stand.server.warehouse.runSQL(
      `CREATE OR REPLACE VIEW d.users AS SELECT * FROM ${project || "p"}.d.users`,
   );
   const lookup = await stand.server.environment
      .atStart()
      .malloyConfig()
      .connections.lookupConnection("warehouse");
   Object.assign(connectionConfigOf(lookup)!, connections()[0]);
}

/** Edits the environment as a request does, and answers once the versions were made again. */
async function edit(
   to: { project?: string; tableMoves?: TableMoves },
   { waits = true } = {},
) {
   project = to.project ?? project;
   tableMoves = to.tableMoves ?? tableMoves;
   await nameProject();
   stand.held.connectionsChanged("e1", new Set(["warehouse"]));
   if (waits) await settled();
}

async function settled() {
   for (let i = 0; i < 400; i++) {
      await Bun.sleep(25);
      const isOutdated = stand.held
         .all()
         .some(({ row }) => checks().isOutdated(row));
      if (!isOutdated) return;
   }
   throw new Error("The version was not compiled again.");
}
const checks = () =>
   stand.held.served(stand.held.versionOf("e1", "pkg", "1.0.0")!).permits!
      .checks as never as { isOutdated(version: object): boolean };

async function publish(
   model: string | Record<string, string>,
   held: (input: InputContract) => InputContract | undefined = (input) => input,
   publisher = "0.33.0",
   { starts = true } = {},
) {
   const { server } = stand;
   await server.publish(
      typeof model === "string" ? { "users.malloy": model } : model,
   );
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
   if (starts) await stand.restart();
   reads.length = 0;
   sent.length = 0;
}

const loaded = async () =>
   (await stand.server.environment
      .getVersionService()!
      .getLoaded("pkg", "1.0.0"))!.loaded;
const ask = async (source: string, file = "users.malloy") =>
   withModel(await loaded(), file, (model) =>
      answerTo(model!, `run: ${source} -> { aggregate: n is count() }`, {
         ...(source === "filtered" && { REGION: "x" }),
      }),
   );
const rows = (n: number) => ({ rows: [`{"n":${n}}`] });
const inStore = () => stand.server.store.getWholeVersionContract!(...STORED);
const PENDING = { refused: { name: "InputCheckPendingError" } };
const refused = (says: string) => ({
   refused: {
      name: "SourceRefusedError",
      message: expect.stringContaining(says),
   },
});

const USERS = "source: users is warehouse.table('d.users')\n";

/** For {@link publish}: the contract holds `d.users` under two projects. */
const underBoth = ((input: InputContract) => {
   if (input.handle !== "p.d.users") return input;
   const handle = "q.d.users";
   const schema = { ...(input.schema as object), tablePath: handle };
   return [input, { ...input, handle, schema }];
}) as never;

/** A host's refusal of `p.d.users`, as its record says it. */
const refusal = {
   connectionName: "warehouse",
   handle: "p.d.users",
   verdict: "refused",
   reason: "refused",
   findings: [
      {
         id: "h1",
         code: "load-column-removed",
         severity: "error",
         scope: "source",
         cause: "origin",
         phase: "load",
         message: "Refused by the host.",
         why: "",
         detectedAt: "2027-01-01T00:00:00.000Z",
      },
   ],
};

it("reads the table in the project of now, and back, with the contract as it was", async () => {
   await publish(USERS);
   expect(await ask("users")).toMatchObject(rows(2));
   const before = await inStore();
   const told = spyOn(logger, "info");
   restores.push(() => told.mockRestore());

   for (const [to, n] of [
      ["q", 5],
      ["r", 7],
      ["p", 2],
   ] as const) {
      sent.length = 0;
      await edit({ project: to });
      expect(await ask("users")).toMatchObject(rows(n));
      const tables = sent.flatMap(
         (sql) => sql.replaceAll("`", "").match(TABLE) ?? [],
      );
      expect(new Set(tables)).toEqual(new Set([`${to}.d.users`]));
      expect(await inStore()).toEqual(before);
   }
   expect(reads).toEqual([]);
   expect(
      (told.mock.calls as unknown[][]).flatMap(([message, more]) =>
         String(message).startsWith("A version follows")
            ? (more as { inputs: object[] }).inputs
            : [],
      ),
   ).toEqual([
      {
         connection: "warehouse",
         asked: "d.users",
         from: "p.d.users",
         to: "q.d.users",
      },
      {
         connection: "warehouse",
         asked: "d.users",
         from: "q.d.users",
         to: "r.d.users",
      },
      {
         connection: "warehouse",
         asked: "d.users",
         from: "r.d.users",
         to: "p.d.users",
      },
   ]);
}, 60_000);

/** The tables that the SQL sent since reads. */
const tablesSent = () =>
   new Set(sent.flatMap((sql) => sql.replaceAll("`", "").match(TABLE) ?? []));

describe("while the version is not compiled again yet", () => {
   it("answers nothing until a check has read the new table", async () => {
      await publish(USERS);
      onSql = (sql) => {
         if (/information_schema/i.test(sql)) throw new Error("no answer");
      };
      await edit({ project: "q" });
      expect(await ask("users")).toMatchObject(PENDING);
      await stand.restart();
      expect(await ask("users")).toMatchObject(PENDING);
      // The one that it was published over needs none.
      await edit({ project: "p" });
      expect(await ask("users")).toMatchObject(rows(2));
   }, 60_000);

   it("answers nothing, for a copy from before the edit too", async () => {
      await publish(USERS);
      const before = await loaded();
      const askBefore = () =>
         withModel(before, "users.malloy", (model) =>
            answerTo(model!, "run: users -> { aggregate: n is count() }", {}),
         );
      expect(await askBefore()).toMatchObject(rows(2));
      sent.length = 0;

      await edit({ project: "q" }, { waits: false });
      expect(await askBefore()).toMatchObject(PENDING);
      await settled();
      expect(await askBefore()).toMatchObject(PENDING);
      expect(tablesSent()).toEqual(new Set());
      expect(await ask("users")).toMatchObject(rows(5));
   }, 60_000);

   it("counts a switch of the setting as an edit", async () => {
      await publish(USERS);
      await edit({ project: "q" });
      expect(await ask("users")).toMatchObject(rows(5));

      await edit({ tableMoves: "refuse" });
      expect(await ask("users")).toMatchObject(
         refused("leads to another table now"),
      );
      await edit({ project: "p" });
      expect(await ask("users")).toMatchObject(rows(2));
      await edit({ project: "q" });
      expect(await ask("users")).toMatchObject(
         refused("leads to another table now"),
      );
      await edit({ tableMoves: "follow" });
      expect(await ask("users")).toMatchObject(rows(5));
   }, 60_000);
});

it.each(["follow", "refuse"] as const)(
   "starts as it was with %s, with its saves and without",
   async (moves) => {
      await publish(USERS);
      await edit({ project: "q", tableMoves: moves });
      const before = await inStore();
      const answers = async () =>
         moves === "follow"
            ? expect(await ask("users")).toMatchObject(rows(5))
            : expect(await ask("users")).toMatchObject(
                 refused("leads to another table now"),
              );
      await answers();
      await stand.restart();
      await answers();
      damageSaves();
      await stand.restart();
      await answers();
      expect(await inStore()).toEqual(before);
      await edit({ project: "p" });
      expect(await ask("users")).toMatchObject(rows(2));
      expect(reads).toEqual([]);
   },
   60_000,
);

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

describe.each([
   ["enforce", "standalone"],
   ["enforce", "host"],
   ["enforce", "require"],
   ["observe", "standalone"],
] as const)("under %s and the policy %s", (mode, policy) => {
   beforeEach(() => {
      setInputCheckModeForTests(mode);
      restores.push(
         installSettings({ env: { PUBLISHER_INPUTS_POLICY: policy } }).restore,
      );
   });
   /** Whether a break is only reported, where no access rule reads the input. */
   const isReported = mode === "observe" || policy === "host";

   it("refuses what a table there does not fit, by the first check", async () => {
      await publish(`##! experimental.givens
given: REGION :: string
${USERS}#(access_filter) region = $REGION
source: filtered is users extend {}
`);
      for (const changed of [
         [{ name: "id", type: "INT64" }],
         [
            { name: "id", type: "INT64" },
            { name: "region", type: "INT64" },
         ],
      ]) {
         columns.q = changed;
         await edit({ project: "q" });
         // One with a rule is refused under each mode.
         expect(await ask("filtered")).toMatchObject({
            refused: { name: "SourceRefusedError" },
         });
         expect(await ask("users")).toMatchObject(
            isReported ? rows(5) : { refused: { name: "SourceRefusedError" } },
         );
         await edit({ project: "p" });
         expect(await ask("filtered")).toMatchObject(rows(2));
      }
   }, 60_000);

   it("refuses a name whose new table the contract holds with other columns", async () => {
      await publish(
         `${USERS}source: in_full is warehouse.table('q.d.users')
source: elsewhere is warehouse.table('r.d.users')
`,
         (input) =>
            input.handle !== "q.d.users"
               ? input
               : {
                    ...input,
                    schema: {
                       ...(input.schema as { fields: { name: string }[] }),
                       fields: (
                          input.schema as { fields: { name: string }[] }
                       ).fields.filter(({ name }) => name === "id"),
                    },
                    columns: input.columns.filter(({ name }) => name === "id"),
                 },
      );
      await edit({ project: "q" });
      expect(await ask("users")).toMatchObject(
         refused("leads to another table now"),
      );
      expect(await ask("in_full")).toMatchObject(rows(5));
      await edit({ project: "r" });
      expect(await ask("users")).toMatchObject(rows(7));
      expect(await ask("elsewhere")).toMatchObject(rows(7));
   }, 60_000);

   it("refuses a rule's source where the contract holds the new table without the rule's column", async () => {
      const without = <T extends { name: string }>(all: T[]) =>
         all.filter(({ name }) => name !== "region");
      await publish(
         `##! experimental.givens
given: REGION :: string
${USERS}#(access_filter) region = $REGION
source: filtered is users extend {}
source: in_full is warehouse.table('q.d.users')
`,
         (input) => {
            if (input.handle !== "q.d.users") return input;
            const schema = input.schema as { fields: { name: string }[] };
            return {
               ...input,
               schema: { ...schema, fields: without(schema.fields) },
               columns: without(input.columns),
            };
         },
      );
      await edit({ project: "q" });
      expect(await ask("filtered")).toMatchObject(
         refused("leads to another table now"),
      );
      expect(await ask("in_full")).toMatchObject(rows(5));
   }, 60_000);
});

it("keeps a table that is named in full where it is, beside its short name", async () => {
   await publish(`${USERS}source: in_full is warehouse.table('p.d.users')
source: both is users extend { join_cross: in_full }
`);
   await edit({ project: "q" });
   expect(await ask("users")).toMatchObject(rows(5));
   expect(await ask("in_full")).toMatchObject(rows(2));
   sent.length = 0;
   expect(
      await withModel(await loaded(), "users.malloy", (model) =>
         answerTo(model!, "run: both -> { aggregate: n is in_full.count() }"),
      ),
   ).toMatchObject(rows(2));
   expect(tablesSent()).toEqual(new Set(["p.d.users", "q.d.users"]));
   await stand.restart();
   expect(await ask("in_full")).toMatchObject(rows(2));
   expect(await ask("users")).toMatchObject(rows(5));
}, 60_000);

it("refuses at once a name that it does not follow, while another one waits", async () => {
   for (const at of ["p", "q"]) {
      await stand.server.warehouse.runSQL(
         `CREATE TABLE ${at}.d.items AS SELECT 1::BIGINT AS id, 'x' AS region`,
      );
   }
   await publish(
      `${USERS}source: items is warehouse.table('d.items')
source: in_full is warehouse.table('q.d.items')
`,
      (input) => {
         if (input.handle !== "q.d.items") return input;
         const { fields, ...schema } = input.schema as {
            fields: { name: string }[];
         };
         const isKept = ({ name }: { name: string }) => name === "id";
         return {
            ...input,
            schema: { ...schema, fields: fields.filter(isKept) },
            columns: input.columns.filter(isKept),
         };
      },
   );
   const notFollowed = refused("leads to another table now");
   await edit({ project: "q" }, { waits: false });
   expect(await ask("items")).toMatchObject(notFollowed);
   expect(await ask("users")).toMatchObject(PENDING);
   await settled();
   expect(await ask("items")).toMatchObject(notFollowed);
   expect(await ask("users")).toMatchObject(rows(5));
}, 60_000);

it("reads the table of the contract where the connection names no project any more", async () => {
   await publish(USERS);
   await edit({ project: "q" });
   expect(await ask("users")).toMatchObject(rows(5));
   await edit({ project: "" });
   expect(await ask("users")).toMatchObject(rows(2));
   await stand.restart();
   expect(await ask("users")).toMatchObject(rows(2));
   await edit({ project: "q" });
   expect(await ask("users")).toMatchObject(rows(5));
}, 60_000);

it("reads a table and a text of one query in one project", async () => {
   await publish(`${USERS}source: text is warehouse.sql('SELECT id FROM d.users')
source: both is users extend { join_cross: text }
`);
   const counted = () =>
      loaded().then((pkg) =>
         withModel(pkg, "users.malloy", (model) =>
            answerTo(
               model!,
               "run: both -> { aggregate: n is count(), m is text.count() }",
            ),
         ),
      );
   expect(await counted()).toMatchObject({ rows: ['{"n":2,"m":2}'] });
   await edit({ project: "q" });
   expect(await counted()).toMatchObject({ rows: ['{"n":5,"m":5}'] });
   expect(reads).toEqual([]);
}, 60_000);

it("does not follow a name that is read inside a text, and compiles it once at most", async () => {
   await publish(`${USERS}source: other is warehouse.sql("""SELECT id FROM (%{ users -> { select: id } }) AS x""")
`);
   await edit({ project: "q" });
   for (const source of ["users", "other"]) {
      expect(await ask(source)).toMatchObject(
         refused("leads to another table now"),
      );
   }
   await Bun.sleep(200);
   expect(reads).toEqual([]);
   await edit({ project: "p" });
   expect(await ask("other")).toMatchObject(rows(2));
}, 60_000);

it("refuses what cannot be followed alone, and answers the rest from its tables, after an edit and a start", async () => {
   await publish(`##! experimental.persistence
${USERS}source: other is warehouse.sql("""SELECT id FROM (%{ users -> { select: id } }) AS x""")
source: in_full is warehouse.table('r.d.users')
#(materialize) name="d.apart" freshness.window=1h freshness.fallback=refuse
source: apart is in_full -> { group_by: id }
#(materialize) name="d.stored"
source: stored is users -> { group_by: id }
`);
   const { built, failures } = await stand.server.build();
   expect(failures).toEqual([]);
   expect(built).toHaveLength(2);
   await edit({ project: "q" });
   // Its table is one of the project of now, so it is built there.
   expect((await stand.server.build()).built).toHaveLength(1);
   for (const _ of ["edited", "started", "started again"]) {
      expect(await ask("apart")).toMatchObject({
         ...rows(7),
         servedFrom: "database",
      });
      expect(await ask("in_full")).toMatchObject(rows(7));
      for (const source of ["users", "other", "stored"]) {
         expect(await ask(source)).toMatchObject(
            refused("leads to another table now"),
         );
      }
      await stand.restart();
      await stand.held.tryNow(NAME);
      await settled();
   }
   await edit({ project: "p" });
   expect(await ask("other")).toMatchObject(rows(2));
}, 120_000);

it("says the same where only the compile finds that it cannot follow", async () => {
   await publish(
      `${USERS}source: in_full is warehouse.table('r.d.users')
`,
   );
   const lacks = spyOn(settingsStep, "contractAtSettings").mockImplementation(
      (stored, on) => {
         const inputs = stored.inputs.filter(
            ({ handle }) => handle !== "r.d.users",
         );
         return atSettings({ ...stored, inputs }, on);
      },
   );
   restores.push(() => lacks.mockRestore());
   await edit({ project: "q" });
   for (const _ of ["edited", "started"]) {
      expect(await ask("in_full")).toMatchObject(rows(7));
      expect(await ask("users")).toMatchObject(
         refused("leads to another table now"),
      );
      await stand.restart();
      await stand.held.tryNow(NAME);
      await settled();
   }
   await Bun.sleep(300);
   expect(lacks.mock.calls.length).toBeLessThan(8);
   lacks.mockRestore();
   await edit({ project: "r" });
   expect(await ask("users")).toMatchObject(rows(7));
}, 60_000);

it("keeps a host's refusal on a table wherever its name is read, until its host heals it", async () => {
   await publish(`##! experimental.persistence
${USERS}source: in_full is warehouse.table('r.d.users')
#(materialize) name="d.stored"
source: stored is users -> { group_by: id }
`);
   const { environment } = stand.server;
   const push = async (generation: number, verdict: "refused" | "bound") =>
      environment.pushBindingRecord(
         "pkg",
         "1.0.0",
         {
            generation,
            handles: [
               {
                  ...refusal,
                  ...(verdict === "bound" && {
                     verdict,
                     reason: "healed",
                     findings: undefined,
                  }),
                  // As `GET …/inputs` lists it.
                  target: (await listed())!.relation!,
               },
            ],
         } as never,
         await loaded(),
      );
   const listed = async () =>
      (await loaded())
         .inputsAnswer()
         .inputs!.find(({ handle }) => handle === "p.d.users");
   const isRefused = async (relation: string) => {
      for (const source of ["users", "stored"]) {
         expect(await ask(source)).toMatchObject(
            refused("the input of a source it reads"),
         );
      }
      expect(await ask("in_full")).toMatchObject(rows(7));
      expect(await listed()).toMatchObject({ verdict: "refused", relation });
      expect((await loaded()).refusedInputCount()).toBe(1);
   };

   await push(1, "refused");
   await isRefused("p.d.users");
   await edit({ project: "q" });
   await isRefused("q.d.users");
   await stand.restart();
   await isRefused("q.d.users");
   await push(2, "bound");
   expect(await ask("users")).toMatchObject(rows(5));
   expect(await listed()).toMatchObject({
      verdict: "bound",
      relation: "q.d.users",
   });
   await push(3, "refused");
   await isRefused("q.d.users");
   await edit({ project: "p" });
   await isRefused("p.d.users");
   await push(4, "bound");
   expect(await ask("users")).toMatchObject(rows(2));
}, 120_000);

it("lists a name that is held under two projects as refused, whichever of them its host refused", async () => {
   await publish(USERS, underBoth, undefined, { starts: false });
   project = "q";
   await nameProject();
   await stand.restart();
   expect(await ask("users")).toMatchObject(rows(5));
   const refusedOnes = async () =>
      (await loaded())
         .inputsAnswer()
         .inputs!.filter(({ verdict }) => verdict === "refused")
         .map(({ handle }) => handle);
   expect(await refusedOnes()).toEqual([]);
   await stand.server.environment.pushBindingRecord(
      "pkg",
      "1.0.0",
      { generation: 1, handles: [refusal] } as never,
      await loaded(),
   );
   expect(await ask("users")).toMatchObject(
      refused("the input of a source it reads"),
   );
   expect((await refusedOnes()).sort()).toEqual(["p.d.users", "q.d.users"]);
   expect((await loaded()).refusedInputCount()).toBe(2);
}, 60_000);

describe("the log of a version's table names", () => {
   let warned: ReturnType<typeof spyOn<typeof logger, "warn">>;
   beforeEach(() => {
      warned = spyOn(logger, "warn");
      restores.push(() => warned.mockRestore());
      tableMoves = "refuse";
   });
   const told = (says: string) =>
      (warned.mock.calls as unknown[][]).flatMap(([message, more]) =>
         String(message).includes(says)
            ? [(more as { inputs: object[] }).inputs]
            : [],
      );

   it("says once, for an edit and for a start, which lead elsewhere", async () => {
      await publish(USERS);
      await edit({});
      expect(told("lead to other tables")).toEqual([]);
      const led = [
         {
            connection: "warehouse",
            asked: "d.users",
            reads: "p.d.users",
            leadsTo: "q.d.users",
         },
      ];
      await edit({ project: "q" });
      await ask("users");
      expect(told("lead to other tables")).toEqual([led]);
      await stand.restart();
      expect(told("lead to other tables")).toEqual([led, led]);
   }, 60_000);

   it("says at a start which project a name is read in that the contract holds under two", async () => {
      await publish(USERS, underBoth, undefined, { starts: false });
      project = "q";
      await nameProject();
      await stand.restart();
      expect(told("under several projects")).toEqual([
         [
            {
               connection: "warehouse",
               asked: "d.users",
               reads: "q.d.users",
               contractHas: ["p.d.users", "q.d.users"],
            },
         ],
      ]);
      expect(told("lead to other tables")).toEqual([]);
   }, 60_000);
});

it("answers from the tables that read no moved name while it cannot be compiled again", async () => {
   await publish(`##! experimental.persistence
${USERS}source: in_full is warehouse.table('r.d.users')
#(materialize) name="d.apart" freshness.window=1h freshness.fallback=refuse
source: apart is in_full -> { group_by: id }
`);
   await edit({ project: "q", tableMoves: "refuse" });
   expect((await stand.server.build()).built).toHaveLength(1);
   isFolderAway = true;
   await edit({ tableMoves: "follow" }, { waits: false });
   await Bun.sleep(1000);
   expect(await ask("users")).toMatchObject(PENDING);
   expect(await ask("apart")).toMatchObject({
      ...rows(7),
      servedFrom: "database",
   });
   isFolderAway = false;
   await edit({});
   expect(await ask("users")).toMatchObject(rows(5));
}, 60_000);

it("captures what is really missing into the contract in the store, and follows", async () => {
   await publish(
      `${USERS}source: in_full is warehouse.table('r.d.users')
`,
      (input) => (input.handle === "r.d.users" ? undefined : input),
      "0.33.0",
      { starts: false },
   );
   project = "q";
   await nameProject();
   await stand.restart();
   await settled();
   expect(await ask("users")).toMatchObject(rows(5));
   expect(await ask("in_full")).toMatchObject(rows(7));
   expect(new Set(reads)).toEqual(new Set(["r.d.users"]));
   const { schema } = JSON.parse((await inStore())!.file) as {
      schema: { inputs: { handle: string }[] };
   };
   expect(schema.inputs.map(({ handle }) => handle).sort()).toEqual([
      "p.d.users",
      "r.d.users",
   ]);
}, 60_000);

it.each([
   ["refuse", refused("leads to another table now")],
   ["follow", rows(5)],
] as const)(
   "has one contract that its host names for two environments, under %s",
   async (moves, answer) => {
      // The contract is captured where the connection names `p`, and this one names `q`.
      const { server } = stand;
      await publish(USERS, undefined, undefined, { starts: false });
      const text = JSON.stringify({ schema: await server.contract() });
      const [version] = await server.environment.atStart().versions();
      const file = path.join(
         await server.environment.atStart().folderOf(version!),
         "..",
         "contract.json",
      );
      fs.writeFileSync(file, text);
      await server.store.deleteVersionContract(...STORED);
      await putContractLocation(
         server.db,
         [...STORED],
         file,
         version!.contentHash,
      );
      tableMoves = moves;
      project = "q";
      await nameProject();
      for (const _start of ["first", "next"]) {
         await stand.restart();
         await stand.held.tryNow(NAME);
         await settled();
         expect(await ask("users")).toMatchObject(answer);
      }
      expect(reads).toEqual([]);
      expect(fs.readFileSync(file, "utf8")).toBe(text);
      expect(await server.store.getVersionContract(...STORED)).toMatchObject({
         contractLocation: file,
      });

      await edit({ project: "p" });
      expect(await ask("users")).toMatchObject(rows(2));
   },
   60_000,
);

describe("a table that the contract lacks, beside one that it holds in the project before", () => {
   const MORE = [() => ask("more", "more.malloy"), () => ask("users")] as const;
   const both = () => Promise.all(MORE.map((each) => each()));

   beforeEach(async () => {
      for (const [at, rows] of [
         ["p", 3],
         ["q", 4],
      ] as const) {
         await stand.server.warehouse.runSQL(
            `CREATE TABLE ${at}.d.more AS SELECT id FROM range(${rows}) t(id)`,
         );
      }
      await publish(
         {
            "users.malloy": USERS,
            "more.malloy": "source: more is warehouse.table('d.more')",
         },
         (input) => (input.handle.endsWith("more") ? undefined : input),
         "0.32.0",
         { starts: false },
      );
   });

   it("is not read in the project of now, and is read once that is set back", async () => {
      tableMoves = "refuse";
      project = "q";
      await nameProject();
      await stand.restart();
      await stand.held.tryNow(NAME);
      expect(await both()).toMatchObject([
         {
            refused: {
               message: expect.stringContaining("could not be read"),
            },
         },
         refused("leads to another table now"),
      ]);
      expect(reads).toEqual([]);

      await edit({ project: "p" });
      await stand.held.tryNow(NAME);
      expect(await both()).toMatchObject([rows(3), rows(2)]);
   });

   it("is read in the project of now where the environment follows", async () => {
      project = "q";
      await nameProject();
      await stand.restart();
      await stand.held.tryNow(NAME);
      await settled();
      expect(await both()).toMatchObject([rows(4), rows(5)]);
   });
});

it("refuses under follow what a contract of an earlier release does not say", async () => {
   await publish(USERS, undefined, "0.30.0");
   await edit({ project: "q" });
   expect(await ask("users")).toMatchObject(
      refused("leads to another table now"),
   );
}, 60_000);

it("tells a host of the contract in the store", async () => {
   await publish(USERS);
   const told = async () => {
      const pkg = await loaded();
      return JSON.stringify([
         pkg.getStoredContract(),
         pkg.inputsAnswer().inferredContracts,
      ]);
   };
   const before = await told();
   await edit({ project: "q" });
   expect(await told()).toBe(before);
   expect(
      (await loaded()).getInputContract()?.inputs.map(({ handle }) => handle),
   ).toEqual(["q.d.users"]);
}, 60_000);

it("answers a stored table of the project that it was built in alone", async () => {
   await publish(`##! experimental.persistence
${USERS}#(materialize) name="d.stored"
source: stored is users -> { group_by: id }
source: rolled is users extend {
  #(rollup) grain=["id"] name="d.rolled"
  measure: n is count()
}
`);
   const { build } = stand.server;
   const isBuilt = async () => {
      const { built, failures } = await build();
      expect(failures).toEqual([]);
      return built;
   };
   const byId = async () =>
      withModel(await loaded(), "users.malloy", (model) =>
         answerTo(model!, "run: rolled -> { group_by: id; aggregate: n }"),
      );
   const ofIds = (n: number) => ({
      rows: Array.from({ length: n }, (_, id) => `{"id":"${id}","n":1}`),
   });
   const ofP = await isBuilt();
   expect(await byId()).toMatchObject({
      ...ofIds(2),
      servedFrom: "database",
   });
   expect(await ask("stored")).toMatchObject({
      ...rows(2),
      servedFrom: "database",
   });
   await edit({ project: "q" });
   expect(await ask("stored")).toMatchObject({ ...rows(5), servedFrom: null });
   expect(await byId()).toMatchObject({ ...ofIds(5), servedFrom: null });
   const ofQ = await isBuilt();
   expect(await byId()).toMatchObject(ofIds(5));
   expect(ofQ).not.toEqual(ofP);
   expect(await ask("stored")).toMatchObject({
      ...rows(5),
      servedFrom: "database",
   });
   await edit({ tableMoves: "refuse" });
   for (const answer of [await ask("stored"), await byId()]) {
      expect(answer).toMatchObject(refused("leads to another table now"));
   }
}, 120_000);

it("builds nothing of a project that is left while it runs", async () => {
   await publish(`##! experimental.persistence
${USERS}#(materialize) name="d.stored"
source: stored is users -> { group_by: id }
`);
   await edit({ project: "q" });
   let isEdited = false;
   onSql = async (sql) => {
      if (isEdited || !sql.startsWith("CREATE TABLE")) return;
      isEdited = true;
      await edit({ project: "r" }, { waits: false });
   };
   const { built } = await stand.server.build();
   expect(isEdited).toBe(true);
   expect(built).toEqual([]);
   await settled();
   expect(await ask("stored")).toMatchObject({ ...rows(7), servedFrom: null });
   expect((await stand.server.build()).failures).toEqual([]);
   expect(await ask("stored")).toMatchObject({
      ...rows(7),
      servedFrom: "database",
   });
   // No run reads a schema, for the version has all that it reads.
   expect(reads.filter((name) => name.includes("users"))).toEqual([]);
}, 120_000);

it("has a saved view and a written query read one project", async () => {
   await publish(`source: users is warehouse.table('d.users') extend {
  view: counted is { aggregate: n is count() }
}
`);
   const both = async () => {
      const pkg = await loaded();
      return withModel(pkg, "users.malloy", async (model) => [
         await answerTo(model!, "run: users -> counted"),
         await answerTo(model!, "run: users -> { aggregate: n is count() }"),
      ]);
   };
   await edit({ project: "q" });
   expect(await both()).toMatchObject([rows(5), rows(5)]);
}, 60_000);

it("refuses by an access rule before it says that anything is pending", async () => {
   await publish(`##! experimental.givens
given: ROLE :: string
#(authorize) $ROLE = 'admin'
${USERS}`);
   const pkg = await loaded();
   await edit({ project: "q" }, { waits: false });
   const answered = (ROLE: string) =>
      withModel(pkg, "users.malloy", (model) =>
         answerTo(model!, "run: users -> { aggregate: n is count() }", {
            ROLE,
         }),
      );
   expect(await answered("guest")).toMatchObject({
      refused: { name: "AccessDeniedError" },
   });
   expect(await answered("admin")).toMatchObject(PENDING);
   await settled();
}, 60_000);

it.each(["refuse", "follow"] as const)(
   "under %s, builds what is beside a name that is held under two projects while the connection names none",
   async (moves) => {
      tableMoves = moves;
      const { warehouse } = stand.server;
      await warehouse.runSQL(
         "CREATE TABLE p.d.items AS SELECT 1::BIGINT AS id, 'x' AS region",
      );
      await publish(
         `##! experimental.persistence
${USERS}#(materialize) name="d.stored"
source: stored is users -> { group_by: id }
source: items is warehouse.table('p.d.items')
#(materialize) name="d.stored_items"
source: stored_items is items -> { group_by: id }
`,
         underBoth,
      );
      const { build } = stand.server;
      for (const at of ["p", ""]) {
         await edit({ project: at });
         const { built, failures } = await build();
         expect(failures).toEqual([]);
         expect(built).toHaveLength(2);
         expect(await ask("stored")).toMatchObject(rows(2));
         expect(await ask("stored_items")).toMatchObject(rows(1));
      }
      await edit({ project: "r" });
      const { built, failures } = await build();
      expect(built).toEqual([expect.stringMatching(/^stored_items /)]);
      expect(failures).toEqual([
         expect.stringContaining("leads to another table now"),
      ]);
   },
   120_000,
);

it("calls refused only the input that a refused file alone reads, wherever the others are read now", async () => {
   await publish(
      {
         "users.malloy": USERS,
         "broken.malloy": `source: in_full is warehouse.table('r.d.users') extend { dimension: x is region }
`,
      },
      (input) => {
         if (input.handle !== "r.d.users") return input;
         const schema = structuredClone(input.schema) as {
            fields: { name: string }[];
         };
         schema.fields = schema.fields.filter(({ name }) => name !== "region");
         return { ...input, schema } as never;
      },
   );
   const told = async () =>
      (await loaded())
         .inputsAnswer()
         .inputs!.map(({ handle, verdict, findings }) => [
            handle,
            verdict,
            findings?.map(({ code }) => code) ?? [],
         ]);
   const expected = [
      ["p.d.users", "bound", []],
      ["r.d.users", "refused", ["load-model-refused"]],
   ];
   expect((await told()).sort()).toEqual(expected);
   await edit({ project: "q" });
   expect(await ask("users")).toMatchObject(rows(5));
   expect((await told()).sort()).toEqual(expected);
}, 60_000);
