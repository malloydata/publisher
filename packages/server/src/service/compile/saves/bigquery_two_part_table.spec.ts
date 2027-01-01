// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A BigQuery table written as a dataset and a table (`d.users`): Malloy's BigQuery
 * connection reads it under the connection's project and says so in the schema's
 * `tablePath`, so the contract holds it at `p.d.users`, while every later compile asks
 * for `d.users`. A job that reads the contract alone (a load from the contract, the plan
 * of a run, the models a bind writes over stored tables: all read through
 * `readsOfContract`) is answered that table, under the project that the connection's
 * configuration names and under no other.
 *
 * No BigQuery is asked: the connection here names tables as Malloy's does and holds none.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   MalloyConfig,
   Runtime,
   type Connection,
   type TableSourceDef,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import type { Version } from "../../../storage/DatabaseInterface";
import { modelColumns } from "../../../test_helpers/model_columns";
import { readPackageURL } from "../../../utils";
import {
   bigQueryDefaultProject,
   recordConnectionType,
   underBigQueryProject,
} from "../../connections/connection_type";
import type { StartingEnvironment } from "../../environment/environment";
import { Capture, contractText } from "../../inputs/capture";
import { decodeContract, type VersionContract } from "../../inputs/contract";
import { ContractSchemas } from "../../inputs/contract_schemas";
import { PackageLoadPool } from "../../package/load/package_load_pool";
import { versionsAtStart } from "../../start/kept_contracts";
import type { SavesJob } from "./make_saves";
import { VersionFiles } from "./version_file";
import { VersionMaker } from "./version_maker";
import {
   ContractLacksInputError,
   readsOfContract,
   type UsableConnection,
} from "./version_reads";
import { makeWholeSaves, writeVersionFile } from "./whole_saves";

const CONFIG = {
   name: "bq",
   type: "bigquery",
   bigqueryConnection: { defaultProjectId: "p" },
};

/** The paths of two parts that it was asked for, by what it answered them at. */
const qualified = new Map<string, string>();

/** It names a table as Malloy's BigQuery connection does, and holds none. */
class BigQuery extends DuckDBConnection {
   constructor() {
      super("bq", ":memory:");
   }
   get dialectName(): string {
      return "standardsql";
   }
   override async fetchTableSchema(
      name: string,
      tablePath: string,
   ): Promise<TableSourceDef> {
      const at = underBigQueryProject("p", tablePath) ?? tablePath;
      if (at !== tablePath) qualified.set(tablePath, at);
      return {
         type: "table",
         name,
         tablePath: at,
         dialect: "standardsql",
         connection: "bq",
         fields: [
            { name: "id", type: "number", numberType: "integer" },
            { name: "region", type: "string" },
         ],
      };
   }
   override async runSQL(): Promise<never> {
      throw new Error("No warehouse is asked.");
   }
}

const FILES = {
   "users.malloy": `source: users is bq.table('d.users') extend { measure: n is count() }
#(materialize) name="d.by_region"
source: by_region is users -> { group_by: region; aggregate: n }
#(materialize) name="d.regions"
source: regions is by_region -> { group_by: region }`,
   // In full, in backticks as one part, and a second dataset.
   "others.malloy": `import "users.malloy"
source: in_full is bq.table('p.d.orders')
source: ticked is bq.table('\`p.d.items\`')
source: other is bq.table('e.users')`,
};

const root = fs.mkdtempSync(path.join(os.tmpdir(), "bigquery-two-part-"));
const folder = path.join(root, "package");
let bigquery: BigQuery;
let contract: VersionContract;
let pool: PackageLoadPool;
beforeAll(async () => {
   pool = new PackageLoadPool(1);
   fs.mkdirSync(folder);
   fs.writeFileSync(
      path.join(folder, "publisher.json"),
      '{"name":"pkg","version":"1.0.0"}',
   );
   for (const [name, text] of Object.entries(FILES)) {
      fs.writeFileSync(path.join(folder, name), text);
   }
   bigquery = new BigQuery();
   const capture = new Capture(async () => bigquery);
   const runtime = new Runtime({
      urlReader: { readURL: (url) => readPackageURL(folder, url) },
      connections: capture.source.connections,
   });
   const models = await Promise.all(
      Object.keys(FILES).map(
         async (name) =>
            (await runtime.getModel(pathToFileURL(path.join(folder, name))))
               ._modelDef,
      ),
   );
   const result = await capture.finish(await modelColumns(models), {
      tables: async () => ({}),
      output: async () => {
         throw new Error("No SQL text is read.");
      },
   });
   contract = decodeContract(
      JSON.parse(contractText(result, { publisher: "0.32.2" })),
   );
});
afterAll(async () => {
   await pool.shutdown();
   await bigquery.close();
   fs.rmSync(root, { recursive: true, force: true });
});

const job = (directory: string): Omit<SavesJob, "inputs" | "connections"> => ({
   folder,
   directory,
   paths: Object.keys(FILES),
   queriesLimited: false,
});

/** The version made from the contract alone, on a connection that is as `usable` says. */
async function madeFrom(directory: string, usable: UsableConnection) {
   const { read, inputs, connections } = readsOfContract(
      contract,
      new Map([["bq", usable]]),
      async () => {
         throw new Error("the contract says it");
      },
   );
   const saves = await makeWholeSaves(
      { ...job(path.join(root, directory)), inputs, connections },
      read,
   );
   const written = await writeVersionFile(
      new VersionFiles(path.join(root, directory)),
      { ...saves, contentHash: "content" },
   );
   return { saves, written };
}

describe("a BigQuery table written as a dataset and a table", () => {
   it("is held by the contract under the connection's project", () => {
      expect(Object.fromEntries(qualified)).toEqual({
         "d.users": "p.d.users",
         "e.users": "p.e.users",
      });
      const tables = contract.inputs
         .filter(({ kind }) => kind === "table")
         .map(({ handle }) => handle)
         .sort();
      expect(tables).toEqual([
         "`p.d.items`",
         "p.d.orders",
         "p.d.users",
         "p.e.users",
      ]);
   });

   it("is read from the contract alone where the connection's configuration names that project", async () => {
      const { saves, written } = await madeFrom("configured", {
         type: "bigquery",
         bigQueryProject: bigQueryDefaultProject(CONFIG),
      });
      expect(saves.made.map(({ path, state }) => [path, state]).sort()).toEqual(
         [
            ["others.malloy", "saved"],
            ["users.malloy", "saved"],
         ],
      );
      expect(written).toBeDefined();
      // What a compile is given: named as asked, read under the project.
      const given = saves.inputs.find(
         (input) => input.kind === "table" && input.name === "d.users",
      );
      expect(given?.schema).toMatchObject({
         name: "bq:d.users",
         tablePath: "p.d.users",
      });
   });

   it("is recorded with the place where it is read, under the name that asks for it alone", async () => {
      const directory = path.join(root, "recorded");
      const usable = { type: "bigquery", bigQueryProject: "p" };
      const { saves, written } = await madeFrom("recorded", usable);
      const at = (asked: string, held = asked) => ({
         connection: "bq",
         asked,
         held,
      });
      const ofFiles = [
         at("`p.d.items`"),
         at("d.users", "p.d.users"),
         at("e.users", "p.e.users"),
         at("p.d.orders"),
      ];
      const files = new VersionFiles(directory);
      const recorded = async (key = written!.key) => {
         const read = await files.get(key);
         if (!read.found) throw new Error(read.reason);
         return read.version;
      };
      const { readAt, dialects } = await recorded();
      expect(readAt).toEqual(ofFiles);
      expect(dialects).toEqual([{ name: "bq", dialect: "standardsql" }]);

      // A contract that holds what the files read, and no more, adds nothing to the key.
      const key = { ...saves, contentHash: "content" };
      expect(await writeVersionFile(files, { ...key, contract })).toEqual(
         written!,
      );

      const [one] = contract.inputs.filter(
         ({ handle }) => handle === "p.d.users",
      );
      const input = (handle: string, name: string, alsoAskedAs?: string[]) => ({
         ...one!,
         handle,
         schema: { ...(one!.schema as object), tablePath: handle, name },
         ...(alsoAskedAs && { alsoAskedAs }),
      });
      // Two contracts that differ only in where a table is that no file reads.
      const elsewhere = ["p", "q"].map((project) => ({
         ...contract,
         inputs: [
            ...contract.inputs,
            input(`${project}.x.origin`, "bq:x.origin"),
         ],
      }));
      const keys: string[] = [];
      for (const contract of elsewhere) {
         keys.push((await writeVersionFile(files, { ...key, contract }))!.key);
      }
      for (const [i, project] of ["p", "q"].entries()) {
         expect((await recorded(keys[i])).readAt).toEqual([
            ...ofFiles,
            at("x.origin", `${project}.x.origin`),
         ]);
      }

      // Of a contract that holds more: what no file reads, by its own name or by
      // others, and another place of a name that a file reads, which was not taken.
      const again = await writeVersionFile(files, {
         ...saves,
         contentHash: "content",
         contract: {
            ...contract,
            inputs: [
               ...contract.inputs,
               input("p.x.a", "bq:p.x.a"),
               input("p.x.b", "bq:x.b", ["p.x.b.c"]),
               input("old.d.users", "bq:d.users"),
               input("p.x.y__x0123456789abcdef", "bq:x.y"),
            ],
         },
      });
      // Another contract, so a file of its own: the first one says what it said.
      expect(again!.key).not.toBe(written!.key);
      expect((await recorded()).readAt).toEqual(ofFiles);
      expect((await recorded(again!.key)).readAt).toEqual([
         ...ofFiles,
         at("p.x.a"),
         at("p.x.b.c", "p.x.b"),
         at("x.b", "p.x.b"),
      ]);
   });

   it("is recorded apart where a connection is given another dialect than its refused input has", async () => {
      const usable = { type: "bigquery", bigQueryProject: "p" };
      const { saves } = await madeFrom("refused", usable);
      const files = new VersionFiles(path.join(root, "refused"));
      const keys: string[] = [];
      const dialects = ["mysql", "postgres"];
      for (const dialect of dialects) {
         const written = await writeVersionFile(files, {
            ...saves,
            contentHash: "content",
            inputs: [
               ...saves.inputs,
               {
                  kind: "table",
                  connection: "wh",
                  name: "gone",
                  dialect: "duckdb",
                  schema: null,
                  refused: "It is gone.",
               },
            ],
            connections: [...saves.connections, { name: "wh", dialect }],
         });
         keys.push(written!.key);
      }
      expect(new Set(keys).size).toBe(dialects.length);
      for (const [i, dialect] of dialects.entries()) {
         expect(await files.get(keys[i]!)).toMatchObject({
            found: true,
            version: {
               dialects: [
                  { name: "bq", dialect: "standardsql" },
                  { name: "wh", dialect },
               ],
            },
         });
      }
   });

   it("is not read from a contract that holds it under another project", async () => {
      const failed = madeFrom("another", {
         type: "bigquery",
         bigQueryProject: "q",
      });
      await expect(failed).rejects.toBeInstanceOf(ContractLacksInputError);
      // The connection names a project, so the plain sentence stands.
      await expect(failed).rejects.toThrow(
         "The version's contract does not hold every input it reads.",
      );
      await expect(failed).rejects.toMatchObject({
         missing: [
            expect.objectContaining({ kind: "table", name: "d.users" }),
            expect.objectContaining({ kind: "table", name: "e.users" }),
         ],
      });
   });

   it("is not read from the contract where only the credential says the project", async () => {
      const failed = madeFrom("unsaid", { type: "bigquery" });
      await expect(failed).rejects.toBeInstanceOf(ContractLacksInputError);
      // It says which tables, why, and the two ways out.
      await expect(failed).rejects.toThrow(
         'The version\'s contract holds "d.users" on connection "bq", "e.users" on connection "bq" under a BigQuery project, and the connection\'s configuration names none (no defaultProjectId, no service account key, no billingProjectId), so the table cannot be found there. Set defaultProjectId on the connection, or write the table as project.dataset.table.',
      );
   });
});

describe("where the contract holds a table that a compile asks for", () => {
   const on = (bigQueryProject?: string) => ({
      name: "bq",
      connectionType: "bigquery",
      extractAddresses: new Map<string, string>(),
      ...(bigQueryProject !== undefined && { bigQueryProject }),
   });
   let schemas: ContractSchemas;
   beforeAll(() => {
      schemas = new ContractSchemas(contract);
   });

   it("is under the project, for a dataset and a table", () => {
      expect(schemas.heldTable(on("p"), "d.users")).toEqual({
         handle: "p.d.users",
      });
      expect(schemas.heldTable(on("p"), "e.users")).toEqual({
         handle: "p.e.users",
      });
      expect(
         schemas.answerTable("bq", "standardsql", "d.users", "p.d.users"),
      ).toMatchObject({
         schema: { name: "bq:d.users", tablePath: "p.d.users" },
      });
   });

   it("is as written, for a path in full or wholly in backticks", () => {
      for (const project of ["p", "q", undefined]) {
         expect(schemas.heldTable(on(project), "p.d.orders")).toEqual({
            handle: "p.d.orders",
         });
         expect(schemas.heldTable(on(project), "`p.d.items`")).toEqual({
            handle: "`p.d.items`",
         });
      }
   });

   it("is nowhere, under a project that the connection does not name", () => {
      expect(schemas.heldTable(on("q"), "d.users")).toBeUndefined();
      expect(schemas.heldTable(on(), "d.users")).toBeUndefined();
      // A table of that name in the project is no answer for another dataset's.
      expect(schemas.heldTable(on("p"), "x.users")).toBeUndefined();
   });

   it("is not under a project on a connection that is no BigQuery", () => {
      const held = new ContractSchemas({
         ...contract,
         inputs: [
            {
               connectionName: "pg",
               kind: "table",
               handle: "p.d.users",
               schema: {
                  type: "table",
                  name: "pg:d.users",
                  tablePath: "p.d.users",
                  connection: "pg",
                  dialect: "postgres",
                  fields: [],
               },
            },
         ],
      } as unknown as VersionContract);
      expect(
         held.heldTable(
            {
               name: "pg",
               connectionType: "postgres",
               extractAddresses: new Map(),
            },
            "d.users",
         ),
      ).toBeUndefined();
   });
});

describe("the project a BigQuery connection reads a dataset under", () => {
   it("is the one that Malloy's connection is given", () => {
      const key = (project_id: string) => JSON.stringify({ project_id });
      const cases: [object | undefined, string | undefined][] = [
         [CONFIG, "p"],
         [
            {
               type: "bigquery",
               bigqueryConnection: { serviceAccountKeyJson: key("of-key") },
            },
            "of-key",
         ],
         [
            {
               type: "bigquery",
               bigqueryConnection: {
                  defaultProjectId: "said",
                  serviceAccountKeyJson: key("of-key"),
               },
            },
            "said",
         ],
         // Last, the billing project, which Malloy's client is opened with.
         [
            {
               type: "bigquery",
               bigqueryConnection: { billingProjectId: "billed" },
            },
            "billed",
         ],
         // An impersonated connection has no key: its billing project, unless it says another.
         [
            {
               type: "bigquery",
               bigqueryConnection: {
                  impersonateServiceAccount: "sa@p.iam.gserviceaccount.com",
                  billingProjectId: "billed",
               },
            },
            "billed",
         ],
         [
            {
               type: "bigquery",
               bigqueryConnection: {
                  impersonateServiceAccount: "sa@p.iam.gserviceaccount.com",
                  billingProjectId: "billed",
                  defaultProjectId: "said",
               },
            },
            "said",
         ],
         [
            {
               type: "bigquery",
               bigqueryConnection: {
                  serviceAccountKeyJson: key("of-key"),
                  billingProjectId: "billed",
               },
            },
            "of-key",
         ],
         [
            {
               type: "bigquery",
               bigqueryConnection: {
                  defaultProjectId: "said",
                  serviceAccountKeyJson: key("of-key"),
                  billingProjectId: "billed",
               },
            },
            "said",
         ],
         // A key that names no project leaves it to the billing project.
         [
            {
               type: "bigquery",
               bigqueryConnection: {
                  serviceAccountKeyJson: "{}",
                  billingProjectId: "billed",
               },
            },
            "billed",
         ],
         // The credential says it when the connection opens, and nothing before.
         [{ type: "bigquery", bigqueryConnection: {} }, undefined],
         [
            {
               type: "bigquery",
               bigqueryConnection: { serviceAccountKeyJson: "{" },
            },
            undefined,
         ],
         [
            {
               type: "postgres",
               bigqueryConnection: { defaultProjectId: "p" },
            },
            undefined,
         ],
         [undefined, undefined],
      ];
      for (const [config, project] of cases) {
         expect(bigQueryDefaultProject(config)).toBe(project);
      }
   });

   it("is quoted where BigQuery needs it, and put before two parts alone", () => {
      expect(underBigQueryProject("p", "d.t")).toBe("p.d.t");
      expect(underBigQueryProject("my-project", "d.t")).toBe("my-project.d.t");
      expect(underBigQueryProject("example.com:p", "d.t")).toBe(
         "`example.com:p`.d.t",
      );
      for (const path of ["t", "p.d.t", "`p.d.t`", "d."]) {
         expect(underBigQueryProject("p", path)).toBeUndefined();
      }
      // No project holds a backtick: such a configuration finds nothing, and throws nothing.
      expect(underBigQueryProject("p`q", "d.t")).toBeUndefined();
   });
});

describe("a version that a start makes from such a contract, with the warehouse away", () => {
   /** The version, in an environment whose connection `bq` is configured as `settings` says. */
   const versionOn = async (settings: object, directory: string) => {
      const configured = { name: "bq", type: "bigquery", ...settings };
      const opened = recordConnectionType(bigquery, "bigquery", {
         config: configured,
      });
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(() => ({
         lookupConnection: async () => opened as Connection,
      }));
      const environment: StartingEnvironment = {
         environmentName: "e",
         versions: async () => [
            {
               environmentId: "env-1",
               packageName: "pkg",
               versionId: "1.0.0",
               contentHash: "content",
            } as Version,
         ],
         unversioned: () => [],
         contractOf: async () => ({ state: "held", contract, skipped: [] }),
         contracts: undefined,
         folderOf: async () => folder,
         fileHashesOf: () => undefined,
         isHostOwned: () => false,
         folderPath: () => folder,
         manifestTables: async () => undefined,
         runTables: async () => ({ from: "runs", tables: {}, extracts: {} }),
         keepBound: async () => true,
         isBoundTo: () => {},
         digestShared: async () => ({}) as never,
         connections: () =>
            [configured] as ReturnType<StartingEnvironment["connections"]>,
         loginOf: () => undefined,
         malloyConfig: () => config,
         configOf: () => undefined,
         serve: async () => {},
         extracts: () => ({}) as never,
      };
      const { versions } = await versionsAtStart(
         environment,
         path.join(root, directory),
      );
      return versions[0]!.toMake();
   };

   it("has its saves made and its run planned, a table built over another stored one too", async () => {
      qualified.clear();
      const { packageName, job, read } = await versionOn(
         { bigqueryConnection: { defaultProjectId: "p" } },
         "start-configured",
      );
      // As `start/run_inputs.ts` plans a run.
      const built = await new VersionMaker(pool).buildModels({
         packageName,
         job,
         read,
      });
      // Both stored tables: the one that reads `d.users`, and the one built over it.
      expect(Object.keys(built.tables)).toHaveLength(2);
      // As a load makes the version, and as a bind reads for the models it writes.
      const { made } = await makeWholeSaves(job, read!);
      expect(made.map(({ path, state }) => [path, state]).sort()).toEqual([
         ["others.malloy", "saved"],
         ["users.malloy", "saved"],
      ]);
      // No table was asked of the connection.
      expect([...qualified]).toEqual([]);
   }, 120_000);

   it("has neither where its connection is configured for another project", async () => {
      const { packageName, job, read } = await versionOn(
         { bigqueryConnection: { defaultProjectId: "q" } },
         "start-another",
      );
      await expect(makeWholeSaves(job, read!)).rejects.toBeInstanceOf(
         ContractLacksInputError,
      );
      await expect(
         new VersionMaker(pool).buildModels({ packageName, job, read }),
      ).rejects.toThrow();
   }, 120_000);

   it("says of a run that cannot be planned what the connection lacks, and what to do", async () => {
      const { packageName, job, read } = await versionOn(
         { bigqueryConnection: {} },
         "start-unsaid",
      );
      await expect(
         new VersionMaker(pool).buildModels({ packageName, job, read }),
      ).rejects.toThrow(
         /"d\.users" on connection "bq".* names none.* Set defaultProjectId on the connection, or write the table as project\.dataset\.table\./,
      );
   }, 120_000);
});
