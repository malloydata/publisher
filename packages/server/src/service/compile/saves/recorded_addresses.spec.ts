// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version that 0.30.0 published keeps the address of each of its stored tables
 * when this release captures it, with a contract of 0.30.0 or none. The addresses
 * and the contract in testdata/addresses_0_30 were made by the code of v0.30.0,
 * for a wildcard, a table that no catalog lists, a table joined to an SQL text,
 * and a file of the package.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Connection,
   getDialect,
   sqlKey,
   type SQLSourceDef,
   type SQLSourceRequest,
   type TableSourceDef,
} from "@malloydata/malloy";
import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { storedAddressOfFacts } from "../../address/stored_facts";
import { UnknownConnectionKeys } from "../../address/stored_identity";
import { recordConnectionType } from "../../connections/connection_type";
import { describeOutputTypes } from "../../extracts/describe_extract";
import { Capture, type NativeTypeReader } from "../../inputs/capture";
import { decodeContract, type VersionContract } from "../../inputs/contract";
import { typesBefore031 } from "../../inputs/read_inputs";
import { upstreamTableKey } from "../../materialization/domain/upstream_schemas";
import { connectionStoredIdentity } from "../../package/stored_address_port";
import { hashPackageTreeWithFiles } from "../../versions/package_content_hash";
import recorded from "./testdata/addresses_0_30/recorded.json";
import { captureVersion } from "./version_capture";
import { VersionFiles } from "./version_file";
import { runSavesJob, writeVersionFile } from "./whole_saves";

const FILES = path.join(__dirname, "testdata/addresses_0_30");
const COLUMNS: Record<string, string[][]> = recorded.columns;
const OF_0_30 = decodeContract(recorded.contract);

/** BigQuery as it was recorded with: no warehouse is asked. */
class BigQuery extends DuckDBConnection {
   constructor(folder: string) {
      super("bq", ":memory:", folder);
   }
   get dialectName(): string {
      return "standardsql";
   }
   override async fetchTableSchema(
      name: string,
      tablePath: string,
   ): Promise<TableSourceDef> {
      const columns = COLUMNS[tablePath.replaceAll("`", "")];
      return {
         type: "table",
         name,
         tablePath,
         dialect: "standardsql",
         connection: "bq",
         fields: columns.map(([column, type]) => ({
            ...getDialect("standardsql").sqlTypeToMalloyType(type),
            name: column,
         })) as TableSourceDef["fields"],
      };
   }
   override async fetchSelectSchema(
      ref: SQLSourceRequest,
   ): Promise<SQLSourceDef> {
      return {
         type: "sql_select",
         ...ref,
         dialect: "standardsql",
         name: sqlKey(ref.connection, ref.selectStr),
         fields: [
            { name: "id", type: "number", numberType: "integer" },
            { name: "label", type: "string" },
         ],
      };
   }
   /** The catalog, which lists `recorded.listed` alone. */
   override async runSQL() {
      const rows = recorded.listed.flatMap((table) =>
         COLUMNS[table].map(([column_name, data_type], i) => ({
            table_name: table.split(".")[2],
            column_name,
            data_type,
            ordinal_position: i + 1,
         })),
      );
      return { rows, totalRows: rows.length };
   }
}

let folder: string;
let directory: string;
let connections: Map<string, Connection>;

beforeEach(() => {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "recorded-addresses-"));
   folder = path.join(root, "pkg");
   directory = path.join(root, "saves");
   fs.mkdirSync(folder);
   for (const file of ["model.malloy", "data.csv"]) {
      fs.copyFileSync(path.join(FILES, file), path.join(folder, file));
   }
   fs.writeFileSync(
      path.join(folder, "publisher.json"),
      '{"name":"pkg","version":"1.0.0"}',
   );
   connections = new Map<string, Connection>([
      [
         "bq",
         recordConnectionType(new BigQuery(folder), "bigquery", {
            config: {
               name: "bq",
               type: "bigquery",
               bigqueryConnection: { defaultProjectId: "p" },
            },
         }),
      ],
      [
         "duckdb",
         recordConnectionType(
            new DuckDBConnection("duckdb", ":memory:", folder),
            "duckdb",
         ),
      ],
   ]);
});
afterEach(async () => {
   for (const connection of connections.values()) await connection.close();
   fs.rmSync(path.dirname(folder), { recursive: true, force: true });
});

const lookup = async (name: string | undefined) => connections.get(name!)!;
const none = async (): Promise<never> => {
   throw new Error("asked a database");
};
const NO_READS: NativeTypeReader = { tables: none, output: none };
/** The connections, which open, and fail when they are asked for anything. */
const unasked = async (name: string | undefined): Promise<Connection> =>
   new Proxy(await lookup(name), {
      get: (target, key) =>
         ["fetchSchemaForTables", "fetchSchemaForSQLStruct", "runSQL"].includes(
            String(key),
         )
            ? none
            : Reflect.get(target, key, target),
   });
/** As 0.30.0 read them. The recorded text has no describe. */
const types = (): NativeTypeReader => ({
   ...typesBefore031(lookup, describeOutputTypes),
   output: async () => ({ unsupported: true }),
});

/** Captures the version over `file`: as one that 0.30.0 published, unless told. */
async function captured({
   file,
   types: reader = types(),
   connection = lookup,
   published = "before",
}: {
   file?: VersionContract;
   types?: NativeTypeReader;
   connection?: ConstructorParameters<typeof Capture>[0];
   published?: "since" | "before";
} = {}) {
   const { files } = await hashPackageTreeWithFiles(folder);
   const result = await captureVersion({
      capture: new Capture(connection, file),
      pool: {
         makeSaves: ({ job, read }) => runSavesJob(structuredClone(job), read),
      },
      job: {
         folder,
         directory,
         paths: ["model.malloy"],
         connections: [
            { name: "bq", dialect: "standardsql" },
            { name: "duckdb", dialect: "duckdb" },
         ],
         queriesLimited: false,
         storedTables: {
            materialization: null,
            versionScoped: false,
            extractReaderStored: [],
            version: { id: "1.0.0", files },
         },
      },
      types: reader,
      published,
   });
   if ("refused" in result) throw new Error(JSON.stringify(result.refused));
   const versions = new VersionFiles(directory);
   const written = (await writeVersionFile(versions, {
      ...result.saves,
      contentHash: "content",
      warnings: [],
   }))!;
   const read = await versions.get(written.key);
   if (!read.found) throw new Error(read.reason);
   const facts = read.version.storedTables!;
   if ("failed" in facts) throw new Error(facts.failed);
   const unknownKeys = new UnknownConnectionKeys(() => {});
   const addresses = Object.fromEntries(
      Object.entries(facts.tables).map(([sourceID, { address }]) => {
         if ("untextable" in address) return [sourceID.split("@")[0], null];
         const name = address.connectionName;
         const connection = connections.get(name)!;
         return [
            sourceID.split("@")[0],
            storedAddressOfFacts(address, {
               environmentName: "env",
               packageName: "pkg",
               connectionIdentity: connectionStoredIdentity(
                  name,
                  connection,
                  unknownKeys,
               ),
               dialect: connection.dialectName,
               tableFold: facts.plan.tableFolds[sourceID],
            }),
         ];
      }),
   );
   const contract =
      result.contract === undefined
         ? undefined
         : decodeContract(JSON.parse(result.contract));
   return { ...result, contract, addresses, inputsHash: written.inputsHash };
}

it("keeps each address of a version that has no contract, and gives it one", async () => {
   const first = await captured();
   expect(first.addresses).toEqual(recorded.addresses);
   expect(first.missing).toEqual([]);
   const asked = first.saves.askedTables.map((table) =>
      upstreamTableKey(table),
   );
   expect(asked.sort()).toEqual(recorded.asked);
   expect(first.contract?.upstreamSchemas).toEqual(OF_0_30.upstreamSchemas);

   // Each later start has the contract alone, and finds the same file by it.
   const later = await captured({
      file: first.contract,
      types: NO_READS,
      connection: unasked,
   });
   expect(later.fileHeldAll).toBe(true);
   expect(later.addresses).toEqual(recorded.addresses);
   expect(later.inputsHash).toBe(first.inputsHash);
}, 60_000);

it("keeps them over the contract that 0.30.0 wrote, and asks no database", async () => {
   const { addresses, fileHeldAll, missing } = await captured({
      file: OF_0_30,
      types: NO_READS,
      connection: unasked,
   });
   expect(addresses).toEqual(recorded.addresses);
   expect(missing).toEqual([]);
   expect(fileHeldAll).toBe(true);
}, 60_000);

it("keeps them over a contract with no reading that its plan asks for", async () => {
   const { upstreamSchemas, ...file } = OF_0_30;
   const { addresses, contract } = await captured({
      file,
      connection: unasked,
   });
   expect(addresses).toEqual(recorded.addresses);
   expect(contract).toEqual({ ...file, upstreamSchemas });
}, 60_000);

it("keeps them when the types of a table that 0.30.0 did not ask for cannot be read", async () => {
   const { tables, output } = types();
   const lone = upstreamTableKey({ connectionName: "bq", table: "p.d.lone" });
   const { addresses, missing, contract } = await captured({
      types: {
         output,
         tables: async (asked) => ({
            ...(await tables(asked)),
            [lone]: { unread: "catalog_query_failed" },
         }),
      },
   });
   expect(addresses).toEqual(recorded.addresses);
   expect(missing).toEqual([]);
   expect(contract?.upstreamSchemas).not.toHaveProperty(lone);
}, 60_000);

it("plans a version of this release over the types of every table that it reads", async () => {
   const { saves, addresses, contract } = await captured({
      published: "since",
   });
   const lone = { connectionName: "bq", table: "p.d.lone" };
   expect(saves.askedTables).toContainEqual(lone);
   expect(contract?.upstreamSchemas).toHaveProperty([upstreamTableKey(lone)]);
   expect(addresses.listed).toBe(recorded.addresses.listed);
   // Its address holds the types of the joined table too.
   expect(addresses.lone_joined).toMatch(/^[0-9a-f]{64}$/);
   expect(addresses.lone_joined).not.toBe(recorded.addresses.lone_joined);
}, 60_000);
