// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { modelColumns } from "../../test_helpers/model_columns";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { BaseConnection } from "@malloydata/malloy/connection";
import { MalloyConfig, Runtime, type Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../../logger";
import type { Version } from "../../storage/DatabaseInterface";
import { managedLake } from "../../test_helpers/managed_lake";
import { recordConnectionType } from "../connections/connection_type";
import { NO_CHECKS } from "../../test_helpers/held_checks";
import { testFileURL } from "../../test_helpers/test_file_url";
import { VersionFiles } from "../compile/saves/version_file";
import { SaveStore } from "../compile/saves/save_store";
import { ContractLacksInputError } from "../compile/saves/version_reads";
import type { MissingInput } from "../compile/saves/model_keys";
import { VersionMaker } from "../compile/saves/version_maker";
import { makeWholeSaves } from "../compile/saves/whole_saves";
import type { StartingEnvironment } from "../environment/environment";
import { newSchemaWaits } from "../extracts/extract_binding";
import { Capture, contractText } from "../inputs/capture";
import { decodeContract, type VersionContract } from "../inputs/contract";
import { readUpstreamSchemas } from "../materialization/run/upstream_schema_read";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { captureKept } from "./capture_kept";
import {
   atStart,
   connectionsWith,
   decodedContractOf,
   versionsAtStart,
} from "./kept_contracts";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "kept-contracts-"));
const ORIGIN = "pg.table('main.src_orders')";
const FILES = {
   "copy.malloy": `#(extract) into="credible.Orders" freshness.window="1h"
query: orders_extract is ${ORIGIN} -> { select: id, amount }
`,
   "reader.malloy": `source: orders is credible.table('Orders') extend {
  measure: revenue is amount.sum()
}
`,
   "publisher.json": `{"name":"sales","version":"1.0.0"}`,
};

let lake: Awaited<ReturnType<typeof managedLake>>;
let origin: DuckDBConnection;
beforeAll(async () => {
   lake = await managedLake(tmp);
   origin = new DuckDBConnection("pg", path.join(tmp, "pg.duckdb"));
   await origin.runSQL("CREATE TABLE src_orders (id INTEGER, amount DOUBLE)");
   fs.mkdirSync(folder);
   for (const [name, text] of Object.entries(FILES)) {
      fs.writeFileSync(path.join(folder, name), text);
   }
});
afterAll(async () => {
   await origin?.close();
   await lake?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

const folder = path.join(tmp, "sales");
const ROW = {
   environmentId: "env-1",
   packageName: "sales",
   versionId: "1.0.0",
   contentHash: "content",
} as Version;
const connections = [
   { name: "pg", type: "duckdb" },
   { name: "credible", type: "ducklake" },
] as ReturnType<StartingEnvironment["connections"]>;
let managed = async (): Promise<unknown> => lake.managed;
const environmentWith = (
   held: Awaited<ReturnType<StartingEnvironment["contractOf"]>>,
   /** What "pg" is there. */
   pg?: { config: (typeof connections)[number]; connection: Connection },
): StartingEnvironment => {
   const configured = pg ? [pg.config, connections[1]!] : connections;
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: async (name) =>
         (name === "credible"
            ? await managed()
            : (pg?.connection ?? origin)) as Connection,
   }));
   return {
      environmentName: "e",
      waits: newSchemaWaits(),
      tableMoves: () => "refuse",
      versions: async () => [ROW],
      unversioned: () => [],
      contractOf: async () => held,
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
      connections: () => configured,
      loginOf: () => undefined,
      malloyConfig: () => config,
      configOf: () => undefined,
      serve: async () => {},
      extracts: () => ({
         environmentName: "e",
         ...lake.extracts,
         connections: () => configured,
      }),
   };
};

it("captures a version that declares an extract, with no address in what it saves", async () => {
   const directory = path.join(tmp, "captured");
   const pool = new PackageLoadPool(1);
   try {
      const { version, missing } = await captureKept(
         environmentWith({ state: "none" }),
         ROW,
         {
            directory,
            pool,
            checks: NO_CHECKS,
            signal: new AbortController().signal,
         },
      );
      expect(missing).toEqual([]);
      expect(version.contract().inputs.map(({ handle }) => handle)).toEqual([
         "main.src_orders",
      ]);
      const read = await new VersionFiles(directory).get(version.key!);
      if (!read.found) throw new Error(read.reason);
      expect(
         read.version.files.map(({ path, state }) => [path, state]),
      ).toEqual([
         ["copy.malloy", "saved"],
         ["reader.malloy", "saved"],
      ]);
      expect(JSON.stringify(read.version)).not.toMatch(/orders__x[0-9a-f]/);
      // The connection that it extracts into has no input.
      const dialects = [
         { name: "credible", dialect: "duckdb" },
         { name: "pg", dialect: "duckdb" },
      ];
      expect(version.contract().connections).toEqual(dialects);
      // The table that only the extract's query reads, and not the extract's target.
      const lists = {
         dialects,
         readAt: [
            {
               connection: "pg",
               asked: "main.src_orders",
               held: "main.src_orders",
            },
         ],
      };
      expect(read.version).toMatchObject(lists);

      // A start that makes it from the contract records the same.
      const elsewhere = path.join(tmp, "captured-again");
      const { versions } = await versionsAtStart(
         environmentWith({
            state: "held",
            contract: version.contract(),
            skipped: [],
         }),
         elsewhere,
      );
      const made = await new VersionMaker(pool).make(
         await versions[0]!.toMake(),
      );
      expect(made.key).toBe(version.key!);
      expect(await new VersionFiles(elsewhere).get(made.key!)).toMatchObject({
         found: true,
         version: lists,
      });
   } finally {
      await pool.shutdown();
   }
}, 60_000);

it("keeps apart what two environments' contracts say of what only an extract's query reads", async () => {
   // One folder of saves, as the environments of a server have. No file reads "pg".
   const directory = path.join(tmp, "shared");
   const saying = (dialect: string) => {
      const config = {
         name: "pg",
         type: dialect,
         ...(dialect === "postgres" && {
            postgresConnection: { host: "pg.test", databaseName: "sales" },
         }),
      } as (typeof connections)[number];
      const named = new Proxy(origin, {
         get: (on, key) => {
            if (key === "dialectName") return dialect;
            const value: unknown = Reflect.get(on, key, on);
            return typeof value === "function" ? value.bind(on) : value;
         },
      });
      const contract: VersionContract = {
         formatVersion: 1,
         capturedAt: "",
         holdsExtractInputs: true,
         inputs: [
            {
               connectionName: "pg",
               handle: "main.src_orders",
               kind: "table",
               origin: "inferred",
               columns: [{ name: "id", type: "number", nativeType: "INTEGER" }],
               schema: {
                  type: "table",
                  name: "pg:main.src_orders",
                  dialect,
                  connection: "pg",
                  tablePath: "main.src_orders",
                  fields: [
                     { name: "id", type: "number", numberType: "integer" },
                     { name: "amount", type: "number", numberType: "float" },
                  ],
               },
            },
         ],
      };
      const connection = recordConnectionType(named, dialect, { config });
      return { config, connection, contract, dialect };
   };
   const environments = [saying("duckdb"), saying("postgres")];
   const pool = new PackageLoadPool(1);
   try {
      const keys: string[] = [];
      for (const { config, connection, contract } of environments) {
         const { versions } = await versionsAtStart(
            environmentWith(
               { state: "held", contract, skipped: [] },
               { config, connection },
            ),
            directory,
         );
         const made = await new VersionMaker(pool).make(
            await versions[0]!.toMake(),
         );
         if (made.key === undefined) throw made.why;
         keys.push(made.key);
      }
      expect(new Set(keys).size).toBe(environments.length);
      const files = new VersionFiles(directory);
      for (const [at, { dialect }] of environments.entries()) {
         expect(await files.get(keys[at]!)).toMatchObject({
            found: true,
            version: {
               dialects: [
                  { name: "credible", dialect: "duckdb" },
                  { name: "pg", dialect },
               ],
            },
         });
      }
   } finally {
      await pool.shutdown();
   }
}, 60_000);

it("takes the dialect of a connection with no input from the contract's list", async () => {
   const contract: VersionContract = {
      formatVersion: 1,
      capturedAt: "",
      inputs: [],
      connections: [{ name: "pg", dialect: "snowflake" }],
   };
   const environment = environmentWith({
      state: "held",
      contract,
      skipped: [],
   });
   const { versions } = await versionsAtStart(
      environment,
      path.join(tmp, "listed"),
   );
   const { job } = await versions[0]!.toMake();
   const pg = { name: "pg", dialect: "snowflake" };
   expect(job.connections).toContainEqual(pg);
   // And a capture over it.
   expect(connectionsWith(environment, contract)).toContainEqual(pg);
});

it("says that what was kept of a version's last capture cannot be used", async () => {
   const requests = JSON.stringify({
      part: {
         contract: {
            formatVersion: 1,
            capturedAt: "",
            inputs: [],
            connections: ["duckdb", "postgres"].map((dialect) => ({
               name: "pg",
               dialect,
            })),
         },
         inputsHash: "h",
         saved: [],
         missing: [],
      },
   });
   const contracts = {
      getCaptureRequests: async () => requests,
   } as unknown as StartingEnvironment["contracts"];
   const warn = spyOn(logger, "warn");
   try {
      const { versions } = await versionsAtStart(
         { ...environmentWith({ state: "none" }), contracts },
         path.join(tmp, "dropped"),
      );
      expect(versions).toEqual([]);
      expect(warn.mock.calls as unknown[][]).toContainEqual([
         expect.stringContaining("the version is captured again"),
         {
            packageName: "sales",
            versionId: "1.0.0",
            why: 'it gives connection "pg" two kinds of database, duckdb and postgres',
         },
      ]);
   } finally {
      warn.mockRestore();
   }
});

it("says which connection a contract gives two kinds of database, and what cures it", async () => {
   const input = (dialect: string, handle: string) => ({
      connectionName: "pg",
      handle,
      kind: "table",
      origin: "inferred",
      columns: [],
      schema: {
         type: "table",
         name: `pg:${handle}`,
         dialect,
         connection: "pg",
         tablePath: handle,
         fields: [],
      },
   });
   const file = JSON.stringify({
      schema: {
         formatVersion: 1,
         capturedAt: "",
         inputs: [input("snowflake", "a"), input("postgres", "b")],
      },
   });
   const contracts = {
      getWholeVersionContract: async () => ({
         file,
         hash: "h",
         inputsHash: "i",
         named: false,
      }),
   } as unknown as StartingEnvironment["contracts"];
   const { versions } = await versionsAtStart(
      { ...environmentWith({ state: "none" }), contracts },
      path.join(tmp, "two-kinds"),
   );
   const reason =
      'Its input contract could not be read: it gives connection "pg" two kinds of database, snowflake and postgres. Send the right contract file as `contractLocation`, or publish a new version.';
   expect(decodedContractOf(versions[0]!)).toEqual({
      state: "contract_unread",
      reason,
      unusable: "format_unsupported",
   });
   await expect(versions[0]!.toMake()).rejects.toMatchObject({ reason });
});

it("makes what reads an extract from the contract alone, with no address in it", async () => {
   const capture = new Capture(async () => origin);
   const model = await new Runtime({
      urlReader: { readURL: async () => `source: o is ${ORIGIN}` },
      connections: capture.source.connections,
   }).getModel(new URL(testFileURL("m.malloy")));
   const captured = await capture.finish(
      await modelColumns([model._modelDef]),
      {
         tables: (tables) =>
            readUpstreamSchemas({
               tables,
               connection: async () => origin,
               refresh: true,
               keepLastOnFailure: false,
            }),
         output: async () => {
            throw new Error("It reads no SQL text.");
         },
      },
   );
   expect(captured.missing).toEqual([]);
   const contract = decodeContract(
      JSON.parse(contractText(captured, { publisher: "0.30.0" })),
   );
   await origin.runSQL("DROP TABLE src_orders");

   const directory = path.join(tmp, "saves");
   const versionWith = async (contract: VersionContract) => {
      const { versions } = await versionsAtStart(
         environmentWith({ state: "held", contract, skipped: [] }),
         directory,
      );
      return versions[0]!.toMake();
   };
   const { job, read } = await versionWith(contract);
   // Published by an earlier release, it keeps the addresses that it had then.
   expect(job.storedTables).toMatchObject({ keepsUntyped: true });
   expect(
      (await versionWith({ ...contract, needsTypes: true })).job.storedTables,
   ).not.toHaveProperty("keepsUntyped");
   const asked: MissingInput[] = [];
   const { made } = await makeWholeSaves(job, (missing) => {
      asked.push(...missing);
      return read!(missing);
   });
   // The job compiled the extract's query, over the contract's columns of its origin.
   expect(asked).toContainEqual(
      expect.objectContaining({
         connection: "credible",
         compiled: expect.objectContaining({ connectionName: "pg" }),
      }),
   );
   expect(made.map(({ path, state }) => [path, state])).toEqual([
      ["copy.malloy", "saved"],
      ["reader.malloy", "saved"],
   ]);
   const store = new SaveStore(directory);
   for (const { key } of made) {
      expect(JSON.stringify(await store.get(key!))).not.toMatch(
         /orders__x[0-9a-f]/,
      );
   }

   // Without the origin's columns, those of the copy are not known.
   const lacking = await versionWith({ ...contract, inputs: [] });
   await expect(makeWholeSaves(lacking.job, lacking.read!)).rejects.toThrow(
      ContractLacksInputError,
   );

   // Of a contract that is known to be a part, what reads the extract is refused, and why.
   const reads = spyOn(BaseConnection.prototype, "fetchSchemaForTables");
   try {
      const part = await atStart(
         environmentWith({ state: "none" }),
         path.join(tmp, "part"),
         ROW,
         {
            contract: () => ({ ...contract, inputs: [] }),
            refusedBefore: new Map(),
            isNamed: false,
            skipped: [],
            part: { missing: [] },
         },
      ).toMake();
      const { made: ofPart, inputs } = await makeWholeSaves(
         part.job,
         part.read!,
      );
      expect(ofPart.map(({ path, state }) => [path, state])).toEqual([
         ["copy.malloy", "refused"],
         ["reader.malloy", "refused"],
      ]);
      expect(inputs).toMatchObject([
         {
            connection: "credible",
            schema: null,
            refused: expect.stringContaining("input contract does not hold"),
         },
      ]);
      expect(reads).not.toHaveBeenCalled();
   } finally {
      reads.mockRestore();
   }

   managed = () => Promise.reject(new Error("no server at secret.host"));
   await expect(versionWith(contract)).rejects.toMatchObject({
      reason: expect.stringMatching(
         /^Connection "credible".* cannot be opened/,
      ),
      triesAgain: true,
   });
});
