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
import type { Version } from "../../storage/DatabaseInterface";
import { managedLake } from "../../test_helpers/managed_lake";
import { NO_CHECKS } from "../../test_helpers/held_checks";
import { testFileURL } from "../../test_helpers/test_file_url";
import { VersionFiles } from "../compile/saves/version_file";
import { SaveStore } from "../compile/saves/save_store";
import { ContractLacksInputError } from "../compile/saves/version_reads";
import type { MissingInput } from "../compile/saves/model_keys";
import { makeWholeSaves } from "../compile/saves/whole_saves";
import type { StartingEnvironment } from "../environment/environment";
import { ExtractBinder } from "../extracts/extract_binding";
import { Capture, contractText } from "../inputs/capture";
import { decodeContract, type VersionContract } from "../inputs/contract";
import { readUpstreamSchemas } from "../materialization/run/upstream_schema_read";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { captureKept } from "./capture_kept";
import { atStart, versionsAtStart } from "./kept_contracts";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "kept-contracts-"));
const ORIGIN = "pg.table('main.src_orders')";
const FILES = {
   "copy.malloy": `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is ${ORIGIN} -> { select: id, amount }
`,
   "reader.malloy": `source: orders is credible.table('orders') extend {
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
): StartingEnvironment => {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: async (name) =>
         (name === "credible" ? await managed() : origin) as Connection,
   }));
   return {
      environmentName: "e",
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
      connections: () => connections,
      loginOf: () => undefined,
      malloyConfig: () => config,
      configOf: () => undefined,
      serve: async () => {},
      extracts: () => ({
         environmentName: "e",
         ...lake.extracts,
         connections: () => connections,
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
   } finally {
      await pool.shutdown();
   }
}, 60_000);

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
   const onMain = spyOn(
      ExtractBinder.prototype as unknown as { compile(): Promise<unknown> },
      "compile",
   );
   const { made } = await makeWholeSaves(job, (missing) => {
      asked.push(...missing);
      return read!(missing);
   });
   expect(onMain).not.toHaveBeenCalled();
   onMain.mockRestore();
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
