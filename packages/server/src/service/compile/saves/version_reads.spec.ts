// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { modelColumns } from "../../../test_helpers/model_columns";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { readPackageURL } from "../../../utils";
import { describeOutputTypes } from "../../extracts/describe_extract";
import { Capture, contractText } from "../../inputs/capture";
import { decodeContract, type VersionContract } from "../../inputs/contract";
import { readUpstreamSchemas } from "../../materialization/run/upstream_schema_read";
import type { SavesJob } from "./make_saves";
import { SaveStore } from "./save_store";
import { VersionFiles } from "./version_file";
import { ContractLacksInputError, readsOfContract } from "./version_reads";
import { makeWholeSaves, writeVersionFile } from "./whole_saves";

const root = fs.mkdtempSync(path.join(os.tmpdir(), "version-reads-"));
let duckdb: DuckDBConnection;
beforeAll(async () => {
   duckdb = new DuckDBConnection("duckdb", ":memory:");
   await duckdb.runSQL(
      "CREATE OR REPLACE TABLE t (id INT, amount DECIMAL(12,2))",
   );
});
afterAll(async () => {
   await duckdb.close();
   fs.rmSync(root, { recursive: true, force: true });
});

const FILES = {
   "a.malloy": `source: a is duckdb.table('t') extend { measure: n is count() }`,
   // The same table, by another path.
   "b.malloy": `import "a.malloy"\nsource: b is duckdb.table('main.t')`,
   "c.malloy": `source: c is duckdb.sql("SELECT id, 1 AS one FROM t")
source: d is duckdb.sql("""SELECT * FROM %{ c -> { select: * } }""")`,
};
const folder = path.join(root, "package");
beforeAll(() => {
   fs.mkdirSync(folder);
   for (const [name, text] of Object.entries(FILES)) {
      fs.writeFileSync(path.join(folder, name), text);
   }
});

const jobIn = (
   directory: string,
): Omit<SavesJob, "inputs" | "connections"> => ({
   folder,
   directory,
   paths: Object.keys(FILES),
   queriesLimited: false,
});

async function madeIn(
   directory: string,
   reads: ReturnType<typeof readsOfContract>,
) {
   const { read, inputs, connections } = reads;
   const saves = await makeWholeSaves(
      { ...jobIn(directory), inputs, connections },
      read,
   );
   const written = await writeVersionFile(new VersionFiles(directory), {
      ...saves,
      contentHash: "content",
   });
   return { saves, written };
}

/** The contract of a capture over the database. */
async function captured(): Promise<VersionContract> {
   const capture = new Capture(async () => duckdb);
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
      tables: (tables) =>
         readUpstreamSchemas({
            tables,
            connection: async () => duckdb,
            refresh: true,
            keepLastOnFailure: false,
         }),
      output: (_name, sql) => describeOutputTypes(duckdb, sql),
   });
   expect(result.missing).toEqual([]);
   return decodeContract(
      JSON.parse(contractText(result, { publisher: "0.31.0" })),
   );
}

/** No connection is known: only its name is. */
const fromContract = (contract: VersionContract) =>
   readsOfContract(contract, new Map([["duckdb", {}]]), async () => {
      throw new Error("the contract says it");
   });

describe("the inputs of a version", () => {
   it("come from its contract alone, and are the same each time", async () => {
      const contract = await captured();
      const first = await madeIn(
         path.join(root, "first"),
         fromContract(contract),
      );
      expect(first.saves.made.map(({ state }) => state)).toEqual([
         "saved",
         "saved",
         "saved",
      ]);
      const again = await madeIn(
         path.join(root, "again"),
         fromContract(contract),
      );
      expect(first.written).toBeDefined();
      expect(again.written).toEqual(first.written);
   });

   it("are not whole when the contract lacks one, and nothing is saved", async () => {
      const contract = await captured();
      const directory = path.join(root, "lacking");
      const lacking = {
         ...contract,
         inputs: contract.inputs.filter(({ kind }) => kind === "sql"),
      };
      const error = await madeIn(directory, fromContract(lacking)).catch(
         (error: unknown) => error,
      );
      expect(error).toBeInstanceOf(ContractLacksInputError);
      expect((error as ContractLacksInputError).missing).toEqual([
         expect.objectContaining({ kind: "table", name: "t" }),
         expect.objectContaining({ kind: "table", name: "main.t" }),
      ]);
      expect((await new SaveStore(directory).list()).size).toBe(0);
   });

   it("name a connection that only the contract knows, and no longer the server", async () => {
      const contract = await captured();
      const { connections } = readsOfContract(
         contract,
         new Map(),
         async () => undefined,
      );
      expect(connections).toEqual([{ name: "duckdb", dialect: "duckdb" }]);
   });
});
