// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a capture takes in of a version's extracts: the table that an extract
 * copies is an input, and its target is none.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Connection,
   MalloyConfig,
   type TableSourceDef,
} from "@malloydata/malloy";
import { afterAll, beforeAll, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { runSavesJob } from "./whole_saves";
import {
   managedSchemas,
   recordConnectionType,
} from "../../connections/connection_type";
import { recordManagedScope } from "../../connections/types/ducklake_catalog";
import { describeOutputTypes } from "../../extracts/describe_extract";
import {
   ExtractBinder,
   ExtractBoundConnection,
} from "../../extracts/extract_binding";
import { snapshotsChangingTables } from "../../materialization/run/extract_catalog";
import { Capture } from "../../inputs/capture";
import { decodeContract, type VersionContract } from "../../inputs/contract";
import { nativeTypes } from "../../inputs/read_inputs";
import { withSchemaReads } from "../../inputs/schema_reader";
import { captureVersion } from "./version_capture";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-capture-"));
const lake = path.join(tmp, "data") + "/";
const catalog = {
   postgresConnection: { host: "catalog.test", port: 5432, databaseName: "l" },
};
const FILES = {
   "copy.malloy": `source: slim is pg.table('main.src_orders') extend { except: note }
#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is slim -> { select: id, amount }
`,
   "reader.malloy": `source: orders is credible.table('orders') extend {
  measure: revenue is amount.sum()
}
`,
};

let destination: DuckDBConnection;
let managed: DuckDBConnection;
let origin: DuckDBConnection;
let destinations: MalloyConfig;
/** An origin that does not answer. */
let away: Connection;

beforeAll(async () => {
   destination = new DuckDBConnection("lake", path.join(tmp, "dest.duckdb"));
   await destination.runSQL("INSTALL ducklake");
   await destination.runSQL("LOAD ducklake");
   await destination.runSQL(
      `ATTACH 'ducklake:${path.join(tmp, "meta.ducklake")}' AS credible (DATA_PATH '${lake}')`,
   );
   await destination.runSQL("CREATE SCHEMA credible.extracts");
   destinations = new MalloyConfig({ connections: {} });
   destinations.wrapConnections(() => ({
      lookupConnection: async () => destination,
   }));
   managed = recordConnectionType(
      new DuckDBConnection("credible", path.join(tmp, "managed.duckdb")),
      "ducklake",
      {
         managed: true,
         schemas: managedSchemas(),
         config: {
            name: "credible",
            type: "ducklake",
            managed: true,
            ducklakeConnection: { catalog, storage: { bucketUrl: lake } },
         },
      },
   );
   // Opened first: a scope is recorded on the instance the connection holds.
   await managed.runSQL("SELECT 1");
   recordManagedScope(managed, "credible", [`${lake}main/`]);
   origin = new DuckDBConnection("pg", path.join(tmp, "pg.duckdb"));
   await origin.runSQL(
      "CREATE TABLE src_orders (id INTEGER, amount DOUBLE, note VARCHAR)",
   );
   const refuses = () => Promise.reject(new Error("connection refused"));
   away = withSchemaReads<Connection>(
      new DuckDBConnection("away", path.join(tmp, "away.duckdb")),
      { tables: refuses, sql: refuses },
   );
   for (const [name, text] of Object.entries(FILES)) {
      fs.writeFileSync(path.join(tmp, name), text);
   }
});

afterAll(async () => {
   await managed?.close();
   await destination?.close();
   await origin?.close();
   await away?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

async function capture(
   pg: Connection = origin,
   file?: VersionContract,
   paths = Object.keys(FILES),
   /** Of a version that is there: its run takes the copies of its extracts. */
   ofVersion?: { isRun: boolean },
) {
   const lookup = async (name?: string): Promise<Connection> =>
      bound.lookupConnection(name);
   const captured = new Capture(lookup, file, undefined, ofVersion?.isRun);
   const binder = new ExtractBinder(
      { packageName: "sales", packagePath: tmp },
      {
         environmentName: "env",
         snapshotsChangingTables,
         destinations: () =>
            [
               {
                  name: "credible",
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog,
                     storage: { bucketUrl: lake },
                     destinationSchema: "extracts",
                  },
               },
            ] as never,
         destinationConfig: () => destinations,
         capture: captured,
         comparedLater: true,
      },
      async (name) =>
         name === "credible" ? managed : name === "away" ? away : pg,
   );
   const bound = binder.connectionsFor(await binder.scan());
   const result = await captureVersion({
      capture: captured,
      pool: {
         makeSaves: ({ job, read }) => runSavesJob(structuredClone(job), read),
      },
      job: {
         folder: tmp,
         directory: fs.mkdtempSync(path.join(tmp, "saves-")),
         paths,
         connections: ["credible", "pg", "away"].map((name) => ({
            name,
            dialect: "duckdb",
         })),
         queriesLimited: false,
      },
      extracts: binder,
      types: nativeTypes(lookup, describeOutputTypes),
      published: ofVersion ? "before" : file === undefined ? "now" : "since",
   });
   if ("refused" in result) throw new Error(JSON.stringify(result.refused));
   return result;
}

const given = ({ saves }: Awaited<ReturnType<typeof capture>>) =>
   saves.inputs.map((input) => ({
      asked: input.kind === "table" ? input.name : input.sql,
      path: (input.schema as TableSourceDef | null)?.tablePath,
      columns: input.schema?.fields.map((f) => f.name),
   }));

it("takes the table that an extract copies as an input, and not its target", async () => {
   const result = await capture();
   expect(result.missing).toEqual([]);
   expect(result.saves.made.map(({ state }) => state)).toEqual([
      "saved",
      "saved",
   ]);
   const { inputs } = decodeContract(JSON.parse(result.contract!));
   expect(
      inputs.map((i) => [
         i.connectionName,
         i.handle,
         i.columns.map((c) => c.name),
      ]),
   ).toEqual([["pg", "main.src_orders", ["id", "amount"]]]);
   const { reads, rewritten } = JSON.parse(result.requests);
   expect(reads).toEqual([
      {
         connectionName: "credible",
         kind: "table",
         asked: "orders",
         extractTarget: true,
      },
      { connectionName: "pg", kind: "table", asked: "main.src_orders" },
   ]);
   expect(rewritten).toEqual([
      { path: "copy.malloy", hash: expect.stringMatching(/^[0-9a-f]{64}$/) },
   ]);
});

it("takes it when no file but the extract's query reads it", async () => {
   const result = await capture(origin, undefined, ["reader.malloy"]);
   expect(given(result).map(({ asked }) => asked)).toEqual(["orders"]);
   expect(
      decodeContract(JSON.parse(result.contract!)).inputs.map((i) => i.handle),
   ).toEqual(["main.src_orders"]);
});

it("gives a target the columns of its query and its name as declared, whatever is built", async () => {
   const built = spyOn(
      ExtractBoundConnection.prototype as unknown as {
         generationSchema(): Promise<{ error: string }>;
      },
      "generationSchema",
   ).mockResolvedValue({ error: "the table built before was read" });
   try {
      const target = given(await capture()).find((i) => i.asked === "orders");
      expect(target).toEqual({
         asked: "orders",
         path: '"extract target".orders',
         columns: ["id", "amount"],
      });
      expect(built).not.toHaveBeenCalled();
   } finally {
      built.mockRestore();
   }
});

it("asks the origin nothing once the contract holds it", async () => {
   const { contract, saves } = await capture();
   const none = withSchemaReads<Connection>(origin, {
      tables: () => Promise.reject(new Error("read a table")),
      sql: () => Promise.reject(new Error("read a text")),
   });
   const again = await capture(none, decodeContract(JSON.parse(contract!)));
   expect(again.missing).toEqual([]);
   expect(again.fileHeldAll).toBe(true);
   expect(again.saves.made.map(({ key }) => key)).toEqual(
      saves.made.map(({ key }) => key),
   );
});

it("puts the SQL text that only an extract's query reads in every key, as a start does from the contract", async () => {
   const file = path.join(tmp, "of_text.malloy");
   fs.writeFileSync(
      file,
      `#(extract) into="credible.of_text" freshness.window="1h"
query: text_extract is pg.sql("SELECT 1 AS id, 'a' AS name") -> { select: * }
`,
   );
   try {
      const paths = [...Object.keys(FILES), "of_text.malloy"];
      const { contract, saves } = await capture(origin, undefined, paths);
      const held = decodeContract(JSON.parse(contract!));
      const texts = held.inputs.flatMap(({ selectStr }) => selectStr ?? []);
      expect(texts).toEqual(["SELECT 1 AS id, 'a' AS name"]);
      expect(
         saves.inputs.flatMap((i) => (i.kind === "sql" ? [i.sql] : [])),
      ).toEqual(texts);
      const again = await capture(origin, held, paths);
      expect(again.saves.made.map(({ key }) => key)).toEqual(
         saves.made.map(({ key }) => key),
      );
   } finally {
      fs.rmSync(file);
   }
});

/** A run's capture, or a load's, where the bound copy of the extract has `id` and `copied`. */
async function overCopy(pg: Connection, isRun: boolean) {
   const copied = spyOn(
      ExtractBoundConnection.prototype,
      "copiedSchema",
   ).mockImplementation(async (path) => ({
      schema: {
         type: "table",
         name: path,
         dialect: "duckdb",
         connection: "credible",
         tablePath: path,
         fields: ["id", "copied"].map((name) => ({
            type: "number",
            numberType: "integer",
            name,
         })),
      } as TableSourceDef,
   }));
   try {
      const files = ["reader.malloy"];
      const result = await capture(pg, undefined, files, { isRun });
      return {
         columns: given(result).find(({ asked }) => asked === "orders")
            ?.columns,
         asked: copied.mock.calls.length,
      };
   } finally {
      copied.mockRestore();
   }
}

it.each<[string, () => Promise<never> | Promise<object>]>([
   ["throws", () => Promise.reject(new Error("connection refused"))],
   [
      "has no such table",
      async () => ({ schemas: {}, errors: { "pg:main.src_orders": "gone" } }),
   ],
])(
   "gives a run the columns of the copy where the origin %s, and a load none",
   async (_, tables) => {
      const away = withSchemaReads<Connection>(origin, {
         tables: tables as never,
         sql: () => Promise.reject(new Error("read a text")),
      });
      expect(await overCopy(away, true)).toMatchObject({
         columns: ["id", "copied"],
      });
      expect(await overCopy(away, false)).toEqual({
         columns: undefined,
         asked: 0,
      });
   },
);

it("gives a run what the origin answers, whatever its copy has", async () => {
   expect(await overCopy(origin, true)).toEqual({
      columns: ["id", "amount"],
      asked: 0,
   });
   expect(await overCopy(withoutAmount(), true)).toEqual({
      columns: undefined,
      asked: 0,
   });
});

/** The origin answers, and what the extract's query reads is no longer there. */
const withoutAmount = () =>
   withSchemaReads<Connection>(origin, {
      tables: async (tables, options) => {
         const read = await origin.fetchSchemaForTables(tables, options);
         for (const schema of Object.values(read.schemas)) {
            schema.fields = schema.fields.filter(
               (field) => field.name !== "amount",
            );
         }
         return read;
      },
      sql: () => Promise.reject(new Error("read a text")),
   });

/** With another extract, whose origin does not answer: all are compared when one has no columns. */
async function besideOneAway<T>(ask: () => Promise<T>): Promise<T> {
   const file = path.join(tmp, "beside.malloy");
   fs.writeFileSync(
      file,
      `#(extract) into="credible.beside"
query: beside_extract is away.table('main.others') -> { select: id }
`,
   );
   try {
      return await ask();
   } finally {
      fs.rmSync(file);
   }
}

it.each([
   ["a run", true],
   ["a load", false],
])(
   "gives %s what it gives of an extract alone, where the origin of another does not answer",
   async (_, isRun) => {
      const ask = (pg: Connection) => besideOneAway(() => overCopy(pg, isRun));
      expect(await ask(withoutAmount())).toEqual({
         columns: undefined,
         asked: 0,
      });
      expect(await ask(origin)).toEqual({
         columns: ["id", "amount"],
         asked: 0,
      });
   },
);

it("refuses a publish for what each extract itself lacks, where the origin of another does not answer", async () => {
   const publish = (pg: Connection) =>
      besideOneAway(() => capture(pg, undefined, ["reader.malloy"])).then(
         () => [],
         (error: Error) =>
            (
               JSON.parse(error.message) as {
                  why: string;
                  detail: { table: string };
               }[]
            ).map(({ detail, why }) => [detail.table, why]),
      );
   const other = ["main.others", expect.stringContaining("connection refused")];
   expect(await publish(origin)).toEqual([other]);
   expect(await publish(withoutAmount())).toEqual([
      other,
      ["orders", expect.stringContaining("'amount' is not defined")],
   ]);
});
