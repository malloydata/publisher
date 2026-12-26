// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A file that reads an extract compiles against the columns the extract will
 * have, under the target's name as declared. So its save is the same in every
 * environment and package, though the extract has another address in each.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig, type Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   managedSchemas,
   recordConnectionType,
} from "../../connections/connection_type";
import { recordManagedScope } from "../../connections/types/ducklake_catalog";
import {
   ExtractBinder,
   type ExtractBoundConnection,
} from "../../extracts/extract_binding";
import { snapshotsChangingTables } from "../../materialization/run/extract_catalog";
import type { GivenInput } from "./given_schemas";
import type { MissingInput } from "./model_keys";
import { SaveStore } from "./save_store";
import type { SavedModel } from "./saved_model";
import { makeWholeSaves } from "./whole_saves";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "saved-extracts-"));
const lake = path.join(tmp, "data") + "/";
const catalog = {
   postgresConnection: { host: "catalog.test", port: 5432, databaseName: "l" },
};

const FILES = {
   "copy.malloy": `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('main.src_orders') -> { select: id, amount }
`,
   "reader.malloy": `source: orders is credible.table('orders') extend {
  measure: revenue is amount.sum()
}
`,
   "both.malloy": `import "copy.malloy"
import "reader.malloy"
source: copied is orders_extract extend { measure: n is count() }
`,
};

let destination: DuckDBConnection;
let managed: DuckDBConnection;
let destinations: MalloyConfig;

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
});

afterAll(async () => {
   await managed?.close();
   await destination?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

/** The saves of the package under two names, with what they were compiled over. */
async function savesIn(
   environmentName: string,
   packageName: string,
   amount: string,
) {
   const folder = path.join(tmp, environmentName);
   fs.mkdirSync(folder);
   for (const [name, text] of Object.entries(FILES)) {
      fs.writeFileSync(path.join(folder, name), text);
   }
   const origin = new DuckDBConnection("pg", path.join(folder, "pg.duckdb"));
   try {
      await origin.runSQL(`CREATE TABLE src_orders (id INTEGER, ${amount})`);
      const connectionOf = async (name?: string) =>
         (name === "credible" ? managed : origin) as Connection;
      const binder = new ExtractBinder(
         { packageName, packagePath: folder },
         {
            environmentName,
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
         },
         connectionOf,
      );
      const bound = binder.connectionsFor(await binder.scan());
      const { addresses } = (await bound.lookupConnection(
         "credible",
      )) as ExtractBoundConnection;
      const read = async (missing: MissingInput[]) => {
         const inputs: GivenInput[] = [];
         for (const input of missing) {
            if (input.kind !== "table") throw new Error(input.kind);
            const { schemas, errors } = await (
               await bound.lookupConnection(input.connection)
            ).fetchSchemaForTables({ table: input.name }, {});
            if (!schemas.table) throw new Error(errors.table);
            // The binder answers with the path of today's address.
            const schema = { ...schemas.table, tablePath: input.name };
            inputs.push({ ...input, schema });
         }
         return { inputs, connections: [] };
      };
      const directory = path.join(folder, "saves");
      const { made, inputs } = await makeWholeSaves(
         {
            folder,
            directory,
            paths: Object.keys(FILES),
            inputs: [],
            connections: ["credible", "pg"].map((name) => ({
               name,
               dialect: "duckdb",
            })),
            queriesLimited: false,
            extracts: {
               bound: await binder.boundFiles(),
               rewrites: [...(await binder.rerootedTexts())].map(
                  ([modelPath, source]) => ({ modelPath, source }),
               ),
            },
         },
         read,
      );
      expect(made.map(({ state }) => state)).toEqual(made.map(() => "saved"));
      const store = new SaveStore(directory);
      const saves: SavedModel[] = [];
      for (const { key } of made) {
         const save = await store.get(key!);
         if (!save.found) throw new Error(save.reason);
         saves.push(save.value as SavedModel);
      }
      const keys = made.map(({ key }) => key);
      return { address: [...addresses][0], keys, inputs, saves };
   } finally {
      await origin.close();
   }
}

it("saves what reads an extract alike everywhere, with no address in it", async () => {
   const one = await savesIn("one", "sales", "amount DOUBLE");
   const two = await savesIn("two", "marketing", "amount DOUBLE");
   expect(one.address).toMatch(/__x/);
   expect(two.address).not.toBe(one.address);
   expect(two.inputs).toEqual(one.inputs);
   expect(two.keys).toEqual(one.keys);
   for (const { address, saves } of [one, two]) {
      expect(JSON.stringify(saves)).not.toContain(address);
   }
   // The target alone, as a parse finds it: no file here reads the origin. Whoever
   // predicts the extract's columns compiles its query, and reads the origin then.
   expect(one.inputs).toMatchObject([
      { connection: "credible", name: "orders" },
   ]);
});

it("saves it again when a column of the origin has another type", async () => {
   const one = await savesIn("three", "sales", "amount DOUBLE");
   const two = await savesIn("four", "sales", "amount INTEGER");
   expect(two.inputs).not.toEqual(one.inputs);
   expect(two.keys).not.toEqual(one.keys);
});
