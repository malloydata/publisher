// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A file that reads an extract compiles against the columns the extract will
 * have, under the target's name as declared. So its save is the same in every
 * environment and package, though the extract has another address in each.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { managedLake } from "../../../test_helpers/managed_lake";
import {
   ExtractBinder,
   type ExtractBoundConnection,
   predictedTargetSchema,
} from "../../extracts/extract_binding";
import { savedTargetPath } from "../../core/saved_target";
import { recordedExtracts } from "./extract_targets";
import type { GivenInput } from "./given_schemas";
import type { MissingInput } from "./model_keys";
import { SaveStore } from "./save_store";
import type { SavedModel } from "./saved_model";
import { makeWholeSaves } from "./whole_saves";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "saved-extracts-"));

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

let lake: Awaited<ReturnType<typeof managedLake>>;
beforeAll(async () => {
   lake = await managedLake(tmp);
});
afterAll(async () => {
   await lake?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

/** The saves of the package under two names, with what they were compiled over. */
async function savesIn(
   environmentName: string,
   packageName: string,
   amount: string,
   files: Record<string, string> = FILES,
) {
   const folder = path.join(tmp, environmentName);
   fs.mkdirSync(folder);
   for (const [name, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(folder, name), text);
   }
   const origin = new DuckDBConnection("pg", path.join(folder, "pg.duckdb"));
   try {
      await origin.runSQL(`CREATE TABLE src_orders (id INTEGER, ${amount})`);
      await origin.runSQL("CREATE TABLE src_people (name VARCHAR)");
      const connectionOf = async (name?: string) =>
         (name === "credible" ? lake.managed : origin) as Connection;
      const binder = new ExtractBinder(
         { packageName, packagePath: folder },
         {
            environmentName,
            ...lake.extracts,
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
            const connection = await bound.lookupConnection(input.connection);
            if (input.compiled) {
               const target = await predictedTargetSchema(
                  connection,
                  input.name,
                  input.compiled,
               );
               if (!target || "error" in target) throw new Error(target?.error);
               const { schema } = target;
               const tablePath = savedTargetPath(input.name);
               inputs.push({ ...input, schema: { ...schema, tablePath } });
               continue;
            }
            const { schemas, errors } = await connection.fetchSchemaForTables(
               { table: input.name },
               {},
            );
            if (!schemas.table) throw new Error(errors.table);
            inputs.push({ ...input, schema: schemas.table });
         }
         return { inputs, connections: [] };
      };
      const directory = path.join(folder, "saves");
      const extracts = {
         bound: await binder.boundFiles(),
         ...(await binder.ownQueries()),
         rewrites: [...(await binder.rerootedTexts())].map(
            ([modelPath, source]) => ({ modelPath, source }),
         ),
      };
      const { made, inputs } = await makeWholeSaves(
         {
            folder,
            directory,
            paths: Object.keys(files),
            inputs: [],
            connections: ["credible", "pg"].map((name) => ({
               name,
               dialect: "duckdb",
            })),
            queriesLimited: false,
            extracts,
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
      const recorded = recordedExtracts({ extracts }, inputs);
      return { address: [...addresses][0], keys, inputs, saves, recorded };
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
   // The target alone, as a parse finds it: no file here reads the origin. The job
   // reads it for the extract's query, which gives the target its columns, in its order.
   expect(one.inputs).toMatchObject([
      {
         connection: "credible",
         name: "orders",
         schema: { fields: [{ name: "id" }, { name: "amount" }] },
      },
   ]);
});

it("records the same for later jobs everywhere, as the version's file has one key", async () => {
   const one = await savesIn("six", "sales", "amount DOUBLE");
   const two = await savesIn("seven", "marketing", "amount DOUBLE");
   expect(two.address).not.toBe(one.address);
   expect(one.recorded).toMatchObject({
      job: { rewrites: [{ modelPath: "copy.malloy" }] },
      targets: [{ connection: "credible", name: "orders" }],
   });
   expect(two.recorded).toEqual(one.recorded);
});

it("saves it again when a column of the origin has another type", async () => {
   const one = await savesIn("three", "sales", "amount DOUBLE");
   const two = await savesIn("four", "sales", "amount INTEGER");
   expect(two.inputs).not.toEqual(one.inputs);
   expect(two.keys).not.toEqual(one.keys);
});

it("compiles each extract after the definitions of its own file", async () => {
   const extract = (target: string, fields: string) =>
      `#(extract) into="credible.${target}" freshness.window="1h"
query: ${target}_extract is src -> { select: ${fields} }
`;
   const { inputs } = await savesIn("five", "sales", "amount DOUBLE", {
      "orders.malloy": `source: src is pg.table('main.src_orders')
${extract("orders", "id, amount")}${extract("order_ids", "id")}`,
      // Another source of the same name.
      "people.malloy": `source: src is pg.table('main.src_people')
${extract("people", "name")}`,
      "reader.malloy": ["orders", "order_ids", "people"]
         .map((name) => `source: ${name} is credible.table('${name}')\n`)
         .join(""),
   });
   const columns = inputs.flatMap((input) =>
      input.kind === "table" && input.connection === "credible"
         ? [[input.name, input.schema?.fields.map((field) => field.name)]]
         : [],
   );
   expect(Object.fromEntries(columns)).toEqual({
      orders: ["id", "amount"],
      order_ids: ["id"],
      people: ["name"],
   });
});
