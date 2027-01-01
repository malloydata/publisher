// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The job that plans a version's stored tables says which tables' types it asks
 * for, and refuses only what reads one that has none. A version published before
 * 0.31.0 asks for what 0.30 asked for, and keeps its addresses.
 */

import type { SQLSourceRequest } from "@malloydata/malloy";
import { afterEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DialectConnection } from "../../../test_helpers/dialect_connection";
import type { UpstreamSchemaReading } from "../../materialization/domain/upstream_schemas";
import { savedTargetPath } from "../../core/saved_target";
import type { GivenInput } from "./given_schemas";
import type { MissingInput } from "./model_keys";
import { targetsIn } from "./stored_tables_job";
import { VersionFiles } from "./version_file";
import { makeWholeSaves, writeVersionFile } from "./whole_saves";

const cleanups: (() => unknown)[] = [];
afterEach(async () => {
   for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

const MODEL = `##! experimental { sql_functions }
source: orders is wh.table('s.orders')
source: texts is wh.sql("SELECT 1 AS id, 'a' AS category")
#(materialize) name="s.listed"
source: listed is orders -> { group_by: id }
#(materialize) name="s.expression"
source: expression is orders -> { group_by: id, more is sql_number("amount + 1") }
#(materialize) name="s.joined"
source: joined is texts extend { join_one: lone is wh.table('s.items') on id = lone.item_id } -> { group_by: lone.price }
#(materialize) name="s.of_text"
source: of_text is texts -> { group_by: category }
`;

const READ = (nativeType: string): UpstreamSchemaReading => ({
   columns: ["id", "amount", "category", "item_id", "order_id", "price"].map(
      (name) => ({
         name,
         nativeType,
      }),
   ),
   dialect: "standardsql",
});

/** What the job answers where `types` holds the readings, by table. */
async function planned(
   types: Record<string, UpstreamSchemaReading>,
   keepsUntyped?: true,
) {
   const folder = fs.mkdtempSync(path.join(os.tmpdir(), "asked-"));
   cleanups.push(() => fs.rmSync(folder, { recursive: true, force: true }));
   const directory = fs.mkdtempSync(path.join(os.tmpdir(), "asked-saves-"));
   cleanups.push(() => fs.rmSync(directory, { recursive: true, force: true }));
   fs.writeFileSync(path.join(folder, "m.malloy"), MODEL);
   const wh = new DialectConnection("standardsql", folder);
   cleanups.push(() => wh.close());
   const saves = await makeWholeSaves(
      {
         folder,
         directory,
         paths: ["m.malloy"],
         inputs: [],
         connections: [{ name: "wh", dialect: wh.dialectName }],
         queriesLimited: false,
         storedTables: {
            materialization: null,
            versionScoped: false,
            extractReaderStored: [],
            version: { id: "1.0.0" },
            ...(keepsUntyped && { keepsUntyped }),
         },
      },
      async (missing: MissingInput[]) => {
         const inputs: GivenInput[] = [];
         for (const input of missing) {
            if (input.kind === "table") {
               const { schemas } = await wh.fetchSchemaForTables(
                  { table: input.name },
                  {},
               );
               const read = types[input.name];
               inputs.push({
                  ...input,
                  schema: schemas.table!,
                  ...(read && { types: read }),
               });
            } else if (input.kind === "sql") {
               const { structDef } = await wh.fetchSchemaForSQLStruct(
                  {
                     type: "sql_select",
                     name: input.sql,
                     selectStr: input.sql,
                     connection: input.connection,
                     dialect: input.dialect,
                     fields: [],
                  } as unknown as SQLSourceRequest,
                  {},
               );
               inputs.push({ ...input, schema: structDef! });
            }
         }
         return { inputs, connections: [] };
      },
   );
   const facts = saves.storedTables?.facts;
   if (!facts || "failed" in facts) throw new Error(facts?.failed ?? "no plan");
   const written = await writeVersionFile(new VersionFiles(directory), {
      ...saves,
      contentHash: "content",
   });
   const nameOf = (sourceID: string) => sourceID.split("@")[0]!;
   return {
      asked: saves.askedTables.map(
         ({ connectionName, table, untyped }) =>
            `${connectionName} ${table}${untyped ? ", untyped" : ""}`,
      ),
      planned: Object.keys(facts.plan.tables).map(nameOf).sort(),
      addresses: Object.fromEntries(
         Object.entries(facts.tables).map(([id, { address }]) => [
            nameOf(id),
            address,
         ]),
      ),
      key: written!.key,
   };
}

const ALL = ["expression", "joined", "listed", "of_text"];
const [WIDE, NARROW] = [READ("NUMERIC(12, 4)"), READ("NUMERIC(12, 2)")];

it("asks for each table an address holds, and refuses alone what reads one without types", async () => {
   const whole = await planned({ "s.orders": WIDE, "s.items": WIDE });
   expect(whole.asked).toEqual(["wh s.items", "wh s.orders"]);
   expect(whole.planned).toEqual(ALL);

   const lacks = await planned({ "s.orders": WIDE });
   expect(lacks.asked).toEqual(["wh s.items, untyped", "wh s.orders"]);
   expect(lacks.planned).toEqual(["expression", "listed", "of_text"]);
   expect(lacks.addresses.joined).toEqual({
      untextable: expect.stringContaining('"s.items" on connection wh'),
   });
   expect({ ...lacks.addresses, joined: null }).toEqual({
      ...whole.addresses,
      joined: null,
   });

   // A read that failed is asked for again; what the catalog said is an answer.
   const failed = await planned({
      "s.orders": { unread: "catalog_query_failed" },
      "s.items": { unread: "not_found" },
   });
   expect(failed.asked).toEqual(["wh s.items", "wh s.orders, untyped"]);
   expect(failed.planned).not.toContain("listed");
}, 60_000);

it("gives another address where a type changed, also below a text and an expression", async () => {
   const one = await planned({ "s.orders": WIDE, "s.items": WIDE });
   const two = await planned({ "s.orders": NARROW, "s.items": NARROW });
   for (const name of ["expression", "joined", "listed"]) {
      expect(two.addresses[name]).not.toEqual(one.addresses[name]);
   }
   expect(two.addresses.of_text).toEqual(one.addresses.of_text);
}, 60_000);

it("asks for a version published before 0.31.0 what 0.30 asked, and folds no more", async () => {
   const old = await planned({ "s.orders": WIDE }, true);
   expect(old.asked).toEqual(["wh s.orders"]);
   expect(old.planned).toEqual(ALL);
   // Types that 0.30 did not read move no address, though they are at hand.
   const more = await planned({ "s.orders": WIDE, "s.items": WIDE }, true);
   expect(more.asked).toEqual(old.asked);
   expect(more.addresses).toEqual(old.addresses);
}, 60_000);

it("makes a version again whose file was made without the mark", async () => {
   const types = { "s.orders": WIDE, "s.items": WIDE };
   const { key } = await planned(types);
   expect((await planned(types)).key).toBe(key);
   expect((await planned(types, true)).key).not.toBe(key);
}, 60_000);

it("knows an extract's target by what declares it, and not by its schema's name", () => {
   const path = savedTargetPath("orders");
   const table = (connection: string, name: string) =>
      ({
         kind: "table",
         connection,
         dialect: "duckdb",
         name,
         schema: { tablePath: path },
      }) as unknown as GivenInput;
   const isTarget = targetsIn([
      table("lake", "lake.orders"),
      // A real table, in a schema that has that name.
      table("pg", path),
   ]);
   const of = (connectionName: string, name: string) =>
      isTarget({ connectionName, table: name });
   expect(of("lake", path)).toBe(true);
   expect(of("pg", path)).toBe(false);
   expect(of("lake", savedTargetPath("items"))).toBe(false);
   expect(of("lake", "lake.items")).toBe(false);
});
