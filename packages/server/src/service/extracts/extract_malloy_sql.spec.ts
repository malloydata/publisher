// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The statement check an extract-bound connection runs before each statement
 * admits the SQL Malloy itself writes for a reader: nests, window functions,
 * filtered and distinct aggregates, `pick`, a join to the managed database's
 * own table, arrays, an index query. A shape it cannot read would fail
 * a reader's query closed, so each is run end to end here, over a DuckDB-file
 * DuckLake destination, through a runtime compiled against the binding.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig, Runtime, type Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   managedSchemas,
   recordConnectionType,
} from "../connections/connection_type";
import { recordManagedScope } from "../connections/types/ducklake_catalog";
import { testFileURL } from "../../test_helpers/test_file_url";
import { ExtractBinder, ExtractBoundConnection } from "./extract_binding";
import { malloyTypePredictor } from "./extract_columns";
import { snapshotsChangingTables } from "../materialization/run/extract_catalog";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-malloy-sql-"));
const lake = path.join(tmp, "data") + "/";
const catalog = {
   postgresConnection: { host: "catalog.test", port: 5432, databaseName: "l" },
};

const MODEL = `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('main.src_orders') -> { select: id, account_id, name, amount, tags }

source: customers is credible.table('customers') extend {
  primary_key: id
}

source: orders is credible.table('orders') extend {
  join_one: customers with account_id
  dimension: size is pick 'big' when amount > 50 else 'small'
  measure:
    n is count()
    revenue is amount.sum()
    big_revenue is amount.sum() { where: amount > 50 }
    names is count(name)
  view: by_customer is {
    group_by: customers.customer_name
    aggregate: n, revenue
    nest: by_size is { group_by: size; aggregate: n }
  }
}
`;

let destination: DuckDBConnection;
let origin: DuckDBConnection;
let runtime: Runtime;

beforeAll(async () => {
   destination = new DuckDBConnection(
      "credible_dest",
      path.join(tmp, "dest.duckdb"),
   );
   await destination.runSQL("INSTALL ducklake");
   await destination.runSQL("LOAD ducklake");
   await destination.runSQL(
      `ATTACH 'ducklake:${path.join(tmp, "meta.ducklake")}' AS credible (DATA_PATH '${lake}')`,
   );
   await destination.runSQL("CREATE SCHEMA credible.extracts");
   await destination.runSQL(
      "CREATE TABLE credible.main.customers AS SELECT * FROM (VALUES (1, 'Acme Corp'), (2, 'Globex Inc')) t(id, customer_name)",
   );
   origin = new DuckDBConnection("pg", path.join(tmp, "origin.duckdb"));
   await origin.runSQL(
      "CREATE TABLE src_orders AS SELECT * FROM (VALUES (1, 1, 'Acme', 100.0, ['a']), (2, 1, 'ACME', 50.0, ['b']), (3, 2, 'Globex', 10.0, ['a', 'c'])) t(id, account_id, name, amount, tags)",
   );
   const managed = recordConnectionType(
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
   const destinations = new MalloyConfig({ connections: {} });
   destinations.wrapConnections(() => ({
      lookupConnection: async () => destination,
   }));
   const dir = path.join(tmp, "pkg");
   fs.mkdirSync(dir);
   fs.writeFileSync(path.join(dir, "m.malloy"), MODEL);
   const binder = new ExtractBinder(
      { packageName: "sales", packagePath: dir },
      {
         environmentName: "e",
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
      async (name) => (name === "credible" ? managed : origin) as Connection,
      // Its list column read as the stand-in Malloy's types give it: the
      // generation built below holds it.
      {
         async predict(query, declaration) {
            const p = await malloyTypePredictor.predict(query, declaration);
            return "refused" in p ? { columns: p.standIn } : p;
         },
      },
   );
   const connections = binder.connectionsFor(await binder.scan());
   const bound = (await connections.lookupConnection(
      "credible",
   )) as ExtractBoundConnection;
   const address = [...bound.addresses][0];
   // Generation 1, built as its build commits it (tagged with its address
   // and generation), and bound at that snapshot.
   await destination.runSQL("BEGIN TRANSACTION");
   await destination.runSQL(
      `CALL credible.set_commit_message('malloy-publisher', 'extract', extra_info => '${JSON.stringify({ publisherExtract: { address, generation: 1 } })}')`,
   );
   await destination.runSQL(
      `CREATE TABLE credible.extracts.${address}__g1 AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, 'Acme', 100.0::DOUBLE, ['a']), (2, 1, 'ACME', 50.0, ['b']), (3, 2, 'Globex', 10.0, ['a', 'c'])) t(id, account_id, name, amount, tags)`,
   );
   await destination.runSQL("COMMIT");
   const snapshot = Number(
      (
         await destination.runSQL(
            "SELECT max(snapshot_id) AS s FROM ducklake_snapshots('credible')",
         )
      ).rows[0].s,
   );
   binder.setManifestEntries(() => [
      {
         physicalTableName: `${address}__g1`,
         destination: "credible",
         dataAsOf: new Date().toISOString(),
         extract: {
            target: "credible.orders",
            address,
            generation: 1,
            snapshot,
         },
      },
   ]);
   runtime = new Runtime({
      urlReader: { readURL: async () => MODEL },
      connections,
   });
});

afterAll(async () => {
   await destination?.close();
   await origin?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

const run = async (query: string) =>
   (
      await runtime
         .loadModel(new URL(testFileURL("pkg", "m.malloy")))
         .loadQuery(query)
         .run()
   ).data.toObject();

describe("Malloy's SQL for an extract's reader", () => {
   it("runs a nest, a join to main, filtered and distinct aggregates and pick", async () => {
      const rows = await run(
         "run: orders -> by_customer + { order_by: customer_name }",
      );
      expect(rows).toEqual([
         {
            customer_name: "Acme Corp",
            n: 2,
            revenue: 150,
            by_size: [
               { size: "big", n: 1 },
               { size: "small", n: 1 },
            ],
         },
         {
            customer_name: "Globex Inc",
            n: 1,
            revenue: 10,
            by_size: [{ size: "small", n: 1 }],
         },
      ]);
      expect(
         await run(
            "run: orders -> { aggregate: big_revenue, names, n; group_by: size; order_by: size }",
         ),
      ).toEqual([
         { big_revenue: 100, names: 1, n: 1, size: "big" },
         { big_revenue: 0, names: 2, n: 2, size: "small" },
      ]);
   });

   it("runs a window function, an array's elements and an index query", async () => {
      expect(
         await run(
            "run: orders -> { group_by: name; aggregate: revenue; calculate: r is rank(); order_by: revenue desc; limit: 2 }",
         ),
      ).toEqual([
         { name: "Acme", revenue: 100, r: 1 },
         { name: "ACME", revenue: 50, r: 2 },
      ]);
      expect(
         await run(
            "run: orders -> { group_by: t is tags.each; aggregate: n; order_by: t }",
         ),
      ).toEqual([
         { t: "a", n: 2 },
         { t: "b", n: 1 },
         { t: "c", n: 1 },
      ]);
      // An index query: the shape the value index reads.
      const indexed = (await run("run: orders -> { index: name, size }")) as {
         fieldName: string;
         fieldValue: string | null;
      }[];
      expect(
         indexed
            .filter((r) => r.fieldName === "name")
            .map((r) => r.fieldValue)
            .sort(),
      ).toEqual(["ACME", "Acme", "Globex"]);
   });
});
