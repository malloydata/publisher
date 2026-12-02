// SPIKE (throwaway): the DuckLake destination's fixture and the extract build.
//
//   bun spike/extracts/lake.ts init               main.customers, schema extracts
//   bun spike/extracts/lake.ts build <version>    build sales' extracts (the spike's build)
//   bun spike/extracts/lake.ts drop <version>     drop sales' extract table
//   bun spike/extracts/lake.ts main-orders        create a real main.orders (a decoy)
//   bun spike/extracts/lake.ts list               list every table in the catalog
import { DuckDBInstance } from "@duckdb/node-api";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { PostgresConnection } from "@malloydata/db-postgres";
import * as path from "path";
import {
   extractBuildPlan,
   scanExtracts,
} from "../../src/service/extracts_spike/extracts_spike";

export const ORIGIN = {
   host: "127.0.0.1",
   port: 57491,
   databaseName: "origin",
   userName: "postgres",
   password: "spike",
};
export const CATALOG = `host=127.0.0.1 port=57492 dbname=catalog user=postgres password=spike`;
export const DATA_PATH = process.env.SPIKE_LAKE_DATA!;
const ENV = "spike";
const DEST = "credible_dest";
const SCHEMA = "extracts";
const PKG_DIR = path.join(__dirname, "packages", "sales");

async function lake() {
   const db = await DuckDBInstance.create(":memory:");
   const c = await db.connect();
   await c.run("INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;");
   await c.run(
      `ATTACH 'ducklake:postgres:${CATALOG}' AS lake (DATA_PATH '${DATA_PATH}')`,
   );
   return c;
}

async function main() {
   const [cmd, version = "unversioned"] = process.argv.slice(2);
   const c = await lake();
   if (cmd === "init") {
      await c.run("CREATE SCHEMA IF NOT EXISTS lake.extracts");
      await c.run(
         "CREATE OR REPLACE TABLE lake.main.customers (id BIGINT, customer_name VARCHAR)",
      );
      await c.run(
         "INSERT INTO lake.main.customers VALUES (1, 'Acme Corp'), (2, 'Globex Inc')",
      );
      console.log("init: lake.main.customers (2 rows), schema lake.extracts");
   } else if (cmd === "build") {
      const pg = new PostgresConnection("pg", () => ({}), async () => ({ ...ORIGIN, username: ORIGIN.userName }));
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(() => new FixedConnectionMap(new Map([["pg", pg]]), "pg"));
      for (const decl of scanExtracts(PKG_DIR)) {
         const plan = await extractBuildPlan(
            { environmentName: ENV, packageName: "sales", version, packagePath: PKG_DIR },
            config,
            decl,
            DEST,
            SCHEMA,
         );
         const physical = plan.qualified.replace(`${DEST}.`, "lake.");
         const cols = plan.columns.map((m) => `"${m.name}" ${m.duckdbType}`).join(", ");
         await c.run(
            `ATTACH 'host=${ORIGIN.host} port=${ORIGIN.port} dbname=${ORIGIN.databaseName} user=${ORIGIN.userName} password=${ORIGIN.password}' AS origin (TYPE postgres, READ_ONLY)`,
         );
         // One DuckLake transaction: the table is either the old one or the new one.
         await c.run("BEGIN");
         await c.run(`CREATE OR REPLACE TABLE ${physical} (${cols})`);
         await c.run(
            `INSERT INTO ${physical} SELECT * FROM postgres_query('origin', '${plan.sql.replace(/'/g, "''")}')`,
         );
         await c.run("COMMIT");
         const r = await c.runAndReadAll(`SELECT id::VARCHAR AS id, name, amount::VARCHAR AS amount FROM ${physical} ORDER BY id`);
         const d = await c.runAndReadAll(`DESCRIBE ${physical}`);
         console.log(
            JSON.stringify(
               {
                  built: physical,
                  originSql: plan.sql,
                  columns: plan.columns.map((m) => ({
                     name: m.name,
                     origin: m.origin.nativeType,
                     duckdb: m.duckdbType,
                     note: m.note,
                  })),
                  describe: d.getRowObjectsJson().map((x) => `${x.column_name} ${x.column_type}`),
                  rows: r.getRowObjectsJson(),
               },
               null,
               2,
            ),
         );
         await c.run("DETACH origin");
      }
      await pg.close();
   } else if (cmd === "drop") {
      for (const t of (await c.runAndReadAll(
         "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'extracts'",
      )).getRowObjectsJson()) {
         await c.run(`DROP TABLE lake.extracts."${t.table_name}"`);
         console.log(`dropped lake.extracts.${t.table_name}`);
      }
   } else if (cmd === "clean") {
      await c.run("DROP TABLE IF EXISTS lake.main.orders");
      for (const t of (await c.runAndReadAll(
         "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'extracts'",
      )).getRowObjectsJson()) {
         await c.run(`DROP TABLE lake.extracts."${t.table_name}"`);
      }
      console.log("clean: no main.orders, no extract tables");
   } else if (cmd === "main-orders") {
      await c.run(
         "CREATE OR REPLACE TABLE lake.main.orders (id BIGINT, account_id BIGINT, name VARCHAR, amount DECIMAL(12,2))",
      );
      await c.run(
         "INSERT INTO lake.main.orders VALUES (666, 1, 'DECOY main.orders', 999999.99)",
      );
      console.log("created lake.main.orders with one DECOY row (amount 999999.99)");
   } else if (cmd === "list") {
      console.log(
         (await c.runAndReadAll(
            "SELECT schema_name || '.' || table_name AS t FROM duckdb_tables() WHERE database_name = 'lake' ORDER BY 1",
         )).getRowObjectsJson().map((x) => x.t).join("\n"),
      );
   } else {
      throw new Error(`unknown command ${cmd}`);
   }
   c.closeSync();
}

main().catch((e) => {
   console.error(e);
   process.exit(1);
});
