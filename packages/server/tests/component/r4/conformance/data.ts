// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The fixture's synthetic data: small, deterministic CSVs every shape reads
 * from its package's `data/` directory. No customer data or names: a store
 * with numbered customers, invented regions and generated orders.
 *
 * The rows carry the cases that make a stored answer differ from a live one
 * when something is wrong: a customer with no orders, an order whose customer
 * is missing (and one with none), NULL amounts and regions, two orders on one
 * instant, dates across a year boundary, and a column named by a reserved word.
 */

const REGIONS = ["north", "south", "east", "west"];
const STATUSES = ["placed", "shipped", "returned"];

function csv(header: string[], rows: (string | number | null)[][]): string {
   const cell = (v: string | number | null) =>
      v === null ? "" : typeof v === "number" ? String(v) : `"${v}"`;
   return [header.join(","), ...rows.map((r) => r.map(cell).join(","))].join(
      "\n",
   );
}

/** 8 customers; customer 8 has no orders. */
function customers(): string {
   const rows: (string | number | null)[][] = [];
   for (let id = 1; id <= 8; id++) {
      rows.push([
         id,
         `Customer ${String(id).padStart(2, "0")}`,
         id % 3 === 0 ? "enterprise" : id % 3 === 1 ? "smb" : "consumer",
         REGIONS[id % REGIONS.length],
         `2024-0${(id % 9) + 1}-1${id % 10}`,
      ]);
   }
   return csv(["id", "name", "segment", "home_region", "signup_date"], rows);
}

/** 48 orders over 2024-11 .. 2025-02. */
function orders(): string {
   const rows: (string | number | null)[][] = [];
   for (let id = 1; id <= 48; id++) {
      // Customer 9 does not exist; one order has no customer.
      const customer = id === 47 ? 9 : id === 48 ? null : (id % 7) + 1;
      const region = id % 11 === 0 ? null : REGIONS[(id * 3) % REGIONS.length];
      const amount = id % 13 === 0 ? null : ((id * 37) % 200) + 0.25 * (id % 4);
      const month = ["2024-11", "2024-12", "2025-01", "2025-02"][id % 4];
      const day = String((id % 27) + 1).padStart(2, "0");
      const hour = String((id * 5) % 24).padStart(2, "0");
      // Orders 20 and 21 share an instant.
      const instant =
         id === 21 ? "2025-01-22 05:00:00" : `${month}-${day} ${hour}:15:00`;
      rows.push([
         id,
         customer,
         region,
         STATUSES[id % STATUSES.length],
         amount,
         (id % 5) * 0.05,
         `${month}-${day}`,
         instant,
         (id % 3) + 1,
      ]);
   }
   return csv(
      [
         "id",
         "customer_id",
         "region",
         "status",
         "amount",
         "discount",
         "order_date",
         "created_at",
         "order",
      ],
      rows,
   );
}

/** Two order lines per order, a third on every fifth: the join_many child. */
function lines(): string {
   const rows: (string | number | null)[][] = [];
   let lineId = 1;
   for (let order = 1; order <= 46; order++) {
      const count = order % 5 === 0 ? 3 : order % 9 === 0 ? 0 : 2;
      for (let i = 0; i < count; i++) {
         rows.push([lineId++, order, `sku-${(order + i) % 6}`, (i + 1) * 2]);
      }
   }
   return csv(["line_id", "order_id", "sku", "qty"], rows);
}

/** Every CSV a shape's package carries, by package-relative path. */
export const DATA_FILES: Record<string, string> = {
   "data/customers.csv": customers(),
   "data/orders.csv": orders(),
   "data/lines.csv": lines(),
};

/**
 * The raw sources every shape starts from, as a shared file a shape imports:
 * `orders`, `customers`, `lines`. Explicit types, so a CSV's inference cannot
 * differ between a build and a read.
 */
export const RAW_MODEL = `source: orders_raw is duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, CAST(customer_id AS BIGINT) AS customer_id,
         region, status,
         CAST(amount AS DOUBLE) AS amount, CAST(discount AS DOUBLE) AS discount,
         CAST(order_date AS DATE) AS order_date,
         CAST(created_at AS TIMESTAMP) AS created_at,
         CAST("order" AS BIGINT) AS "order"
  FROM read_csv('data/orders.csv', header=true, all_varchar=true)
""") extend { primary_key: id }

source: customers_raw is duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, name, segment, home_region,
         CAST(signup_date AS DATE) AS signup_date
  FROM read_csv('data/customers.csv', header=true, all_varchar=true)
""") extend { primary_key: id }

source: lines_raw is duckdb.sql("""
  SELECT CAST(line_id AS BIGINT) AS line_id, CAST(order_id AS BIGINT) AS order_id,
         sku, CAST(qty AS BIGINT) AS qty
  FROM read_csv('data/lines.csv', header=true, all_varchar=true)
""") extend { primary_key: line_id }
`;

/** A corpus column's kind, which each warehouse spells as its own type. */
type Kind = "int" | "text" | "float" | "date" | "timestamp";

/** The CSV columns' kinds, by table, as {@link RAW_MODEL} casts them. */
const CORPUS_COLUMNS: Record<string, Record<string, Kind>> = {
   orders: {
      id: "int",
      customer_id: "int",
      region: "text",
      status: "text",
      amount: "float",
      discount: "float",
      order_date: "date",
      created_at: "timestamp",
      order: "int",
   },
   customers: {
      id: "int",
      name: "text",
      segment: "text",
      home_region: "text",
      signup_date: "date",
   },
   lines: { line_id: "int", order_id: "int", sku: "text", qty: "int" },
};

/** The warehouses the corpus can be loaded into. */
export type CorpusWarehouse =
   | "postgres"
   | "bigquery"
   | "snowflake"
   | "sqlserver";

const TYPES: Record<CorpusWarehouse, Record<Kind, string>> = {
   postgres: {
      int: "bigint",
      text: "text",
      float: "double precision",
      date: "date",
      timestamp: "timestamp",
   },
   bigquery: {
      int: "INT64",
      text: "STRING",
      float: "FLOAT64",
      date: "DATE",
      timestamp: "DATETIME",
   },
   snowflake: {
      int: "NUMBER(18,0)",
      text: "VARCHAR",
      float: "FLOAT",
      date: "DATE",
      timestamp: "TIMESTAMP_NTZ(6)",
   },
   sqlserver: {
      int: "bigint",
      text: "nvarchar(400)",
      float: "float",
      date: "date",
      timestamp: "datetime2(6)",
   },
};

/** `name` quoted for `warehouse`, its case kept. */
function quoted(warehouse: CorpusWarehouse, name: string): string {
   return warehouse === "bigquery" ? `\`${name}\`` : `"${name}"`;
}

/** One CSV line's cells: a quoted string, a number, or empty for NULL. */
function cells(line: string): (string | null)[] {
   return [...line.matchAll(/("([^"]*)"|[^,]*)(,|$)/g)]
      .slice(0, line.split(",").length)
      .map((m) => (m[2] !== undefined ? m[2] : m[1] === "" ? null : m[1]));
}

/**
 * The statements that load {@link DATA_FILES} into `warehouse`, each table
 * named `<prefix><table>` (a prefix carries its schema or dataset), typed
 * as {@link RAW_MODEL} casts them, every column named in lower case.
 */
export function corpusSeedSql(
   warehouse: CorpusWarehouse,
   prefix: string,
): string[] {
   return Object.entries(CORPUS_COLUMNS).flatMap(([table, columns]) => {
      const [header, ...rows] = DATA_FILES[`data/${table}.csv`].split("\n");
      const names = header.split(",");
      const literal = (name: string, v: string | null) =>
         v === null
            ? "NULL"
            : columns[name] === "int" || columns[name] === "float"
              ? v
              : `'${v.replace(/'/g, "''")}'`;
      return [
         `CREATE TABLE ${prefix}${table} (${names
            .map(
               (n) => `${quoted(warehouse, n)} ${TYPES[warehouse][columns[n]]}`,
            )
            .join(", ")})`,
         `INSERT INTO ${prefix}${table} VALUES ${rows
            .map(
               (r) =>
                  `(${cells(r)
                     .map((v, i) => literal(names[i], v))
                     .join(", ")})`,
            )
            .join(", ")}`,
      ];
   });
}

/** The statements that drop what {@link corpusSeedSql} created. */
export function corpusDropSql(prefix: string): string[] {
   return Object.keys(CORPUS_COLUMNS).map(
      (table) => `DROP TABLE IF EXISTS ${prefix}${table}`,
   );
}

/**
 * {@link RAW_MODEL} over the tables {@link corpusSeedSql} loads into
 * `warehouse`, read through `connection`.
 */
export function corpusRawModel(
   warehouse: CorpusWarehouse,
   connection: string,
   prefix: string,
): string {
   const keys: Record<string, string> = {
      orders: "id",
      customers: "id",
      lines: "line_id",
   };
   return Object.entries(CORPUS_COLUMNS)
      .map(
         ([table, columns]) => `source: ${table}_raw is ${connection}.sql("""
  SELECT ${Object.keys(columns)
     .map((c) => quoted(warehouse, c))
     .join(", ")} FROM ${prefix}${table}
""") extend { primary_key: ${keys[table]} }
`,
      )
      .join("\n");
}

/** {@link RAW_MODEL} over the Postgres origin `pg`, its tables in `public`. */
export const POSTGRES_RAW_MODEL = corpusRawModel("postgres", "pg", "public.");

/** The statements that load the corpus into a Postgres origin's `public`. */
export function postgresSeedSql(): string[] {
   return corpusSeedSql("postgres", "public.");
}
