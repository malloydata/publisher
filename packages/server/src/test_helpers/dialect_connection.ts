// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Each dialect that stores tables, with no warehouse asked, and a model of every kind of table. */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   getDialect,
   sqlKey,
   type SQLSourceDef,
   type SQLSourceRequest,
   type TableSourceDef,
} from "@malloydata/malloy";
import type { ClassedConnectionType } from "../service/address/connection_classes";
import type { DialectName } from "../service/materialization/domain/dialect";

/** DuckDB compiling as `dialectName`, as `config`'s connection. */
export class DialectConnection extends DuckDBConnection {
   constructor(
      private readonly compilesAs: StoredDialect,
      dir: string,
   ) {
      super("wh", ":memory:", dir);
   }
   get dialectName(): string {
      return this.compilesAs;
   }
   /** The columns {@link WAREHOUSES} gives a table or a query, as its driver would answer. */
   private columns(names: readonly string[]) {
      const { decimal, text } = WAREHOUSES[this.compilesAs];
      return names.map((name) => ({
         ...(name.endsWith("id")
            ? { type: "number", numberType: "integer" }
            : getDialect(this.compilesAs).sqlTypeToMalloyType(
                 name === "category" ? text : decimal,
              )),
         name,
      })) as TableSourceDef["fields"];
   }
   override async fetchTableSchema(
      name: string,
      tablePath: string,
   ): Promise<TableSourceDef> {
      return {
         type: "table",
         name,
         tablePath,
         dialect: this.dialectName,
         connection: this.name,
         fields: this.columns(
            tablePath.includes("items")
               ? ["item_id", "order_id", "price"]
               : ["id", "amount", "category"],
         ),
      };
   }
   override async fetchSelectSchema(
      ref: SQLSourceRequest,
   ): Promise<SQLSourceDef> {
      return {
         type: "sql_select",
         ...ref,
         dialect: this.dialectName,
         name: sqlKey(ref.connection, ref.selectStr),
         fields: this.columns(["id", "category"]),
      };
   }
}

/** The dialects a table is stored on: a SQL Server connection is read-only. */
export type StoredDialect = Exclude<DialectName, "sqlserver">;

/** Each dialect's connection type, the setting that says where it is, and a column type of its own. */
export const WAREHOUSES: Record<
   StoredDialect,
   { type: ClassedConnectionType; at: string; decimal: string; text: string }
> = {
   duckdb: {
      type: "duckdb",
      at: "",
      decimal: "DECIMAL(12,4)",
      text: "VARCHAR",
   },
   postgres: {
      type: "postgres",
      at: "host",
      decimal: "numeric(12,4)",
      text: "character varying",
   },
   standardsql: {
      type: "bigquery",
      at: "defaultProjectId",
      decimal: "NUMERIC(12, 4)",
      text: "STRING",
   },
   snowflake: {
      type: "snowflake",
      at: "account",
      decimal: "NUMBER(12,4)",
      text: "TEXT",
   },
   databricks: {
      type: "databricks",
      at: "host",
      decimal: "decimal(12,4)",
      text: "string",
   },
   trino: {
      type: "trino",
      at: "server",
      decimal: "decimal(12,4)",
      text: "varchar",
   },
   presto: {
      type: "trino",
      at: "server",
      decimal: "decimal(12,4)",
      text: "varchar",
   },
   mysql: {
      type: "mysql",
      at: "host",
      decimal: "decimal(12,4)",
      text: "varchar(20)",
   },
};

/** Every kind of stored table, over a table and over SQL. */
export const EVERY_KIND = `##! experimental.givens
given: LEAST :: number is 1
source: items is wh.table('s.items') extend { primary_key: item_id }
source: orders is wh.table('s.orders') extend {
  primary_key: id
  join_many: items on items.order_id = id
  measure: total is amount.sum(), n is count()
  dimension: twice is amount * 2
}
#(materialize) name="s.plain"
source: plain is orders -> { group_by: category; aggregate: total }
#(materialize) name="s.over_plain"
source: over_plain is plain -> { group_by: category }
#(materialize) name="s.pair" inline=["items"]
source: pair is orders extend { }
#(materialize) name="s.from_sql"
source: from_sql is wh.sql("SELECT 1 AS id, 'a' AS category")
source: viewed is orders extend {
  #(materialize) name="s.by_day"
  view: by_category is { group_by: category; aggregate: n }
  #(rollup) name="s.rolled" grain=["category"]
  measure: rolled is amount.sum()
}
#(materialize) name="s.asked"
query: asked is orders -> { group_by: twice; aggregate: n }
`;

/** A file `beside.malloy` with what {@link EVERY_KIND} lacks: an index, a gate, tables that are refused, and one refreshed in parts. */
export const BESIDE_EVERY_KIND = `##! experimental.givens
import "m.malloy"
given: TEAMS :: string[]
source: indexed is plain extend {
  #(index)
  dimension: label is category
}
#(authorize) 'a' in $TEAMS
source: gated is plain extend { dimension: again is category }
#(access_filter) category in $TEAMS
source: rows is plain extend { join_one: over_plain on category = over_plain.category }
#(materialize) name="s.bounded"
source: bounded is orders -> { group_by: category; where: amount > $LEAST }
#(materialize) name="s.plain"
source: same_name is orders -> { group_by: id }
#(materialize) name="s.over_gated"
source: over_gated is gated -> { group_by: again }
#(materialize) name="s.in_parts" refresh="incremental" watermark="id" merge_key=["category"] freshness.window="24h" freshness.max="48h" freshness.fallback="live"
source: in_parts is orders -> { group_by: id, category }
`;

/** Files that reach a table which must not be answered live, though they do not import it. */
export const THROUGH_FILES = {
   "refuse.malloy": `#(materialize) name="s.kept" freshness.window="24h" freshness.fallback="refuse"
source: kept is wh.table('s.orders') extend { primary_key: id }
`,
   "over.malloy": `import "refuse.malloy"
source: over_kept is kept extend { where: id > 0 }
`,
   "through.malloy": `import { over_kept } from "over.malloy"
source: through is over_kept extend { except: amount }
query: through_rows is through -> { group_by: id }
`,
   "named.malloy": `import { through } from "through.malloy"
`,
};

/** The types a dialect's catalog names for the columns of {@link EVERY_KIND}'s tables. */
export function nativeTypesOf(dialect: StoredDialect): Record<string, string> {
   const { decimal, text } = WAREHOUSES[dialect];
   return {
      id: decimal,
      amount: decimal,
      category: text,
      item_id: decimal,
      order_id: decimal,
      price: decimal,
   };
}
