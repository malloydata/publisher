// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Has db-duckdb read every Malloy schema with DuckDB 1.x's type names
 * (duckdb_type_names.ts says which, and why). Apart from that file because a
 * package-load worker, which reads the names, never imports db-duckdb.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { duckdb1Names, RENAMED, renamedTypes } from "./duckdb_type_names";

type Fill = (structDef: object, typeMap: Record<string, string>) => void;

let installed = false;

/** Read every DuckDB schema with 1.x's type names. Idempotent. */
export function installDuckDBTypeNames(): void {
   if (installed) return;
   installed = true;
   // On the class that has it: a member added to DuckDBConnection's own would
   // turn the hard close off (duckdb_hard_close.ts audits its members).
   let proto = DuckDBConnection.prototype as unknown as {
      fillStructDefFromTypeMap?: Fill;
   } | null;
   while (proto && !Object.hasOwn(proto, "fillStructDefFromTypeMap")) {
      proto = Object.getPrototypeOf(proto);
   }
   const fill = proto?.fillStructDefFromTypeMap;
   if (!proto || typeof fill !== "function") {
      throw new Error(
         "db-duckdb has no fillStructDefFromTypeMap, so its columns cannot be typed as DuckDB 1.x typed them",
      );
   }
   proto.fillStructDefFromTypeMap = function (structDef, typeMap) {
      const { selectStr, tablePath } = structDef as {
         selectStr?: string;
         tablePath?: string;
      };
      const names = duckdb1Names(
         selectStr === undefined
            ? { handle: tablePath ?? "" }
            : { sql: selectStr },
      );
      const named: Record<string, string> = {};
      const held = new Map<string, string>();
      for (const [column, type] of Object.entries(typeMap)) {
         named[column] = renamedTypes(type, names);
         if (named[column] !== type) held.set(column, type);
      }
      fill.call(this, structDef, named);
      if (held.size > 0) {
         Object.defineProperty(structDef, RENAMED, { value: held });
      }
   };
}
