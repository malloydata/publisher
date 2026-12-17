// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spyOn } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";

/**
 * `spyOn` a `DuckDBConnection` method on the prototype that defines it.
 *
 * A spy on `DuckDBConnection.prototype` for a method it inherits (`runSQL`,
 * `transaction`) leaves that method behind as an own member of
 * `DuckDBConnection.prototype` after `mockRestore()`. Every spec file of a
 * `bun test` run shares the class, and duckdb_hard_close.spec.ts audits its
 * own members, so a later file saw one member too many. On the defining
 * prototype a restore puts back the same member set.
 */
export function spyOnDuckDB<K extends keyof DuckDBConnection & string>(
   name: K,
) {
   let owner: object | null = DuckDBConnection.prototype;
   while (owner && !Object.prototype.hasOwnProperty.call(owner, name)) {
      owner = Object.getPrototypeOf(owner) as object | null;
   }
   if (!owner) {
      throw new Error(`DuckDBConnection has no method ${name}`);
   }
   return spyOn(owner as DuckDBConnection, name);
}
