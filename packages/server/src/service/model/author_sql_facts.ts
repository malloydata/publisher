// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What an author's SQL reads, as facts: enough to say, for any scope a DuckDB
 * connection is held to, which text is refused and in which sources, with no
 * model in memory and no parse. The verdict is not here, since a connection's
 * scope is a setting of the environment.
 */

import type { AuthorSqlInventory } from "./author_sql_inventory";

/** One SQL text of a model file, on one connection of the DuckDB dialect. */
export interface AuthorSqlText {
   connection: string;
   what: AuthorSqlInventory["byConnection"][number]["what"];
   /** A table path stands as `SELECT * FROM <path>`, an expression as `SELECT <expression>`. */
   sql: string;
   /**
    * The sources and named queries of the file, imports included, whose
    * definition holds the text at any depth, a join's too. Empty: it is in none,
    * as in a given's default, and stands for the whole file.
    */
   definitions: string[];
   /** Of an expression: an argument stands directly after a `-`, which no managed connection takes. */
   minusBeforeArgument?: true;
}

export interface AuthorSqlFact extends AuthorSqlText {
   /** What it names, in the order met. Null: DuckDB's parser does not read it as SELECT statements. */
   reads: SqlReference[] | null;
}

/** One thing a text names. */
export type SqlReference =
   | {
        /** Each part lower case, and "" where none is written. */
        catalog: string;
        schema: string;
        table: string;
        /** It is read at a version: `AT (...)`. */
        atVersion?: true;
     }
   /**
    * What no managed connection may name, whatever its schemas, in words that go
    * into the refusal: `the table function 'read_csv'`, `a DESCRIBE, SHOW or SUMMARIZE`.
    */
   | { neverManaged: string };
