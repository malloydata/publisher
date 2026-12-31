// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a version's file says of how to learn how its sources compare strings. */

/**
 * Of one source. It is found by the sourceID that its name has in a model file, for
 * every file that imports it has it by the same one.
 */
export interface StringReads {
   sourceID: string;
   connection: string;
   dialect: string;
   /**
    * The sourceIDs of the stored tables that a query on it can reach. While none of
    * them is bound, nothing is asked.
    */
   reached: string[];
   /**
    * Its string fields and those of its joins, as the source computes them. A probe
    * is a query that a database describes, and never runs: its column
    * `probe_value_<i>` is the field at the path `fields[i]`.
    */
   probes?: { sql: string; fields: string[][] }[];
   /** Fields that no query selects, by path. How they compare is not known. */
   unprobed?: string[][];
   /**
    * Tables that the catalog is asked of: how BigQuery compares their columns, in
    * place of probes; elsewhere which of their columns are real (`domain/real_tables.ts`).
    */
   tables?: string[];
}
