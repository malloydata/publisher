// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a version's file says of the access rules of its sources, for the package's warnings. */

import type { ComparedColumn } from "./real_tables";

/** Of one source from which a query can reach a stored table, or an extract. */
export interface AccessReads {
   modelPath: string;
   source: string;
   sourceID: string;
   /** The sourceIDs of those tables. */
   reached: string[];
   /**
    * The tables that it reads by such a name as a save gives an extract's target
    * (`core/saved_target.ts`). Absent: none.
    */
   extracts?: Omit<ComparedColumn, "column">[];
   /**
    * Where a gate or a protected given decides on it, what it, its other conditions and
    * the joins it declares compare. `computed`: what no stored table answers. Absent: no
    * rule stands on it.
    */
   rule?: ComparedColumn[] | "computed";
   /**
    * Each given that nothing protects which a `where:` of its own compares by `=` or `in`
    * with a computed value, and a field that this is computed from, where it reads one.
    */
   unmarked?: { given: string; from?: string }[];
}
