// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a database build of one source starts from, where its tables are
 * reached, and what `DatabaseTier` (database_build_strategy.ts) drops
 * and key-checks there. There is one tier: a stored table lives in its
 * source's own warehouse. An extract generation is built outside it
 * (extract_build.ts), in its destination's catalog. Read by the source
 * build, the instructed build's key checks, the reclaimer and the database
 * build.
 *
 * Types only.
 */

import type {
   Connection as MalloyConnection,
   Manifest,
   PersistSource,
} from "@malloydata/malloy";
import type { BuildInstruction, ManifestEntry } from "../domain/types";
import type { QueryMetadata } from "../../connections/query_metadata";
import type { sourceIncrementalRefresh } from "./incremental_build";
import type { TargetCheckpoint } from "./target_checkpoints";

/** A source's incremental refresh the run can act on: its context and lineage. */
type IncrementalRefreshTarget = NonNullable<
   ReturnType<typeof sourceIncrementalRefresh>
>;

/** A table `DatabaseTier` drops. */
export interface DroppedTable {
   physicalTableName: string;
   /**
    * The source the table was built for: the staging and backup names a
    * crash can leave derive from it, and are dropped after the table.
    * Absent, only the table is dropped.
    */
   leftoversOf?: string;
   /**
    * The generation of the build the table holds: its staging name, which a
    * crash can leave too, is dropped beside the name builds before
    * generations used.
    */
   leftoverGeneration?: number;
   /**
    * No table held the name: only those staging and backup names are
    * dropped (`staging`: the staging names alone), never whatever has taken
    * the name since.
    */
   leftoversOnly?: "all" | "staging";
}

/** A key check: one row when a key value repeats or is NULL. */
export interface KeyCheck {
   keyColumn: string;
   sql: string;
}

/** What a key check found over one table: whether its key was unique and never NULL. */
export interface KeyCheckRecord {
   keyColumn: string;
   unique: boolean;
}

/** Where a database table is reached: its warehouse connection. */
export interface DatabaseSite {
   connection: MalloyConnection;
   /** Every statement run there carries these (a drop's attribution). */
   runOptions?: { queryMetadata?: QueryMetadata };
}

/** What a database build of one source starts from. */
export interface DatabaseBuildRequest {
   persistSource: PersistSource;
   instruction: BuildInstruction;
   connection: MalloyConnection;
   /** The run's build Manifest, updated with this source's table once built. */
   manifest: Manifest;
   /** The build SQL, rendered over the run's manifest. */
   buildSQL: string;
   /** Every statement of the build carries these (see buildRunSQLOptions). */
   runOptions: { queryMetadata?: QueryMetadata };
   /** How the source's stored upstreams were read, for its entry. */
   upstreamReuse: Pick<ManifestEntry, "upstreamReuse">;
   /** The source's incremental refresh, when it declares one the run can act on. */
   incrementalRefresh?: IncrementalRefreshTarget;
   /**
    * The run's cancel signal. Passed to the statements that read the
    * warehouse (the CTAS, an incremental delta) and never to a swap, DROP or
    * backup, so a cancel never leaves a half-swapped table.
    */
   signal?: AbortSignal;
   /**
    * Throws when the source may no longer read its inputs. Asked once the
    * rebuild's SELECT has ended, before its table replaces the served one. A
    * delta is not asked: it reads and writes the served table in one script.
    */
   assertInputsHold?: () => Promise<void>;
   /**
    * The run's record of this table (target_checkpoints.ts): each phase is
    * written before the warehouse step it guards. Absent, nothing is
    * recorded.
    */
   checkpoint?: TargetCheckpoint;
   /**
    * Who the table is marked as built by, and the address the build is at:
    * with the instruction's generation, the staging table is stamped with
    * the build before its swap (table_mark_sql.ts, `BuildStamp`). Absent, or
    * an instruction with no generation, stamps nothing.
    */
   stampAs?: {
      owner: string;
      address: string;
      run?: string;
      /** A host instructed the build: its stamp says so (`:h`). */
      host?: boolean;
   };
}
