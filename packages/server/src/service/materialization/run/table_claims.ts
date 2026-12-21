// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which tables an active run of a package writes ({@link TableClaims}), so two
 * runs never write one table at once: a per-package lock, the check that
 * refuses a table another active run holds, and the run's record of what it
 * writes. Read by the materialization service.
 *
 * Writes the run's metadata in the run store. In-process: one Publisher owns
 * its store.
 */

import { errorCodeOf } from "../../../error_code";
import { leafKey } from "../domain/physical_table";
import { MaterializationConflictError } from "../../../errors";
import { logger } from "../../../logger";
import type { RunStore } from "../host";
import {
   isVersionOwnedRun,
   SUPERSEDED_TABLES_KEY,
   tableNamesIn,
   WRITES_TABLES_KEY,
   withRebuiltRecord,
   withWriteRecord,
   withWriteTargets,
   type WriteTarget,
} from "../domain/serving_line";
import { BuildInstruction } from "../domain/types";
import { isActiveRun } from "./run_status";
import { KeyedLock } from "../../locks";
import { assertNoOwnedNameHeld } from "./table_ownership";
import { readRunHistory } from "./run_history";

/**
 * Which tables an active run of a package writes, so two runs never write one
 * table at once. A run records the tables it writes on its own metadata
 * (WRITES_TABLES_KEY); the checks and the records are made under one lock per
 * package, in-process: one publisher owns its store.
 */
export class TableClaims {
   private readonly tableLock = new KeyedLock("tableSet");
   /**
    * The tables a version reclaim is dropping, per package (`env|package`),
    * by {@link leafKey}, counted: registered and cleared under the table
    * lock, and held across the DROPs, which take no lock
    * ({@link withDropClaims}).
    */
   private readonly dropping = new Map<string, Map<string, number>>();

   constructor(private readonly repository: () => RunStore) {}

   /**
    * Run `fn` under the lock in which a published version's run checks and
    * records the tables it writes, per package. Runs of different versions
    * hold different active slots, so this is what keeps two of them from
    * writing one table at once. In-process: one publisher owns its store.
    */
   withTableLock<T>(
      environmentId: string,
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      assertNoOwnedNameHeld("table");
      return this.tableLock.withLock(`${environmentId}|${packageName}`, fn);
   }

   /**
    * A version reclaim's two phases (no table lock is held across its
    * DROPs): `decide`, under the package's table lock, reads the runs and
    * names the tables it will drop, which are registered as drop claims that
    * {@link assertTablesFree} refuses, so no run claims one of them while it
    * is dropped; then `drop` runs with no lock, and the claims are cleared
    * under the lock once it settles, whatever came of it.
    */
   async withDropClaims<D, T>(
      environmentId: string,
      packageName: string,
      decide: () => Promise<{ tables: readonly string[]; decided: D }>,
      drop: (decided: D) => Promise<T>,
   ): Promise<T> {
      const key = `${environmentId}|${packageName}`;
      let claimed: string[] = [];
      const decided = await this.withTableLock(
         environmentId,
         packageName,
         async () => {
            const d = await decide();
            claimed = [...new Set(d.tables.map(leafKey))];
            const counts = this.dropping.get(key) ?? new Map<string, number>();
            for (const t of claimed) counts.set(t, (counts.get(t) ?? 0) + 1);
            if (counts.size > 0) this.dropping.set(key, counts);
            return d.decided;
         },
      );
      try {
         return await drop(decided);
      } finally {
         await this.withTableLock(environmentId, packageName, async () => {
            const counts = this.dropping.get(key);
            for (const t of claimed) {
               const n = (counts?.get(t) ?? 0) - 1;
               if (n > 0) counts?.set(t, n);
               else counts?.delete(t);
            }
            if (counts && counts.size === 0) this.dropping.delete(key);
         });
      }
   }

   /**
    * Refuse tables a version reclaim is dropping ({@link withDropClaims}) and
    * tables another active run of the package writes, and, for a run
    * with instructions, the tables the package's versions share (the
    * newest auto-run's): those are rebuilt only by an auto-run of `latest`,
    * which marks what it makes stale. Called under withTableLock.
    */
   async assertTablesFree(
      environmentId: string,
      packageName: string,
      tables: string[],
      excludeId: string | undefined,
      instructed: boolean,
   ): Promise<void> {
      // Compared by what a name names (see leafKey), not its spelling.
      const wanted = new Set(tables.map(leafKey));
      if (wanted.size === 0) return;
      const dropping = this.dropping.get(`${environmentId}|${packageName}`);
      const beingDropped = tables.find((t) => dropping?.has(leafKey(t)));
      if (beingDropped !== undefined) {
         throw new MaterializationConflictError(
            `Table ${beingDropped} is being dropped by the reclaim of an archived or deleted version of package ${packageName}; retry once the drop finishes.`,
         );
      }
      // Read under the table lock, never from a run's snapshot: what other
      // runs claim is what changes between a run's start and its claim.
      const runs = await readRunHistory(
         this.repository(),
         environmentId,
         packageName,
      );
      for (const m of runs) {
         if (m.id === excludeId) continue;
         if (!isActiveRun(m.status)) continue;
         const clash = tableNamesIn(m.metadata, WRITES_TABLES_KEY).find((t) =>
            wanted.has(leafKey(t)),
         );
         if (clash !== undefined) {
            throw new MaterializationConflictError(
               `Table ${clash} is being written by materialization ${m.id}${m.version ? ` of version ${m.version}` : ""} of package ${packageName}; two runs never write one table at once.`,
            );
         }
      }
      if (!instructed) return;
      // Every committed run the package's versions share: neither one
      // version's own nor one version's instructed run. Runs from before the
      // package's first versioned publish count, instructed ones included:
      // every version may serve them.
      const shared = runs
         .filter(
            (m) =>
               !isVersionOwnedRun(m) &&
               (m.metadata?.mode !== "orchestrated" || m.version === null) &&
               // A run loading its manifest has recorded it already.
               (m.status === "MANIFEST_FILE_READY" ||
                  (m.status === "MANIFEST_ROWS_READY" && m.manifest != null)),
         )
         .flatMap((m) =>
            Object.values(m.manifest?.entries ?? {}).map(
               (e) => e.physicalTableName,
            ),
         );
      const clash = shared.find((t) => wanted.has(leafKey(t)));
      if (clash !== undefined) {
         throw new MaterializationConflictError(
            `Table ${clash} is one the versions of package ${packageName} share, which only an auto-run of its latest version rebuilds; name tables of your own in buildInstructions.`,
            undefined,
            // Lasts until the request names tables of its own.
            false,
         );
      }
   }

   /**
    * Before an auto-run of a version builds the tables in `instructions`:
    * refuse them if another active run writes one, and record them as this
    * run's (WRITES_TABLES_KEY), under the package's table lock. For the
    * shared tables of a `scope: package` version (`supersede`), also mark
    * every other run's entries for them superseded (SUPERSEDED_TABLES_KEY),
    * in the same lock hold.
    */
   async claimTables(
      environmentId: string,
      packageName: string,
      id: string,
      instructions: BuildInstruction[],
      {
         supersede,
         targets,
      }: { supersede: boolean; targets?: WriteTarget[] } = { supersede: true },
   ): Promise<void> {
      const tables = [...new Set(instructions.map((i) => i.physicalTableName))];
      await this.withTableLock(environmentId, packageName, async () => {
         await this.assertTablesFree(
            environmentId,
            packageName,
            tables,
            id,
            false,
         );
         const run = await this.repository().getMaterializationById(id);
         const metadata = targets
            ? withWriteTargets(run?.metadata ?? null, targets)
            : { ...(run?.metadata ?? {}) };
         await this.repository().updateMaterialization(id, {
            metadata: { ...metadata, [WRITES_TABLES_KEY]: tables },
         });
         if (!supersede) return;
         await this.markSuperseded(
            environmentId,
            packageName,
            id,
            instructions,
         );
      });
   }

   /**
    * Record, on run `id`, that it rebuilt `record`'s table in full, at the
    * generation it names (WRITES_KEY, `rebuilt`, domain/serving_line.ts),
    * just before the rebuild's swap writes the served name, so the record
    * exists whether the run then commits, fails or is cancelled. Also
    * written to `reseededTables`, for 0.27.x readers so a rollback below
    * 0.28 does not append onto a reseeded table; remove when 0.27.x is no
    * longer a supported rollback target (withRebuiltRecord,
    * deprecation:reseeded-tables-write). Not under the
    * package's table lock: it is written from inside a build, which may hold
    * an owned-name lock, and that lock comes after the table lock
    * (run/README.md). While a run builds, only it writes its own record:
    * markSuperseded and markHeldElsewhere write only runs whose manifests
    * name entries, which a building run's does not yet.
    */
   async recordReseed(id: string, record: WriteTarget): Promise<void> {
      const run = await this.repository().getMaterializationById(id);
      await this.repository().updateMaterialization(id, {
         metadata: withRebuiltRecord(run?.metadata ?? null, record, new Date()),
      });
   }

   /**
    * Append to run `id`'s write records (WRITES_KEY) one more table write,
    * before the build that writes it: a resume's move of a table it does not
    * keep to a new generation (run_resume.ts). Not under the package's table
    * lock, for the reason {@link recordReseed} gives.
    */
   async recordWrite(id: string, record: WriteTarget): Promise<void> {
      const run = await this.repository().getMaterializationById(id);
      await this.repository().updateMaterialization(id, {
         metadata: withWriteRecord(run?.metadata ?? null, record),
      });
   }

   /**
    * Record the tables run `id` writes (WRITES_TABLES_KEY) and where each
    * lives (WRITES_KEY, its targets),
    * under the package's table lock, which a reclaim of swept runs decides
    * under: the reclaim reads either no record, and decides nothing, or this
    * one, and keeps these tables.
    */
   async recordTargets(
      environmentId: string,
      packageName: string,
      id: string,
      instructions: BuildInstruction[],
      targets: WriteTarget[],
   ): Promise<void> {
      await this.withTableLock(environmentId, packageName, async () => {
         const run = await this.repository().getMaterializationById(id);
         await this.repository().updateMaterialization(id, {
            metadata: {
               ...withWriteTargets(run?.metadata ?? null, targets),
               // Every table, by name: a target is recorded only for a
               // source the package's plan knows, and the run's may differ.
               [WRITES_TABLES_KEY]: [
                  ...new Set(instructions.map((i) => i.physicalTableName)),
               ],
            },
         });
      });
   }

   /**
    * Mark, on every other run of the package, the entries a run about to
    * write `instructions` makes stale: an entry naming one of those tables
    * built from another definition (another content address) no longer says
    * what the table holds, whatever happens to this run. An entry from the
    * same definition still does, and is left alone; so is a run already
    * marked. Called under withTableLock.
    */
   async markSuperseded(
      environmentId: string,
      packageName: string,
      id: string,
      instructions: BuildInstruction[],
   ): Promise<void> {
      // Keyed by what a name names (see leafKey), not its spelling.
      const rebuilt = new Map<string, Set<string>>();
      for (const i of instructions) {
         const table = leafKey(i.physicalTableName);
         const addresses = rebuilt.get(table) ?? new Set<string>();
         addresses.add(i.sourceEntityId);
         rebuilt.set(table, addresses);
      }
      for (const m of await readRunHistory(
         this.repository(),
         environmentId,
         packageName,
      )) {
         if (m.id === id) continue;
         const marked = tableNamesIn(m.metadata, SUPERSEDED_TABLES_KEY);
         const already = new Set(marked.map(leafKey));
         const stale = Object.values(m.manifest?.entries ?? {})
            .filter((e) => {
               const table = leafKey(e.physicalTableName);
               const addresses = rebuilt.get(table);
               return (
                  addresses !== undefined &&
                  !addresses.has(e.sourceEntityId) &&
                  !already.has(table)
               );
            })
            .map((e) => e.physicalTableName);
         if (stale.length === 0) continue;
         try {
            await this.repository().updateMaterialization(m.id, {
               metadata: {
                  ...(m.metadata ?? {}),
                  [SUPERSEDED_TABLES_KEY]: [...new Set([...marked, ...stale])],
               },
            });
         } catch (err) {
            // Deleted meanwhile: nothing of it is read any more.
            logger.debug("Could not mark a run's entries superseded", {
               runId: m.id,
               code: errorCodeOf(err),
            });
         }
      }
   }

   /**
    * When an auto-run finds a table its package's records name held by
    * another package, or cannot tell who holds it (table_ownership.ts): mark,
    * on every run of the package but `id`, the entries naming that table
    * there superseded (SUPERSEDED_TABLES_KEY), so the package serves the
    * source live rather than another package's rows, and never reuses the
    * entry. Matched exactly: the same name, connection and destination.
    * Best-effort: a mark that fails is logged.
    */
   async markHeldElsewhere(
      environmentId: string,
      packageName: string,
      id: string,
      table: {
         physicalTableName: string;
         connectionName: string;
         storageDestinationName?: string;
      },
   ): Promise<void> {
      await this.markTablesGone(environmentId, packageName, id, [table]);
   }

   /** Mark every other run's entries for `tables`, exactly, superseded. */
   private async markTablesGone(
      environmentId: string,
      packageName: string,
      id: string,
      tables: {
         physicalTableName: string;
         connectionName: string;
         storageDestinationName?: string;
      }[],
   ): Promise<void> {
      if (tables.length === 0) return;
      await this.withTableLock(environmentId, packageName, async () => {
         for (const m of await readRunHistory(
            this.repository(),
            environmentId,
            packageName,
         )) {
            if (m.id === id) continue;
            const marked = tableNamesIn(m.metadata, SUPERSEDED_TABLES_KEY);
            const replaced = Object.values(m.manifest?.entries ?? {})
               .filter((e) =>
                  tables.some(
                     (t) =>
                        t.physicalTableName === e.physicalTableName &&
                        t.connectionName === e.connectionName &&
                        (t.storageDestinationName ?? undefined) ===
                           (e.storageDestinationName ?? undefined),
                  ),
               )
               .map((e) => e.physicalTableName)
               .filter((t) => !marked.includes(t));
            if (replaced.length === 0) continue;
            try {
               await this.repository().updateMaterialization(m.id, {
                  metadata: {
                     ...(m.metadata ?? {}),
                     [SUPERSEDED_TABLES_KEY]: [
                        ...new Set([...marked, ...replaced]),
                     ],
                  },
               });
            } catch (err) {
               logger.warn(
                  "Could not retire a run's entry for a table it no longer holds",
                  { runId: m.id, code: errorCodeOf(err) },
               );
            }
         }
      });
   }
}
