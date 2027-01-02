// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { FENCE_KEY, isFence } from "../../service/materialization/domain/fence";
import {
   BuildManifestResult,
   INTERRUPTED_RUN_METADATA,
   Materialization,
   MaterializationListOptions,
   MaterializationStatus,
   MaterializationTargetPhase,
   MaterializationUpdate,
} from "../DatabaseInterface";
import {
   ACTIVE_RUN_STATUSES,
   isActiveRun,
   TERMINAL_RUN_STATUSES,
} from "../../service/materialization/domain/types";
import {
   generationsRecordedBy,
   type ServingReader,
} from "../../service/materialization/domain/serving_line";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import { logger } from "../../logger";
import { newId, Row, rowRevision, rowTimestamps, updateRowSql } from "./rows";
import {
   createRunLeasePolicy,
   isAbandonedAtOpen,
   ownerOf,
   RunLeasePolicy,
   trackedRunIds,
} from "./run_lease";

/**
 * The slot a run holds while it is active. One run at a time per package by
 * default; a run that writes only one version's own tables holds that
 * version's slot instead (`lockVersion`), so versions build side by side.
 * Package names cannot contain `@`, so the two shapes never collide.
 */
function activeKeyFor(
   environmentId: string,
   packageName: string,
   lockVersion?: string,
): string {
   return lockVersion === undefined
      ? `${environmentId}|${packageName}`
      : `${environmentId}|${packageName}@${lockVersion}`;
}

/**
 * Thrown when an atomic insert loses a race on (environment, package) active
 * materialization. Surfaced separately from a generic DB error so the service
 * layer can translate to `MaterializationConflictError`.
 */
export class DuplicateActiveMaterializationError extends Error {
   constructor(environmentId: string, packageName: string) {
      super(
         `Active materialization already exists for (${environmentId}, ${packageName})`,
      );
   }
}

/** A run control field from its metadata, as its column holds it. */
function controlField(
   metadata: Record<string, unknown> | null,
   key: "trigger" | "mode" | "scope",
): string | null {
   const value = metadata?.[key];
   return typeof value === "string" ? value : null;
}

/** A fenced run's epoch from its metadata (`metadata.fence`), as its column holds it. */
function hostFence(metadata: Record<string, unknown> | null): number | null {
   const value = metadata?.[FENCE_KEY];
   return isFence(value) ? value : null;
}

/**
 * The target phases a lease renewal advances `updated_at` on: a build that
 * has begun and not settled. `parked` is a swap's settle, `swapping` on the
 * wire.
 */
const IN_FLIGHT_TARGET_PHASES: readonly MaterializationTargetPhase[] = [
   "building",
   "built",
   "swapping",
   "parked",
];

/**
 * DuckDB-backed repository for package materializations.
 *
 * A Materialization tracks a single build run for an (environment, package)
 * pair through its lifecycle: PENDING -> MANIFEST_ROWS_READY ->
 * MANIFEST_FILE_READY, or -> FAILED | CANCELLED.
 */
export class MaterializationRepository {
   constructor(
      private db: CatalogDriver,
      private readonly lease: RunLeasePolicy = createRunLeasePolicy(),
   ) {}

   private leaseExpiry(): string {
      return new Date(this.lease.now() + this.lease.validityMs).toISOString();
   }

   // Unbounded without a limit: callers may rely on one package's full history,
   // which is bounded by how often that package is built.
   async list(
      environmentId: string,
      packageName: string,
      options?: MaterializationListOptions,
   ): Promise<Materialization[]> {
      let sql =
         "SELECT * FROM materializations WHERE environment_id = ? AND package_name = ?";
      const params: unknown[] = [environmentId, packageName];
      if (options?.version !== undefined) {
         sql += options.includeUnversioned
            ? " AND (version = ? OR version IS NULL)"
            : " AND version = ?";
         params.push(options.version);
      }
      sql += " ORDER BY created_at DESC";
      if (options?.limit !== undefined) {
         sql += " LIMIT ?";
         params.push(options.limit);
      }
      if (options?.offset !== undefined) {
         sql += " OFFSET ?";
         params.push(options.offset);
      }
      const rows = await this.db.all<Row>(sql, params);
      return rows.map(mapRow);
   }

   /** See `ResourceRepository.newestServingRun`. */
   async newestServingRun(
      environmentId: string,
      packageName: string,
      reader: ServingReader,
   ): Promise<
      { run: Materialization; isAnyActive: boolean } | null | undefined
   > {
      const { owned, versionId } = reader;
      // `readsRun` and the order of `newestServingEntries`
      // (domain/serving_line.ts), as SQL: served_run.spec.ts holds them to one
      // answer. The fold compares completion times in whole milliseconds and this
      // one in the column's microseconds. That cannot matter: every time in the
      // table is a JavaScript `Date`, so a whole millisecond.
      const isVersionOwned =
         "(version IS NOT NULL AND scope IS NOT DISTINCT FROM 'version')";
      const [read, readParams] =
         owned !== undefined
            ? [`version = ? AND ${isVersionOwned}`, [owned]]
            : versionId !== undefined
              ? [
                   `NOT ${isVersionOwned} AND (mode IS DISTINCT FROM 'orchestrated' OR version IS NULL OR version = ?)`,
                   [versionId],
                ]
              : [`NOT ${isVersionOwned}`, []];
      const slot = "environment_id = ? AND package_name = ?";
      const row = await this.db.get<Row>(
         `SELECT m.*, EXISTS (
             SELECT 1 FROM materializations
              WHERE ${slot} ${owned !== undefined ? "AND version = ?" : ""}
                AND status NOT IN (${TERMINAL_RUN_STATUSES.map(() => "?").join(", ")})
          ) AS is_any_active
            FROM materializations m
           WHERE m.id = (
             SELECT id FROM materializations
              WHERE ${slot} AND status = 'MANIFEST_FILE_READY'
                AND manifest IS NOT NULL AND ${read}
              ORDER BY COALESCE(completed_at, created_at) DESC, created_at DESC
              LIMIT 1
          )`,
         [
            environmentId,
            packageName,
            ...(owned !== undefined ? [owned] : []),
            ...TERMINAL_RUN_STATUSES,
            environmentId,
            packageName,
            ...readParams,
         ],
      );
      if (!row) return null;
      const run = mapRow(row);
      return run.manifest?.entries
         ? { run, isAnyActive: row.is_any_active === true }
         : undefined;
   }

   /** Every run of an environment, across its packages, newest first. */
   async listByEnvironment(environmentId: string): Promise<Materialization[]> {
      const rows = await this.db.all<Row>(
         "SELECT * FROM materializations WHERE environment_id = ? ORDER BY created_at DESC",
         [environmentId],
      );
      return rows.map(mapRow);
   }

   /**
    * `created_at` of the newest scheduler-fired (trigger `scheduler`)
    * materialization for (env, package), or null if none. The standalone
    * scheduler re-anchors `nextFireAt` to `nextAfter(lastScheduledFire)` so a
    * restart fires exactly one catch-up instead of skipping the occurrence.
    */
   async getLatestScheduledFireAt(
      environmentId: string,
      packageName: string,
      // One published version's fires; undefined, the package's.
      version?: string,
   ): Promise<Date | null> {
      const row = await this.db.get<{ created_at: unknown }>(
         `SELECT created_at FROM materializations
           WHERE environment_id = ? AND package_name = ?
             AND trigger = 'scheduler'
             ${version !== undefined ? "AND version = ?" : ""}
           ORDER BY created_at DESC
           LIMIT 1`,
         version !== undefined
            ? [environmentId, packageName, version]
            : [environmentId, packageName],
      );
      return row?.created_at ? new Date(row.created_at as string) : null;
   }

   /**
    * The newest host fence a run of (env, package) carried, or
    * undefined when no run of it was fenced.
    */
   async newestHostFence(
      environmentId: string,
      packageName: string,
   ): Promise<number | undefined> {
      const row = await this.db.get<{ fence: unknown }>(
         `SELECT max(host_fence) AS fence FROM materializations
           WHERE environment_id = ? AND package_name = ?`,
         [environmentId, packageName],
      );
      const fence = row?.fence == null ? undefined : Number(row.fence);
      return fence !== undefined && isFence(fence) ? fence : undefined;
   }

   async getById(id: string): Promise<Materialization | null> {
      const row = await this.db.get<Row>(
         "SELECT * FROM materializations WHERE id = ?",
         [id],
      );
      return row ? mapRow(row) : null;
   }

   /**
    * The active run holding the package's slot, or with `lockVersion` that
    * version's slot (see activeKeyFor).
    */
   async getActive(
      environmentId: string,
      packageName: string,
      lockVersion?: string,
   ): Promise<Materialization | null> {
      const placeholders = ACTIVE_RUN_STATUSES.map(() => "?").join(", ");
      const row = await this.db.get<Row>(
         `SELECT * FROM materializations WHERE active_key = ? AND status IN (${placeholders})`,
         [
            activeKeyFor(environmentId, packageName, lockVersion),
            ...ACTIVE_RUN_STATUSES,
         ],
      );
      return row ? mapRow(row) : null;
   }

   async create(
      environmentId: string,
      packageName: string,
      status: MaterializationStatus = "PENDING",
      metadata: Record<string, unknown> | null = null,
      options: {
         /** The package version the run builds; null when it has none. */
         version?: string | null;
         /** Hold this version's slot rather than the package's. */
         lockVersion?: string;
      } = {},
   ): Promise<Materialization> {
      const id = newId();
      const iso = new Date().toISOString();
      // A run that is still active holds a lease on its slot.
      const holdsLease = isActiveRun(status);
      // active_key is set iff the row is non-terminal. Its unique index makes a
      // concurrent second create on the same (environment, package) fail here
      // rather than slip through a check-then-write window.
      const activeKey = !isActiveRun(status)
         ? null
         : activeKeyFor(environmentId, packageName, options.lockVersion);
      const metadataJson = metadata ? JSON.stringify(metadata) : null;

      try {
         const rows = await this.writeRaisingMarks({ metadata }, (db) =>
            db.all<Row>(
               `INSERT INTO materializations (id, environment_id, package_name, status, active_key, metadata, manifest, created_at, updated_at, version, lease_owner, lease_expires_at, trigger, mode, scope, host_fence)
            VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            RETURNING *`,
               [
                  id,
                  environmentId,
                  packageName,
                  status,
                  activeKey,
                  metadataJson,
                  iso,
                  iso,
                  options.version ?? null,
                  holdsLease ? ownerOf(this.lease) : null,
                  holdsLease ? this.leaseExpiry() : null,
                  // The run's control fields as columns, which are what is read;
                  // the metadata keeps them for 0.32.x, whose API answers from it.
                  controlField(metadata, "trigger"),
                  controlField(metadata, "mode"),
                  controlField(metadata, "scope"),
                  hostFence(metadata),
               ],
            ),
         );
         return mapRow(rows[0]);
      } catch (err) {
         // A duplicate on the active slot is a lost race for it; any other
         // collision (an `id`) is rethrown.
         if (this.db.isUniqueViolation(err, "active_key")) {
            throw new DuplicateActiveMaterializationError(
               environmentId,
               packageName,
            );
         }
         throw err;
      }
   }

   async update(
      id: string,
      updates: MaterializationUpdate,
   ): Promise<Materialization> {
      const { sql, params } = updateRowSql(
         "materializations",
         id,
         ...updateColumns(updates),
      );
      const rows = await this.writeRaisingMarks(updates, (db) =>
         db.all<Row>(`${sql} RETURNING *`, params),
      );
      if (rows.length === 0) {
         throw new Error(`Materialization ${id} not found after update`);
      }
      return mapRow(rows[0]);
   }

   /**
    * Run `write`, a statement returning the run's row, and, when `updates`
    * writes metadata or a manifest that records a generation (its write
    * records, its entries), raise the package's generation marks to each,
    * in the same transaction ({@link raiseGenerationMarks}).
    */
   private async writeRaisingMarks(
      updates: MaterializationUpdate,
      write: (db: CatalogQueries) => Promise<Row[]>,
   ): Promise<Row[]> {
      const recorded = generationsRecordedBy({
         metadata: updates.metadata ?? null,
         manifest: updates.manifest ?? null,
      });
      if (recorded.length === 0) return write(this.db);
      return this.db.transaction(async (tx) => {
         const rows = await write(tx);
         if (rows.length > 0) {
            await raiseGenerationMarks(
               tx,
               rows[0].environment_id as string,
               rows[0].package_name as string,
               recorded,
            );
         }
         return rows;
      });
   }

   /**
    * The highest generation any run of `packageName` in `environmentId`
    * recorded writing at each address, kept past every run delete
    * ({@link raiseGenerationMarks}): what a standalone run mints past beside
    * its run history.
    */
   async generationMarks(
      environmentId: string,
      packageName: string,
   ): Promise<{ address: string; generation: number }[]> {
      const rows = await this.db.all<Row>(
         `SELECT address, generation FROM stored_generation_marks
           WHERE environment_id = ? AND package_name = ?`,
         [environmentId, packageName],
      );
      return rows.map((row) => ({
         address: row.address as string,
         generation: Number(row.generation),
      }));
   }

   /**
    * {@link update}, only while the run's status is one of `fromStatuses`:
    * one statement, so no writer can change the status between the check and
    * the write. Null when the status is another (or the run is gone), and
    * nothing is written.
    *
    * With `whileLatest`, also only while the run's package's `latest` is
    * that version or unset, read in the same statement. On Postgres the
    * package's row is read `FOR SHARE`: a move of `latest` not yet committed
    * holds the write until it is, and the write then reads the moved value;
    * one that comes after waits for the write. The embedded store runs one
    * statement or transaction at a time, so no move lands inside it.
    */
   async updateFrom(
      id: string,
      updates: MaterializationUpdate,
      fromStatuses: readonly MaterializationStatus[],
      whileLatest?: string,
   ): Promise<Materialization | null> {
      if (fromStatuses.length === 0) return null;
      const statusCondition = `status IN (${fromStatuses.map(() => "?").join(", ")})`;
      const { sql, params } = updateRowSql(
         "materializations",
         id,
         ...updateColumns(updates),
         whileLatest === undefined
            ? { condition: statusCondition, params: [...fromStatuses] }
            : {
                 condition: `${statusCondition} AND EXISTS (
                    SELECT 1 FROM packages
                     WHERE packages.environment_id = materializations.environment_id
                       AND packages.name = materializations.package_name
                       AND (packages.latest_version IS NULL OR packages.latest_version = ?)${
                          this.db.dialect === "postgres" ? " FOR SHARE" : ""
                       })`,
                 params: [...fromStatuses, whileLatest],
              },
      );
      const rows = await this.writeRaisingMarks(updates, (db) =>
         db.all<Row>(`${sql} RETURNING *`, params),
      );
      return rows.length > 0 ? mapRow(rows[0]) : null;
   }

   /**
    * Settle, as FAILED with `error`, the runs a previous process left
    * unsettled, freeing the slots they hold (`active_key`). Called when the
    * store opens, and retried by the periodic sweep while that first sweep
    * has not succeeded: {@link isAbandonedAtOpen} settles every run but this
    * boot's own, and a run this process tracks is left too. One statement,
    * so no row is left half-settled. Returns the runs it settled.
    */
   async failInterrupted(error: string): Promise<Materialization[]> {
      const placeholders = ACTIVE_RUN_STATUSES.map(() => "?").join(", ");
      const active = await this.db.all<Row>(
         `SELECT * FROM materializations WHERE status IN (${placeholders})`,
         [...ACTIVE_RUN_STATUSES],
      );
      const ids = active
         .filter(
            (row) =>
               !trackedRunIds.has(row.id as string) &&
               isAbandonedAtOpen(leaseOf(row), this.lease),
         )
         .map((row) => row.id as string);
      return this.failRuns(ids, error);
   }

   /**
    * Settle as FAILED the runs whose lease has lapsed and that this process
    * does not track: with what a gone owner left already failed at open,
    * these are this boot's runs no lifecycle runs (one whose settle threw, or
    * a create aborted before it started). A run hung in an await inside this
    * process keeps renewing, so it is not settled here. Runs without a lease are left, since nothing
    * says they are abandoned (only the store-open sweep settles those), and so
    * are runs this process tracks. Called periodically. Returns the runs it
    * settled.
    */
   async failExpired(error: string): Promise<Materialization[]> {
      const placeholders = ACTIVE_RUN_STATUSES.map(() => "?").join(", ");
      const active = await this.db.all<Row>(
         `SELECT * FROM materializations
           WHERE status IN (${placeholders}) AND lease_expires_at IS NOT NULL`,
         [...ACTIVE_RUN_STATUSES],
      );
      const now = this.lease.now();
      const ids = active
         .filter(
            (row) =>
               leaseOf(row).leaseExpiresAt!.getTime() < now &&
               // Alive here: its heartbeat and its stop settle it.
               !trackedRunIds.has(row.id as string),
         )
         .map((row) => row.id as string);
      return this.failRuns(ids, error);
   }

   /**
    * Extend the lease of run `id` while it is active and this process holds
    * it, and in the same transaction move `updated_at` of each of its targets
    * in flight (`building`, `built`, `swapping`, `parked`) to now: the
    * heartbeat a reader tells a live build from a stopped process by. It
    * proves only that this process renewed the lease, not that a statement
    * advanced. False when the run is no longer active or another owner holds
    * it, and then no target is touched.
    */
   async renewLease(id: string): Promise<boolean> {
      const placeholders = ACTIVE_RUN_STATUSES.map(() => "?").join(", ");
      const now = this.lease.now();
      return this.db.transaction(async (tx) => {
         const rows = await tx.all<Row>(
            `UPDATE materializations SET lease_expires_at = ?
              WHERE id = ? AND lease_owner = ? AND status IN (${placeholders})
              RETURNING id`,
            [
               new Date(now + this.lease.validityMs).toISOString(),
               id,
               ownerOf(this.lease),
               ...ACTIVE_RUN_STATUSES,
            ],
         );
         if (rows.length === 0) return false;
         await tx.run(
            `UPDATE materialization_targets SET updated_at = ?
              WHERE materialization_id = ? AND phase IN (${IN_FLIGHT_TARGET_PHASES.map(() => "?").join(", ")})`,
            [new Date(now).toISOString(), id, ...IN_FLIGHT_TARGET_PHASES],
         );
         return true;
      });
   }

   /** FAILED, in one statement and only while still active, for each of `ids`. */
   private async failRuns(
      ids: string[],
      error: string,
   ): Promise<Materialization[]> {
      if (ids.length === 0) return [];
      const placeholders = ACTIVE_RUN_STATUSES.map(() => "?").join(", ");
      const iso = new Date().toISOString();
      // Each keeps its metadata and gains the interrupted code and
      // `errorRetryable: true`, in the same statement.
      const mergeMetadata =
         this.db.dialect === "postgres"
            ? "(coalesce(metadata::jsonb, '{}'::jsonb) || ?::jsonb)::json"
            : "json_merge_patch(coalesce(metadata, '{}'::JSON), ?::JSON)";
      const rows = await this.db.all<Row>(
         `UPDATE materializations
             SET status = 'FAILED', active_key = NULL, error = ?, completed_at = ?, updated_at = ?,
                 metadata = ${mergeMetadata},
                 revision = coalesce(revision, 1) + 1
           WHERE id IN (${ids.map(() => "?").join(", ")})
             AND status IN (${placeholders})
           RETURNING *`,
         [
            error,
            iso,
            iso,
            JSON.stringify(INTERRUPTED_RUN_METADATA),
            ...ids,
            ...ACTIVE_RUN_STATUSES,
         ],
      );
      return rows.map(mapRow);
   }

   async deleteById(id: string): Promise<void> {
      await this.db.transaction(async (tx) => {
         await tx.run(
            "DELETE FROM materialization_targets WHERE materialization_id = ?",
            [id],
         );
         await tx.run("DELETE FROM materializations WHERE id = ?", [id]);
      });
   }

   // Cascade deletes remove records only and issue no DDL: dropping physical
   // tables is the caller's, through the connection, and a DROP here
   // could fire against a connection the delete path already tore down.
   //
   // Limitation: standalone, with no control plane owning physical GC, nothing
   // drops those tables, so they accumulate in the warehouse. A best-effort
   // drop-before-teardown belongs above these methods, not in them.
   async deleteByEnvironmentId(environmentId: string): Promise<void> {
      await this.db.transaction(async (tx) => {
         await tx.run(
            "DELETE FROM materialization_targets WHERE environment_id = ?",
            [environmentId],
         );
         await tx.run(
            "DELETE FROM stored_generation_marks WHERE environment_id = ?",
            [environmentId],
         );
         await tx.run("DELETE FROM materializations WHERE environment_id = ?", [
            environmentId,
         ]);
      });
   }

   /** Whether a package has any run record, of any version or none. */
   async hasAnyForPackage(
      environmentId: string,
      packageName: string,
   ): Promise<boolean> {
      const row = await this.db.get<{ one: number }>(
         "SELECT 1 AS one FROM materializations WHERE environment_id = ? AND package_name = ? LIMIT 1",
         [environmentId, packageName],
      );
      return row !== null;
   }
}

/**
 * Raise the generation marks of a package (`stored_generation_marks`) to each
 * of `recorded`, the generations a run record of it names
 * (domain/serving_line.ts, generationsRecordedBy), on `tx`: a mark only ever
 * rises. Called in the
 * transaction that writes the record, so no record names a generation above
 * its address's mark, and the mark outlives the record: no run delete
 * touches it (docs/design/stored-generations.md, W5).
 */
async function raiseGenerationMarks(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
   recorded: readonly { address: string; generation: number }[],
): Promise<void> {
   const highest = new Map<string, number>();
   for (const { address, generation } of recorded) {
      if (generation > (highest.get(address) ?? 0)) {
         highest.set(address, generation);
      }
   }
   const now = new Date().toISOString();
   if (highest.size === 0) return;
   // One statement for them all: it runs with the store's queue held.
   await tx.run(
      `INSERT INTO stored_generation_marks (environment_id, package_name, address, generation, updated_at)
       VALUES ${[...highest].map(() => "(?, ?, ?, ?, ?)").join(", ")}
       ON CONFLICT (environment_id, package_name, address) DO UPDATE SET
          generation = excluded.generation,
          updated_at = excluded.updated_at
        WHERE stored_generation_marks.generation < excluded.generation`,
      [...highest].flatMap(([address, generation]) => [
         environmentId,
         packageName,
         address,
         generation,
         now,
      ]),
   );
}

/**
 * The columns an update writes. Clears active_key on any transition to a
 * terminal state; leaves it on a transition between non-terminal states, so a
 * run keeps the slot it was created holding (its package's or its version's).
 * Every active row is created with its key, and a terminal state has no way
 * out, so a key is never set here. The unique index guarantees no two active
 * rows ever hold one slot.
 */
function updateColumns(
   updates: MaterializationUpdate,
): [values: Record<string, unknown>, rawAssignments: string[]] {
   const activeKey =
      updates.status !== undefined && !isActiveRun(updates.status)
         ? ["active_key = NULL"]
         : [];
   return [
      {
         status: updates.status,
         started_at: updates.startedAt?.toISOString(),
         completed_at: updates.completedAt?.toISOString(),
         error: updates.error,
         metadata: jsonOrNull(updates.metadata),
         manifest: jsonOrNull(updates.manifest),
      },
      // A change of the run moves its revision; a lease renewal does not.
      [...activeKey, "revision = coalesce(revision, 1) + 1"],
   ];
}

function mapRow(row: Row): Materialization {
   const metadata = parseJsonColumn<Row>(row.metadata, "metadata", row.id);
   return {
      id: row.id as string,
      environmentId: row.environment_id as string,
      packageName: row.package_name as string,
      status: row.status as MaterializationStatus,
      manifest: withoutLegacyFailedEntries(
         parseJsonColumn<BuildManifestResult>(row.manifest, "manifest", row.id),
      ),
      metadata,
      startedAt: row.started_at ? new Date(row.started_at as string) : null,
      completedAt: row.completed_at
         ? new Date(row.completed_at as string)
         : null,
      error: row.error != null ? (row.error as string) : null,
      version: row.version != null ? (row.version as string) : null,
      // The columns, not the metadata's copies (#2852).
      trigger: row.trigger != null ? (row.trigger as string) : null,
      mode: row.mode != null ? (row.mode as string) : null,
      scope: row.scope != null ? (row.scope as string) : null,
      ...rowTimestamps(row),
      ...rowRevision(row),
      ...leaseOf(row),
   };
}

/**
 * `manifest` less any entry that records a FAILED source in the shape
 * releases before 0.25.0 wrote (an entry carrying `error`, mirroring
 * `failures`). Such an entry names a table its build never created; under
 * auto-run's stable names that is the previous generation's real table,
 * which would be served as though fresh. A run read from the store is
 * the one way such an entry at rest reaches serving, reuse or a reclaim.
 */
function withoutLegacyFailedEntries(
   manifest: BuildManifestResult | null,
): BuildManifestResult | null {
   const entries = manifest?.entries;
   if (!entries) return manifest;
   const kept = Object.entries(entries).filter(
      ([, entry]) => !(entry as { error?: unknown }).error,
   );
   return kept.length === Object.keys(entries).length
      ? manifest
      : { ...manifest, entries: Object.fromEntries(kept) };
}

/** A row's lease; both null on a run written without one. */
function leaseOf(row: Row): {
   leaseOwner: string | null;
   leaseExpiresAt: Date | null;
} {
   return {
      leaseOwner: row.lease_owner != null ? (row.lease_owner as string) : null,
      leaseExpiresAt: row.lease_expires_at
         ? new Date(row.lease_expires_at as string)
         : null,
   };
}

/** `undefined` stays unset; null and other falsy values are written as NULL. */
function jsonOrNull(
   value: object | null | undefined,
): string | null | undefined {
   if (value === undefined) return undefined;
   return value ? JSON.stringify(value) : null;
}

/**
 * Parse a nullable JSON column. The columns are JSON-typed, so the store
 * refuses a write that is not JSON; one that cannot be parsed anyway reads as
 * null, said in the log rather than silently.
 */
function parseJsonColumn<T>(
   value: unknown,
   column: string,
   id: unknown,
): T | null {
   if (value == null) return null;
   try {
      return JSON.parse(value as string) as T;
   } catch {
      logger.warn(
         "A run record's JSON column did not parse; reading it as empty",
         {
            runId: id,
            column,
         },
      );
      return null;
   }
}
