// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { existsSync } from "fs";
import { errorCodeOf } from "../error_code";
import { logger } from "../logger";
import { settings } from "../settings";
import { lazyCounter } from "../telemetry";
import {
   INTERRUPTED_RUN_ERROR,
   LEASE_EXPIRED_RUN_ERROR,
   Materialization,
   ResourceRepository,
} from "./DatabaseInterface";
import { DuckDBConnection } from "./duckdb/DuckDBConnection";
import { createDuckDBRepository } from "./duckdb/DuckDBRepository";
import { MaterializationRepository } from "./duckdb/MaterializationRepository";
import { initializeSchema } from "./duckdb/schema";
import { createRunLeasePolicy, RunLeasePolicy } from "./duckdb/run_lease";
import type { CatalogDriver } from "./catalog_driver";
import { warnOfDifferingEntries } from "./entry_copies";
import {
   isConnectionFailure,
   recordStoreBackend,
} from "./postgres/catalog_health";
import { resealSecrets, sweepOrphanSecrets } from "./secrets";
import { KEY_SETTING, keyring, PREVIOUS_KEY_SETTING } from "./secret_cipher";
import {
   PostgresCatalogDriver,
   StoreLockUnavailableError,
} from "./postgres/PostgresCatalogDriver";

export interface StorageConfig {
   type: "duckdb";
   duckdb?: {
      path?: string;
   };
   /**
    * `store.postgresUrl`: a Postgres catalog. Unset, the catalog is the DuckDB file
    * above; set, that file keeps only what is rebuilt from the models.
    */
   postgresUrl?: string;
   /** How often the Postgres catalog is pinged (5s); a spec's own pace. */
   catalogPingMs?: number;
}

/**
 * Settle the runs a previous process left unsettled (see
 * MaterializationRepository.failInterrupted), before anything reads the store:
 * otherwise each would hold its package's (or version's) build slot forever,
 * refusing every later build of it with a conflict. A settled run is FAILED,
 * as a run that threw is, and the tables it claimed are free to the next
 * build. The sweep drops none of its tables: they are reclaimed the next
 * time its package's build plan is derived (`isSweptRun`), or with its
 * version's archive or delete.
 */
export async function failInterruptedMaterializations(
   connection: CatalogDriver,
   lease?: RunLeasePolicy,
): Promise<Materialization[]> {
   const settled = await new MaterializationRepository(
      connection,
      lease,
   ).failInterrupted(INTERRUPTED_RUN_ERROR);
   logSettled(
      settled,
      "Marked a materialization FAILED: the server restarted during its run",
   );
   return settled;
}

/** Told of each run a sweep settled: the run lifecycle (see StorageManager.onRunsSwept). */
type SweptRunsListener = (runs: readonly Materialization[]) => void;

/**
 * The most settled runs held for a listener not yet registered: a store
 * no run layer listens to (a spec, a tool) holds no more than this.
 */
export const SWEPT_HELD_MAX = 1_000;

/** The `code` logged, once, when settled runs past {@link SWEPT_HELD_MAX} are dropped. */
export const SWEPT_HELD_FULL_CODE = "swept_runs_held_full";

/**
 * Hand `runs` to `listener`. A listener that throws is logged on its own,
 * never counted as a failed sweep: the sweep itself succeeded.
 */
function tellSwept(
   listener: SweptRunsListener,
   runs: readonly Materialization[],
): void {
   try {
      listener(runs);
   } catch (error) {
      logger.warn("Could not record the runs a sweep settled", {
         code: errorCodeOf(error),
      });
   }
}

/** How often the in-process sweep fails the runs whose lease lapsed. */
export const LEASE_SWEEP_INTERVAL_MS = 30_000;

function logSettled(
   settled: Awaited<ReturnType<MaterializationRepository["failExpired"]>>,
   message: string,
): void {
   for (const m of settled) {
      logger.warn(message, {
         runId: m.id,
         environmentId: m.environmentId,
         packageName: m.packageName,
         ...(m.version !== null ? { version: m.version } : {}),
         ...(Array.isArray(m.metadata?.writesTables)
            ? { writesTables: m.metadata.writesTables }
            : {}),
      });
   }
}

/**
 * Startup sweeps of interrupted materialization runs that threw. Counted
 * because the boot carries on without reporting it anywhere else.
 */
const interruptedRunSweepFailureCounter = lazyCounter(
   "publisher_interrupted_run_sweep_failures_total",
   "Sweeps of the materialization runs a restart interrupted that failed. The server still starts, and the periodic sweep retries until it succeeds; until then the unsettled runs refuse new builds of their package.",
);

/**
 * Opens of publisher.db by how the previous process left it: `none` (a new
 * store), `no_wal` (no write-ahead log beside it), `unclean` (its write-ahead
 * log still there, so it exited without closing the store: a crash, a SIGKILL,
 * or a shutdown that ran out of time). Read with the deployment's restarts: an
 * `unclean` open after a planned restart means shutdown is not reaching the
 * close.
 *
 * `no_wal` is not proof of a checkpoint. A closed store leaves no log, and so
 * does a copy that took `publisher.db` without the log it still needed: from
 * the files alone the two look the same.
 */
const storeOpensCounter = lazyCounter(
   "publisher_store_opens_total",
   "Opens of publisher.db by how the previous process left it (previous_close = none, no_wal or unclean). An unclean open replays the write-ahead log the previous process left. no_wal means no log was found: a closed store, or a copy that left its log behind, which look the same.",
);

type PreviousClose = "none" | "no_wal" | "unclean";

/** How the previous process left the store at `dbPath`, read before it is opened. */
function previousClose(dbPath: string): PreviousClose {
   if (!existsSync(dbPath)) return "none";
   return existsSync(`${dbPath}.wal`) ? "unclean" : "no_wal";
}

function recordOpen(previous: PreviousClose): void {
   const counter = storeOpensCounter();
   // Every label seeded, so each has a series. The open is counted at boot,
   // before the first scrape, so on a new pod the series starts at 1 and
   // increase() misses it: read `{previous_close="unclean"} > 0`.
   for (const label of ["none", "no_wal", "unclean"] as const) {
      counter.add(label === previous ? 1 : 0, { previous_close: label });
   }
   if (previous === "unclean") {
      logger.warn(
         "publisher.db was not closed by the previous process; replaying its write-ahead log",
         { code: "store_not_closed" },
      );
   }
}

// Failures that came from the Postgres catalog, not from publisher.db: a
// store set-aside (store.onUnusable=recreate) moves local files, which cannot
// repair a remote catalog, so it must never act on one of these.
const remoteCatalogFailures = new WeakSet<object>();

/** Whether `error` came from the Postgres catalog (store.postgresUrl) rather than publisher.db. */
export function isRemoteCatalogFailure(error: unknown): boolean {
   return typeof error === "object" && error !== null
      ? remoteCatalogFailures.has(error)
      : false;
}

/**
 * Owns the storage backend (DuckDB) and exposes the resource repository. Only
 * the publisher's own control records live here; build manifests are returned
 * inline on the materialization resource and persisted by the control plane.
 */
export class StorageManager {
   private connection: DuckDBConnection | null = null;
   /** Where the catalog's records live: `connection`, or a Postgres catalog. */
   private catalog: CatalogDriver | null = null;
   private stopCatalogPing: (() => void) | null = null;
   /** The Postgres catalog the boot is still trying to open. */
   private opening: PostgresCatalogDriver | null = null;
   /** Ends the boot's wait between catalog attempts, for close(). */
   private wakeBackoff: (() => void) | null = null;

   /**
    * Migrate the Postgres catalog, waiting out an outage: while the server
    * cannot reach it, the boot retries with backoff (1s, doubling, at most
    * 30s), not ready meanwhile and alive, and goes on once it answers. Any
    * other failure (a refused password, a store too new) fails the boot as
    * before, and so does a close while it waits.
    */
   private async initializeRemoteCatalog(
      remote: PostgresCatalogDriver,
      reinit: boolean,
   ): Promise<void> {
      this.opening = remote;
      try {
         await this.retryRemoteCatalog(remote, reinit);
      } finally {
         this.opening = null;
      }
   }

   private async retryRemoteCatalog(
      remote: PostgresCatalogDriver,
      reinit: boolean,
   ): Promise<void> {
      let toldLocked = false;
      for (let delayMs = 1_000; ; delayMs = Math.min(delayMs * 2, 30_000)) {
         try {
            // One process opens a store, as DuckDB's file lock makes it for
            // publisher.db: the store's lock first, then the migrations. A
            // process that finds it held waits, not ready, as a rolling
            // update's new pod does until the old one stops.
            if (await remote.holdStoreLock()) {
               await initializeSchema(remote, reinit);
               remote.opened();
               return;
            }
            if (!toldLocked) {
               toldLocked = true;
               logger.warn(
                  "Another Publisher process holds this Postgres store; waiting for it to stop (one process per store)",
                  { code: "store_locked" },
               );
            }
         } catch (error) {
            // The lock lost part way, to another process or to this one's own
            // old session: wait for it as above.
            const waits =
               isConnectionFailure(error) ||
               error instanceof StoreLockUnavailableError;
            if (!waits || this.closing) throw error;
         }
         // A close ends the wait at once: the shutdown has seconds, the
         // wait up to 30.
         await new Promise<void>((resolve) => {
            const timer = setTimeout(resolve, delayMs);
            this.wakeBackoff = () => {
               clearTimeout(timer);
               resolve();
            };
         });
         this.wakeBackoff = null;
         if (this.closing) {
            throw new Error(
               "Storage closed while waiting for the Postgres catalog",
            );
         }
      }
   }

   /** How the previous process left publisher.db, read at this open; null in memory or before it opens. */
   private previousCloseAtOpen: PreviousClose | null = null;

   /** How the previous process left publisher.db ({@link previousClose}), as this boot found it; null for a store in memory or not yet open. */
   previousCloseState(): PreviousClose | null {
      return this.previousCloseAtOpen;
   }

   /** Whether store.backend=postgres (the URL arrives only then): the catalog's records live in Postgres. */
   usesRemoteCatalog(): boolean {
      return Boolean(this.config.postgresUrl);
   }

   /**
    * Whether the catalog's records share publisher.db with the derived data
    * (retrieval, caches), so one transaction can hold both. False on a
    * Postgres catalog, from the configuration, so before it opens too.
    */
   catalogIsEmbedded(): boolean {
      return !this.usesRemoteCatalog();
   }

   /**
    * Whether the catalog can serve: always, for the DuckDB file; for Postgres,
    * its last query or ping answered and this process still holds the store's
    * lock.
    */
   catalogReachable(): boolean {
      const remote = this.catalog ?? this.opening;
      return remote instanceof PostgresCatalogDriver
         ? remote.reachability.reachable && remote.holdsStore
         : true;
   }
   private repository: ResourceRepository | null = null;
   private stopLeaseSweep: (() => void) | null = null;

   constructor(
      private config: StorageConfig,
      // A spec's own clock, owner and timer; otherwise this process's.
      private readonly leases: {
         policy?: RunLeasePolicy;
         // `fn` resolves once its tick has settled, so a spec that runs a
         // tick can wait for exactly that.
         every?: (ms: number, fn: () => Promise<void>) => () => void;
      } = {},
   ) {}

   /** The initialization in progress or done, for close() to wait on. */
   private initializing: Promise<void> | null = null;

   /** A failed initialization's own close that failed too, for close() to report once. */
   private startupCloseError: unknown = undefined;

   initialize(reinit: boolean = false): Promise<void> {
      const initializing = this.open(reinit);
      this.initializing = initializing;
      return initializing;
   }

   private async open(reinit: boolean): Promise<void> {
      if (reinit) {
         // At info because --init discards whatever the API changed; the
         // per-table and per-path detail stays at debug.
         logger.info(
            "--init: resetting stored state to the config. Environments, connections, storage destinations, packages and the theme are reloaded from it, so changes made through the API and not in the config are discarded. The package copies and materialization build records are deleted. The search index is kept for the packages the config lists.",
         );
      } else {
         logger.info("Normal mode: Loading from existing database");
      }

      if (this.config.type !== "duckdb") {
         throw new Error(`Unsupported storage type: ${this.config.type}`);
      }
      // The Postgres store first: its lock is what lets one process open the
      // store, so a replacement on the same server root waits here for the
      // old process to stop, before publisher.db's own lock would refuse it.
      let remote: PostgresCatalogDriver | null = null;
      if (this.config.postgresUrl) {
         remote = new PostgresCatalogDriver(this.config.postgresUrl);
         const opened = remote;
         opened.onTakenOver = () => this.storeTakenOver();
         recordStoreBackend("postgres", () => opened.reachability.reachable);
         try {
            await this.initializeRemoteCatalog(opened, reinit);
         } catch (error) {
            if (typeof error === "object" && error !== null) {
               remoteCatalogFailures.add(error);
            }
            await opened.close().catch(() => undefined);
            throw error;
         }
      }

      const connection = new DuckDBConnection(this.config.duckdb?.path);
      const previous =
         connection.path === ":memory:" ? null : previousClose(connection.path);
      try {
         await connection.initialize();
         await initializeSchema(connection, reinit);
      } catch (error) {
         await remote?.close().catch(() => undefined);
         // Never assigned, so close() would not reach it: release it here.
         await connection.close().catch((closeError: unknown) => {
            // Kept for close(): a shutdown must not report a clean close of
            // a store whose own cleanup left its log unapplied.
            this.startupCloseError = closeError;
            logger.warn(
               "Could not close the storage database after a failed initialization",
               { code: errorCodeOf(closeError) },
            );
         });
         throw error;
      }

      let catalog: CatalogDriver = connection;
      if (remote) {
         catalog = remote;
         this.stopCatalogPing = remote.startHealthPing(
            this.config.catalogPingMs,
         );
         logger.info("Store records: Postgres (store.postgresUrl)");
      }

      if (!this.config.postgresUrl) recordStoreBackend("duckdb");
      this.connection = connection;
      this.catalog = catalog;
      if (previous) recordOpen(previous);
      this.previousCloseAtOpen = previous;
      const lease = this.leases.policy ?? createRunLeasePolicy();
      this.repository = createDuckDBRepository(catalog, lease);
      // A secret whose row the release before deleted (after a rollback).
      // Not fatal: the store works with one left over.
      await sweepOrphanSecrets(catalog).catch((error: unknown) =>
         logger.warn("Could not remove the secrets of deleted rows", {
            code: errorCodeOf(error),
         }),
      );
      await reportSecretsAtRest(catalog);
      // Not fatal: it only warns.
      await warnOfDifferingEntries(catalog).catch((error: unknown) =>
         logger.warn("Could not compare the stored copies of each entry", {
            code: errorCodeOf(error),
         }),
      );

      // Skipped under simulated materialization (`materialize.simulate`),
      // which makes no materialization write: the runs a previous server
      // left stay as they are for a server started without it to settle.
      // Read from the settings rather than service/simulation, which the
      // storage layer does not import.
      if (settings.get("materialize.simulate")) {
         logger.info(
            "Interrupted materialization runs left unsettled: simulated materialization is on",
         );
         return;
      }
      // Not fatal: the store works without it. A failed sweep leaves the
      // interrupted runs holding their build slots, refusing builds of those
      // packages until the periodic tick's retry settles them; failing the
      // boot would take every package down instead.
      let openSweepDone = false;
      try {
         this.deliverSwept(
            await failInterruptedMaterializations(catalog, lease),
         );
         openSweepDone = true;
      } catch (error) {
         interruptedRunSweepFailureCounter().add(1);
         logger.error(
            "Could not settle the materialization runs a restart interrupted; starting anyway",
            { code: errorCodeOf(error) },
         );
      }
      this.startLeaseSweep(
         catalog,
         lease,
         () => openSweepDone,
         () => {
            openSweepDone = true;
         },
      );
   }

   /**
    * Fail, every `LEASE_SWEEP_INTERVAL_MS`, the runs whose lease lapsed and
    * that this process does not track: the open sweep has already failed what
    * a gone owner left, so these are this boot's runs no lifecycle runs (one
    * whose settle threw, or a create aborted before it started). A run hung in
    * an await inside this process keeps renewing and keeps its slot.
    * Until the open-time sweep has succeeded once, each tick retries it
    * instead, which also settles the runs written without a lease. A failed
    * tick is counted, logged and retried at the next.
    */
   private startLeaseSweep(
      connection: CatalogDriver,
      lease: RunLeasePolicy,
      openSweepDone: () => boolean,
      markOpenSweepDone: () => void,
   ): void {
      this.closing = false;
      this.stopLeaseSweep?.();
      if (this.takenOver) return;
      const every =
         this.leases.every ??
         ((ms: number, fn: () => Promise<void>) => {
            const t = setInterval(fn, ms);
            t.unref?.();
            return () => clearInterval(t);
         });
      const runs = new MaterializationRepository(connection, lease);
      // The tick in flight: a timer that fires during it joins it.
      let sweeping: Promise<void> | null = null;
      this.stopLeaseSweep = every(LEASE_SWEEP_INTERVAL_MS, () => {
         if (sweeping) return sweeping;
         const tick = openSweepDone()
            ? runs.failExpired(LEASE_EXPIRED_RUN_ERROR).then((settled) => {
                 // The sweep writes runs outside the repository: the run
                 // history it caches must not outlive the write.
                 if (settled.length > 0) this.repository?.forgetRunHistory?.();
                 logSettled(
                    settled,
                    "Marked a materialization FAILED: its lease expired",
                 );
                 this.deliverSwept(settled);
              })
            : failInterruptedMaterializations(connection, lease).then(
                 (settled) => {
                    this.repository?.forgetRunHistory?.();
                    markOpenSweepDone();
                    this.deliverSwept(settled);
                 },
              );
         sweeping = tick
            .catch((error: unknown) => {
               // A tick the store's close or loss overtook is no failed sweep.
               if (this.closing || this.takenOver) return;
               interruptedRunSweepFailureCounter().add(1);
               logger.error("Could not sweep the materialization runs", {
                  code: errorCodeOf(error),
               });
            })
            .finally(() => {
               sweeping = null;
            });
         return sweeping;
      });
   }

   /**
    * Raw SQL access for callers that don't fit `ResourceRepository` (e.g.
    * ThemeStore). Prefer `getRepository()` where it fits.
    */
   getDuckDbConnection(): DuckDBConnection {
      if (!this.connection) {
         throw new Error("Storage not initialized");
      }
      return this.connection;
   }

   /** The catalog's database: the DuckDB file, or the Postgres catalog. */
   getCatalogDriver(): CatalogDriver {
      if (!this.catalog) {
         throw new Error("Storage not initialized");
      }
      return this.catalog;
   }

   getRepository(): ResourceRepository {
      if (!this.repository) {
         throw new Error("Storage not initialized. Call initialize() first.");
      }
      return this.repository;
   }

   /**
    * Call `listener` once if another process takes, or has taken, the Postgres store after
    * this one lost its lock: the store, and every run in it, is then that
    * process's.
    */
   onStoreTakenOver(listener: () => void): void {
      if (this.takenOver) listener();
      else this.takenOverListeners.push(listener);
   }

   private takenOver = false;
   private readonly takenOverListeners: (() => void)[] = [];

   private storeTakenOver(): void {
      this.takenOver = true;
      // The sweep would be refused, and say so, at every tick.
      this.stopLeaseSweep?.();
      for (const listener of this.takenOverListeners.splice(0)) listener();
   }

   private sweptListener?: SweptRunsListener;
   /** Runs a sweep settled before any listener was registered (the open sweep's). */
   private sweptUnheard: Materialization[] = [];

   /**
    * Hand every run a sweep settles (FAILED by the open-time sweep or the
    * lease sweep) to `listener`, the run lifecycle, which records how each
    * ended. Runs settled before a listener is registered are held, up to
    * {@link SWEPT_HELD_MAX}, and handed over on registration, so the open
    * sweep's are not lost.
    */
   onRunsSwept(listener: SweptRunsListener): void {
      this.sweptListener = listener;
      const held = this.sweptUnheard;
      this.sweptUnheard = [];
      if (held.length > 0) tellSwept(listener, held);
   }

   private deliverSwept(settled: readonly Materialization[]): void {
      if (settled.length === 0) return;
      if (this.sweptListener) {
         tellSwept(this.sweptListener, settled);
         return;
      }
      const room = Math.max(0, SWEPT_HELD_MAX - this.sweptUnheard.length);
      this.sweptUnheard.push(...settled.slice(0, room));
      if (settled.length > room && !this.sweptDropLogged) {
         this.sweptDropLogged = true;
         logger.warn(
            "Dropping settled runs held for a run layer that has not started listening",
            { code: SWEPT_HELD_FULL_CODE },
         );
      }
   }

   /** Set once the held swept runs overflowed and that was logged. */
   private sweptDropLogged = false;

   /** Set once `close` starts: a sweep tick it overtakes is not counted as failed. */
   private closing = false;

   async close(): Promise<void> {
      this.closing = true;
      this.wakeBackoff?.();
      // A close during startup (SIGTERM while the store opens) waits for the
      // open, so it closes the handle the open made rather than finding none.
      // A failed open already closed its own handle.
      await this.initializing?.catch(() => undefined);
      // Again: an open that finished while this waited started its sweep,
      // which marks the store open.
      this.closing = true;
      this.stopLeaseSweep?.();
      this.stopLeaseSweep = null;
      if (this.startupCloseError !== undefined) {
         const error = this.startupCloseError;
         this.startupCloseError = undefined;
         throw error;
      }
      this.stopCatalogPing?.();
      this.stopCatalogPing = null;
      const remote = this.catalog !== this.connection ? this.catalog : null;
      this.catalog = null;
      try {
         if (remote) {
            await (remote as PostgresCatalogDriver).close();
         }
      } finally {
         // publisher.db closes even when the Postgres pool's close fails, so
         // its file lock and log are released for the next boot.
         if (this.connection) {
            await this.connection.close();
            this.connection = null;
            this.repository = null;
         }
      }
   }

   isInitialized(): boolean {
      return this.connection !== null && this.repository !== null;
   }
}

/**
 * Bring the stored secrets to the form the keys set ask for (resealSecrets),
 * and say what the store holds: how many were rewritten, a warning while
 * plaintext secrets remain with no key set (once this release seals), one
 * while some still need the previous key, and
 * one error naming each entry no key opens, whose connection or destination
 * alone then fails. Counts and names only, never a value. Not fatal.
 */
async function reportSecretsAtRest(catalog: CatalogDriver): Promise<void> {
   try {
      const ring = keyring();
      const outcome = await resealSecrets(catalog, ring);
      if (outcome.resealed > 0) {
         logger.info(
            ring.seals && ring.current
               ? `Encrypted ${outcome.resealed} stored secret entries under store.secretsKey (key id ${ring.current.id})`
               : `Decrypted ${outcome.resealed} stored secret entries to plaintext: store.secretsKey is unset and store.secretsKeyPrevious is set`,
         );
      }
      if (outcome.underPrevious > 0) {
         logger.warn(
            `${outcome.underPrevious} stored secret entries are encrypted under ${PREVIOUS_KEY_SETTING}, and this release does not encrypt them again: keep that key set`,
         );
      }
      if (ring.seals && outcome.plaintext > 0) {
         logger.warn(
            `The store holds ${outcome.plaintext} secret entries as plaintext: set ${KEY_SETTING} to encrypt them at rest`,
         );
      }
      if (outcome.unreadable.length > 0) {
         logger.error(
            `${outcome.unreadable.length} stored secret entries cannot be decrypted with ${KEY_SETTING} or ${PREVIOUS_KEY_SETTING}; each connection or storage destination named fails until its key is set, and the rest of its environment serves: ${outcome.unreadable.slice(0, 20).join(", ")}${outcome.unreadable.length > 20 ? ", …" : ""}`,
         );
      }
   } catch (error) {
      logger.warn("Could not check the store's secrets at rest", {
         code: errorCodeOf(error),
      });
   }
}
