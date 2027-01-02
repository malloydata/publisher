// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the server holds of each version, from the start on, and the later tries of
 * one that could not be loaded. A query starts those, after a wait that grows, or a
 * reload, at once; for a database that did not answer, also a timer, for a while after
 * the start. What a bind could not read, a timer reads again.
 */

import { setTimeout as sleep } from "timers/promises";
import { isDeepStrictEqual } from "util";
import {
   ContractUnavailableError,
   ModelCompilationError,
   VersionLoadRefusedError,
   UnconfiguredConnectionError,
} from "../../errors";
import {
   trackBackgroundWork,
   trackBackgroundWorkAfter,
} from "../core/background_work";
import { UNVERSIONED } from "../core/identity";
import { logger } from "../../logger";
import { redactSecretsDeep } from "../../redaction";
import { recordRebind } from "../../materialization_metrics";
import { TransientTableReadError } from "../../transient_database_errors";
import type {
   PublishedContract,
   Version,
} from "../../storage/DatabaseInterface";
import type {
   HeldVersion as Held,
   PreparedVersion as Prepared,
   StartingEnvironment,
   VersionHolder,
   VersionName,
} from "../environment/environment";
import { CaptureTries } from "../inputs/capture_tries";
import type { VersionListing } from "../package/version_listing";
import { asIfBuilt, overBuilt } from "./bind_at_start";
import {
   captureForRun,
   captureKept,
   ContractUnreadError,
} from "./capture_kept";
import { captureNew, captureUnversioned, leftOutOfRun } from "./capture_new";
import {
   heldContractOf,
   unreadError,
   type VersionAtStart,
   atStart,
   toRun,
   versionAtStart,
} from "./kept_contracts";
import type { HeldChecks } from "./live_checks";
import { runInputs, type ToRun } from "./run_inputs";
import { Away } from "./away";
import { OpenedOnce } from "./opened_once";
import {
   type KeptFile,
   madeAgain,
   madeOf,
   NotMadeError,
} from "../compile/saves/kept_versions";
import { LoadedAnewError, type Make } from "../compile/saves/make_once";
import { connectionsLacked } from "../compile/saves/version_capture";
import type { VersionMaker } from "../compile/saves/version_maker";
import { type VersionFile, VersionFiles } from "../compile/saves/version_file";
import type { ModelsInMemory } from "../compile/saves/models_in_memory";
import {
   type VersionRecord,
   writtenSavesOf,
} from "../compile/saves/version_record";
import {
   readFrom,
   toServe,
   type WhyRefused,
} from "../compile/saves/version_to_serve";
import type { PackageOfVersion } from "../package/package";
import { inputKey } from "../model/ir/column_reads";
import { isForNow, type MissingInput } from "../inputs/capture";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import { unreadableSecretOf } from "../connections/unreadable_secret";
import { newlyMissing } from "../inputs/missing_inputs";
import type { JudgedBy } from "../inputs/version_permits";
import {
   skippedInputsForCallers,
   type UnreadContract,
   type VersionContract,
} from "../inputs/contract";
import { unlessAborted } from "../core/unless_aborted";
import {
   transientRetryDelayMs,
   transientRetryPolicy,
} from "../package/transient_retry";
import type { BindFrom } from "../materialization";
import type { ManifestEntry } from "../materialization/domain/types";
import { runBounded } from "../materialization/domain/bounded_pool";
import { outsideLoadSignal } from "../sessions/package_load_deadline";
import {
   UNBOUND,
   type BindAtStart,
   BINDS_AT_ONCE,
   loadVersions,
   readManifests,
   type VersionState,
   writerOf,
} from "./load_versions";
import {
   deleteUnused,
   type InStore,
   savedFileOf,
   type StartedVersion,
   usableFiles,
} from "./start_versions";

type HeldVersion = StartedVersion & {
   /** When this state was found. A later bind does not change it. */
   loadedAt: Date;
};

type FromManifest = Extract<BindFrom, { location: string }>;

interface Entry {
   version: HeldVersion;
   tries: CaptureTries;
   /**
    * Rounds of {@link HeldVersions.bindEvery} from one bind to the next, and those left.
    * Less than one while its manifest cannot be read, or after a bind that was asked for failed.
    */
   wait: number;
   waitsFor: number;
   /** The try, the bind or the {@link HeldVersions.prepare} that runs now. */
   running?: Promise<void>;
   /** The last bind of what is held, which captures nothing. */
   binding?: Promise<void>;
   /** Ends the try that runs now. */
   cancel?: AbortController;
   /** Of {@link HeldVersions.bindEvery}: when it is next loaded again, in rounds. */
   again?: { wait: number; waitsFor: number; isRunning?: boolean };
   /** Its last bind failed, and it answers from the one before: it is bound again. */
   stale?: Held["stale"];
}

/**
 * Until it is held, its record is bound to nothing: `hold` writes its binding row and
 * binds it. Where that fails the version is held as failed, and a query's try loads
 * it from its row.
 */
interface PreparedVersion extends Prepared {
   version: StartedVersion;
}

/** How long a try may take, of a version that the start waits for. */
interface Within {
   opened: OpenedOnce;
   limit: AbortSignal;
}

interface Edited {
   entries: Set<Entry>;
   connections: Set<string>;
}

const CONTRACT_AWAY = "Its contract is not whole, or could not be read.";

const SERVED_AT_ONCE = 8;

/** In rounds, so an hour of minutes. */
const LONGEST_WAIT = 60;

type LoadWith = Omit<
   Parameters<typeof loadVersions>[1],
   "listed" | "settled" | "workers" | "hold"
>;

const fileOf = (version: HeldVersion): KeptFile | undefined =>
   version.state === "loaded" ? version.record.current.compiled : undefined;

/** The files that a version goes without: their text does not compile. */
const failedIn = ({ files }: VersionFile): ToRun["leftOut"] =>
   files.flatMap((file) =>
      file.state === "failed"
         ? [
              {
                 path: file.path,
                 why: file.failed.message,
                 doesNotCompile: true,
                 canRetry: false,
              },
           ]
         : [],
   );

/**
 * Answers `value`, and holds nothing else. A function made in {@link HeldVersions.prepare},
 * which a new copy keeps, would hold what was held of the version before.
 */
const answering =
   <T>(value: T) =>
   async () =>
      value;

export class HeldVersions implements VersionHolder {
   readonly #entries = new Map<string, Entry>();
   readonly #stopped = new AbortController();
   /** No try begins before it has ended: it would delete what the try saves. */
   #deleting: Promise<void> = Promise.resolve();
   /** Each {@link prepare} whose version is neither held nor dropped yet. */
   readonly #preparing = new Set<Promise<void>>();
   /** By environment: the binds over edited connections that wait for what runs. */
   readonly #edited = new Map<string, Edited>();
   /** The first wait after a manifest could not be read, or a bind failed, in rounds. */
   #soon = 1;
   /** Those whose lost saves got another key: loaded under it now, or why that failed. */
   readonly #anew = new WeakMap<VersionRecord, Error>();
   /** Which connections answered the captures of the start. */
   readonly #opened = new OpenedOnce();
   /** What {@link captureFound} tried. */
   #tried: VersionName[] = [];
   #startIsOver = false;
   /** How often the connections of each environment were edited. */
   readonly #edits = new Map<string, number>();

   constructor(
      private readonly given: LoadWith & {
         pool: Parameters<typeof captureKept>[2]["pool"];
         maker: Pick<VersionMaker, "buildModels">;
         /** The models in memory of the whole server. */
         models: ModelsInMemory;
         /** Undefined when the store does not say: then nothing is deleted. */
         inStore(): Promise<InStore | undefined>;
         checks(): HeldChecks;
         /** Undefined when the environment is not registered any more. */
         environment(name: string): StartingEnvironment | undefined;
      },
   ) {}

   /** Holds `version`, in place of what was held of it. Its contract is held already. */
   hold(version: StartedVersion): void {
      const key = keyOf(nameOf(version));
      const before = this.#entries.get(key);
      noteMoves(before?.version, version);
      this.#warnOfNames(version);
      const again = before?.again && longer(before.again.wait);
      const tries = new CaptureTries();
      if (version.state === "loaded") tries.ended(version.missing);
      const wait = lacksManifest(version) ? this.#soon : 1;
      this.#entries.set(key, {
         version: { ...version, loadedAt: new Date() },
         again,
         tries,
         wait,
         waitsFor: wait,
      });
   }

   async prepare(
      environmentName: string,
      row: Version,
      {
         publish,
         unversioned,
         signal: given,
         dryRunIn,
         isNamedNow,
      }: {
         unversioned?: Pick<
            Parameters<typeof captureUnversioned>[2],
            "folder" | "known" | "lackedBefore" | "unconfiguredBefore"
         >;
         publish?: Pick<
            Parameters<typeof captureNew>[2],
            "folder" | "named" | "accepted"
         >;
         signal: AbortSignal;
         dryRunIn?: string;
         isNamedNow?: boolean;
      },
   ): Promise<PreparedVersion> {
      const registered = this.given.environment(environmentName);
      if (!registered) throw new Error("Its environment is not registered.");
      const key = keyOf(nameOf({ environmentName, row }));
      // A dry run may be of a version that is held.
      const isDryRun = dryRunIn !== undefined;
      const entry = isDryRun ? undefined : this.#entries.get(key);
      const environment: StartingEnvironment =
         dryRunIn !== undefined
            ? {
                 ...registered,
                 folderOf: async () => dryRunIn,
                 folderPath: () => dryRunIn,
                 // Of the version that is held: a dry run binds nothing to it.
                 manifestTables: async () => undefined,
                 isBoundTo: () => {},
                 keepBound: async () => true,
                 runTables: async () => ({
                    from: "runs",
                    tables: {},
                    extracts: {},
                 }),
              }
            : registered;
      const wasEdited = this.#noteEdits();
      const { promise, resolve } = Promise.withResolvers<void>();
      const end = () => {
         this.#preparing.delete(promise);
         if (entry?.running === promise) entry.running = undefined;
         resolve();
      };
      try {
         // What a try finds now would be of the row or the contract before this one.
         entry?.cancel?.abort(new Error("The version is loaded anew."));
         const signal = AbortSignal.any([given, this.#stopped.signal]);
         signal.throwIfAborted();
         while (entry?.running) await unlessAborted(entry.running, signal);
         if (entry) entry.running = promise;
         this.#preparing.add(promise);
         await unlessAborted(this.#deleting, signal);
         let holdContract = () => {};
         let contract: VersionContract | undefined;
         let stored: VersionContract | undefined;
         const hold: HeldChecks["hold"] = (...of) => {
            contract = of[1];
            stored = of[2]?.stored;
            // It is held to none, so nothing checks what it reads.
            if (unversioned) return;
            holdContract = () => this.given.checks().hold(...of);
         };
         // The binding row is of a version that is in the store, as the row says it.
         let bindNow = async () => {};
         let built: Held["asIfBuilt"];
         const answersNow =
            entry?.version.state === "loaded"
               ? entry.version.record
               : undefined;
         let turnedAway: TransientTableReadError | undefined;
         const bind: BindAtStart = async (at, record) => {
            // Its files are in no store, so only this bind can save its models.
            if (isDryRun) built = (tables) => asIfBuilt(at, record, tables);
            return this.given
               .bind(
                  {
                     ...at,
                     before: answersNow,
                     isDryRun,
                     land: async (write) => {
                        bindNow = async () =>
                           void (await record.beginBind()(write));
                        return true;
                     },
                  },
                  record,
               )
               .catch((error: unknown) => {
                  if (error instanceof TransientTableReadError)
                     turnedAway = error;
                  throw error;
               });
         };
         let commit: PublishedContract = {};
         let version: StartedVersion;
         if (publish || unversioned) {
            const { directory, pool } = this.given;
            const checks = this.given.checks();
            const by = { directory, pool, checks, signal, isDryRun };
            const made = publish
               ? await captureNew(environment, row, { ...publish, ...by })
               : await captureUnversioned(environment, row, {
                    ...unversioned!,
                    ...by,
                    unopenedBefore:
                       answersNow &&
                       connectionsLacked(
                          answersNow.current.compiled!.version.files,
                       ),
                 });
            ({ commit } = made);
            const loaded = await this.#load(made.version, {
               hold,
               bind,
               isWaitedFor: true,
               signal,
            });
            version =
               loaded.state === "loaded" &&
               (unversioned || commit.captureRequests !== undefined)
                  ? {
                       ...loaded,
                       missing: made.missing,
                       unconfigured: made.unconfigured,
                       // A reload alone captures a package again.
                       ...(!unversioned && {
                          uncaptured: true,
                          over: made.version,
                       }),
                    }
                  : loaded;
         } else {
            const loaded = await this.#loaded(environment, row, {
               hold,
               bind,
               isWaitedFor: true,
               signal,
               rowNow: async () => row,
            });
            if (typeof loaded !== "object") throw new Error("It has a row.");
            version = loaded;
         }
         if (isNamedNow && version.state === "loaded") {
            version = { ...version, isNamed: true };
         }
         signal.throwIfAborted();
         if (version.state === "contract_unread") {
            throw new ContractUnreadError(version);
         }
         if (turnedAway) throw turnedAway;
         if (version.state !== "loaded") {
            const reason = "reason" in version ? version.reason : NOT_CAPTURED;
            const { isRefused, extracts, refusal } = failureOf(version);
            throw new NotMadeError(reason, {
               cause: refusal,
               ...(isRefused ? { isRefused } : { triesAgain: true }),
               extracts,
            });
         }
         if (isDryRun) await bindNow();
         return {
            version,
            held: {
               ...this.#shown({ ...version, loadedAt: new Date() }),
               // The store may not have it yet.
               contract: answering(contract),
               storedContract: stored && answering(stored),
               asIfBuilt: built,
            },
            commit,
            lacksManifest: version.lacks?.manifest === true,
            hold: async (now) => {
               let held: StartedVersion = { ...version, row: now };
               try {
                  await bindNow();
                  holdContract();
               } catch (error) {
                  logger.error(
                     "Could not bind a version whose row is written",
                     {
                        environmentName,
                        packageName: now.packageName,
                        versionId: now.versionId,
                        error,
                     },
                  );
                  held = unbound({ environmentName, row: now });
               }
               try {
                  // Not from where a connection led before, until it is bound again.
                  if (wasEdited(environmentName)) unbind(held);
                  this.hold(held);
                  // The first query after a failed bind tries at once.
                  if (held.state === "loaded") {
                     this.#entries.get(key)!.tries.begin(new Date());
                  }
               } finally {
                  end();
               }
               // An edit of a connection since then has not seen this version, nor has
               // a run that began since the tables were read.
               await this.rebind(nameOf(held), {
                  onlyIfMoved: !wasEdited(environmentName),
               });
               this.#compileOutdated([key], wasEdited(environmentName));
               return this.get(nameOf(held))?.state === "loaded";
            },
            drop: end,
         };
      } catch (error) {
         end();
         throw error;
      }
   }

   async load(environmentName: string, row: Version): Promise<Held> {
      const name = nameOf({ environmentName, row });
      if (this.get(name)) {
         this.triedByQuery(name);
      } else {
         let prepared: PreparedVersion;
         try {
            prepared = await this.prepare(environmentName, row, {
               signal: this.#stopped.signal,
            });
         } catch (error) {
            if (!(error instanceof NotMadeError)) throw error;
            const { reason, triesAgain, isRefused, extracts, cause } = error;
            const refusal =
               cause instanceof VersionLoadRefusedError ? cause : undefined;
            const why =
               error instanceof ContractUnreadError
                  ? error.unread
                  : {
                       state: "failed" as const,
                       ...{ reason, triesAgain, isRefused, extracts, refusal },
                    };
            // A publish meanwhile knows better.
            if (!this.get(name)) {
               this.hold({ environmentName, row, ...why });
            }
            return this.#stillThere(name);
         }
         // A bind meanwhile knows better.
         if (this.get(name)) prepared.drop();
         else await prepared.hold(row);
         return this.#stillThere(name);
      }
      return this.#shown(this.get(name)!);
   }

   /**
    * What was just held of a version, unless it was deleted or archived while it
    * loaded: that released nothing then. One that comes later releases it itself.
    */
   async #stillThere(name: VersionName): Promise<Held> {
      const isThere = (await this.#inStore(name)) !== undefined;
      const version = this.get(name);
      if (isThere && version) return this.#shown(version);
      this.release(name);
      throw new Error("The version was removed while it was loaded.");
   }

   /**
    * What is wrong with a connection's own settings; or, of a package with no
    * version, that only an edit or a reload helps, as for a compile that fails. A
    * version is tried again when it is queried, so it answers as one that may.
    */
   #whyRefused(
      { environmentName, row, missing, unconfigured }: Held,
      ...[inputs, path]: Parameters<WhyRefused>
   ): Error | undefined {
      const connections = this.given
         .environment(environmentName)
         ?.connections();
      for (const { connection } of inputs) {
         const wrong = unreadableSecretOf(
            connection,
            connections?.find(({ name }) => name === connection),
         );
         if (wrong) return wrong;
         if (
            connections &&
            connection !== PACKAGE_SANDBOX_CONNECTION &&
            !connections.some(({ name }) => name === connection)
         ) {
            return new UnconfiguredConnectionError(connection, {
               told: unconfigured?.get(path),
            });
         }
      }
      if (!isUnversioned(row)) return undefined;
      const lasting = missing.find(
         ({ connectionName, kind, asked, ...why }) =>
            !didNotAnswer(why) &&
            inputs.some(
               (input) =>
                  input.connection === connectionName &&
                  input.kind === kind &&
                  (input.kind === "sql" ? input.sql : input.name) === asked,
            ),
      );
      if (!lasting) return undefined;
      if (lasting.isForbidden) {
         const what =
            lasting.kind === "table"
               ? "a table that one of its sources names"
               : "the raw SQL of one of its sources";
         return new ModelCompilationError({
            message: `Model ${path} cannot answer: Publisher does not allow ${what} on connection "${lasting.connectionName}". GET /status has the reason.`,
         });
      }
      return new ModelCompilationError(
         {
            message: `${lasting.kind === "table" ? "A table that this model reads is not there, or its columns cannot be read" : "A database refuses a SQL text that this model reads"}. \`GET /status\` lists the reason under \`loadErrors\`. Correct it, then save the file or reload the package.`,
         },
         true,
      );
   }

   served(
      held: Held,
   ): Pick<
      PackageOfVersion,
      | "version"
      | "compiledFor"
      | "permits"
      | "incompatibleFound"
      | "asIfBuilt"
      | "overBuilt"
      | "runInputs"
   > {
      const { row, loadedAt } = held;
      const name = nameOf({ environmentName: held.environmentName, row });
      const { checks } = this.given.checks();
      const at = () => {
         const environment = this.given.environment(held.environmentName);
         if (!environment) {
            throw new Error("Its environment is not registered.");
         }
         const which = { environment, row };
         const { compiled } = (held.record as VersionRecord).current;
         return { ...which, write: this.#writerFor(which, compiled, true) };
      };
      return {
         version: toServe(
            held.record as VersionRecord,
            this.given.models,
            () => this.#makeAgain(name, row, held.record as VersionRecord),
            (...of) => this.#whyRefused(held, ...of),
         ),
         compiledFor: (held.record as VersionRecord).current.compiled?.version,
         ...(checks &&
            !isUnversioned(row) && {
               permits: {
                  checks,
                  version: row,
                  loadedAt: () => loadedAt,
                  judgedBy: () => this.#judgedBy(name, held),
                  compiledFor: (held.record as VersionRecord).current.compiled
                     ?.version,
               },
            }),
         incompatibleFound: () => {
            const entry = this.#entries.get(keyOf(name));
            // A query could not read what the last bind says of a table.
            if (!entry || entry.running) return;
            void this.#bindAgain([entry], {}).then(([error]) =>
               recordRebind("catalog", error ? "failed" : "success"),
            );
         },
         asIfBuilt:
            held.asIfBuilt ??
            (async (tables) =>
               asIfBuilt(at(), held.record as VersionRecord, tables)),
         runInputs: async (signal, copies, { asLoaded = false } = {}) => {
            const { environment } = at();
            const { maker } = this.given;
            return runInputs(
               name,
               async () =>
                  isUnversioned(row) && !asLoaded
                     ? this.#capturedForRun(environment, held, signal)
                     : this.#heldForRun(environment, held, copies, signal),
               {
                  maker,
                  signal,
                  // One without a version is planned from its folder as it is now.
                  ...(!isUnversioned(row) && {
                     isOutdated: (file) =>
                        checks?.isOutdated(row, file) ?? false,
                  }),
               },
            );
         },
         overBuilt: async (tables) => {
            const over = await overBuilt(
               at(),
               held.record as VersionRecord,
               tables,
            );
            return (
               over && {
                  ...over.snapshot,
                  models: writtenSavesOf(
                     over.written,
                     readFrom(this.given.models),
                  ),
               }
            );
         },
      };
   }

   /**
    * The version as it is held, for a run. Where its contract is not whole, the run
    * first reads what that lacks, as a load does: what is held may lack a file for it.
    * A file that reads what is still not there is left out, and so is one that does not
    * compile: the run builds the others (`leftOutOfRun`).
    */
   async #heldForRun(
      environment: StartingEnvironment,
      { row, record }: Held,
      copies: readonly ManifestEntry[],
      signal = this.#stopped.signal,
   ): Promise<ToRun> {
      const compiled = (record as VersionRecord).current.compiled!;
      const { version: file } = compiled;
      const version = toRun(
         await this.#toMakeAgain(environment, row, compiled),
      );
      const { key, part, contract, moved } = version;
      // One without a version comes here for a simulated build, of what it answers from.
      if (isUnversioned(row)) return { version, file, leftOut: [] };
      const lacks =
         (key === undefined && !moved?.isWhole) ||
         (part?.missing ?? []).length > 0 ||
         file.files.some(({ state }) => state === "refused");
      if (!lacks) return { version, file, leftOut: failedIn(file) };
      const { directory, pool } = this.given;
      const { captured, file: now } = await captureForRun(
         environment,
         row,
         contract(),
         {
            directory,
            pool,
            checks: this.given.checks(),
            signal,
            copies,
            readAt: file.readAt,
         },
      );
      const leftOut = leftOutOfRun(captured);
      const { packageName } = row;
      const toMake = async () => ({
         packageName,
         job: captured.again,
      });
      return { version: { environment, toMake }, file: now, leftOut };
   }

   /**
    * The package without a version as its folder is now, for a run. `held` answers on, and this is held by none.
    */
   async #capturedForRun(
      environment: StartingEnvironment,
      { row, unconfigured }: Held,
      signal = this.#stopped.signal,
   ): Promise<ToRun> {
      const { directory, pool } = this.given;
      await unlessAborted(this.#deleting, signal);
      const now = { ...row, contentHash: crypto.randomUUID() };
      const folder = await environment.folderOf(now);
      // What it read when it was loaded, a run reads as it was then: a reload reads it again.
      const loaded = await environment.contractOf(row);
      const { version, contract, leftOut, missing } = await captureUnversioned(
         environment,
         now,
         {
            folder,
            known: loaded.state === "held" ? loaded.contract : undefined,
            unconfiguredBefore: unconfigured,
            forRun: true,
            directory,
            pool,
            checks: this.given.checks(),
            signal,
            isDryRun: true,
            background: true,
         },
      );
      const read = await new VersionFiles(directory).get(version.key!);
      if (!read.found) throw new Error(read.reason);
      return {
         version: atStart(environment, directory, now, {
            contract: () => contract,
            isNamed: false,
            skipped: [],
            refusedBefore: new Map(),
            // What the files left out read is refused, and the others are planned.
            ...(leftOut.length > 0 && { part: { missing } }),
         }),
         file: read.version,
         leftOut,
      };
   }

   /** What the copy that answers from `held` is judged by. A bind may have changed it. */
   #judgedBy(name: VersionName, held: Held): JudgedBy {
      const now = this.get(name);
      const isOf = now?.state === "loaded" && now.record === held.record;
      const row = isOf ? now.row : held.row;
      return {
         contract: (isOf ? standingOf(now) : held.contractStanding) ?? "none",
         // One whose environment is gone answers nothing.
         hostOwned:
            this.given.environment(held.environmentName)?.isHostOwned(row) ??
            row.hostOwned,
      };
   }

   async rebind(
      name: VersionName,
      {
         tables,
         onlyIfMoved,
         keepsServing,
      }: Parameters<VersionHolder["rebind"]>[1] = {},
   ): Promise<Error | undefined> {
      const key = keyOf(name);
      let entry: Entry | undefined;
      while ((entry = this.#entries.get(key))?.running) await entry.running;
      // One that answers nothing is bound from the store when it is loaded.
      if (entry?.version.state !== "loaded") return undefined;
      const { version } = entry;
      const boundTo = version.tables ?? undefined;
      // A manifest does not move, and one that is away is read again by the timer.
      if (onlyIfMoved && boundTo?.from !== "runs") return undefined;
      const [error] = await this.#bindAgain([entry], {
         tables,
         unless: onlyIfMoved ? boundTo : undefined,
      });
      if (!error || !this.#holds(entry)) return error;
      if (keepsServing) {
         entry.stale ??= failedAgain(entry, error);
         entry.waitsFor = entry.wait = this.#soon;
      } else {
         this.hold(unbound(version));
      }
      return error;
   }

   async bindsTheSame(name: VersionName, tables: BindFrom): Promise<boolean> {
      const entry = this.#entries.get(keyOf(name));
      const environment = this.given.environment(name.environmentName);
      if (!entry || !environment || tables.from !== "manifest") return false;
      if (!this.#isSettledOn(entry, tables)) return false;
      const { version } = entry;
      if (version.state !== "loaded") return false;
      const { record, row, saves } = version;
      const { location, digest, extracts } = tables;
      if (digest === null) return false;
      if (record.current.binding.manifestDigest === digest) {
         environment.isBoundTo(row, tables);
         return true;
      }
      let isSame = false;
      await record.beginBind()(async () => {
         const isStill = () =>
            this.#holds(entry) &&
            entry.version === version &&
            this.#isSettledOn(entry, tables);
         if (!isStill()) return;
         // As a bind does: the row first, since a host drops older tables by the digest.
         const isKept = await environment.keepBound(row, {
            named: { location, digest, tables: tables.tables, extracts },
            models: { keys: saves, isWhole: true },
         });
         if (!isKept || !isStill()) return;
         record.isWrittenAgain(digest);
         entry.version = { ...version, tables };
         environment.isBoundTo(row, tables);
         isSame = true;
      });
      return isSame;
   }

   /** Whether a bind of `tables` would give what is bound, as nothing moved since. */
   #isSettledOn(entry: Entry, tables: FromManifest) {
      const { version } = entry;
      if (version.state !== "loaded" || version.tables?.from !== "manifest") {
         return false;
      }
      const isMoving =
         entry.running !== undefined ||
         entry.stale !== undefined ||
         entry.again?.isRunning === true ||
         this.#edited.get(version.environmentName)?.entries.has(entry) ===
            true ||
         this.#isOutdated(entry);
      const isPart =
         version.lacks !== undefined ||
         version.uncaptured === true ||
         version.missing.length > 0 ||
         // A bind in full has another record, which makes them again.
         version.record.current.lost.size > 0 ||
         this.#anew.has(version.record);
      const { isSettled, manifestDigest } = version.record.current.binding;
      // The digest is of the bytes, which its host may write anew for the same entries.
      const entriesOf = (from: FromManifest) =>
         [
            from.location,
            from.tables,
            from.extracts,
            from.skipped ?? {},
         ] as const;
      return (
         !isMoving &&
         !isPart &&
         isSettled === true &&
         manifestDigest !== undefined &&
         isDeepStrictEqual(entriesOf(version.tables), entriesOf(tables))
      );
   }

   /**
    * Holds the versions that `load` finds. One whose connections were edited
    * meanwhile is bound again: nothing held it when that was said.
    */
   async holdFound<T extends { started: readonly StartedVersion[] }>(
      load: () => Promise<T>,
   ): Promise<T> {
      const wasEdited = this.#noteEdits();
      const found = await load();
      const late = found.started.filter((each) =>
         wasEdited(each.environmentName),
      );
      for (const version of late) unbind(version);
      for (const version of found.started) this.hold(version);
      await Promise.all(late.map((version) => this.rebind(nameOf(version))));
      this.#compileOutdated(
         found.started.map((version) => keyOf(nameOf(version))),
      );
      return found;
   }

   /** Tells whether an environment's connections were edited since now. */
   #noteEdits(): (environmentName: string) => boolean {
      const before = new Map(this.#edits);
      return (name) => this.#edits.get(name) !== before.get(name);
   }

   connectionsChanged(
      environmentName: string,
      moved: ReadonlySet<string>,
   ): void {
      this.#edits.set(
         environmentName,
         (this.#edits.get(environmentName) ?? 0) + 1,
      );
      const entries = [...this.#entries.values()].filter(
         ({ version }) => version.environmentName === environmentName,
      );
      unbindOver(moved, entries);
      for (const entry of entries) {
         entry.tries.mayBeginNow();
         if (!entry.again?.isRunning) entry.again = undefined;
      }
      const waiting = this.#edited.get(environmentName);
      if (waiting) {
         for (const entry of entries) waiting.entries.add(entry);
         for (const name of moved) waiting.connections.add(name);
         return;
      }
      void this.#bindOverEdited(environmentName, {
         entries: new Set(entries),
         connections: new Set(moved),
      });
   }

   /**
    * Binds the entries of `edited` again, once nothing runs for them. An edit made
    * while it waits joins it, so a burst costs one more round. Never rejects.
    */
   async #bindOverEdited(
      environmentName: string,
      edited: Edited,
   ): Promise<void> {
      this.#edited.set(environmentName, edited);
      let held: Entry[];
      for (;;) {
         held = [...edited.entries].filter((entry) => this.#holds(entry));
         const running = held.flatMap((entry) => entry.running ?? []);
         if (running.length === 0) break;
         await Promise.all(running);
      }
      this.#edited.delete(environmentName);
      if (this.#stopped.signal.aborted) return;
      // What ran may have bound a table where the connection led before.
      unbindOver(edited.connections, held);
      // What a bind of these would bind is of where their names led before.
      const outdated = held.filter((entry) => this.#isOutdated(entry));
      held = held.filter((entry) => !outdated.includes(entry));
      for (const { version } of outdated) unbind(version);
      this.#compileOutdated(
         outdated.map(({ version }) => keyOf(nameOf(version))),
         true,
      );
      for (const { version } of held) this.#warnOfNames(version);
      const errors = await this.#bindAgain(held, {});
      for (const [i, entry] of held.entries()) {
         const error = errors[i];
         if (!error) continue;
         entry.stale ??= failedAgain(entry, error);
         entry.waitsFor = entry.wait = this.#soon;
      }
   }

   /** Logs which table names of the version lead elsewhere, and which its contract holds under several projects. */
   #warnOfNames(version: StartedVersion): void {
      if (version.state !== "loaded" || isUnversioned(version.row)) return;
      const { checks } = this.given.checks();
      // It is compiled again, and told of then.
      if (!checks || checks.isOutdated(version.row)) return;
      const { refused, inSeveral } = checks.namesToTell(version.row);
      const shown = (inputs: object[]) => ({
         ...nameOf(version),
         inputs: redactSecretsDeep(inputs, "operator"),
      });
      if (refused.length > 0) {
         logger.warn(
            "Table names of a version lead to other tables than it reads: what reads them is refused until the connection is set back or a new version is published",
            shown(refused),
         );
      }
      if (inSeveral.length > 0) {
         logger.warn(
            "The contract of a version holds a table name under several projects, and the version reads one of them: publish a new version to hold it under one",
            shown(inSeveral),
         );
      }
   }

   /** Whether a name in it is read at another table by now. */
   #isOutdated({ version }: Entry): boolean {
      return (
         version.state === "loaded" &&
         !isUnversioned(version.row) &&
         this.given.checks().checks?.isOutdated(version.row) === true
      );
   }

   /**
    * Has each version of `keys` compiled again whose names are read at other tables by
    * now. One that was loaded for that just now waits its turn in {@link bindEvery},
    * unless `isEdited`: the connections were edited since.
    */
   #compileOutdated(keys: readonly string[], isEdited = false): void {
      const tasks = keys.flatMap((key) => {
         const entry = this.#entries.get(key);
         if (!entry || !this.#isOutdated(entry) || entry.again?.isRunning) {
            return [];
         }
         if (entry.again && !isEdited) return [];
         entry.again = { wait: this.#soon, waitsFor: this.#soon };
         return [() => this.#loadAgain(entry)];
      });
      if (tasks.length === 0 || this.#stopped.signal.aborted) return;
      void trackBackgroundWork(() => runBounded(tasks, BINDS_AT_ONCE));
   }

   /** Has every version that is loaded answer, and be listed as one that does. */
   async serveAll(): Promise<void> {
      await runBounded(
         this.all().map((version) => () => this.#serve(version)),
         SERVED_AT_ONCE,
      );
   }

   /** Never rejects: a query of it says why it does not answer. */
   async #serve(version: HeldVersion): Promise<void> {
      const { state, environmentName, row } = version;
      if (
         state !== "loaded" ||
         isUnversioned(row) ||
         lackedCuration(version).length > 0
      ) {
         return;
      }
      try {
         await this.given.environment(environmentName)?.serve(row);
      } catch (error) {
         logger.error("A version that is loaded does not answer", {
            ...nameOf({ environmentName, row }),
            error,
         });
      }
   }

   /** Its contract is read only when a model is to be saved. */
   #writerFor(
      { environment, row }: { environment: StartingEnvironment; row: Version },
      file: KeptFile | undefined,
      isWaitedFor: boolean,
   ): Parameters<BindAtStart>[0]["write"] {
      const { directory, maker } = this.given;
      const { environmentName } = environment;
      return writerOf(
         {
            environmentName,
            packageName: row.packageName,
            versionId: row.versionId,
            toMake: async () =>
               (await this.#toMakeAgain(environment, row, file)).toMake(),
         },
         { directory, maker, isWaitedFor, signal: this.#stopped.signal },
      );
   }

   /**
    * The version over its contract, or, while it has no whole one, over what it was
    * compiled over. A job is given what `file`, its own, records.
    */
   async #toMakeAgain(
      environment: StartingEnvironment,
      row: Version,
      file: KeptFile | undefined,
   ): Promise<VersionAtStart> {
      const again = await this.#overItsContract(environment, row);
      return { ...again, toMake: () => again.toMake(file) };
   }

   async #overItsContract(
      environment: StartingEnvironment,
      row: Version,
   ): Promise<VersionAtStart> {
      const { directory } = this.given;
      const found = await versionAtStart(environment, directory, row);
      if (!("state" in found)) return found;
      const { environmentName } = environment;
      const held = this.get(nameOf({ environmentName, row }));
      const over = held?.state === "loaded" ? held.over : undefined;
      if (
         found.state !== "no_contract" ||
         !over ||
         held?.row.contentHash !== row.contentHash
      ) {
         throw new Error(CONTRACT_AWAY);
      }
      return atStart(environment, directory, row, {
         contract: over.contract,
         isNamed: over.isNamed,
         skipped: over.skipped,
         refusedBefore: over.refusedBefore,
      });
   }

   /** Makes what the store lost of the saves of the version that `row` says. */
   #makeAgain(name: VersionName, row: Version, record: VersionRecord): Make {
      return async () => {
         const anew = this.#anew.get(record);
         if (anew) throw anew;
         const { environmentName } = name;
         const environment = this.given.environment(environmentName);
         if (!environment)
            throw new Error("Its environment is not registered.");
         const { maker } = this.given;
         const { compiled } = record.current;
         const { key } = compiled!;
         let version: VersionAtStart | undefined;
         // Every version that needs the save waits, so no load of one ends it.
         const made = await outsideLoadSignal(() =>
            madeAgain(compiled, async (recorded) => {
               version = await this.#toMakeAgain(environment, row, recorded);
               try {
                  const { signal } = this.#stopped;
                  return await maker.make({
                     ...(await version.toMake()),
                     signal,
                  });
               } catch (error) {
                  return { key: undefined, why: asError(error) };
               }
            }),
         );
         if (made.key === undefined) throw made.why;
         // One without a version is of its folder as it was: a reload loads it anew.
         if (made.key === key || isUnversioned(row)) return;
         // Only the version's hash may be another, and each save be there again.
         const before = await new VersionFiles(this.given.directory).get(key);
         if (before.found && before.gone.length === 0) return;
         await version!.keep(madeOf(made));
         if (!this.#isHeld(name, record)) return;
         // A bind that runs may wait for the save, so whoever asks for it does not wait.
         const told = new LoadedAnewError();
         if (!this.#anew.has(record)) {
            this.#anew.set(record, told);
            trackBackgroundWorkAfter(Promise.resolve(), () =>
               this.#loadAnew(name, record),
            );
         }
         throw told;
      };
   }

   #isHeld(name: VersionName, record: VersionRecord): boolean {
      const held = this.get(name);
      return held?.state === "loaded" && held.record === record;
   }

   /**
    * Holds the version from its row, in place of `record`: its saves have another key.
    * Where that fails, {@link bindEvery} tries again.
    */
   async #loadAnew(name: VersionName, record: VersionRecord): Promise<void> {
      try {
         const found = await this.#inStore(name);
         if (!found || !this.#isHeld(name, record)) return;
         const { environmentName } = name;
         const prepared = await this.prepare(environmentName, found.row, {
            signal: this.#stopped.signal,
         });
         if (this.#isHeld(name, record)) await prepared.hold(found.row);
         else prepared.drop();
      } catch (error) {
         const held = this.#entries.get(keyOf(name));
         if (held && this.#isHeld(name, record) && this.#isOutdated(held)) {
            // Its files are there: it is its names that it was to be compiled for.
            this.#anew.delete(record);
            if (error instanceof NotMadeError && error.isRefused) {
               this.given.checks().checks?.noteNotCompiled(held.version.row);
            }
            // What reads no such name answers from its tables meanwhile.
            void this.#bindAgain([held], {});
         } else {
            // Each query would make it again.
            this.#anew.set(record, asError(error));
         }
         throw error;
      }
   }

   #isToLoadAgain({ version }: Entry): boolean {
      if (version.state !== "loaded" || isUnversioned(version.row))
         return false;
      const anew = this.#anew.get(version.record);
      if (anew instanceof LoadedAnewError) return false;
      // A version that is refused stays so.
      const isRefused = anew instanceof NotMadeError && anew.isRefused;
      return (
         (anew !== undefined && !isRefused) ||
         this.given.checks().checks?.isOutdated(version.row) === true
      );
   }

   /** Never rejects. */
   async #loadAgain(entry: Entry): Promise<void> {
      const { version } = entry;
      const again = entry.again!;
      if (version.state !== "loaded") return;
      const { record } = version;
      again.isRunning = true;
      try {
         this.#anew.set(record, new LoadedAnewError());
         await this.#loadAnew(nameOf(version), record);
      } catch (error) {
         logger.warn("Could not load a version again; it is tried again", {
            ...nameOf(version),
            error,
         });
      } finally {
         again.isRunning = false;
         Object.assign(again, longer(again.wait));
      }
   }

   release(name: VersionName): void {
      const held = this.get(name);
      if (held && !isUnversioned(held.row)) {
         this.given.checks().release(held.row);
      }
      this.#entries.delete(keyOf(name));
   }

   /** Its environment is deleted. */
   releaseAll(environmentName: string): void {
      for (const version of this.all()) {
         if (version.environmentName === environmentName) {
            this.release(nameOf(version));
         }
      }
   }

   get(name: VersionName): HeldVersion | undefined {
      return this.#entries.get(keyOf(name))?.version;
   }

   all(): HeldVersion[] {
      return [...this.#entries.values()].map(({ version }) => version);
   }

   versionsOf(environmentName: string): readonly Held[] {
      return this.all()
         .filter((each) => each.environmentName === environmentName)
         .map((each) => this.#shown(each));
   }

   versionOf(
      environmentName: string,
      packageName: string,
      versionId: string,
   ): Held | undefined {
      const version = this.get({ environmentName, packageName, versionId });
      return version && this.#shown(version);
   }

   #shown(version: HeldVersion): Held {
      const { environmentName, row, loadedAt } = version;
      const entry = this.#entries.get(keyOf(nameOf(version)));
      const unread = lackedCuration(version);
      const moved = version.state === "loaded" ? version.moved : undefined;
      const stored = async () => {
         const environment = this.given.environment(environmentName);
         return environment && heldContractOf(environment, row);
      };
      return {
         environmentName,
         row,
         loadedAt,
         ...(entry?.version === version &&
            entry.stale && { stale: entry.stale }),
         contract: moved ? async () => moved.contract : stored,
         ...(moved && { storedContract: stored }),
         missing: version.state === "loaded" ? version.missing : [],
         ...(version.state === "loaded" && {
            unopened: [
               ...new Set(
                  connectionsLacked(
                     version.record.current.compiled!.version.files,
                  ),
               ),
            ],
            unconfigured: version.unconfigured,
            unreadContract: unreadIn(version),
            isCompiled: version.isCompiled,
            isSaved: !version.uncaptured && version.lacks?.models !== false,
            contractStanding: standingOf(version),
         }),
         ...("record" in version && { record: version.record }),
         ...("reason" in version && {
            error:
               version.state === "contract_unread"
                  ? unreadError(version)
                  : (failureOf(version).refusal ?? new Error(version.reason)),
         }),
         ...(this.#startIsOver && {
            awaitsCapture: awaitedOf(version, () => this.#configured(version)),
         }),
         extracts: failureOf(version).extracts,
         isRefused: failureOf(version).isRefused,
         ...("reason" in version &&
            version.reason === UNBOUND && { isUnbound: true as const }),
         ...(unread.length > 0 && {
            error: new ContractUnavailableError(
               curationUnread(unread),
               "table_unreadable",
               Math.max(5, entry?.tries.secondsToNext(new Date()) ?? 0),
            ),
         }),
      };
   }

   /** Ends the captures that run, and begins none. What is held stays. */
   stop(): void {
      this.#stopped.abort(new Error("The server is stopping."));
   }

   /**
    * Captures each version that has no contract, before the server is ready: `workers`
    * at once, each for at most `timeoutMs`. One that is not done by then still waits,
    * for {@link captureWaiting}. `ended` is called after each. Of those that an earlier
    * start captured in part, only one whose database did not answer then is tried: a
    * version never changes, so what lies in its own text would come out the same.
    */
   async captureFound({
      workers,
      timeoutMs,
      ended,
   }: {
      workers: number;
      timeoutMs: number;
      ended(): void;
   }): Promise<void> {
      const found = this.all().filter(
         (version) => version.state === "no_contract" || this.#wasAway(version),
      );
      this.#tried = found.map(nameOf);
      await runBounded(
         found.map((version) => async () => {
            if (this.#stopped.signal.aborted) return;
            await this.#tryWithin(nameOf(version), timeoutMs);
            if (version.state === "no_contract") ended();
         }),
         workers,
      );
      this.#startIsOver = true;
   }

   async #tryWithin(name: VersionName, timeoutMs: number) {
      const opened = this.#opened;
      const limit = AbortSignal.timeout(timeoutMs);
      await unlessAborted(this.tryNow(name, { opened, limit }), limit).catch(
         () =>
            logger.warn(
               "What a version reads was not read in time; it is tried again later",
               { ...name, timeoutMs },
            ),
      );
   }

   /**
    * Tries each version that waits for a capture, one after the other, whatever comes
    * of it, then deletes the compiled models that no version uses. Call it once the
    * server is ready.
    */
   async captureWaiting(): Promise<void> {
      const waiting = this.all().filter(
         (version) =>
            needsCapture(version) &&
            !this.#waitsForQuery(version) &&
            // Of a start, these are for `captureAway`.
            !(this.#startIsOver && this.#awaited(version).length > 0),
      );
      for (const version of waiting) {
         const name = nameOf(version);
         // The start may have stopped waiting for one that still runs.
         await this.#entries.get(keyOf(name))?.running;
         if (this.#stopped.signal.aborted) return;
         const now = this.get(name);
         if (now && needsCapture(now)) await this.tryNow(name);
      }
      const tried = [...this.#tried, ...waiting.map(nameOf)];
      if (tried.length === 0) return;
      await trackBackgroundWork(() => this.#deleteUnused(tried));
   }

   /**
    * Tries each version again whose database did not answer, by itself: with the waits,
    * and for as long, as a package's first load is tried again (transient_retry.ts).
    * Those on a connection that gave no answer in time come last: they hold up no
    * other. Another of them is first in each round, so that one whose own read is slow
    * does not keep the others from the connection each time. Call it after
    * {@link captureWaiting}.
    */
   async captureAway(timeoutMs: number): Promise<void> {
      const { signal } = this.#stopped;
      const { now, windowMs } = transientRetryPolicy();
      const end = now() + windowMs;
      for (let attempt = 1; ; attempt++) {
         const wait = transientRetryDelayMs(attempt);
         const away = this.all().filter(
            (version) => !isUnversioned(version.row) && this.#isAway(version),
         );
         if (away.length === 0 || now() + wait > end) return;
         for (const version of away) {
            const entry = this.#entries.get(keyOf(nameOf(version)));
            entry?.tries.nextIn(wait, new Date());
         }
         await sleep(wait, undefined, { signal, ref: false }).catch(() => {});
         this.#opened.askAgain();
         const isLate = (version: HeldVersion) =>
            this.#awaited(version).some((name) =>
               this.#opened.isLate(version.environmentName, name),
            );
         const late = away.filter(isLate);
         const first = late.length > 0 ? (attempt - 1) % late.length : 0;
         for (const version of [
            ...away.filter((each) => !isLate(each)),
            ...late.slice(first),
            ...late.slice(0, first),
         ]) {
            if (signal.aborted) return;
            await this.#tryWithin(nameOf(version), timeoutMs);
         }
      }
   }

   /**
    * Whether what the version lacks is asked for with its first query alone, since a
    * capture before this start could not read it: not where it named a connection that
    * was not configured, and is now.
    */
   #waitsForQuery(version: HeldVersion): boolean {
      if (version.state !== "loaded" || !version.isFromPart) return false;
      const names = this.#configured(version);
      const { files } = version.record.current.compiled!.version;
      return !files.some(
         (file) =>
            file.state === "refused" &&
            file.inputs.some(
               (input) =>
                  input.kind === "connection" && names.has(input.connection),
            ),
      );
   }

   /** Whether an earlier capture found a connection away that is configured now. */
   #wasAway(version: HeldVersion): boolean {
      return (
         version.state === "loaded" &&
         version.isFromPart === true &&
         this.#isAway(version)
      );
   }

   /** Whether it lacks what a database did not answer for. */
   #isAway(version: HeldVersion): boolean {
      return (
         version.state === "no_contract" || this.#awaited(version).length > 0
      );
   }

   /** The connections that did not answer for it. */
   #awaited(version: HeldVersion): readonly string[] {
      const awaited = awaitedOf(version, () => this.#configured(version));
      return awaited?.connections ?? [];
   }

   /** The names of the connections of its environment. */
   #configured({ environmentName }: HeldVersion): Set<string | undefined> {
      const environment = this.given.environment(environmentName);
      return new Set(environment?.connections().map(({ name }) => name));
   }

   /** Not while a version that is none of `tried` lacks its file, as at a start. */
   async #deleteUnused(tried: readonly VersionName[]): Promise<void> {
      const running = () => [
         ...this.#preparing,
         ...[...this.#entries.values()].flatMap((entry) => entry.running ?? []),
      ];
      let inStore: InStore | undefined;
      do {
         while (running().length > 0) await Promise.all(running());
         // After the wait: a version may have been published meanwhile.
         inStore = await this.given.inStore().catch((error: unknown) => {
            logger.error("Could not list the versions in the store", { error });
            return undefined;
         });
      } while (running().length > 0);
      const versions = this.all();
      const wereTried = new Set(tried.map(keyOf));
      const isKnown = versions.every(
         (each) =>
            each.state === "loaded" || wereTried.has(keyOf(nameOf(each))),
      );
      if (!inStore || !isKnown || this.#stopped.signal.aborted) return;
      this.#deleting = deleteUnused(this.given.directory, {
         // What an earlier try made of one that is not whole is found by its content.
         mayBeUsed: usableFiles(inStore, versions.map(savedFileOf)),
         loaded: versions,
         saves: new Set([
            ...inStore.saves,
            ...versions.flatMap((version) =>
               version.state === "loaded" ? version.saves : [],
            ),
         ]),
      });
      await this.#deleting;
   }

   /**
    * A query asks for the version: a try begins when it may help and the last is
    * long enough ago. The query does not wait for it.
    */
   triedByQuery(name: VersionName, now = new Date()): void {
      const entry = this.#entries.get(keyOf(name));
      if (!entry || entry.running || !mayPass(entry.version)) return;
      if (entry.tries.beginForQuery(now)) void this.#try(name, entry);
   }

   /**
    * Tries now, whatever the last try found, unless the version lacks nothing.
    * Waits for the try, or for the one that runs, and answers what is held then.
    */
   async tryNow(
      name: VersionName,
      within?: Within,
   ): Promise<HeldVersion | undefined> {
      const entry = this.#entries.get(keyOf(name));
      // No try runs meanwhile: this one is after it.
      while (entry?.running && entry.running === entry.binding) {
         await entry.binding;
      }
      const canTry = entry && !entry.running;
      if (canTry && entry.version.state !== "loaded") {
         entry.tries.begin(new Date());
         void this.#try(name, entry, within);
      } else if (canTry) {
         const before = entry.version;
         if (needsCapture(before)) {
            entry.tries.begin(new Date());
            await this.#try(name, entry, within);
         }
         // A capture that gives nothing new binds nothing, and a start has just bound it.
         if (
            !within &&
            entry.version === before &&
            !entry.running &&
            isToBindAgain(entry)
         ) {
            entry.wait = lacksManifest(before) ? this.#soon : 1;
            void this.#bindAgain([entry]);
         }
      }
      await entry?.running;
      return this.get(name);
   }

   /**
    * Binds again each version whose last bind could not read all it needs, every
    * `intervalMs`, until the function that it answers is called. While its tries read
    * nothing more, a version waits twice as long each time, up to 60 intervals. One
    * whose manifest could not be read, or whose bind over an edited connection
    * failed, is bound again after `soonMs`, then after twice
    * as long each time, up to one interval.
    *
    * It also loads again each version whose lost saves could not be made under their new
    * key: after `soonMs`, then after twice as long each time, up to 60 intervals.
    */
   bindEvery(intervalMs: number, soonMs = intervalMs): () => void {
      const step = soonMs / intervalMs;
      this.#soon = step;
      for (const entry of this.#entries.values()) {
         if (lacksManifest(entry.version)) entry.waitsFor = entry.wait = step;
      }
      let running = false;
      const timer = setInterval(() => {
         for (const entry of this.#entries.values()) {
            if (entry.running || !this.#isToLoadAgain(entry)) continue;
            const again = (entry.again ??= { wait: step, waitsFor: step });
            if (again.isRunning || (again.waitsFor -= step) >= step / 2) {
               continue;
            }
            void trackBackgroundWork(() => this.#loadAgain(entry));
         }
         if (running) return;
         const due = [...this.#entries.values()].filter(
            (entry) =>
               !entry.running &&
               isToBindAgain(entry) &&
               (entry.waitsFor -= step) < step / 2,
         );
         if (due.length === 0) return;
         running = true;
         void this.#bindAgain(due).finally(() => (running = false));
      }, soonMs);
      timer.unref();
      return () => clearInterval(timer);
   }

   /**
    * Binds the records of `entries` again, with the limits of a start, and answers why
    * each was not bound. Never rejects. With `from`, what the last bind read counts for
    * nothing.
    */
   #bindAgain(
      entries: readonly Entry[],
      from?: { tables?: BindFrom; unless?: BindFrom },
   ): Promise<(Error | undefined)[]> {
      return trackBackgroundWork(() => this.#bindUncounted(entries, from));
   }

   async #bindUncounted(
      entries: readonly Entry[],
      from: { tables?: BindFrom; unless?: BindFrom } | undefined,
   ): Promise<(Error | undefined)[]> {
      let errors: (Error | undefined)[] = entries.map(() => undefined);
      const ends = entries.map((entry) => {
         const { promise, resolve } = Promise.withResolvers<void>();
         entry.running = promise;
         entry.binding = promise;
         // Where it is not tried at all, its row unread say.
         entry.waitsFor = 1;
         // It is asked for: how long the tries before it waited says nothing.
         if (from) entry.wait = 1;
         return () => {
            if (entry.running === promise) entry.running = undefined;
            resolve();
         };
      });
      const lands = entries.map(({ version }) =>
         version.state === "loaded" ? version.record.beginBind() : undefined,
      );
      try {
         const rows = new Map<string, Promise<readonly Version[] | "unread">>();
         const found = await Promise.all(
            entries.map(async ({ version }) => {
               const { environmentName, packageName, versionId } =
                  nameOf(version);
               const environment = this.given.environment(environmentName);
               if (!environment) return undefined;
               if (!rows.has(environmentName)) {
                  rows.set(
                     environmentName,
                     rowsOf(environment).catch((error: unknown) => {
                        logger.error(
                           "Could not list an environment's versions",
                           {
                              environmentName,
                              error,
                           },
                        );
                        return "unread" as const;
                     }),
                  );
               }
               // It would delete what this bind saves.
               await this.#deleting;
               const listed = await rows.get(environmentName)!;
               if (listed === "unread") return listed;
               const row = listed.find(
                  (each) =>
                     each.packageName === packageName &&
                     each.versionId === versionId,
               );
               return row && { environment, row };
            }),
         );
         const present = found.filter((each) => typeof each === "object");
         const away = new Away();
         const manifests = from?.tables
            ? present.map(() => from.tables)
            : await readManifests(present);
         await runBounded(
            entries.map((entry, i) => async () => {
               const at = found[i];
               if (typeof at === "object") {
                  const manifest = manifests[present.indexOf(at)];
                  errors[i] = await this.#bindOne(entry, {
                     ...at,
                     manifest,
                     away,
                     land: lands[i],
                     unless: from?.unless,
                     lacked: from ? undefined : lacksOf(entry),
                     write: this.#writerFor(
                        at,
                        fileOf(entry.version),
                        from !== undefined,
                     ),
                  });
               } else if (at === "unread") {
                  errors[i] = new Error("Its row could not be read.");
                  entry.waitsFor = entry.wait = Math.min(entry.wait * 2, 1);
               } else if (this.#holds(entry)) {
                  this.release(nameOf(entry.version));
               }
               ends[i]!();
            }),
            BINDS_AT_ONCE,
         );
      } catch (error) {
         logger.error("Could not bind versions again", { error });
         errors = entries.map(() => asError(error));
      } finally {
         for (const end of ends) end();
      }
      return errors;
   }

   /** Why it was not bound. Never rejects. */
   async #bindOne(
      entry: Entry,
      at: Parameters<BindAtStart>[0],
   ): Promise<Error | undefined> {
      const { version } = entry;
      if (version.state !== "loaded") return undefined;
      const { lacked } = at;
      let failed: Error | undefined;
      try {
         const done = await this.given.bind(at, version.record);
         entry.stale = undefined;
         if (!done) return undefined;
         const { lacks, saves, tables } = done;
         // Its models are the ones that were loaded then.
         entry.version = { ...version, row: at.row, saves, tables, lacks };
         if (lacks?.manifest) {
            entry.wait = lacked?.manifest
               ? Math.min(entry.wait * 2, 1)
               : this.#soon;
         } else {
            entry.wait =
               lacks && !lacked?.manifest && lacks.read <= (lacked?.read ?? 0)
                  ? Math.min(entry.wait * 2, LONGEST_WAIT)
                  : 1;
         }
      } catch (error) {
         logger.error("Could not bind a version again", {
            ...nameOf(version),
            error,
         });
         failed = asError(error);
         if (entry.stale) entry.stale = failedAgain(entry, failed);
         entry.wait = Math.max(entry.wait, Math.min(entry.wait * 2, 1));
      }
      entry.waitsFor = entry.wait;
      return failed;
   }

   #holds(entry: Entry): boolean {
      return this.#entries.get(keyOf(nameOf(entry.version))) === entry;
   }

   /** Never rejects. */
   #try(name: VersionName, entry: Entry, within?: Within): Promise<void> {
      return trackBackgroundWork(() => this.#tryUncounted(name, entry, within));
   }

   #tryUncounted(
      name: VersionName,
      entry: Entry,
      within: Within | undefined,
   ): Promise<void> {
      // Held with the version that it is of, and not when that one is dropped.
      let holdContract = () => {};
      const hold: HeldChecks["hold"] = (...of) => {
         holdContract = () => this.given.checks().hold(...of);
      };
      const cancel = new AbortController();
      entry.cancel = cancel;
      const signal = AbortSignal.any([
         cancel.signal,
         this.#stopped.signal,
         ...(within ? [within.limit] : []),
      ]);
      const before =
         entry.version.state === "loaded" ? entry.version.record : undefined;
      const running: Promise<void> = this.#deleting
         .then(async () => {
            const at = await this.#inStore(name);
            if (!at) return undefined;
            return this.#loaded(at.environment, at.row, {
               hold,
               // What answers is kept where a database has no room to be read now.
               bind: (toBind, record) =>
                  this.given.bind({ ...toBind, before }, record),
               signal,
               opened: within?.opened,
               before: entry.version,
               tries: entry.tries,
               rowNow: async () => (await this.#inStore(name))?.row,
            });
         })
         .then((found) => {
            // A publish or a delete meanwhile knows better.
            if (
               this.#entries.get(keyOf(name)) !== entry ||
               found === "as it is"
            ) {
               return;
            }
            if (!found) {
               this.release(name);
               return;
            }
            // What answers goes on answering, whatever a try could not reach.
            const { isRefused } = failureOf(found);
            if (
               found.state !== "loaded" &&
               entry.version.state === "loaded" &&
               !isRefused
            ) {
               logger.warn(
                  "A version was not loaded again; what it had stays",
                  {
                     ...name,
                     state: found.state,
                     ...("reason" in found && { reason: found.reason }),
                  },
               );
               return;
            }
            holdContract();
            noteMoves(entry.version, found);
            entry.version = { ...found, loadedAt: new Date() };
            this.#warnOfNames(found);
         })
         .catch((error: unknown) => {
            if (signal.aborted) return;
            logger.error("Could not try again to load a version", {
               ...name,
               error,
            });
         })
         .finally(() => {
            if (this.#isAway(entry.version)) entry.tries.foundAway();
            entry.running = undefined;
            entry.cancel = undefined;
            if (this.#holds(entry)) this.#compileOutdated([keyOf(name)]);
         });
      entry.running = running;
      // After it: a request that has the version's lock may be waiting for it.
      return running.then(() =>
         this.#holds(entry) && !signal.aborted
            ? this.#serve(entry.version)
            : undefined,
      );
   }

   /**
    * The version that `row` says, captured first when its contract is not whole.
    * Undefined: it has another content by now. `as it is`: no more than `before`.
    */
   async #loaded(
      environment: StartingEnvironment,
      row: Version,
      {
         signal,
         before,
         tries,
         rowNow,
         opened,
         ...given
      }: {
         hold: HeldChecks["hold"];
         bind?: BindAtStart;
         isWaitedFor?: boolean;
         signal: AbortSignal;
         opened?: OpenedOnce;
         before?: VersionState;
         tries?: CaptureTries;
         rowNow(): Promise<Version | undefined>;
      },
   ): Promise<StartedVersion | "as it is" | undefined> {
      const { environmentName } = environment;
      const { directory, pool } = this.given;
      const { checks } = this.given.checks();
      const notCompiledAt = checks?.editsOf(row.environmentId);
      const found = await versionAtStart(environment, directory, row);
      let part: StartedVersion | undefined;
      if ("state" in found) {
         if (found.state !== "no_contract") {
            return { environmentName, row, ...found };
         }
      } else if (found.key !== undefined || !before || !needsCapture(before)) {
         const loaded = await this.#load(found, { ...given, signal });
         const isRefused =
            loaded.state === "lacks_input" ||
            (loaded.state === "failed" && loaded.isRefused);
         if (found.moved?.isWhole && isRefused) {
            logger.warn("A version cannot follow its connection", {
               ...nameOf({ environmentName, row }),
               ...(loaded.state === "lacks_input"
                  ? { missing: loaded.missing }
                  : { reason: loaded.reason }),
            });
            // As it was published, so that what reads no such name answers.
            const asStored = await versionAtStart(environment, directory, row, {
               follows: false,
            });
            if ("state" in asStored) return loaded;
            return this.#load(asStored, {
               ...given,
               signal,
               hold: (version, contract, more) =>
                  given.hold(version, contract, { ...more, notCompiledAt }),
            });
         }
         if (!needsCapture(loaded)) return loaded;
         if (loaded.state === "loaded") part = loaded;
      }

      let captured: Awaited<ReturnType<typeof captureKept>>;
      try {
         captured = await captureKept(environment, row, {
            directory,
            pool,
            checks: this.given.checks(),
            signal,
            opened,
         });
      } catch (error) {
         const notMade = error instanceof NotMadeError ? error : undefined;
         const { isRefused, extracts } = notMade ?? {};
         // What answers goes on answering, unless no load may serve it.
         if ((before?.state === "loaded" && !isRefused) || signal.aborted) {
            throw error;
         }
         if (part && !isRefused) return part;
         if (error instanceof ContractUnreadError) {
            return { environmentName, row, ...error.unread };
         }
         logger.error("Could not capture a version", {
            ...nameOf({ environmentName, row }),
            error,
         });
         return {
            environmentName,
            row,
            state: "failed",
            reason: notMade?.reason ?? NOT_CAPTURED,
            ...(isRefused ? { isRefused } : { triesAgain: true }),
            ...(extracts && { extracts }),
         };
      }
      const { version, isWhole, missing, laterFormat } = captured;
      tries?.ended(missing);
      if (!isWhole && before && !answersMore(captured, before)) {
         return "as it is";
      }
      if (!isWhole && part && !answersMore(captured, part)) return part;
      // Its host may have named another manifest meanwhile.
      const now = await rowNow();
      if (now?.contentHash !== row.contentHash) return undefined;
      const loaded = await this.#load(
         { ...version, row: now },
         { ...given, signal },
      );
      if (loaded.state !== "loaded") return loaded;
      return {
         ...loaded,
         isCompiled: true,
         ...(!isWhole && {
            missing,
            uncaptured: true,
            over: version,
            laterFormat,
         }),
      };
   }

   async #inStore({ environmentName, packageName, versionId }: VersionName) {
      const environment = this.given.environment(environmentName);
      const row = (environment && (await rowsOf(environment)))?.find(
         (each) =>
            each.packageName === packageName && each.versionId === versionId,
      );
      return environment && row && { environment, row };
   }

   async #load(
      version: VersionAtStart,
      {
         hold,
         bind = this.given.bind,
         ...how
      }: { hold: HeldChecks["hold"]; bind?: BindAtStart } & Pick<
         Parameters<typeof loadVersions>[1],
         "isWaitedFor" | "signal"
      >,
   ): Promise<StartedVersion> {
      const { environmentName, row } = version;
      const { directory, maker } = this.given;
      const loading = loadVersions([version], {
         directory,
         maker,
         bind,
         hold,
         ...how,
         workers: 1,
         // It does not know what the other versions use, so it deletes nothing.
         listed: undefined,
      });
      // A caller that is cancelled waits for no database. What goes on changes nothing
      // that answers: such a caller binds and holds the version itself, later.
      const { states } = await (how.isWaitedFor
         ? unlessAborted(loading, how.signal)
         : loading);
      return { environmentName, row, ...states[0]! };
   }
}

const curationUnread = (files: readonly string[]) =>
   `Its ${files.join(" and ")} reads something that could not be read now, so nothing says what callers may see, and the package answers nothing. It is tried again when the package is queried.`;

/** The files that say what callers may see and wait for a capture. */
function lackedCuration(version: VersionState): string[] {
   if (version.state !== "loaded" || !version.uncaptured) return [];
   const { listing, files } = version.record.current.compiled!.version;
   const { curation } = listing as VersionListing;
   return files.flatMap(({ path, state }) =>
      state === "refused" && curation.includes(path) ? path : [],
   );
}

/** One that its host named counts also while it lacks a table: all servers have it. */
const standingOf = ({
   isNamed,
   uncaptured,
}: Extract<VersionState, { state: "loaded" }>): JudgedBy["contract"] =>
   isNamed ? "named" : uncaptured ? "none" : "captured";

/** Logs each name that the version reads at another table than before. */
function noteMoves(
   before: VersionState | undefined,
   now: StartedVersion,
): void {
   if (now.state !== "loaded" || isUnversioned(now.row)) return;
   const placesOf = (version: VersionState) =>
      (version.state === "loaded" &&
         version.record.current.compiled?.version.readAt) ||
      [];
   const were = new Map(
      placesOf(before ?? { state: "no_contract" }).map(
         ({ connection, asked, held }) => [inputKey(connection, asked), held],
      ),
   );
   const inputs =
      before?.state === "loaded"
         ? placesOf(now).flatMap(({ connection, asked, held: to }) => {
              const from = were.get(inputKey(connection, asked));
              return from === undefined || from === to
                 ? []
                 : [{ connection, asked, from, to }];
           })
         : (now.moved?.names ?? []);
   if (inputs.length === 0) return;
   logger.info("A version follows its connection to other tables", {
      ...nameOf(now),
      inputs,
   });
}

/** The next turn of one that is loaded again and was to wait `wait` rounds. */
const longer = (wait: number): Entry["again"] => {
   const next = Math.min(wait * 2, LONGEST_WAIT);
   return { wait: next, waitsFor: next };
};

const NOT_CAPTURED =
   "What its models read could not be read now. The server's log says why.";

/** Whether its database did not say, for now, what an input is. */
const didNotAnswer = ({
   reason,
   detail,
}: Pick<MissingInput, "reason" | "detail">): boolean =>
   reason === "not_finished" || (detail !== undefined && isForNow(detail));

/** Undefined also where what it lacks is gone or refused: no later try reads that. */
function awaitedOf(
   version: VersionState,
   configured: () => ReadonlySet<string | undefined>,
): Held["awaitsCapture"] {
   if (version.state === "no_contract")
      return { serves: false, connections: [], unconfigured: [] };
   if (version.state !== "loaded" || !version.uncaptured) return undefined;
   const { files } = version.record.current.compiled!.version;
   const lacking = new Set([
      ...version.missing
         .filter(didNotAnswer)
         .map(({ connectionName }) => connectionName),
      // One that did not open: its files did not get as far as asking for a table.
      ...connectionsLacked(files),
   ]);
   if (lacking.size === 0) return undefined;
   const names = configured();
   const sorted = [...lacking].sort();
   return {
      serves: files.some(({ state }) => state === "saved"),
      connections: sorted.filter((name) => names.has(name)),
      unconfigured: sorted.filter((name) => !names.has(name)),
   };
}

/** Whether a capture is what gets the version further. */
const needsCapture = (version: VersionState): boolean =>
   version.state === "no_contract" ||
   version.state === "lacks_input" ||
   (version.state === "loaded" && version.uncaptured === true);

/**
 * Whether a version, captured in part, answers all that it did `before`, and more:
 * another file, or something stored over a table whose types it lacked.
 */
function answersMore(
   {
      saved,
      missing,
   }: { saved: readonly string[]; missing: readonly MissingInput[] },
   before: VersionState,
): boolean {
   if (before.state !== "loaded") return true;
   const files = before.record.current.compiled!.version.files;
   const answered = files.filter(({ state }) => state === "saved");
   const now = new Set(saved);
   if (answered.some(({ path }) => !now.has(path))) return false;
   if (now.size > answered.length) return true;
   return (
      missing.length < before.missing.length &&
      newlyMissing(missing, before.missing).length === 0
   );
}

/** What the release could not read of the contract of a version that answers. */
const unreadIn = ({
   laterFormat,
   unread,
}: Extract<VersionState, { state: "loaded" }>): UnreadContract | undefined =>
   laterFormat ??
   (unread.length > 0
      ? { why: skippedInputsForCallers(unread), inputs: unread.length }
      : undefined);

/** Whether another try may find it otherwise with nothing done to the version. */
const mayPass = (version: VersionState): boolean =>
   needsCapture(version) ||
   version.state === "contract_unread" ||
   (version.state === "failed" && version.triesAgain === true);

const lacksOf = ({ version }: Entry) =>
   version.state === "loaded" ? version.lacks : undefined;

const lacksManifest = (version: StartedVersion): boolean =>
   version.state === "loaded" && version.lacks?.manifest === true;

const isToBindAgain = (entry: Entry): boolean =>
   lacksOf(entry) !== undefined || entry.stale !== undefined;

const failedAgain = ({ stale }: Entry, error: Error): Held["stale"] => ({
   error,
   at: new Date(),
   attempts: (stale?.attempts ?? 0) + 1,
});

function unbind(version: StartedVersion): void {
   if (version.state === "loaded") version.record.unbind();
}

function unbindOver(
   connections: ReadonlySet<string>,
   entries: readonly Entry[],
): void {
   for (const { version } of entries) {
      if (version.state !== "loaded") continue;
      const { record } = version;
      const { storedTables } = record.current.compiled!.version;
      const isOver =
         storedTables &&
         !("failed" in storedTables) &&
         storedTables.connections.some((name) => connections.has(name));
      if (isOver) record.unbind();
      else record.forgetFacts();
   }
}

/** It answers nothing until a try loads it from its row. */
const unbound = ({
   environmentName,
   row,
}: Pick<StartedVersion, "environmentName" | "row">): StartedVersion => ({
   environmentName,
   row,
   state: "failed",
   reason: UNBOUND,
   triesAgain: true,
});

const isUnversioned = ({ versionId }: Pick<Version, "versionId">): boolean =>
   versionId === UNVERSIONED;

const rowsOf = async (environment: StartingEnvironment): Promise<Version[]> => [
   ...(await environment.versions()),
   ...environment.unversioned(),
];

const failureOf = (
   version: VersionState,
): Partial<Extract<VersionState, { state: "failed" }>> =>
   version.state === "failed" ? version : {};

const asError = (error: unknown): Error =>
   error instanceof Error ? error : new Error(String(error));

const nameOf = ({
   environmentName,
   row: { packageName, versionId },
}: {
   environmentName: string;
   row: Version;
}): VersionName => ({ environmentName, packageName, versionId });

const keyOf = ({ environmentName, packageName, versionId }: VersionName) =>
   JSON.stringify([environmentName, packageName, versionId]);
