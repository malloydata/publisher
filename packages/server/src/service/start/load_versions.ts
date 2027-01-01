// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Loads versions from what the store holds of them: makes the files that are not on
 * disk, reads each into a record and binds it to its stored tables. A start loads
 * all of them so, and a later try the one that could not be loaded.
 */

import { operatorLlmConfigured } from "../../config";
import { VersionLoadRefusedError } from "../../errors";
import { logger } from "../../logger";
import { callerVisibleText } from "../../package_relative_text";
import type { Version } from "../../storage/DatabaseInterface";
import {
   makeKeptVersions,
   type NotKept,
   type NotMadeError,
} from "../compile/saves/kept_versions";
import { copyReportsIn, reportKeyOf } from "../compile/saves/copy_reports";
import { SaveStore } from "../compile/saves/save_store";
import type { VersionFile } from "../compile/saves/version_file";
import type { VersionMaker } from "../compile/saves/version_maker";
import type { ContractLacksInputError } from "../compile/saves/version_reads";
import { VersionRecord } from "../compile/saves/version_record";
import { findingLines } from "../core/last_compile";
import type { StartingEnvironment } from "../environment/environment";
import type { VersionListing } from "../package/version_listing";
import { finishFinding, modelRefused } from "../inputs/binding_check";
import type { MissingInput } from "../inputs/capture";
import type { SkippedContractInput, VersionContract } from "../inputs/contract";
import { type MovedName, withoutLeft } from "../inputs/contract_at_settings";
import type {
   CopyReport,
   AskedStrings,
   BindFrom,
   ConnectionNow,
   WrittenModel,
} from "../materialization";
import { runBounded } from "../materialization/domain/bounded_pool";
import type { ObservedColumns } from "../materialization/domain/types";
import { Away } from "./away";
import {
   type ContractUnread,
   inputsUnread,
   logInputsUnread,
   decodedContractOf,
   type VersionAtStart,
} from "./kept_contracts";
import type { HeldChecks } from "./live_checks";

/** What was found or made of a version. */
export type VersionState =
   /**
    * `unread`: the parts of its contract that this release could not read, and none
    * of its files needs. `missing`: the tables whose types it lacks. What is stored
    * over them has no address, and says why, until a capture has read them.
    */
   | {
        state: "loaded";
        record: VersionRecord;
        unread: readonly SkippedContractInput[];
        missing: readonly MissingInput[];
        /**
         * Of a package with no version, by path: what the compiler says of a file that
         * names a connection which is not configured, for its author.
         */
        unconfigured?: ReadonlyMap<string, string>;
        /** See {@link VersionAtStart.isNamed}. */
        isNamed: boolean;
        /** A capture has yet to read all that its files ask for. */
        uncaptured?: true;
        /** With `uncaptured`: what its files were compiled over, which no store has whole. */
        over?: Pick<
           VersionAtStart,
           "contract" | "isNamed" | "skipped" | "refusedBefore"
        >;
        /** Its files are those that an earlier capture could read. No later one was tried. */
        isFromPart?: true;
        /** Its contract is one of a later release: it is captured again at each start. */
        laterFormat?: { why: string };
        /** What it goes by in place of its contract in the store, and the names that differ. */
        moved?: { contract: VersionContract; names: readonly MovedName[] };
        /** Its files were compiled for this: they were not found saved. */
        isCompiled?: true;
        /** The keys of the saves that its bind uses. */
        saves: readonly string[];
        /** What its last bind was from. */
        tables?: BindFrom | null;
        lacks?: BindLacks;
     }
   /** It has no contract, and waits for its first capture. */
   | { state: "no_contract" }
   /** Its contract lacks these, and a capture is to read them. */
   | { state: "lacks_input"; missing: ContractLacksInputError["missing"] }
   /** It has a contract that cannot be read. No capture may replace it. */
   | ContractUnread
   /**
    * `triesAgain`: what it needs is away for now, so no restart is needed.
    * `isRefused`: no load may serve its models.
    * `extracts`: where they are refused, with what a query hears in place of `reason`.
    * `refusal`: what a request hears, when the file that says what the version
    * publishes does not compile.
    */
   | {
        state: "failed";
        reason: string;
        triesAgain?: true;
        isRefused?: true;
        extracts?: NotMadeError["extracts"];
        refusal?: VersionLoadRefusedError;
     };

interface VersionToBind {
   environment: StartingEnvironment;
   row: Version;
   /** What {@link StartingEnvironment.manifestTables} answered. */
   manifest: Awaited<ReturnType<StartingEnvironment["manifestTables"]>>;
   away: Away;
   /**
    * {@link VersionRecord.beginBind}, from before the row and the manifest were
    * read. Absent for a new record, which nothing else binds yet.
    */
   land?: ReturnType<VersionRecord["beginBind"]>;
   /**
    * Saves the models that answer from the tables it binds, those that are not saved
    * yet, and answers whether all are, and their reports, by the models' keys. It
    * does not throw.
    */
   write(
      written: readonly WrittenModel[],
   ): Promise<{ isWhole: boolean; reports: Map<string, CopyReport> }>;
   /** At a later bind: what the last one answered. */
   lacked?: BindLacks;
   /** The record that answers now, where the one that is bound is to take its place. */
   before?: VersionRecord;
   /** Binds nothing, and answers undefined, when it would be from these again. */
   unless?: BindFrom | null;
   /** Nothing is held of it, so what it refuses is not counted. */
   isDryRun?: boolean;
}

/** That a bind could not read all it needs, and what a later one needs not read again. */
interface BindLacks {
   /** Whether its manifest could not be read. */
   manifest: boolean;
   connections: ReadonlyMap<string, ConnectionNow>;
   /** What it bound. What was read counts for a bind of the same alone. */
   tables: BindFrom | null;
   /** When the first of what was read was asked for. */
   since: number;
   /** Of each table that was read, by where it is. */
   columns: ReadonlyMap<string, ObservedColumns>;
   strings: AskedStrings;
   /** Whether the models that answer from the tables are saved. Live answers for one that is not. */
   models: boolean;
   /** How many tables and answers were read. */
   read: number;
}

/**
 * Binds `record` to the version's stored tables, and answers the keys of the saves
 * that the bind uses. It does not throw for a table that it cannot bind: it answers
 * `lacks`. Undefined: a bind of the record that began later has ended, and stays.
 */
export type BindAtStart = (
   version: VersionToBind,
   record: VersionRecord,
) => Promise<
   | { saves: readonly string[]; tables?: BindFrom | null; lacks?: BindLacks }
   | undefined
>;

/** So that one warehouse that is slow to answer does not hold up all. */
export const BINDS_AT_ONCE = 8;

const MANIFESTS_AT_ONCE = 32;
/** For all of them, and none of it is spent on a warehouse. */
const MANIFESTS_TIMEOUT_MS = 30_000;

/** What the manifests of `versions` name, in their order. */
export function readManifests(
   versions: readonly Pick<VersionToBind, "environment" | "row">[],
   ends?: AbortSignal,
): Promise<VersionToBind["manifest"][]> {
   const timeout = AbortSignal.timeout(MANIFESTS_TIMEOUT_MS);
   const signal = ends ? AbortSignal.any([ends, timeout]) : timeout;
   return runBounded(
      versions.map(
         ({ environment, row }) =>
            () =>
               environment
                  .manifestTables(row, signal)
                  .catch((error: unknown) => {
                     // As one that cannot be read, so that no other version waits.
                     const { packageName, versionId } = row;
                     logger.error("Could not look for a version's manifest", {
                        environmentName: environment.environmentName,
                        packageName,
                        versionId,
                        error,
                     });
                     return "away" as const;
                  }),
      ),
      MANIFESTS_AT_ONCE,
   );
}

/** {@link VersionToBind.write} of `version`. */
export function writerOf(
   {
      environmentName,
      packageName,
      versionId,
      toMake,
   }: Pick<
      VersionAtStart,
      "environmentName" | "packageName" | "versionId" | "toMake"
   >,
   {
      directory,
      maker,
      isWaitedFor = false,
      signal,
   }: {
      directory: string;
      maker: Pick<VersionMaker, "write">;
      isWaitedFor?: boolean;
      signal?: AbortSignal;
   },
): VersionToBind["write"] {
   const make = async (written: readonly WrittenModel[]) => {
      let unsaved: {
         models?: { key: string; modelPath: string; reason: string }[];
         error?: unknown;
      };
      let keyMoved = false;
      try {
         const models = await maker.write(
            { packageName, directory, background: !isWaitedFor, signal },
            written,
            async () => {
               const { job, read } = await toMake();
               return { ...job, read };
            },
         );
         if (models.length === 0) return true;
         unsaved = {
            models: models.map(({ key, modelPath, reason }) => ({
               key,
               modelPath,
               reason,
            })),
         };
         keyMoved = models.some((model) => model.keyMoved);
      } catch (error) {
         unsaved = { error };
      }
      // A key that moved is made the same by every later try: the folder, the
      // contract and the release are what they were. Say so, and not "until a
      // later bind", which is true of a job that failed for another reason.
      logger.warn(
         keyMoved
            ? "Models over a version's stored tables could not be saved: the key of a model file is not the key its save was made under. Its sources answer live there, and a later bind of the same tables does not save them either"
            : "Models over a version's stored tables could not be saved, so its sources answer live there until a later bind",
         { environmentName, packageName, versionId, ...unsaved },
      );
      return false;
   };
   return async (written) => {
      const isMade = await make(written);
      const reports = await copyReportsIn(new SaveStore(directory), written);
      const isRead = (one: WrittenModel) =>
         !reportKeyOf(one) || reports.has(one.key);
      return { isWhole: isMade && written.every(isRead), reports };
   };
}

export async function loadVersions(
   versions: readonly VersionAtStart[],
   {
      directory,
      maker,
      workers,
      bind,
      hold,
      isWaitedFor,
      signal,
      ...found
   }: {
      /** The folder of the saves. */
      directory: string;
      maker: Pick<VersionMaker, "make" | "write">;
      workers: number;
      /** Required, so that no load leaves stored tables unbound unseen. */
      bind: BindAtStart;
      /** Called for each that is loaded, one captured in part too: no other answers. */
      hold: HeldChecks["hold"];
      /** A caller waits for what the binds save. */
      isWaitedFor?: boolean;
      /** Ends what the binds save. */
      signal?: AbortSignal;
   } & Pick<Parameters<typeof makeKeptVersions>[1], "listed" | "settled">,
): Promise<{
   /** In the order of `versions`. */
   states: VersionState[];
   diskFull: boolean;
   /** The keys of the saves that the binds use. */
   saves: ReadonlySet<string>;
}> {
   const { outcomes, diskFull } = await makeKeptVersions(versions, {
      directory,
      maker,
      workers,
      ...found,
   });
   const bound = new Set<string>();
   const finish = async (
      version: VersionAtStart,
      manifest: VersionToBind["manifest"],
   ): Promise<VersionState> => {
      const { environment, environmentName, row, skipped } = version;
      const { packageName, versionId } = row;
      const failed = (what: string, reason: string, error: unknown) => {
         const which = { environmentName, packageName, versionId };
         logger.error(what, { ...which, error });
         return { state: "failed" as const, reason, triesAgain: true as const };
      };
      const outcome = outcomes.get(version)!;
      if (outcome.key === undefined) {
         const decoded = decodedContractOf(version);
         return "state" in decoded ? decoded : notMade(version, outcome);
      }
      const { key, file, made } = outcome;
      const { part } = version;
      let missing = part?.missing ?? [];
      let lacks: BindLacks | undefined;
      let saves: readonly string[] = [];
      let tables: BindFrom | null | undefined;
      const decoded = decodedContractOf(version);
      if ("state" in decoded) return decoded;
      const { moved } = version;
      // The query of an extract may read one that no file reads.
      const contract =
         moved && !file.extracts && !file.hasExtracts
            ? withoutLeft(decoded, moved.left, file.readAt)
            : decoded;
      const record = new VersionRecord();
      try {
         if (made) missing = await version.keep(made);
         // Every path to a held version comes by here.
         const { needsLlm, ...listing } = file.listing as VersionListing;
         const refusals = [
            ...(needsLlm && !operatorLlmConfigured() ? [needsLlm] : []),
            ...listing.refusals,
         ];
         if (refusals.length > 0) {
            const reason = callerVisibleText(
               refusals.join("\n"),
               environment.folderPath(row),
            );
            logger.error("A version's models may not be served", {
               environmentName,
               packageName,
               versionId,
               detail: reason,
            });
            return { state: "failed", reason, isRefused: true };
         }
         const refusal = curationRefused(version, file);
         if (refusal) {
            const reason = findingLines(refusal.findings);
            logger.error("What a version publishes does not compile", {
               environmentName,
               packageName,
               versionId,
               detail: refusal.message,
            });
            return { state: "failed", reason, isRefused: true, refusal };
         }
         record.compile({ key, version: file });
      } catch (error) {
         return failed("A version's file could not be used", UNREADABLE, error);
      }
      try {
         const { compiled } = record.current;
         const write = writerOf(
            { ...version, toMake: () => version.toMake(compiled) },
            { directory, maker, isWaitedFor, signal },
         );
         const done = await bind(
            { environment, row, manifest, away, write },
            record,
         );
         saves = done?.saves ?? [];
         for (const save of saves) bound.add(save);
         lacks = done?.lacks;
         tables = done?.tables;
      } catch (error) {
         return failed(
            "A version's stored tables were not bound",
            UNBOUND,
            error,
         );
      }
      hold(row, contract, {
         refusedBefore: version.refusedBefore,
         compiledFor: record.current.compiled!.version,
         ...(moved && { stored: moved.stored }),
      });
      if (skipped.length > 0) {
         logInputsUnread({ environmentName, packageName, versionId }, skipped);
      }
      return {
         state: "loaded",
         record,
         unread: skipped,
         isNamed: version.isNamed,
         missing,
         saves,
         tables,
         ...(moved && { moved: { contract, names: moved.moved } }),
         ...(made && { isCompiled: true }),
         ...((part || missing.length > 0) && { uncaptured: true }),
         ...(part && { over: version, isFromPart: true }),
         ...(lacks && { lacks }),
      };
   };
   const manifests = await readManifests(versions, signal);
   const away = new Away();
   const states = await runBounded(
      versions.map((version, i) => () => finish(version, manifests[i])),
      BINDS_AT_ONCE,
   );
   return { states, diskFull, saves: bound };
}

/** With no such file, nothing says which of its sources callers may see. */
function curationRefused(
   { environment, environmentName, row }: VersionAtStart,
   { files, listing }: VersionFile,
): VersionLoadRefusedError | undefined {
   const curation = new Set((listing as VersionListing).curation);
   const where = {
      environment: environmentName,
      package: row.packageName,
      versionId: row.versionId,
   };
   const folder = environment.folderPath(row);
   const findings = files.flatMap((file) =>
      file.state === "failed" && curation.has(file.path)
         ? finishFinding(
              modelRefused(
                 file.path,
                 callerVisibleText(file.failed.message, folder),
                 { code: "load-curation-refused" },
              ),
              where,
              new Date(),
           )
         : [],
   );
   return findings.length > 0
      ? new VersionLoadRefusedError(findings)
      : undefined;
}

function notMade(version: VersionAtStart, outcome: NotKept): VersionState {
   if (!("lacks" in outcome)) {
      const { reason, triesAgain, isRefused, extracts } = outcome;
      return {
         state: "failed",
         reason,
         ...(triesAgain && { triesAgain }),
         ...(isRefused && { isRefused }),
         ...(extracts && { extracts }),
      };
   }
   // What it lacks may be what could not be read.
   return version.skipped.length > 0
      ? inputsUnread(version, version.skipped)
      : { state: "lacks_input", missing: outcome.lacks };
}

export const UNBOUND =
   "Its stored tables could not be bound. The server's log says why.";
const UNREADABLE =
   "Its compiled models could not be read. The server's log says why.";
