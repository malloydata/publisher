// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reads what a version's files ask for, compiles them, and writes its saves and its
 * version file. The store is not written: whoever captures keeps the contract.
 */

import type { Connection, MalloyConfig } from "@malloydata/malloy";
import { ModelCompilationError } from "../../errors";
import { logger } from "../../logger";
import type { Version } from "../../storage/DatabaseInterface";
import { NotMadeError } from "../compile/saves/kept_versions";
import {
   captureVersion,
   type VersionCapture,
   type RefusedCapture,
} from "../compile/saves/version_capture";
import { type VersionFile, VersionFiles } from "../compile/saves/version_file";
import { listingJob } from "../compile/saves/version_to_list";
import { writeVersionFile } from "../compile/saves/whole_saves";
import type { StartingEnvironment } from "../environment/environment";
import { describeOutputTypes } from "../extracts/describe_extract";
import { extractBinderOf } from "../extracts/extract_binding";
import { Capture } from "../inputs/capture";
import type { VersionContract } from "../inputs/contract";
import { shownInput } from "../inputs/missing_inputs";
import { nativeTypes, typesBefore031 } from "../inputs/read_inputs";
import { reportPlanMade } from "../materialization";
import type { ManifestEntry } from "../materialization/domain/types";
import {
   currentPackageLoadPool,
   type PackageLoadPool,
} from "../package/load/package_load_pool";
import { Package } from "../package/package";
import { loadOutcomeOrThrow } from "../package/package_load_gates";
import { connectionsWith, jobIn, type VersionAtStart } from "./kept_contracts";
import type { HeldChecks } from "./live_checks";
import type { OpenedOnce } from "./opened_once";

export interface CaptureWith {
   /** The folder of the saves. */
   directory: string;
   pool: Pick<PackageLoadPool, "makeSaves">;
   /** What a capture reads counts as a check of what it read. */
   checks: Pick<HeldChecks, "places" | "recordReadings">;
   /** Ends the capture, its compiles too. */
   signal: AbortSignal;
   /** It checks and discards, so no metric counts what it finds. */
   isDryRun?: boolean;
   /**
    * It is for a run: where an extract's origin does not answer, its readers have the
    * columns of its copy, which is one of these.
    */
   copies?: readonly ManifestEntry[];
   /** Where the version was compiled to read its names, as its file says. */
   readAt?: VersionFile["readAt"];
   /** The connections that no table without a project is read on (`connectionsLeft`). */
   left?: ReadonlySet<string>;
   /** Before the server is ready: no capture waits for a connection that did not answer. */
   opened?: OpenedOnce;
}

/**
 * `inputsHash` is part of the version file's key. Refused: only a publish that is
 * new `now` is, and then there is no file. Throws a {@link NotMadeError} where a
 * compile was cut short, and the reason of the signal when that ends it.
 */
export async function captureSaves(
   environment: StartingEnvironment,
   row: Version,
   {
      folder,
      file,
      namedFile,
      published,
      background,
      isJudged,
      directory,
      pool,
      checks,
      signal,
      isDryRun = false,
      copies,
      readAt,
      left,
      opened,
   }: CaptureWith & {
      /** Where the version's files are. */
      folder: string;
      /** The contract that it has, whole or not: what that holds is not read. */
      file: VersionContract | undefined;
      /** The hash of `file`, where the version's host named it. */
      namedFile: string | undefined;
      published: Parameters<typeof captureVersion>[0]["published"];
      /** Nobody waits for it. */
      background: boolean;
      /**
       * What its authors' SQL may read is judged too, as of a new publish. `openable`:
       * on the connections that open. Its queries and builds are held to the others.
       */
      isJudged?: "whole" | "openable";
   },
): Promise<
   | {
        captured: VersionCapture;
        inputsHash: string;
        /** Its version file. */
        written: NonNullable<VersionAtStart["written"]>;
        /** Why its models may not be served, each a full text for the author. */
        refusals: readonly string[];
        /** What refuses a publish alone: a load says it as a warning. */
        invalidExplores: string;
     }
   | RefusedCapture
> {
   const startedAt = performance.now();
   const { packageName, versionId, contentHash, environmentId } = row;
   const { declaresExtract, jobWith } = await jobIn(environment, row, {
      folder,
      directory,
   });
   signal.throwIfAborted();

   const isBefore = published === "before";
   const places = checks.places(environmentId);
   let capture: Capture;
   const { captured, listed } = await Package.withConnectionsOf(
      { packageName, packagePath: folder },
      environment.malloyConfig,
      {
         ...environment.extracts(),
         // As at a start: an extract's query compiles, and its origin describes none.
         lastOriginFindings: {},
         comparedLater: true,
         ...(copies && { entriesAtLoad: Promise.resolve(copies) }),
         capture: {
            answered: (connection) => capture.answered(connection),
            compiled: (model) => capture.compiled(model),
            ofNoTarget: (read) => capture.ofNoTarget(read),
         },
      },
      async (config) => {
         const connection = (name?: string): Promise<Connection> => {
            const open = () => config.connections.lookupConnection(name);
            const { environmentName } = environment;
            return opened?.open(environmentName, name, open) ?? open();
         };
         capture = new Capture(
            connection,
            file,
            opened && {
               readMs: (name) =>
                  opened.readMs(environment.environmentName, name),
               answeredRead: (name) =>
                  opened.answeredRead(environment.environmentName, name),
               leftUnanswered: (name, givenUp) =>
                  opened.leftUnanswered(
                     environment.environmentName,
                     name,
                     givenUp,
                  ),
            },
            copies !== undefined,
            readAt,
            left,
         );
         const extracts = declaresExtract ? extractBinderOf(config) : undefined;
         const readerStored = (await extracts?.readerStored()) ?? [];
         const captured = await captureVersion({
            capture,
            pool: {
               makeSaves: (request) => {
                  const made = pool.makeSaves({
                     ...request,
                     packageName,
                     signal,
                  });
                  // Whoever waits for it hears whether to ask again.
                  return background ? made : loadOutcomeOrThrow(made, signal);
               },
            },
            job: {
               ...jobWith({ readerStored, keepsUntyped: isBefore }),
               connections: connectionsWith(environment, file),
            },
            ...(extracts && { extracts }),
            background,
            types: (isBefore ? typesBefore031 : nativeTypes)(
               connection,
               describeOutputTypes,
            ),
            published,
            ...(namedFile !== undefined && { namedFile }),
         }).finally(() => {
            if (capture.asks.schemas > 0) {
               currentPackageLoadPool()?.forgetSchemas();
            }
         });
         if (!("refused" in captured)) refuseOutside(captured.saves.made);
         // One with a file that has no save gets no version file.
         const listed =
            "refused" in captured ||
            captured.saves.made.some(({ state }) => state === "unsaved")
               ? undefined
               : await Package.listOnWorker(
                    listingJob({
                       environmentName: environment.environmentName,
                       packageName,
                       folder,
                       dryRun: isDryRun,
                       directory,
                       saves: captured.saves,
                       targets: extracts?.queryTargets(),
                    }),
                    {
                       signal,
                       background,
                       ...(isJudged && {
                          connections:
                             isJudged === "whole" ? config : openable(config),
                       }),
                    },
                 );
         return { captured, listed };
      },
   );
   signal.throwIfAborted();
   logger.info("Captured what a version reads", {
      environmentName: environment.environmentName,
      packageName,
      versionId,
      schemaReads: capture!.asks.schemas,
      typeReads: capture!.asks.types,
      durationMs: Math.round(performance.now() - startedAt),
   });
   if ("refused" in captured) return captured;
   if (!isDryRun) reportPlanMade(captured.saves, packageName);
   if (captured.missing.length > 0) {
      logger.warn("A version reads what could not be read", {
         environmentName: environment.environmentName,
         packageName,
         versionId,
         count: captured.missing.length,
         inputs: captured.missing.slice(0, MOST_LOGGED).map((input) => ({
            ...shownInput(input),
            reason: input.reason,
            // The database's own words: no answer has them.
            detail: input.detail,
         })),
      });
   }

   const { saves } = captured;
   await checks.recordReadings(environmentId, captured.readings, places);
   const written = await writeVersionFile(new VersionFiles(directory), {
      ...saves,
      contentHash,
      contract: captured.known,
      listing: listed?.listing,
      job: captured.again,
   });
   if (!written) {
      throw new NotMadeError(NOT_COMPILED, {
         cause: saves.made.filter(({ state }) => state === "unsaved"),
         triesAgain: true,
      });
   }
   return {
      captured,
      inputsHash: written.inputsHash,
      written: { key: written.key, file: written.file },
      refusals: listed?.refusals ?? [],
      invalidExplores: listed?.invalidExplores ?? "",
   };
}

/** `config`, where a connection that does not open is one that is held to nothing. */
const openable = ({ connections }: MalloyConfig): MalloyConfig =>
   ({
      connections: {
         lookupConnection: (name?: string) =>
            connections
               .lookupConnection(name)
               .catch(() => ({}) as unknown as Connection),
      },
   }) as MalloyConfig;

/** Throws for a model file that leads out of the package: no save is of it, and no later try reads it. */
function refuseOutside(files: VersionCapture["saves"]["made"]): void {
   for (const file of files) {
      if (file.key !== null || file.state !== "failed") continue;
      const { status: _, ...told } = file.failed;
      throw new ModelCompilationError(told);
   }
}

/** Of the inputs that one capture could not read. */
const MOST_LOGGED = 20;

const NOT_COMPILED =
   "Some of its models could not be compiled now. The server's log says why.";
