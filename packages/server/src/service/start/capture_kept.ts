// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Captures a version that is in the store and has no whole contract: reads what its
 * compiles ask for, saves its models, and keeps its contract, or, where something
 * could not be read, what it asked for. What an earlier contract of it holds is not
 * read again, and no address of a table stored for it moves.
 */

import { logger } from "../../logger";
import type { Version } from "../../storage/DatabaseInterface";
import { compiledVersionKey } from "../address/compiled_model_key";
import { VERSION_OUTPUT } from "../address/compiler_output";
import { NotMadeError } from "../compile/saves/kept_versions";
import type { VersionCapture } from "../compile/saves/version_capture";
import { type VersionFile, VersionFiles } from "../compile/saves/version_file";
import type { StartingEnvironment } from "../environment/environment";
import type { MissingInput } from "../inputs/capture";
import { asPublished, keptPart, withPart } from "../inputs/capture_requests";
import { keepsUntyped, type VersionContract } from "../inputs/contract";
import { inputRefused, shownInput } from "../inputs/missing_inputs";
import { captureByManifest } from "./capture_by_manifest";
import { captureSaves, type CaptureWith } from "./capture_saves";
import {
   answersMore,
   missingOfBoth,
   savedIn,
   withKeptReadings,
} from "./kept_readings";
import {
   asNotMade,
   type ContractUnread,
   inputsUnread,
   unreadError,
   filesGone,
   keepInputsHash,
   knownContract,
   madeVersion,
   refusalsBefore,
   type VersionAtStart,
} from "./kept_contracts";

interface KeptCapture {
   /** Its file is on disk. */
   version: VersionAtStart;
   /** Whether the version has a whole contract now. */
   isWhole: boolean;
   missing: readonly MissingInput[];
   /** False: what answers now stays, and nothing was written. */
   isTaken: boolean;
   /** Its contract is one of a later release, so it is captured again at each start. */
   laterFormat?: { why: string };
}

/**
 * Throws a {@link NotMadeError} for a cause that a caller may read, and the reason
 * of `signal` when that ends it. Nothing is kept when the version has another
 * contract at the end than at the start, or none of this content any more.
 */
export async function captureKept(
   environment: StartingEnvironment,
   row: Version,
   {
      serving,
      ...given
   }: CaptureWith & {
      /** What answers now. Absent: nothing of it is loaded. */
      serving?: Parameters<typeof answersMore>[1];
   },
): Promise<KeptCapture> {
   const { contentHash } = row;
   const key = [row.environmentId, row.packageName, row.versionId] as const;
   const { contracts } = environment;
   // Before the contract is read, so that a change after it is seen.
   const over = await contracts?.getContractMark?.(...key);
   const known = await knownContract(environment, row);
   // Another release may read it whole, so no capture may replace it.
   if ("state" in known && known.state === "contract_unread") {
      throw new ContractUnreadError(known);
   }
   const held = "state" in known ? undefined : known;
   const laterFormat = "state" in known ? known.laterFormat : undefined;
   if (held && held.skipped.length > 0) {
      const { environmentName } = environment;
      throw new ContractUnreadError(
         inputsUnread({ ...row, environmentName }, held.skipped),
      );
   }
   const file = held?.contract();
   const hostsHash = held?.hostsHash;
   const requested = await contracts?.getCaptureRequests?.(...key);
   const since031 = isSince031(row, file, requested);
   const folder = await environment.folderOf(row).catch(filesGone);
   const refusedBefore = await refusalsBefore(contracts, row);
   const of = { ...given, folder, namedFile: hostsHash, background: true };
   const published: "since" | "before" = since031 ? "since" : "before";
   const first =
      since031 && !file
         ? await captureByManifest(environment, row, of).catch(
              asNotMade(folder),
           )
         : {
              isDecided: true,
              published,
              ...(await captureSaves(environment, row, {
                 ...of,
                 file,
                 published,
              }).catch(asNotMade(folder))),
           };
   if ("refused" in first) throw new Error(NOT_REFUSED);
   const part = laterFormat
      ? undefined
      : keptPart(requested ?? null, hostsHash);
   const made = part
      ? await overKept(environment, row, of, part, first)
      : first;
   const { captured } = made;
   const forbidden = captured.missing.filter((input) => input.isForbidden);
   if (forbidden.length > 0) {
      throw new NotMadeError(
         forbidden
            .map(inputRefused)
            .map(({ message, why }) => `${message} ${why}`)
            .join(" "),
         { cause: undefined, isRefused: true },
      );
   }
   const { fileHeldAll, missing, requests } = captured;
   const contract = made.isDecided ? captured.contract : undefined;
   // The store does not say when the file at a host's location changes.
   if (hostsHash !== undefined) {
      const now = await environment.contractOf(row);
      if (now.state !== "held" || now.hostsHash !== hostsHash) throw changed();
   }
   let { inputsHash } = made;
   const saved = savedIn(captured);
   // What this server adds to its host's file makes it a contract of its own.
   let isNamed = held?.isNamed === true && contract === undefined;
   const isWhole = !laterFormat && (contract !== undefined || fileHeldAll);
   const isTaken = isWhole || !serving || answersMore(made, serving, part);
   if (laterFormat) {
      // It answers from what its tables hold now, until a release reads the contract.
   } else if (contract !== undefined) {
      const kept = await contracts?.keepWholeVersionContract?.(
         ...key,
         contentHash,
         { text: contract, inputsHash, capturedAt: new Date(), requests },
         over,
      );
      if (kept === null) throw changed();
      if (kept) ({ inputsHash, named: isNamed } = kept);
   } else if (fileHeldAll) {
      const hash = { known: undefined, made: inputsHash, over };
      if (!(await keepInputsHash(environment, row, hash))) throw changed();
   } else if (isTaken) {
      const text = withPart(requests, {
         contract: captured.knownText,
         inputsHash,
         saved,
         missing,
         connections: made.connections,
      });
      const kept = await contracts?.putCaptureRequests?.(
         ...key,
         contentHash,
         text,
         over,
      );
      if (kept === false) throw changed();
   }
   return {
      version: madeVersion(environment, row, {
         contract: captured.known,
         inputsHash,
         isNamed,
         refusedBefore,
      }),
      isWhole,
      missing,
      laterFormat,
      isTaken,
   };
}

type FirstRead = Exclude<
   Awaited<ReturnType<typeof captureByManifest>>,
   { refused: unknown }
>;

/** `first`, compiled again with what it could not read as `part` has it. It is not whole then. */
async function overKept(
   environment: StartingEnvironment,
   row: Version,
   of: Omit<Parameters<typeof captureSaves>[2], "file" | "published">,
   part: NonNullable<ReturnType<typeof keptPart>>,
   first: FirstRead,
): Promise<FirstRead> {
   const contract = withKeptReadings(part, first);
   if (!contract) return first;
   const { published, connections } = first;
   const made = await captureSaves(environment, row, {
      ...of,
      file: contract,
      published,
   }).catch(asNotMade(of.folder));
   if ("refused" in made) throw new Error(NOT_REFUSED);
   const { missing, requests } = first.captured;
   return {
      ...first,
      ...made,
      connections,
      captured: {
         ...made.captured,
         contract: undefined,
         fileHeldAll: false,
         missing: missingOfBoth(missing, made.captured.missing, contract),
         requests,
      },
   };
}

/** A contract says it itself, as where a publish names it. */
const isSince031 = (
   { versionId }: Version,
   contract: VersionContract | undefined,
   requested: string | null | undefined,
): boolean =>
   !keepsUntyped(versionId, asPublished({ contract }, requested ?? null));

/**
 * Captures, for one run, a version whose contract is not whole: as at its load, only
 * what `contract` lacks is read. It keeps nothing, and the version goes on as it is.
 */
export async function captureForRun(
   environment: StartingEnvironment,
   row: Version,
   contract: VersionContract,
   given: CaptureWith & Required<Pick<CaptureWith, "copies">>,
): Promise<{ captured: VersionCapture; file: VersionFile }> {
   const { environmentId, packageName, versionId } = row;
   const requested = await environment.contracts?.getCaptureRequests?.(
      environmentId,
      packageName,
      versionId,
   );
   const folder = await environment.folderOf(row).catch(filesGone);
   const made = await captureSaves(environment, row, {
      ...given,
      folder,
      file: contract,
      namedFile: undefined,
      published: isSince031(row, contract, requested) ? "since" : "before",
      background: true,
      isDryRun: true,
   }).catch(asNotMade(folder));
   if ("refused" in made) throw new Error(NOT_REFUSED);
   const { captured, inputsHash } = made;
   logger.info("A run read what the contract of its version lacks", {
      environmentName: environment.environmentName,
      packageName,
      versionId,
      inputs: captured.readings.map(({ input }) => shownInput(input)),
      stillMissing: captured.missing.map(shownInput),
   });
   const read = await new VersionFiles(given.directory).get(
      compiledVersionKey({
         contentHash: row.contentHash,
         inputsHash,
         compilerOutput: VERSION_OUTPUT,
      }),
   );
   if (!read.found) throw new Error(read.reason);
   return { captured, file: read.version };
}

/** A capture would take the place of a contract that is there and cannot be read. */
export class ContractUnreadError extends NotMadeError {
   readonly unread: ContractUnread;
   /** `cause`: what a request hears of it. */
   constructor({ state, reason, unusable }: ContractUnread) {
      super(reason, {
         cause: unreadError({ reason, unusable }),
         triesAgain: true,
      });
      this.unread = { state, reason, ...(unusable && { unusable }) };
   }
}

const NOT_REFUSED = "Only a new publish is refused for what it reads.";

const AGAIN = { cause: undefined, triesAgain: true } as const;

const changed = () =>
   new NotMadeError(
      "Its input contract changed while it was captured. It is tried again when the package is queried or reloaded.",
      AGAIN,
   );
