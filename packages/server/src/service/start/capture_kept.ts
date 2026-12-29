// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Captures a version that is in the store and has no whole contract: reads what its
 * compiles ask for, saves its models, and keeps its contract, or, where something
 * could not be read, what it asked for. What an earlier contract of it holds is not
 * read again, and no address of a table stored for it moves.
 */

import type { Version } from "../../storage/DatabaseInterface";
import { NotMadeError } from "../compile/saves/kept_versions";
import type { VersionCapture } from "../compile/saves/version_capture";
import type { StartingEnvironment } from "../environment/environment";
import type { MissingInput } from "../inputs/capture";
import { asPublished, withPart } from "../inputs/capture_requests";
import { keepsUntyped } from "../inputs/contract";
import { inputRefused } from "../inputs/missing_inputs";
import { captureByManifest } from "./capture_by_manifest";
import { captureSaves, type CaptureWith } from "./capture_saves";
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
   /** The model files that answer. */
   saved: readonly string[];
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
   given: CaptureWith,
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
   // A contract says it itself, as where a publish names it.
   const since031 = !keepsUntyped(
      row.versionId,
      asPublished({ contract: file }, requested ?? null),
   );
   const folder = await environment.folderOf(row).catch(filesGone);
   const refusedBefore = await refusalsBefore(contracts, row);
   const of = { ...given, folder, namedFile: hostsHash, background: true };
   const made =
      since031 && !file
         ? await captureByManifest(environment, row, of).catch(
              asNotMade(folder),
           )
         : {
              isDecided: true,
              ...(await captureSaves(environment, row, {
                 ...of,
                 file,
                 published: since031 ? "since" : "before",
              }).catch(asNotMade(folder))),
           };
   if ("refused" in made) {
      throw new Error("Only a new publish is refused for what it reads.");
   }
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
   } else {
      const kept = await contracts?.putCaptureRequests?.(
         ...key,
         contentHash,
         withPart(
            requests,
            { contract: captured.knownText, inputsHash, saved, missing },
            requested,
         ),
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
      isWhole: !laterFormat && (contract !== undefined || fileHeldAll),
      missing,
      laterFormat,
      saved,
   };
}

/** The model files that answer. */
export const savedIn = ({ saves }: Pick<VersionCapture, "saves">): string[] =>
   saves.made.flatMap(({ path, state }) => (state === "saved" ? [path] : []));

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

const AGAIN = { cause: undefined, triesAgain: true } as const;

const changed = () =>
   new NotMadeError(
      "Its input contract changed while it was captured. It is tried again when the package is queried or reloaded.",
      AGAIN,
   );
