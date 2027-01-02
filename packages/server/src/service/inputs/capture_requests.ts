// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version's row keeps of its capture beside the contract, as
 * `capture_requests`: what the compiles asked for, and whether the rule for a
 * new publish holds for a version that has no contract.
 */

import { logger } from "../../logger";
import type { CaptureRequest, MissingInput } from "./capture";
import {
   decodeContractForms,
   type PackageLoadInputs,
   unusableIn,
   type VersionContract,
} from "./contract";

/** What `capture_requests` holds. */
interface CaptureRequests {
   /**
    * It was published on this release or a later one, so nothing is stored over a
    * column whose type no database gives: what a contract says as `needsTypes`,
    * for a version that has none.
    */
   needsTypes?: true;
   reads: readonly CaptureRequest[];
   /** The hash of the file that the version's host named, where this capture was over it. */
   over?: string;
   /** The texts written for extracts, which no input holds. */
   rewritten: readonly { path: string; hash: string }[];
   /** Of a version whose capture was not whole. */
   part?: KeptPart;
}

/**
 * What the capture of a version read when some of its files could not be compiled: a
 * contract that is whole for the files `saved` alone. A start serves those from it, and
 * asks no database.
 */
interface KeptPart {
   contract: object;
   inputsHash: string;
   saved: readonly string[];
   /** With no word of the database's. */
   missing: readonly MissingInput[];
}

export const requestsText = (requests: CaptureRequests): string =>
   JSON.stringify(requests);

/**
 * `requests` with `part`, or with the part that `before` has where fewer of those files
 * answer now: the database may only be away.
 */
export function withPart(
   requests: string,
   {
      contract,
      missing,
      ...part
   }: Omit<KeptPart, "contract"> & { contract: string },
   before: string | null = null,
): string {
   const now = JSON.parse(requests) as CaptureRequests;
   const kept = partIn(before, now.over);
   const saved = new Set(part.saved);
   return requestsText({
      ...now,
      part: kept?.saved.some((path) => !saved.has(path))
         ? kept
         : {
              ...part,
              contract: JSON.parse(contract) as object,
              missing: missing.map(({ detail: _, ...input }) => input),
           },
   });
}

/** Undefined for one that was read over another file of the version's host than `over`. */
function partIn(
   requests: string | null,
   over: string | undefined,
): KeptPart | undefined {
   const kept = JSON.parse(requests ?? "{}") as Partial<CaptureRequests>;
   return kept.over === over ? kept.part : undefined;
}

/** What {@link withPart} kept of `version`. Undefined too for one that this release cannot read whole. */
export function keptPart(
   version: { packageName: string; versionId: string },
   ...of: Parameters<typeof partIn>
): (Omit<KeptPart, "contract"> & { contract: VersionContract }) | undefined {
   const part = partIn(...of);
   if (!part) return undefined;
   // As with none: it is captured again.
   const dropped = (why: string) => {
      const { packageName, versionId } = version;
      logger.warn(
         "What was kept of a version's last capture cannot be used, and the version is captured again",
         { packageName, versionId, why },
      );
      return undefined;
   };
   try {
      const { contract, skipped } = decodeContractForms({
         schema: part.contract,
      });
      return skipped.length > 0
         ? dropped("this release cannot read all of its inputs")
         : { ...part, contract };
   } catch (error) {
      return dropped(
         unusableIn(error) ?? "it is no contract that this release can read",
      );
   }
}

/** `requests`, whose part was compiled again with other inputs. */
export function withInputsHash(requests: string, inputsHash: string): string {
   const { part, ...rest } = JSON.parse(requests) as CaptureRequests;
   return requestsText({
      ...rest,
      ...(part && { part: { ...part, inputsHash } }),
   });
}

/** `capture_requests` of a new publish that ends with no contract, as a host's may. */
export const REQUESTS_OF_NEW_PUBLISH = requestsText({
   needsTypes: true,
   reads: [],
   rewritten: [],
});

/**
 * The hash of the host's file that a contract of this server completes: a host
 * that names it again has nothing new to say. Counts only while the version's
 * contract is no named one.
 */
export const completedFileHash = (
   requests: string | null,
): string | undefined =>
   (JSON.parse(requests ?? "{}") as Partial<CaptureRequests>).over;

/**
 * `inputs`, for the load of a version whose row has `requests`: one published on
 * this release goes by the rule of its publish at each load, contract or none.
 */
export function asPublished(
   inputs: PackageLoadInputs,
   requests: string | null,
): PackageLoadInputs {
   const { needsTypes } = JSON.parse(
      requests ?? "{}",
   ) as Partial<CaptureRequests>;
   return needsTypes ? { ...inputs, isNewPublish: true } : inputs;
}
