// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version's row keeps of its capture beside the contract, as
 * `capture_requests`: what the compiles asked for, and whether the rule for a
 * new publish holds for a version that has no contract.
 */

import type { CaptureRequest } from "./capture";
import type { PackageLoadInputs } from "./contract";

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
}

export const requestsText = (requests: CaptureRequests): string =>
   JSON.stringify(requests);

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
