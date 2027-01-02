// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a server does with its own verdict on a version's inputs
 * (`inputs.policy`, docs/inputs.md, §8). Servers of one version must judge it
 * by the same contract, so behind a host the contract that counts is the one
 * the host named; one that a server captured itself is a candidate.
 */

import type { Finding } from "./judge";

/** The values of `inputs.policy`. */
export type InputsPolicy = "standalone" | "host" | "require";

/** Where the contract that a version is judged by comes from. */
export type ContractStanding =
   /** Its host named the file. */
   | "named"
   /** This server captured it, whole. */
   | "captured"
   /** There is none, or one with a table missing. */
   | "none";

/**
 * Whether a broken input refuses the sources that read it, or is only
 * reported. A source with an access rule is refused under every policy, also
 * with `refuseOnDrift` off: its rule was written for the column as it was.
 */
export function breakRefuses(on: {
   policy: InputsPolicy;
   refuseOnDrift: boolean;
   contract: ContractStanding;
   hasAccessRule: boolean;
}): boolean {
   if (on.hasAccessRule) return true;
   if (!on.refuseOnDrift) return false;
   return on.policy !== "host" || on.contract === "named";
}

/**
 * Whether `finding` refuses whatever {@link breakRefuses} says: a version is
 * compiled for one kind of database and for the tables that its names led to, and
 * its SQL is for no other.
 */
export const refusesAlways = ({ kind }: Pick<Finding, "kind">): boolean =>
   kind === "dialect_changed" || kind === "resolves_elsewhere";

/**
 * Whether a request that returns rows is refused for want of a contract (424
 * `CONTRACT_REQUIRED`). A host's version needs the one its host named, since
 * two servers may have captured different ones; a version no host owns needs
 * its own.
 */
export function contractRequired(on: {
   policy: InputsPolicy;
   hostOwned: boolean;
   contract: ContractStanding;
}): boolean {
   if (on.policy !== "require" || on.contract === "named") return false;
   return on.hostOwned || on.contract === "none";
}
