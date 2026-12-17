// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Who controls a version (docs/design/server-domain.md §1.4.1): Publisher
 * itself (`standalone`), or a host (`host:<id>`). Pure: the owner's policy is
 * the one answer every host-or-standalone branch asks, so no site reads the
 * row's `hostOwned`, a copy's manifest or a mark in memory as an ownership
 * proxy of its own. Whether an external manifest is bound is a separate
 * question of the binding, which a site that needs both asks explicitly.
 *
 * On `/api/v0` a version a host binds or instructs a run on is adopted as
 * `host:legacy` (§1.4.3); declared owners and the other transitions are v1's.
 */

export type VersionOwner =
   | { kind: "standalone" }
   | {
        kind: "host";
        /** `legacy` for a version adopted by a v0 bind or instructed run. */
        hostId: string;
     };

/** The owner `/api/v0` gives a version a host bound or built (implicit adopt). */
export const LEGACY_HOST: VersionOwner = { kind: "host", hostId: "legacy" };

export const STANDALONE: VersionOwner = { kind: "standalone" };

/** What an owner allows (§1.4.1). */
export interface OwnerPolicy {
   /** Where the version's binding may come from. */
   bindingSources: ReadonlySet<
      "live" | "run_store" | "external_manifest" | "simulated"
   >;
   /** What a clear of its manifest serves. */
   clearServes: "run_store_or_live" | "live";
   /** Whether Publisher's own (auto) runs and its scheduler build it. */
   acceptsAutoRun: boolean;
   /** Whether a host's instructed run builds it. */
   acceptsInstructedRun: boolean;
   /** Whether its input contract is captured here, rather than the host's. */
   capturesContract: boolean;
   /** Who decides its inputs: a local check, or a host's refusal that stands. */
   inputAuthority: "local" | "host";
   /** Who reclaims what only it reads. */
   reclaimer: "publisher" | "host";
}

const STANDALONE_POLICY: OwnerPolicy = Object.freeze({
   bindingSources: new Set([
      "live",
      "run_store",
      "external_manifest",
      "simulated",
   ] as const),
   clearServes: "run_store_or_live",
   acceptsAutoRun: true,
   // An instructed run adopts the version (implicit adopt, until SD-H4).
   acceptsInstructedRun: true,
   capturesContract: true,
   inputAuthority: "local",
   reclaimer: "publisher",
});

const HOST_POLICY: OwnerPolicy = Object.freeze({
   bindingSources: new Set(["live", "external_manifest"] as const),
   clearServes: "live",
   acceptsAutoRun: false,
   acceptsInstructedRun: true,
   capturesContract: false,
   inputAuthority: "host",
   reclaimer: "host",
});

/** The policy of `owner`: the one reader of ownership (SD-H1). */
export function ownerPolicy(owner: VersionOwner): OwnerPolicy {
   return owner.kind === "standalone" ? STANDALONE_POLICY : HOST_POLICY;
}

/** Whether a host owns the version. */
export function isHostOwner(owner: VersionOwner): boolean {
   return owner.kind === "host";
}

/** The stored form: `standalone` or `host:<id>` (the `versions.owner` column). */
export type VersionOwnerCode = "standalone" | `host:${string}`;

export function encodeOwner(owner: VersionOwner): VersionOwnerCode {
   return owner.kind === "standalone" ? "standalone" : `host:${owner.hostId}`;
}

/**
 * The owner a stored code names. A row the release before wrote after a
 * rollback has no code (NULL): it reads from `host_owned`, which every
 * release writes, as `host:legacy` or `standalone`.
 */
export function decodeOwner(
   code: string | null | undefined,
   hostOwned: boolean,
): VersionOwner {
   if (code === null || code === undefined || code === "") {
      return hostOwned ? LEGACY_HOST : STANDALONE;
   }
   // A host's mark wins over a `standalone` code: 0.26.x, rolled back to,
   // adopts by setting `host_owned` alone, and the mark is never cleared on
   // v0, nor written beside `standalone` by this release.
   if (code === "standalone") return hostOwned ? LEGACY_HOST : STANDALONE;
   if (code.startsWith("host:") && code.length > "host:".length) {
      return { kind: "host", hostId: code.slice("host:".length) };
   }
   // A form this release cannot read (a later one's): the host's, as the
   // safer reading, which never binds this server's own run store.
   return hostOwned ? LEGACY_HOST : { kind: "host", hostId: code };
}

/** Whether two owners are the same. */
export function sameOwner(a: VersionOwner, b: VersionOwner): boolean {
   return encodeOwner(a) === encodeOwner(b);
}
