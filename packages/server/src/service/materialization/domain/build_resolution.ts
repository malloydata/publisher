// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build-run half of the binding store (`domain/binding.ts`): which
 * stored upstream tables one build may read, decided once, at the build's
 * pin.
 *
 * A build reads its upstreams through the run's manifest. Each upstream
 * handle (`stored:<address>`) the run holds an entry for resolves once
 * ({@link resolveUpstream}): bound, or refused with a code. A refused
 * upstream's entry is left out of the manifest the build renders over, so
 * a build that reads it is refused rather than reading another
 * connection's rows, a table a warehouse build cannot read, or a table
 * that moved since its build. Every reader of a build's upstreams reads
 * the same pin ({@link pinBuild}): the render's manifest, the host-supplied
 * refusal, the connection refusal and the reasons a refusal gives.
 *
 * Pure: the caller passes the facts and the upstreams found moved.
 */

import { storedHandle, type StoredHandle } from "./binding";
import { entryDestination } from "./physical_table";
import type { ManifestEntry } from "./types";

/** What the plan says of the stored tables a build may read upstream. */
export interface UpstreamFacts {
   /**
    * The plan's source names at each content address; an address it holds
    * is one the plan knows. Absent without a plan, which trusts every entry.
    */
   namesByAddress?: Record<string, readonly string[]>;
   /** The connections the plan's sources at each content address are on. */
   connectionsByAddress?: Record<string, readonly string[]>;
   /** The keys sources on two connections share (`withheldKeysOf`). */
   withheldKeys?: ReadonlySet<string>;
   /** The configured connections that may share a digest with another. */
   digestSharedConnections?: {
      has(connectionName: string): boolean;
      unread?(connectionName: string): boolean;
   };
}

/** Why a build does not read an upstream's table (internal). */
export type UpstreamRefusedCode =
   /** Sources on two connections share its address. */
   | "upstream-withheld"
   /** Its entry was built on a connection none of its sources is on. */
   | "upstream-other-connection"
   /** Its entry names no connection, and another may share the digest. */
   | "upstream-connection-unproven"
   /** As above, because a connection's digest could not be read. */
   | "upstream-connection-unread"
   /** Its entry is a table in a storage destination. */
   | "upstream-in-destination"
   /** Its table moved since its build (the build's drift check). */
   | "upstream-moved";

/** One upstream handle's resolution at a build's pin. */
export type UpstreamResolution =
   | { readonly state: "bind" }
   | {
        readonly state: "refused";
        readonly code: UpstreamRefusedCode;
        /** The storage destination its entry names, if any. */
        readonly destination?: string;
     };

/** The codes that say an entry does not prove its connection. */
const CONNECTION_CODES: ReadonlySet<UpstreamRefusedCode> = new Set([
   "upstream-withheld",
   "upstream-other-connection",
   "upstream-connection-unproven",
   "upstream-connection-unread",
]);

/** Whether `r` refuses an entry for its connection. */
export function refusedForConnection(r: UpstreamResolution): boolean {
   return r.state === "refused" && CONNECTION_CODES.has(r.code);
}

/**
 * The upstream entry at `address`, resolved: refused when sources on two
 * connections share the address, when it was built on a connection none of
 * them is on, when it names no connection while another configured one may
 * share its connection's digest, or when it is a table in a storage
 * destination; else bound. An address the plan does not know, or a run
 * with no plan, binds any warehouse entry the connection checks pass.
 */
export function resolveUpstream(
   address: string,
   entry: Pick<
      ManifestEntry,
      "destination" | "storageDestinationName" | "connectionName"
   >,
   facts: UpstreamFacts,
): UpstreamResolution {
   const destination = entryDestination(entry);
   const refused = (code: UpstreamRefusedCode): UpstreamResolution => ({
      state: "refused",
      code,
      ...(destination ? { destination } : {}),
   });
   if (facts.withheldKeys?.has(address)) return refused("upstream-withheld");
   const connections = facts.connectionsByAddress?.[address];
   if (
      connections &&
      entry.connectionName !== undefined &&
      !connections.includes(entry.connectionName)
   ) {
      return refused("upstream-other-connection");
   }
   if (
      entry.connectionName === undefined &&
      connections?.some((c) => facts.digestSharedConnections?.has(c))
   ) {
      const peers = facts.digestSharedConnections;
      return refused(
         connections.some((c) => peers?.has(c) && (peers.unread?.(c) ?? false))
            ? "upstream-connection-unread"
            : "upstream-connection-unproven",
      );
   }
   // A destination's table is never a warehouse build's, whether or not
   // the plan knows its address.
   if (destination) return refused("upstream-in-destination");
   return { state: "bind" };
}

/**
 * Why a build does not read upstream `name` at `address` for its
 * connection, when `r` refuses it for that ({@link refusedForConnection});
 * else undefined.
 */
export function connectionRefusalDetail(
   name: string,
   address: string,
   entry: Pick<ManifestEntry, "connectionName">,
   r: UpstreamResolution,
   facts: Pick<UpstreamFacts, "connectionsByAddress">,
): string | undefined {
   if (r.state !== "refused") return undefined;
   const on = (facts.connectionsByAddress?.[address] ?? [])
      .map((c) => `'${c}'`)
      .join(" or ");
   switch (r.code) {
      case "upstream-withheld":
         return (
            `'${name}' shares its content address with a source on another ` +
            `connection, so no stored table at it is told apart by connection`
         );
      case "upstream-other-connection":
         return (
            `'${name}' is read on ${on}, ` +
            `but its manifest entry was built on '${entry.connectionName}'`
         );
      case "upstream-connection-unread":
         return (
            `'${name}''s manifest entry names no connectionName, and the ` +
            `digest of a connection that could share ` +
            `${on}'s could not be ` +
            `read, so its address does not say which connection built it ` +
            `(a later run reads the digests again)`
         );
      case "upstream-connection-unproven":
         return (
            `'${name}''s manifest entry names no connectionName, and another ` +
            `configured connection may share the digest of ` +
            `${on}, so its address ` +
            `does not say which connection built it`
         );
      default:
         return undefined;
   }
}

/**
 * Why a build does not use the entry `r` resolves for upstream `name` at
 * `address`: it names a storage destination, sources on two connections
 * share its address, it was built on another connection, or it names none
 * where another connection may share its connection's digest.
 */
export function unusableEntryDetail(
   name: string,
   address: string,
   entry: Pick<ManifestEntry, "connectionName">,
   r: UpstreamResolution,
   facts: Pick<UpstreamFacts, "connectionsByAddress">,
): string {
   const destination = r.state === "refused" ? r.destination : undefined;
   if (destination) {
      return (
         `'${name}''s manifest entry is a table in storage destination ` +
         `'${destination}', which a warehouse build cannot ` +
         `read, so this build does not use it`
      );
   }
   const code = r.state === "refused" ? r.code : undefined;
   if (code === "upstream-withheld") {
      return (
         `'${name}' shares its content address with a source on another ` +
         `connection, so no stored table is told apart by connection and ` +
         `this build does not use its manifest entry`
      );
   }
   if (code === "upstream-other-connection") {
      const on = (facts.connectionsByAddress?.[address] ?? [])
         .map((c) => `'${c}'`)
         .join(" or ");
      return (
         `'${name}' is read on ${on}, ` +
         `but its manifest entry was built on '${entry.connectionName}', so ` +
         `this build does not use it`
      );
   }
   return (
      `'${name}''s manifest entry names no connection, and another ` +
      `configured connection may share its connection's digest, so this ` +
      `build does not use it`
   );
}

/** One build's fixed view of the run's upstream entries. */
export interface BuildPin {
   /**
    * The resolution of the upstream entry at `address`: bound, refused, or
    * undefined when the run holds no entry there.
    */
   resolve(address: string): UpstreamResolution | undefined;
   /**
    * Why the build does not use the entry at `address` for upstream `name`
    * ({@link unusableEntryDetail}).
    */
   unusable(
      name: string,
      address: string,
      entry: Pick<ManifestEntry, "connectionName">,
   ): string;
   /** The handle of each upstream the pin binds, by address. */
   readonly bound: ReadonlyMap<string, StoredHandle>;
   /**
    * The upstream entries a warehouse build reads, in the run's order, as
    * the render's manifest: every entry the pin binds with a table in the
    * run's quoted manifest `quoted`.
    */
   manifestOf<
      M extends {
         entries: Record<string, { tableName: string }>;
         strict?: boolean;
      },
   >(
      quoted: M,
   ): M;
}

/**
 * Pin the run's upstream entries `entries` for one build: each resolved
 * once ({@link resolveUpstream}), and those in `moved` (their table moved
 * since its build) refused as `upstream-moved` where nothing else refuses
 * them first.
 */
export function pinBuild(
   entries: Readonly<
      Record<
         string,
         Pick<
            ManifestEntry,
            "destination" | "storageDestinationName" | "connectionName"
         >
      >
   >,
   facts: UpstreamFacts,
   moved: ReadonlyMap<string, unknown> = new Map(),
): BuildPin {
   const resolutions = new Map<string, UpstreamResolution>();
   const bound = new Map<string, StoredHandle>();
   for (const [address, entry] of Object.entries(entries)) {
      let r = resolveUpstream(address, entry, facts);
      if (r.state === "bind" && moved.has(address)) {
         r = { state: "refused", code: "upstream-moved" };
      }
      resolutions.set(address, r);
      if (r.state === "bind") bound.set(address, storedHandle(address));
   }
   return {
      resolve: (address) => resolutions.get(address),
      unusable: (name, address, entry) =>
         unusableEntryDetail(
            name,
            address,
            entry,
            resolutions.get(address) ?? { state: "bind" },
            facts,
         ),
      bound,
      manifestOf(quoted) {
         const kept: Record<string, { tableName: string }> = {};
         for (const address of bound.keys()) {
            const table = quoted.entries[address];
            if (table) kept[address] = { tableName: table.tableName };
         }
         return { ...quoted, entries: kept };
      },
   };
}
