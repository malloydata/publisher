// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build-run half of the binding store (`domain/binding.ts`): which
 * stored upstream tables one build may read, decided once, at the build's
 * pin.
 *
 * A build reads its upstreams through the run's manifest. Each upstream
 * handle the run holds an entry for (`stored:<address>`, or an extract's
 * own handle, as the serving store keys them) resolves once
 * ({@link resolveUpstream}): bound, or refused with a code. That is the
 * build's upstream map ({@link BuildPin.upstreams}). The manifest the compiler
 * renders the build over is made from those resolutions
 * ({@link BuildPin.compilerManifest}): a bound handle's table, under its
 * address and the compiler key it fills, and nothing for any other. So a
 * build that reads a refused upstream is refused rather than reading
 * another connection's rows, a table a warehouse build cannot read, or a
 * table that moved since its build. Every reader of a build's upstreams
 * reads the same pin ({@link pinBuild}): the render's manifest, each
 * counterfactual render, the host-supplied refusal, the connection refusal
 * and the reasons a refusal gives.
 *
 * Pure: the caller passes the facts and the upstreams found moved.
 */

import {
   extractHandle,
   storedHandle,
   underCompilerKeys,
   type Handle,
} from "./binding";
import { entryDestination } from "./physical_table";
import type { BuildManifest, ManifestEntry } from "./types";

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

/**
 * How Malloy files the plan's stored tables: each source's content address
 * and the key the compiler looks its table up by, which differ where the
 * address folds in more (a destination, a `name=`, the upstream column
 * types), by `sourceID`; and the keys sources on two connections share.
 */
export interface CompilerFiling {
   addressBySourceId: Readonly<Record<string, string | undefined>>;
   compilerKeyBySourceId: Readonly<Record<string, string | undefined>>;
   withheldKeys?: ReadonlySet<string>;
}

/**
 * `given` as the compiler must see it: the entry of a source whose address
 * folds in more than the compiler's key also under that key, since
 * `persistedTableFor` looks it up by that key and would otherwise inline
 * (or strictly miss) the upstream. Only for the compiler's renders; the
 * ledger stays keyed by address. A withheld key is never handed to the
 * compiler: it would substitute one connection's table for the other's.
 *
 * Sources of one SQL on one connection share one compiler key (two texts,
 * or a `name=` placing them apart). `reached`, the persisted sources the
 * rendered source can read (by sourceID, through every upstream the render
 * may inline), decides which of them may fill it: a key a reached source
 * maps to holds only a reached source's own entry, or none, never an
 * unreached sibling's. Two reached sources of one key compute the same rows,
 * though each table was built at its own time, so the one read may be of the
 * other's age (D37);
 * the first by sourceID with an entry fills it, whatever order the walk
 * reached them in, so the build reads one table for both,
 * deterministically, and its `builtFrom` names that one. `prefer` (the
 * addresses the build's own manifest holds) puts those first, so a render
 * over a fuller manifest picks the table the build reads, never an
 * excluded sibling's. Absent, the first source with an entry fills it.
 */
export function fileForCompiler<M extends BuildManifest>(
   given: M,
   filing: CompilerFiling,
   reached?: ReadonlySet<string>,
   prefer?: ReadonlySet<string>,
): M {
   const withheld = filing.withheldKeys ?? new Set<string>();
   const kept =
      withheld.size > 0 &&
      Object.keys(given.entries).some((k) => withheld.has(k))
         ? Object.fromEntries(
              Object.entries(given.entries).filter(([k]) => !withheld.has(k)),
           )
         : given.entries;
   const full = kept === given.entries ? given : { ...given, entries: kept };
   const entries = { ...full.entries };
   let changed = false;
   // A reached source's key holds a reached source's own table, or nothing:
   // a sibling's entry under it (filed below, or a sibling whose address IS
   // the key) is never read in its place. Every reached source with an entry
   // fills its key first; only a key none of them filled is cleared.
   const claimed = new Set<string>();
   if (reached !== undefined) {
      const filled = new Set<string>();
      const preferred = (id: string) => {
         const address = filing.addressBySourceId[id];
         return prefer && address !== undefined && prefer.has(address) ? 0 : 1;
      };
      const ordered = [...reached].sort(
         (a, b) => preferred(a) - preferred(b) || (a < b ? -1 : a > b ? 1 : 0),
      );
      for (const sourceID of ordered) {
         const key = filing.compilerKeyBySourceId[sourceID];
         const address = filing.addressBySourceId[sourceID];
         if (key === undefined || address === undefined) continue;
         claimed.add(key);
         if (!(address in full.entries) || filled.has(key)) continue;
         filled.add(key);
         if (key !== address) {
            entries[key] = full.entries[address];
            changed = true;
         }
      }
      for (const key of claimed) {
         if (!filled.has(key) && key in entries) {
            delete entries[key];
            changed = true;
         }
      }
   }
   const keyed = changed ? { ...full, entries } : full;
   // Every other key: the first source with an entry fills it, as every
   // manifest handed to Malloy is filed (underCompilerKeys).
   return underCompilerKeys(
      keyed,
      Object.entries(filing.addressBySourceId).flatMap(
         ([sourceID, address]) => {
            const key = filing.compilerKeyBySourceId[sourceID];
            return address === undefined || key === undefined
               ? []
               : [[address, key] as const];
         },
      ),
      claimed,
   );
}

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

/**
 * A counterfactual render's resolutions: `bind` read as bound, their table
 * taken from the run's manifest whatever the pin resolved, and `unbind`
 * read as not bound. What a build renders to learn whether it reads an
 * upstream, never what it runs.
 */
export interface ResolvedAs {
   bind?: Iterable<string>;
   unbind?: Iterable<string>;
}

/** The run's manifest, quoted for the build's dialect. */
type Quoted = {
   entries: Record<string, { tableName: string }>;
   strict?: boolean;
};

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
   readonly bound: ReadonlyMap<string, Handle>;
   /**
    * The build's upstream map: each handle the run holds an entry for, in
    * the run's order, keyed as the binding store keys them
    * (`stored:<address>`, or an extract's handle), with its resolution.
    */
   readonly upstreams: ReadonlyMap<Handle, UpstreamResolution>;
   /**
    * The upstream entries a warehouse build reads, in the run's order, as
    * the render's manifest, keyed by address alone: every entry the pin
    * binds (or `as` binds) with a table in the run's quoted manifest
    * `quoted`.
    */
   manifestOf<M extends Quoted>(quoted: M, as?: ResolvedAs): M;
   /**
    * The manifest the compiler renders the build over: {@link manifestOf},
    * filed under the compiler's keys ({@link fileForCompiler}) by the
    * filing the pin was given, with `reached` claiming the keys its
    * sources map to. A render with `as` files a key siblings share from
    * the entry the pin itself binds, so it reads the table the build reads.
    */
   compilerManifest<M extends Quoted>(
      quoted: M,
      reached?: ReadonlySet<string>,
      as?: ResolvedAs,
   ): M;
}

/** Whether `entry` is an extract generation (it carries `extract`). */
function isExtract(entry: object): boolean {
   return (entry as { extract?: unknown }).extract != null;
}

/**
 * Pin the run's upstream entries `entries` for one build: each resolved
 * once ({@link resolveUpstream}), and those in `moved` (their table moved
 * since its build) refused as `upstream-moved` where nothing else refuses
 * them first. `facts` may carry the plan's {@link CompilerFiling}, which
 * {@link BuildPin.compilerManifest} files by; without it nothing is filed
 * under another key.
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
   facts: UpstreamFacts & Partial<CompilerFiling>,
   moved: ReadonlyMap<string, unknown> = new Map(),
): BuildPin {
   // One resolution per upstream handle the run holds an entry for, keyed
   // as the binding store keys them. Every other reader of the pin reads
   // this map.
   const upstreams = new Map<Handle, UpstreamResolution>();
   const handles = new Map<string, Handle>();
   for (const [address, entry] of Object.entries(entries)) {
      const handle = isExtract(entry)
         ? extractHandle(address)
         : storedHandle(address);
      handles.set(address, handle);
      let r = resolveUpstream(address, entry, facts);
      if (r.state === "bind" && moved.has(address)) {
         r = { state: "refused", code: "upstream-moved" };
      }
      upstreams.set(handle, r);
   }
   /** The resolution of the run's entry at `address`, from the map. */
   const resolutionAt = (address: string): UpstreamResolution | undefined => {
      const handle = handles.get(address);
      return handle === undefined ? undefined : upstreams.get(handle);
   };
   const bound = new Map<string, Handle>();
   for (const [address, handle] of handles) {
      if (resolutionAt(address)?.state === "bind") bound.set(address, handle);
   }
   const filing: CompilerFiling = {
      addressBySourceId: facts.addressBySourceId ?? {},
      compilerKeyBySourceId: facts.compilerKeyBySourceId ?? {},
      ...(facts.withheldKeys ? { withheldKeys: facts.withheldKeys } : {}),
   };
   const manifestOf = <M extends Quoted>(quoted: M, as?: ResolvedAs): M => {
      const unbind = new Set(as?.unbind ?? []);
      const kept: Record<string, { tableName: string }> = {};
      const keep = (address: string) => {
         const table = quoted.entries[address];
         if (table && !unbind.has(address) && !(address in kept)) {
            kept[address] = { tableName: table.tableName };
         }
      };
      for (const address of bound.keys()) keep(address);
      const bind = new Set(as?.bind ?? []);
      for (const address of Object.keys(quoted.entries)) {
         if (bind.has(address)) keep(address);
      }
      return { ...quoted, entries: kept };
   };
   return {
      resolve: resolutionAt,
      unusable: (name, address, entry) =>
         unusableEntryDetail(
            name,
            address,
            entry,
            resolutionAt(address) ?? { state: "bind" },
            facts,
         ),
      bound,
      upstreams,
      manifestOf,
      // A counterfactual render (`as`) prefers, for a key siblings share,
      // the table the build itself reads: the pin's own bound entries.
      compilerManifest: (quoted, reached, as) =>
         fileForCompiler(
            manifestOf(quoted, as),
            filing,
            reached,
            as === undefined
               ? undefined
               : new Set(Object.keys(manifestOf(quoted).entries)),
         ),
   };
}
