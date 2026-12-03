// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which configured connections may share a digest with another. A stored
 * table's content address is `makeDigest(digest, SQL)`, so two connections
 * with one digest address identical SQL alike, and an address alone does not
 * say which of them a table was built on.
 *
 * Read from each connection's own `getDigest()`, resolved as every build and
 * serve resolves it (the host's `fingerprint` applied), never from its
 * configuration: drivers hash what they choose (BigQuery the project a key
 * names when no default project is set, MotherDuck the database name and not
 * the token, Trino a normalized server, Postgres a built connection string).
 * Fail closed: a connection that cannot be resolved to a digest makes every
 * connection a peer of every other, and so does a config this module was
 * never told the connections of, or one whose digests are not read yet. A
 * manifest entry that names no connection is never bound to a connection
 * with a peer (serve/bind.ts `connectionMismatch`).
 */

import type { MalloyConfig } from "@malloydata/malloy";

/** The connections that may share a digest with another. */
export interface DigestPeers {
   has(connectionName: string): boolean;
}

/** Every connection a peer of every other: what is not known. */
export const ALL_PEERS: DigestPeers = { has: () => true };

/** No connection shares a digest. */
export const NO_PEERS: DigestPeers = { has: () => false };

/**
 * The connections of `names` that share a digest, read with `digestOf`; every
 * connection when any digest cannot be read.
 */
export async function digestPeersOf(
   names: readonly string[],
   digestOf: (name: string) => Promise<string>,
): Promise<DigestPeers> {
   const byDigest = new Map<string, string[]>();
   for (const name of names) {
      let digest: string;
      try {
         digest = await digestOf(name);
      } catch {
         return ALL_PEERS;
      }
      if (typeof digest !== "string" || digest === "") return ALL_PEERS;
      const peers = byDigest.get(digest) ?? [];
      peers.push(name);
      byDigest.set(digest, peers);
   }
   const shared = new Set(
      [...byDigest.values()].filter((n) => n.length > 1).flat(),
   );
   return shared.size === 0 ? NO_PEERS : { has: (n) => shared.has(n) };
}

interface Registered {
   read(): Promise<DigestPeers>;
   /** The answer once read; undefined until then. */
   known?: DigestPeers;
}

const byConfig = new WeakMap<MalloyConfig, Registered>();

/**
 * Record that `config`'s connections are `names` (an environment's): their
 * digests are read once, on first need, through `config`'s own lookup.
 */
export function recordDigestConnections(
   config: MalloyConfig,
   names: readonly string[],
): void {
   let pending: Promise<DigestPeers> | undefined;
   // No connections: none can share a digest, known without a read.
   if (names.length === 0) {
      byConfig.set(config, { read: async () => NO_PEERS, known: NO_PEERS });
      return;
   }
   const registered: Registered = {
      read: () =>
         (pending ??= digestPeersOf(names, async (name) => {
            const connection = await config.connections.lookupConnection(name);
            return await connection.getDigest();
         }).then((peers) => {
            registered.known = peers;
            return peers;
         })),
   };
   byConfig.set(config, registered);
}

/** `child` (a package's config) answers as `parent` (its environment's). */
export function inheritDigestConnections(
   child: MalloyConfig,
   parent: () => MalloyConfig,
): void {
   byConfig.set(child, {
      read: () => digestSharedConnections(parent()),
      get known() {
         return byConfig.get(parent())?.known;
      },
   });
}

/**
 * `config`'s digest-sharing connections, read now if not yet: every
 * connection for a config never recorded.
 */
export async function digestSharedConnections(
   config: MalloyConfig | undefined,
): Promise<DigestPeers> {
   const registered = config && byConfig.get(config);
   return registered ? registered.read() : ALL_PEERS;
}

/**
 * `config`'s digest-sharing connections as read so far: every connection
 * until they are read, or for a config never recorded. A bind awaits
 * {@link digestSharedConnections} first, so it reads the answer.
 */
export function digestSharedConnectionsOf(
   config: MalloyConfig | undefined,
): DigestPeers {
   const registered = config && byConfig.get(config);
   return registered?.known ?? ALL_PEERS;
}
