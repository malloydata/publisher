// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which configured connections may share a digest with another. A stored
 * table's content address is `makeDigest(digest, SQL)`, so two connections
 * with one digest address identical SQL alike, and an address alone does not
 * say which of them a table was built on.
 *
 * A connection's digest is read as builds and serves resolve it, never
 * guessed from its settings (drivers hash what they choose: BigQuery the
 * project a key names, MotherDuck the database name and not the token, Trino
 * a normalized server, Postgres a built connection string), but without
 * opening it: its host `fingerprint` from config when it has one, else the
 * driver's own `getDigest()`, with no credential hashed into it
 * (secret_free_digest.ts), on a connection constructed from its config and
 * never attached or connected (see `connectionDigestReaders`, connection.ts).
 * A connection whose digest takes I/O to read (one reached through a proxy
 * tunnel) is read through the environment's lookup, under a timeout.
 *
 * Fail closed, but narrowly: a connection whose digest cannot be read is a
 * peer of every connection it could collide with (one of its digest family,
 * and every fingerprinted one), never of the whole environment, and the
 * failure is not kept: the next read tries again. A config whose connections
 * were never recorded, or not read yet, is all peers. A manifest entry that
 * names no connection is never bound to a connection with a peer
 * (serve/bind.ts `connectionMismatch`).
 */

import type { MalloyConfig } from "@malloydata/malloy";

/** The connections that may share a digest with another. */
export interface DigestPeers {
   has(connectionName: string): boolean;
   /**
    * Whether `connectionName` is a peer only because a digest could not be
    * read: a read later may clear it, so a refusal for it is retryable.
    */
   unread?(connectionName: string): boolean;
}

/** Every connection a peer of every other: what is not known. */
export const ALL_PEERS: DigestPeers = {
   has: () => true,
   unread: () => true,
};

/** No connection shares a digest. */
export const NO_PEERS: DigestPeers = { has: () => false };

/** How long one connection's digest read may take before it counts as unread. */
export const DIGEST_READ_TIMEOUT_MS = 5_000;

/** One configured connection, as its digest is read. */
export interface DigestConnection {
   name: string;
   /**
    * What digests it could collide with share: its fingerprint's namespace
    * when it has one (`fingerprint`), else its driver's (a digest hashes the
    * driver's name first, so two families never collide).
    */
   family: string;
   /** Its digest, read without opening it where possible. */
   digest(): Promise<string>;
}

/** `promise`, or a rejection after `ms`. */
function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   return Promise.race([
      promise,
      new Promise<T>((_, reject) => {
         timer = setTimeout(
            () => reject(new Error(`digest read timed out after ${ms} ms`)),
            ms,
         );
      }),
   ]).finally(() => clearTimeout(timer));
}

/**
 * The peers among `connections`: those that share a read digest, and, for
 * each connection whose digest could not be read, it and every connection it
 * could collide with. `complete` is false when any read failed.
 */
export async function digestPeersOf(
   connections: readonly DigestConnection[],
   timeoutMs = DIGEST_READ_TIMEOUT_MS,
): Promise<{ peers: DigestPeers; complete: boolean }> {
   const byDigest = new Map<string, string[]>();
   const unreadFamilies = new Set<string>();
   const unreadNames = new Set<string>();
   await Promise.all(
      connections.map(async (c) => {
         try {
            const digest = await withTimeout(c.digest(), timeoutMs);
            if (typeof digest !== "string" || digest === "") {
               throw new Error("empty digest");
            }
            const names = byDigest.get(digest) ?? [];
            names.push(c.name);
            byDigest.set(digest, names);
         } catch {
            unreadFamilies.add(c.family);
            unreadNames.add(c.name);
         }
      }),
   );
   const shared = new Set(
      [...byDigest.values()].filter((n) => n.length > 1).flat(),
   );
   // An unread digest may equal one of its own family's, or any
   // fingerprint (a fingerprint is any string, read from config, never
   // unread).
   const collidesWithUnread = (c: DigestConnection) =>
      unreadFamilies.has(c.family) ||
      (unreadFamilies.size > 0 && c.family === FINGERPRINT_FAMILY);
   const suspect = new Set(
      connections.filter(collidesWithUnread).map((c) => c.name),
   );
   const complete = unreadNames.size === 0;
   if (shared.size === 0 && suspect.size === 0) {
      return { peers: NO_PEERS, complete };
   }
   return {
      peers: {
         has: (n) => shared.has(n) || suspect.has(n),
         unread: (n) => suspect.has(n) && !shared.has(n),
      },
      complete,
   };
}

/** The family of every fingerprinted connection ({@link DigestConnection}). */
export const FINGERPRINT_FAMILY = "fingerprint";

interface Registered {
   read(): Promise<DigestPeers>;
   /** The last answer read; undefined until one is. */
   known?: DigestPeers;
}

const byConfig = new WeakMap<MalloyConfig, Registered>();

/**
 * Record `config`'s connections (an environment's), each with how its digest
 * is read. A complete answer is kept; one with an unread digest is used until
 * the next read, which reads again.
 */
export function recordDigestConnections(
   config: MalloyConfig,
   connections: readonly DigestConnection[],
): void {
   // No connections: none can share a digest, known without a read.
   if (connections.length === 0) {
      byConfig.set(config, { read: async () => NO_PEERS, known: NO_PEERS });
      return;
   }
   let settled: Promise<DigestPeers> | undefined;
   let inFlight: Promise<DigestPeers> | undefined;
   const registered: Registered = {
      read: () => {
         if (settled) return settled;
         inFlight ??= digestPeersOf(connections).then(({ peers, complete }) => {
            registered.known = peers;
            inFlight = undefined;
            if (complete) settled = Promise.resolve(peers);
            return peers;
         });
         return inFlight;
      },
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
 * `config`'s digest-sharing connections, read now if not yet, or again if the
 * last read left a digest unread: every connection for a config never
 * recorded.
 */
export async function digestSharedConnections(
   config: MalloyConfig | undefined,
): Promise<DigestPeers> {
   const registered = config && byConfig.get(config);
   return registered ? registered.read() : ALL_PEERS;
}

/**
 * `config`'s digest-sharing connections as last read: every connection until
 * they are read, or for a config never recorded. A bind awaits
 * {@link digestSharedConnections} first, so it reads the answer.
 */
export function digestSharedConnectionsOf(
   config: MalloyConfig | undefined,
): DigestPeers {
   const registered = config && byConfig.get(config);
   return registered?.known ?? ALL_PEERS;
}
