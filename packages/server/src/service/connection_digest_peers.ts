// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which configured connections may share a digest with another. A stored
 * table's content address is `makeDigest(digest, SQL)`, so two connections
 * with one digest address identical SQL alike, and an address alone does not
 * say which of them a table was built on.
 *
 * A digest is the host's `fingerprint` when it sets one; otherwise the
 * driver's, which hashes only some of a connection's settings (BigQuery: its
 * project and setup SQL, never its credentials). Two connections are peers
 * when their fingerprints are equal, or, with none, when they agree on every
 * setting {@link DIGEST_SETTINGS} names for their type: a subset of what each
 * driver hashes, so every pair the drivers could hash alike is a pair here.
 * Fail closed: a manifest entry that names no connection is never bound to a
 * connection with a peer (serve/bind.ts `connectionMismatch`).
 *
 * The set is computed from the environment's connection configs when its
 * Malloy config is built, and a package's config inherits it.
 */

import type { MalloyConfig } from "@malloydata/malloy";
import type { components } from "../api";

type ApiConnection = components["schemas"]["Connection"];

/**
 * The settings each driver's digest hashes, at most: two connections of a type
 * that agree on these may share a digest. A type not listed (DuckDB and its
 * kin, whose digests name their own database) has peers only by fingerprint.
 */
const DIGEST_SETTINGS: Record<string, (c: ApiConnection) => unknown[]> = {
   postgres: (c) => [
      c.postgresConnection?.host,
      c.postgresConnection?.port,
      c.postgresConnection?.databaseName,
      c.postgresConnection?.connectionString,
   ],
   // The project alone: its credentials never enter the digest.
   bigquery: (c) => [c.bigqueryConnection?.defaultProjectId],
   mysql: (c) => [
      c.mysqlConnection?.host,
      c.mysqlConnection?.port,
      c.mysqlConnection?.database,
   ],
   snowflake: (c) => [
      c.snowflakeConnection?.account,
      c.snowflakeConnection?.database,
      c.snowflakeConnection?.schema,
   ],
   trino: (c) => [
      c.trinoConnection?.server,
      c.trinoConnection?.port,
      c.trinoConnection?.catalog,
      c.trinoConnection?.schema,
   ],
   presto: (c) => [
      c.trinoConnection?.server,
      c.trinoConnection?.port,
      c.trinoConnection?.catalog,
      c.trinoConnection?.schema,
   ],
   databricks: (c) => [
      c.databricksConnection?.host,
      c.databricksConnection?.path,
      c.databricksConnection?.defaultCatalog,
      c.databricksConnection?.defaultSchema,
   ],
   sqlserver: (c) => [
      c.sqlserverConnection?.server,
      c.sqlserverConnection?.port,
      c.sqlserverConnection?.database,
      c.sqlserverConnection?.instanceName,
   ],
};

/** What two peers agree on, or undefined for a connection with none. */
function digestIdentityOf(c: ApiConnection): string | undefined {
   if (c.fingerprint) return `fingerprint\u0000${c.fingerprint}`;
   const settings = c.type ? DIGEST_SETTINGS[c.type] : undefined;
   if (!settings) return undefined;
   return JSON.stringify([c.type, ...settings(c).map((v) => v ?? null)]);
}

/** The names of `connections` that may share a digest with another of them. */
export function digestSharedConnectionNames(
   connections: readonly ApiConnection[],
): ReadonlySet<string> {
   const byIdentity = new Map<string, string[]>();
   for (const c of connections) {
      const identity = digestIdentityOf(c);
      if (identity === undefined || !c.name) continue;
      const names = byIdentity.get(identity) ?? [];
      names.push(c.name);
      byIdentity.set(identity, names);
   }
   return new Set([...byIdentity.values()].filter((n) => n.length > 1).flat());
}

const sharedByConfig = new WeakMap<MalloyConfig, () => ReadonlySet<string>>();

/** Record `config`'s digest-sharing connections (an environment's). */
export function recordDigestSharedConnections(
   config: MalloyConfig,
   shared: ReadonlySet<string>,
): void {
   sharedByConfig.set(config, () => shared);
}

/** `child` (a package's config) reads `parent`'s set. */
export function inheritDigestSharedConnections(
   child: MalloyConfig,
   parent: () => MalloyConfig,
): void {
   sharedByConfig.set(child, () => digestSharedConnectionsOf(parent()));
}

/** The connections of `config` that may share a digest with another. */
export function digestSharedConnectionsOf(
   config: MalloyConfig | undefined,
): ReadonlySet<string> {
   return (config && sharedByConfig.get(config)?.()) || new Set();
}
