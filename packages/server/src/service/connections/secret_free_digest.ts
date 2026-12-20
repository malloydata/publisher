// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A connection's digest with no credential hashed into it.
 *
 * A digest is hashed into every stored table's address, which is on the wire,
 * in the run store and in logs. It is an unsalted hash of the driver's
 * inputs, so an input that holds a credential lets anyone who knows the other
 * inputs test guesses at it offline. Four drivers hash text a configuration
 * can put a credential in:
 *
 * | Driver     | Text it hashes                 | What Publisher hashes instead               |
 * |------------|--------------------------------|---------------------------------------------|
 * | postgres   | `connectionString`             | the string with its password and secret parameters masked |
 * | duckdb     | `databasePath`, `setupSQL`     | the path, credentials masked; no `setupSQL` |
 * | databricks | `setupSQL`                     | no `setupSQL`                               |
 * | trino      | `server`, `setupSQL`           | the server URL, password masked; no `setupSQL` |
 *
 * A user's `setupSQL` is SQL, which can spell a credential in more ways than
 * any mask can follow, so it is never hashed: editing it moves no address.
 * Postgres's `setupSQL` is Publisher's own `statement_timeout` (no user
 * setupSQL reaches a Postgres connection) and is hashed as it is. MySQL's is
 * Publisher's own session setup, the same on every connection, and is left
 * out, so a MySQL connection keeps the digest it had before it carried one. Every
 * other input (host, port, database, user, path, catalog) still distinguishes
 * one dataset from another, and an input that holds no credential is hashed
 * as it is, so a connection with neither keeps the digest, and the stored
 * tables, it has. The other drivers hash no credential and no user setupSQL
 * (SQL Server, Snowflake, BigQuery, DuckLake's and the Publisher
 * proxy's own digests, and a proxied Postgres connection's, set where it is
 * built) and keep theirs.
 *
 * Only a connection whose `getDigest` is its driver's own is recomputed: a
 * subclass that defines its own digest (DuckLake's), or an instance whose
 * digest was already set (a fingerprint, a proxied Postgres connection), is
 * left alone.
 */

import { DatabricksConnection } from "@malloydata/db-databricks";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MySQLConnection } from "@malloydata/db-mysql";
import { PostgresConnection } from "@malloydata/db-postgres";
import { TrinoConnection } from "@malloydata/db-trino";
import { type Connection, makeDigest } from "@malloydata/malloy";
import { DIGEST_SECRET_SETTING, redactSecrets } from "../../redaction";

type DigestPart = string | undefined;

/** What replaces a credential in a digest input. */
const MARK = "***";

/**
 * `text` with every credential it can carry replaced by a fixed mark, and
 * otherwise exactly as it was: a URL's userinfo password and signed or token
 * query parameters, a `password=`, `token=` or like keyword value, and a PEM
 * private key.
 */
export function withoutSecrets(text: string): string {
   return redactSecrets(text, "digest");
}

/**
 * A Postgres connection string with the value of each secret-named parameter
 * masked, each parameter read as node-postgres reads it
 * (`pg-connection-string`, which parses any string not starting with `/` as
 * a URL, scheme or not): its name and value decoded as `URLSearchParams`
 * decodes them (`pass%77ord` is `password`, `+` is a space), after the same
 * re-encoding of spaces and malformed escapes. Inside `options`, in the query
 * or in the keyword form, each `-c name=value` or `--name=value` switch that
 * sets a secret-named setting is masked too. Anything else is kept exactly as
 * written.
 */
export function postgresParametersWithoutSecrets(
   connectionString: string,
): string {
   const text = /^[a-z][a-z0-9+.-]*:\/\//i.test(connectionString)
      ? connectionString
      : // The keyword form: `options='-c app.secret=x'`, `options=-c\ app.secret=x`.
        connectionString.replace(
           /(\boptions\s*=\s*)('(?:\\.|[^'\\])*'|(?:\\.|\S)+)/gi,
           (_whole, prefix: string, value: string) =>
              prefix + optionsWithoutSecrets(value),
        );
   // A socket path, which node-postgres does not read parameters from.
   if (text.startsWith("/")) return text;
   const query = text.indexOf("?");
   if (query < 0) return text;
   const fragment = text.indexOf("#", query);
   const end = fragment < 0 ? text.length : fragment;
   // pg-connection-string re-encodes a string with a space or a malformed
   // escape before parsing it.
   const reencode = / |%[^a-f0-9]|%[a-f0-9][^a-f0-9]/i.test(connectionString);
   const parameters = text
      .slice(query + 1, end)
      .split("&")
      .map((parameter) => {
         const eq = parameter.indexOf("=");
         if (eq < 0) return parameter;
         const written = parameter.slice(0, eq);
         const read = searchParameter(parameter, reencode);
         if (read === undefined || isSecretName(read.name)) {
            return `${written}=${MARK}`;
         }
         if (read.name.toLowerCase() === "options") {
            const masked = optionsWithoutSecrets(read.value);
            return masked === read.value
               ? parameter
               : `${written}=${encodeURIComponent(masked)}`;
         }
         return parameter;
      });
   return text.slice(0, query + 1) + parameters.join("&") + text.slice(end);
}

/** One `name=value` query parameter as `URLSearchParams` reads it; undefined when it cannot be read. */
function searchParameter(
   parameter: string,
   reencode: boolean,
): { name: string; value: string } | undefined {
   try {
      const text = reencode
         ? encodeURI(parameter).replace(/%25(\d\d)/g, "%$1")
         : parameter;
      const entry = new URLSearchParams(text).entries().next();
      return entry.done
         ? undefined
         : { name: entry.value[0], value: entry.value[1] };
   } catch {
      return undefined;
   }
}

/** Whether a parameter or setting name names a credential; Postgres reads `-` in a switch's name as `_`. */
function isSecretName(name: string): boolean {
   return DIGEST_SECRET_SETTING.test(name.replace(/-/g, "_"));
}

/** libpq `options` with the value of each switch that sets a secret-named setting masked. */
function optionsWithoutSecrets(options: string): string {
   return options.replace(
      /((?:-c(?:\\?\s)*|--)([\w.-]+)\s*=\s*)((?:\\.|[^\s'])+)/g,
      (whole, prefix: string, name: string) =>
         isSecretName(name) ? `${prefix}${MARK}` : whole,
   );
}

function secretFree(part: DigestPart): DigestPart {
   return part === undefined ? undefined : withoutSecrets(part);
}

function portText(port: unknown): DigestPart {
   return port === undefined ? undefined : String(port);
}

/**
 * The inputs `connection`'s driver hashes for its digest, in its order, each
 * credential replaced and a user's setupSQL left out (`undefined`, as for a
 * connection with none); undefined when its driver hashes neither.
 *
 * Each driver's fields are read as its `getDigest` reads them;
 * secret_free_digest.spec.ts checks that a connection with no credential
 * hashes to the driver's own digest, so a driver release that changes them
 * fails it.
 */
export function secretFreeDigestParts(
   connection: Connection,
): DigestPart[] | undefined {
   const digestOf = connection.getDigest;
   if (digestOf === PostgresConnection.prototype.getDigest) {
      const c = connection as unknown as {
         configReader: unknown;
         setupSQL?: string;
      };
      // A config read per session is digested by the connection's name alone.
      if (typeof c.configReader === "function") return undefined;
      const config = c.configReader as {
         host?: string;
         port?: number;
         username?: string;
         databaseName?: string;
         connectionString?: string;
      };
      return [
         "postgres",
         config.host,
         portText(config.port),
         config.username,
         config.databaseName,
         secretFree(
            config.connectionString === undefined
               ? undefined
               : postgresParametersWithoutSecrets(config.connectionString),
         ),
         c.setupSQL,
      ];
   }
   if (digestOf === DuckDBConnection.prototype.getDigest) {
      const c = connection as unknown as {
         digestDatabasePath: string;
         digestWorkingDirectory?: string;
      };
      return [
         "duckdb",
         secretFree(c.digestDatabasePath),
         c.digestWorkingDirectory,
         undefined,
      ];
   }
   if (digestOf === MySQLConnection.prototype.getDigest) {
      const { host, port, user, database } = (
         connection as unknown as {
            config: {
               host?: string;
               port?: number;
               user?: string;
               database?: string;
            };
         }
      ).config;
      return ["mysql", host, portText(port), user, database, undefined];
   }
   if (digestOf === DatabricksConnection.prototype.getDigest) {
      const { host, path, defaultCatalog, defaultSchema } = (
         connection as unknown as {
            config: {
               host?: string;
               path?: string;
               defaultCatalog?: string;
               defaultSchema?: string;
            };
         }
      ).config;
      return [
         "databricks",
         host,
         path,
         defaultCatalog,
         defaultSchema,
         undefined,
      ];
   }
   if (digestOf === TrinoConnection.prototype.getDigest) {
      const c = connection as unknown as {
         connectionConfig: {
            server?: string;
            port?: number;
            catalog?: string;
            schema?: string;
            user?: string;
         };
      };
      const { server, port, catalog, schema, user } = c.connectionConfig;
      return [
         "trino",
         secretFree(server),
         portText(port),
         catalog,
         schema,
         user,
         undefined,
      ];
   }
   return undefined;
}

/**
 * `connection`'s digest with no credential hashed into it
 * ({@link secretFreeDigestParts}); undefined when its driver's own digest
 * hashes none, so it stands.
 */
export function secretFreeDigest(connection: Connection): string | undefined {
   const parts = secretFreeDigestParts(connection);
   return parts === undefined ? undefined : makeDigest(...parts);
}

/**
 * The D3 digest of `connection`: its driver's digest with no credential
 * hashed into it ({@link secretFreeDigest}), else the driver's own where that
 * hashes none. Read it from the connection as its driver built it, before
 * `applyConnectionFingerprint` replaces `getDigest` with the host's
 * fingerprint, which a stored identity (address/stored_identity.ts) never reads.
 */
export function driverDigestOf(connection: Connection): string {
   return secretFreeDigest(connection) ?? connection.getDigest();
}

/** Where {@link recordDriverDigest} keeps a connection's driver digest: a field of the instance. */
const DRIVER_DIGEST = Symbol("publisher.driverDigest");

type DigestCarrier = Connection & { [DRIVER_DIGEST]?: string };

/**
 * Keep `connection`'s {@link driverDigestOf} on the instance, read now:
 * called by `applyConnectionFingerprint` before it replaces `getDigest`.
 * A connection already recorded keeps its first reading.
 */
export function recordDriverDigest(connection: Connection): void {
   // Once: a second call, after the override, would read the fingerprint.
   if ((connection as DigestCarrier)[DRIVER_DIGEST] !== undefined) return;
   (connection as DigestCarrier)[DRIVER_DIGEST] = driverDigestOf(connection);
}

/**
 * `connection`'s driver digest as {@link recordDriverDigest} kept it before
 * any fingerprint replaced `getDigest`; for a connection never passed
 * through it, whose `getDigest` is still its driver's, read now.
 */
export function recordedDriverDigest(connection: Connection): string {
   return (
      (connection as DigestCarrier)[DRIVER_DIGEST] ?? driverDigestOf(connection)
   );
}
