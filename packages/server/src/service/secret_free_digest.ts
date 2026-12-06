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
 * setupSQL reaches a Postgres connection) and is hashed as it is. Every
 * other input (host, port, database, user, path, catalog) still distinguishes
 * one dataset from another, and an input that holds no credential is hashed
 * as it is, so a connection with neither keeps the digest, and the stored
 * tables, it has. The other drivers hash no credential and no user setupSQL
 * (MySQL, SQL Server, Snowflake, BigQuery, DuckLake's and the Publisher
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
import { PostgresConnection } from "@malloydata/db-postgres";
import { TrinoConnection } from "@malloydata/db-trino";
import { type Connection, makeDigest } from "@malloydata/malloy";
import {
   redactConnectionSecretShapes,
   redactSignedUrlParams,
} from "../pg_helpers";

type DigestPart = string | undefined;

/** What replaces a credential in a digest input. */
const MARK = "***";

/** A parameter or setting name whose value is a credential: an access key, secret, token, password or connection string. */
const SECRET_SETTING =
   /pass(word)?|pwd|secret|token|credential|connection_?string|sas|(^|[_.])(api_?)?key(_?id)?([_.]|$)/i;

/**
 * `text` with every credential it can carry replaced by a fixed mark, and
 * otherwise exactly as it was: a URL's userinfo password and signed or token
 * query parameters, a `password=`, `token=` or like keyword value, and a PEM
 * private key.
 */
export function withoutSecrets(text: string): string {
   return redactSignedUrlParams(redactConnectionSecretShapes(text));
}

/**
 * A Postgres connection string with the value of each secret-named parameter
 * masked, read as libpq reads it: a URL's query parameter by its
 * percent-decoded name (`pass%77ord` is `password`), and inside `options`,
 * in either form, each `-c name=value` or `--name=value` switch that sets a
 * secret-named setting. Anything else is kept exactly as written.
 */
export function postgresParametersWithoutSecrets(
   connectionString: string,
): string {
   if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(connectionString)) {
      // The keyword form: `options='-c app.secret=x'` or `options=-capp.secret=x`.
      return connectionString.replace(
         /(\boptions\s*=\s*)('(?:\\.|[^'\\])*'|\S+)/gi,
         (_whole, prefix: string, value: string) =>
            prefix + optionsWithoutSecrets(value),
      );
   }
   const query = connectionString.indexOf("?");
   if (query < 0) return connectionString;
   const fragment = connectionString.indexOf("#", query);
   const end = fragment < 0 ? connectionString.length : fragment;
   const parameters = connectionString
      .slice(query + 1, end)
      .split("&")
      .map((parameter) => {
         const eq = parameter.indexOf("=");
         if (eq < 0) return parameter;
         const name = percentDecoded(parameter.slice(0, eq));
         const value = parameter.slice(eq + 1);
         if (SECRET_SETTING.test(name)) {
            return `${parameter.slice(0, eq)}=${MARK}`;
         }
         if (name.toLowerCase() === "options") {
            const decoded = percentDecoded(value);
            const masked = optionsWithoutSecrets(decoded);
            return masked === decoded
               ? parameter
               : `${parameter.slice(0, eq)}=${encodeURIComponent(masked)}`;
         }
         return parameter;
      });
   return (
      connectionString.slice(0, query + 1) +
      parameters.join("&") +
      connectionString.slice(end)
   );
}

/** libpq `options` with the value of each switch that sets a secret-named setting masked. */
function optionsWithoutSecrets(options: string): string {
   return options.replace(
      /((?:-c\s*|--)([\w.-]+)\s*=\s*)((?:\\.|[^\s'])+)/g,
      (whole, prefix: string, name: string) =>
         SECRET_SETTING.test(name) ? `${prefix}${MARK}` : whole,
   );
}

/** `text` percent-decoded, or as written when it does not decode. */
function percentDecoded(text: string): string {
   try {
      return decodeURIComponent(text);
   } catch {
      return text;
   }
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
