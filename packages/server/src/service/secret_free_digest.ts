// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A connection's digest with no credential hashed into it.
 *
 * A digest is hashed into every stored table's address, which is on the wire,
 * in the run store and in logs. It is an unsalted hash of the driver's
 * inputs, so an input that holds a credential lets anyone who knows the other
 * inputs test guesses at it offline. Four drivers hash free text a
 * configuration can put a credential in:
 *
 * | Driver     | Free text it hashes            | Credential it can carry            |
 * |------------|--------------------------------|------------------------------------|
 * | postgres   | `connectionString`, `setupSQL` | the password, in the userinfo or a `password=` |
 * | duckdb     | `databasePath`, `setupSQL`     | `CREATE SECRET` values, secret settings, credentialed URLs |
 * | databricks | `setupSQL`                     | a secret setting                   |
 * | trino      | `server`, `setupSQL`           | a password in the server URL       |
 *
 * For those, the digest is the driver's own, recomputed from the same inputs
 * with each credential replaced by a fixed mark ({@link withoutSecrets}). An
 * input that holds no credential is hashed as it is, so a connection whose
 * inputs held none keeps the digest, and the stored tables, it has. Every
 * other input (host, port, database, user, catalog) still distinguishes one
 * dataset from another. The other drivers hash no credential (MySQL, SQL
 * Server, Snowflake, BigQuery, MotherDuck's database path, DuckLake's and the
 * Publisher proxy's own digests) and keep theirs.
 *
 * Only a connection whose `getDigest` is its driver's own is recomputed: a
 * subclass that defines its own digest (DuckLake's), or an instance whose
 * digest was already set (a fingerprint), is left alone.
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

/** A setting whose value is a credential: an access key, secret, token, password or connection string. */
const SECRET_SETTING =
   /pass(word)?|pwd|secret|token|credential|connection_?string|sas|(^|[_.])(api_?)?key(_?id)?([_.]|$)/i;

/** The `CREATE SECRET` parameters whose values say where data is, never how to sign in to it. */
const LOCATING_SECRET_PARAMETERS = new Set([
   "type",
   "provider",
   "scope",
   "region",
   "endpoint",
   "url_style",
   "use_ssl",
   "account_name",
   "chain",
]);

const QUOTED = String.raw`'(?:[^']|'')*'|"(?:[^"]|"")*"`;

/**
 * `text` with every credential it can carry replaced by a fixed mark, and
 * otherwise exactly as it was: a URL's userinfo password and signed or token
 * query parameters, a `password=`, `token=` or like keyword value, a PEM
 * private key, each value of a SQL `CREATE SECRET` but the ones that locate
 * data, and the value a SQL `SET` or `PRAGMA` gives a secret setting.
 */
export function withoutSecrets(text: string): string {
   return statements(redactSignedUrlParams(redactConnectionSecretShapes(text)))
      .map(statementWithoutSecrets)
      .join("");
}

function statementWithoutSecrets(text: string): string {
   // Whitespace and comments before the statement are kept, not read.
   const lead = /^(?:\s|--[^\n]*(?:\n|$))*/.exec(text)![0];
   const statement = text.slice(lead.length);
   if (
      /^create\s+(?:or\s+replace\s+)?(?:(?:persistent|temporary|temp)\s+)?secret\b/i.test(
         statement,
      )
   ) {
      // Each `name value` pair: any value but a locating one is a credential
      // (KEY_ID, SECRET, SESSION_TOKEN, CONNECTION_STRING, CLIENT_SECRET, ...).
      return (
         lead +
         statement.replace(
            new RegExp(String.raw`(\b(\w+)\s+)(${QUOTED})`, "g"),
            (whole, prefix: string, name: string) =>
               LOCATING_SECRET_PARAMETERS.has(name.toLowerCase())
                  ? whole
                  : `${prefix}'${MARK}'`,
         )
      );
   }
   const setting =
      /^((?:set|pragma)\s+(?:(?:global|session|local|variable)\s+)?([\w.]+))[\s\S]*?(;?\s*)$/i.exec(
         statement,
      );
   if (setting && SECRET_SETTING.test(setting[2])) {
      return `${lead}${setting[1]} = '${MARK}'${setting[3]}`;
   }
   return text;
}

/** `sql` split after each `;` outside quotes and comments, every character kept. */
function statements(sql: string): string[] {
   const out: string[] = [];
   let start = 0;
   let quote: string | undefined;
   for (let i = 0; i < sql.length; i++) {
      const ch = sql[i];
      if (quote) {
         if (ch === quote) quote = undefined;
      } else if (ch === "'" || ch === '"') {
         quote = ch;
      } else if (ch === "-" && sql[i + 1] === "-") {
         while (i < sql.length && sql[i] !== "\n") i++;
      } else if (ch === ";") {
         out.push(sql.slice(start, i + 1));
         start = i + 1;
      }
   }
   if (start < sql.length) out.push(sql.slice(start));
   return out;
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
 * credential replaced; undefined when its driver hashes none.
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
         secretFree(c.setupSQL),
      ];
   }
   if (digestOf === DuckDBConnection.prototype.getDigest) {
      const c = connection as unknown as {
         digestDatabasePath: string;
         digestWorkingDirectory?: string;
         digestSetupSQL?: string;
      };
      return [
         "duckdb",
         secretFree(c.digestDatabasePath),
         c.digestWorkingDirectory,
         secretFree(c.digestSetupSQL),
      ];
   }
   if (digestOf === DatabricksConnection.prototype.getDigest) {
      const { host, path, defaultCatalog, defaultSchema, setupSQL } = (
         connection as unknown as {
            config: {
               host?: string;
               path?: string;
               defaultCatalog?: string;
               defaultSchema?: string;
               setupSQL?: string;
            };
         }
      ).config;
      return [
         "databricks",
         host,
         path,
         defaultCatalog,
         defaultSchema,
         secretFree(setupSQL),
      ];
   }
   if (digestOf === TrinoConnection.prototype.getDigest) {
      const c = connection as unknown as {
         setupSQL?: string;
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
         secretFree(c.setupSQL),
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
