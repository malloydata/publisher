// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Unit contract for the build-scoped credential primitives: the SQL a build
// session issues to (a) RW-attach a destination DuckLake and (b) federate a
// source warehouse for a native query-passthrough. `runSQL` is stubbed so no
// live warehouse / catalog is touched — this pins the SQL *shape* (handles,
// secret scoping, read-only-ness, escaping); live behavior is the measured
// spike's job.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync, statSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import * as sinon from "sinon";
import tls from "tls";
import type { components } from "../../api";
import { attachDuckLakeReadWrite } from "./connection";
import { federateSourceForPassthrough as federateOnce } from "./types";
import { FEDERATED_SOURCE_ALIAS_PREFIX } from "./types/postgres";
import {
   ambientTrustBundlePath,
   buildProxiedPgAttachString,
   pgAttachSecretName,
   pgConninfoPair,
   withUtcSessions,
   pgConninfoParams,
} from "./postgres_conninfo";
import { ConnectionError } from "../../errors";
import { logger } from "../../logger";
import { classifyBuildError } from "../materialization/run/build_failure_class";
import { installSettings } from "../../test_helpers/settings_env";
import { allowedFilesForLockdown } from "../duckdb/duckdb_lockdown";

/**
 * A real in-memory DuckDB connection with runSQL stubbed to capture SQL. A
 * Postgres attach's sessions report `zones`, one for each attach; the read of an
 * undefined one fails.
 */
function stubbedConnection(zones: (string | undefined)[] = ["UTC"]): {
   conn: DuckDBConnection;
   sql: string[];
} {
   const conn = new DuckDBConnection("build", ":memory:");
   const sql: string[] = [];
   sinon.stub(conn, "runSQL").callsFake(async (q: string) => {
      sql.push(q);
      const read = q.includes("current_setting");
      const zone = read ? zones.shift() : undefined;
      if (read && zone === undefined) throw new Error("permission denied");
      const rows = read ? [{ zone }] : [];
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      return { rows, totalRows: rows.length, runStats: {} } as any;
   });
   return { conn, sql };
}

/** Runs `fn` with NODE_EXTRA_CA_CERTS set to `value` (unset when undefined). */
const withCaBundle = (
   value: string | undefined,
   fn: () => void | Promise<void>,
) => withEnv("NODE_EXTRA_CA_CERTS", value, fn);

/** Runs `fn` with the variable `name` set to `value` (unset when undefined). */
async function withEnv(
   name: string,
   value: string | undefined,
   fn: () => void | Promise<void>,
): Promise<void> {
   const prev = process.env[name];
   if (value === undefined) delete process.env[name];
   else process.env[name] = value;
   try {
      await fn();
   } finally {
      if (prev === undefined) delete process.env[name];
      else process.env[name] = prev;
   }
}

/** A federated Postgres source's alias: the reserved prefix and 96 random bits. */
const FEDERATED_ALIAS = new RegExp(
   `^${FEDERATED_SOURCE_ALIAS_PREFIX}[0-9a-f]{24}$`,
);

const SERVICE_ACCOUNT = JSON.stringify({
   type: "service_account",
   project_id: "sa-project",
   private_key: "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----",
   client_email: "svc@sa-project.iam.gserviceaccount.com",
});

/**
 * {@link federateOnce}, its handle closed after the case: a Postgres
 * source's federation holds a reservation of its database's sessions until
 * its handle is closed, as a build session closes it.
 */
const opened: { close?: () => Promise<void> }[] = [];
async function federateSourceForPassthrough(
   ...args: Parameters<typeof federateOnce>
): ReturnType<typeof federateOnce> {
   const handle = await federateOnce(...args);
   opened.push(handle);
   return handle;
}
afterEach(async () => {
   // Every handle is closed, then a close that failed is reported.
   const failures: unknown[] = [];
   for (const handle of opened.splice(0)) {
      await handle.close?.().catch((error: unknown) => failures.push(error));
   }
   if (failures.length > 0) {
      throw new AggregateError(failures, "a federated handle did not close");
   }
});

describe("federateSourceForPassthrough", () => {
   it("bigquery: creates a project-scoped SECRET, attaches the project with it, and returns the alias as handle", async () => {
      const { conn, sql } = stubbedConnection();
      const result = await federateSourceForPassthrough(conn, "bigquery", {
         name: "src_bq",
         bigqueryConnection: {
            defaultProjectId: "cfg-project",
            serviceAccountKeyJson: SERVICE_ACCOUNT,
         } as components["schemas"]["BigqueryConnection"],
      });
      expect(result.sourceType).toBe("bigquery");
      expect(result.handle).toMatch(FEDERATED_ALIAS);
      // The alias is internal: a message that echoes it names the connection.
      expect(result.privateAlias).toBe(result.handle);
      const secret = sql.find((s) => s.includes("CREATE OR REPLACE SECRET"));
      expect(secret).toBeDefined();
      expect(secret).toContain("TYPE BIGQUERY");
      expect(secret).toContain("SCOPE 'bq://sa-project'");
      expect(secret).toContain("SERVICE_ACCOUNT_JSON");
      // The source attached under the alias with its secret, which the
      // attachment keeps once enable_external_access is false, and read-write
      // (the labelled read runs bigquery_execute, refused on a read-only
      // attachment).
      const attach = sql.find((s) => s.startsWith("ATTACH"));
      expect(attach).toBe(
         `ATTACH 'project=sa-project' AS "${result.handle}" (TYPE bigquery, ` +
            `SECRET secret_bigquery_src_bq);`,
      );
   });

   it("bigquery: points the extension at the host's CA bundle before the attach, and allows that one file through the lockdown", async () => {
      const bundle = join(mkdtempSync(join(tmpdir(), "bq-ca-")), "ca.pem");
      writeFileSync(bundle, "");
      const prev = process.env.SSL_CERT_FILE;
      process.env.SSL_CERT_FILE = bundle;
      try {
         const { conn, sql } = stubbedConnection();
         await federateSourceForPassthrough(conn, "bigquery", {
            name: "src_bq",
            bigqueryConnection: {
               defaultProjectId: "cfg-project",
               serviceAccountKeyJson: SERVICE_ACCOUNT,
            } as components["schemas"]["BigqueryConnection"],
         });
         // Set before the ATTACH, which keeps the HTTP settings it was made
         // with; under the lockdown the extension does not look for one.
         const set = sql.findIndex((s) =>
            s.startsWith("SET bq_curl_ca_bundle_path"),
         );
         expect(sql[set]).toBe(`SET bq_curl_ca_bundle_path = '${bundle}'`);
         expect(set).toBeLessThan(sql.findIndex((s) => s.startsWith("ATTACH")));
         expect(allowedFilesForLockdown(conn)).toEqual([bundle]);
      } finally {
         if (prev === undefined) delete process.env.SSL_CERT_FILE;
         else process.env.SSL_CERT_FILE = prev;
      }
   });

   it("snowflake: creates a SECRET and returns the secret name as handle (no ATTACH)", async () => {
      const { conn, sql } = stubbedConnection();
      const result = await federateSourceForPassthrough(conn, "snowflake", {
         name: "src_sf",
         snowflakeConnection: {
            account: "acct",
            username: "user",
            password: "p'wd",
            database: "DB",
            warehouse: "WH",
         } as components["schemas"]["SnowflakeConnection"],
      });
      expect(result.sourceType).toBe("snowflake");
      expect(result.handle).toBe("secret_snowflake_src_sf");
      const secret = sql.find((s) => s.includes("CREATE OR REPLACE SECRET"));
      expect(secret).toContain("TYPE snowflake");
      expect(secret).toContain("ACCOUNT 'acct'");
      // Single quotes in a value are doubled (escapeSQL).
      expect(secret).toContain("PASSWORD 'p''wd'");
      expect(sql.some((s) => s.includes("ATTACH"))).toBe(false);
   });

   it("snowflake: federates a KEY PAIR connection", async () => {
      // Requiring a password made every key-pair connection unbuildable into a
      // storage destination though it queries fine live — and key-pair is where
      // Snowflake is steering programmatic access.
      const { conn, sql } = stubbedConnection();
      const result = await federateSourceForPassthrough(conn, "snowflake", {
         name: "src_sf_kp",
         snowflakeConnection: {
            account: "acct",
            username: "user",
            privateKey:
               "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----",
            privateKeyPass: "pass'phrase",
            warehouse: "WH",
         } as components["schemas"]["SnowflakeConnection"],
      });
      expect(result.sourceType).toBe("snowflake");
      const secret = sql.find((s) => s.includes("CREATE OR REPLACE SECRET"));
      expect(secret).toContain("AUTH_TYPE 'key_pair'");
      expect(secret).toContain("PRIVATE KEY-----");
      expect(secret).toContain("PRIVATE_KEY_PASSWORD 'pass''phrase'");
      // No BARE password field — not even an empty one, which is what the
      // extension rejects alongside a key pair. Anchored to the start of the
      // emitted line: an unanchored "PASSWORD '" also matches inside
      // PRIVATE_KEY_PASSWORD and would fail on a correct secret.
      expect(secret).not.toContain("\n   PASSWORD '");
   });

   it("snowflake: omits DATABASE from the secret when the connection has none", async () => {
      // A database-less connection is now loadable and queryable, so it can also
      // reach a `storage=` build. The secret simply carries no DATABASE, which
      // means the passthrough session has no current database and any SQL run
      // through it must name tables in full. Pinned so the emitted secret is a
      // deliberate shape rather than an accident of the conditional spread: an
      // empty `DATABASE ''` line would be worse than its absence, since the
      // extension would take it as a real (empty) database name.
      const { conn, sql } = stubbedConnection();
      await federateSourceForPassthrough(conn, "snowflake", {
         name: "src_sf_nodb",
         snowflakeConnection: {
            account: "acct",
            username: "user",
            password: "pwd",
            warehouse: "WH",
         } as components["schemas"]["SnowflakeConnection"],
      });
      const secret = sql.find((s) => s.includes("CREATE OR REPLACE SECRET"))!;
      expect(secret).not.toContain("DATABASE");
      expect(secret).toContain("WAREHOUSE 'WH'");
   });

   it("snowflake: normalizes a single-line private key, as the live path does", async () => {
      // The shape that matters. A multi-line PEM is already valid, so a test
      // using one passes whether or not the key is normalized. A SINGLE-LINE key
      // is accepted by the live path (which normalizes at its own call site) and
      // is what a user pasting from a secret store actually supplies — and left
      // unreflowed, its header has no trailing newline, which makes Go's
      // pem.Decode return nil and the build fail on a key that queries fine.
      const { conn, sql } = stubbedConnection();
      const body = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQ".repeat(
         3,
      );
      await federateSourceForPassthrough(conn, "snowflake", {
         name: "src_sf_oneline",
         snowflakeConnection: {
            account: "acct",
            username: "user",
            privateKey: `-----BEGIN PRIVATE KEY-----${body}-----END PRIVATE KEY-----`,
         } as components["schemas"]["SnowflakeConnection"],
      });
      const secret = sql.find((s) => s.includes("CREATE OR REPLACE SECRET"))!;
      // Reflowed: a newline directly after the header rather than base64.
      expect(secret).toContain("-----BEGIN PRIVATE KEY-----\n");
      expect(secret).not.toContain(
         `-----BEGIN PRIVATE KEY-----${body.slice(0, 8)}`,
      );
   });

   it("snowflake: carries ROLE and SCHEMA so a build matches the live connection", async () => {
      // Both are folded into the Malloy connection's digest, i.e. they are part
      // of what identifies the connection. Dropping them runs the build under the
      // user's DEFAULT role while live queries use the configured one.
      const { conn, sql } = stubbedConnection();
      await federateSourceForPassthrough(conn, "snowflake", {
         name: "src_sf_role",
         snowflakeConnection: {
            account: "acct",
            username: "user",
            password: "pw",
            role: "REPORTING",
            schema: "ANALYTICS",
         } as components["schemas"]["SnowflakeConnection"],
      });
      const secret = sql.find((s) => s.includes("CREATE OR REPLACE SECRET"));
      expect(secret).toContain("ROLE 'REPORTING'");
      expect(secret).toContain("SCHEMA 'ANALYTICS'");
   });

   it("snowflake: refuses a connection carrying neither credential", async () => {
      const { conn } = stubbedConnection();
      await expect(
         federateSourceForPassthrough(conn, "snowflake", {
            name: "src_sf_none",
            snowflakeConnection: {
               account: "acct",
               username: "user",
            } as components["schemas"]["SnowflakeConnection"],
         }),
      ).rejects.toThrow(/privateKey or password is required/);
   });

   it("postgres: ATTACHes READ_ONLY under a fresh reserved alias, never the connection's name", async () => {
      const { conn, sql } = stubbedConnection();
      const result = await federateSourceForPassthrough(conn, "postgres", {
         name: "src_pg",
         postgresConnection: {
            host: "h",
            port: 5432,
            databaseName: "d",
            userName: "u",
            password: "pw",
         } as components["schemas"]["PostgresConnection"],
      });
      expect(result.sourceType).toBe("postgres");
      expect(result.handle).toMatch(FEDERATED_ALIAS);
      expect(result.privateAlias).toBe(result.handle);
      const attach = sql.find((s) => s.startsWith("ATTACH"));
      expect(attach).toBeDefined();
      // A plain ATTACH: under a fresh alias it has nothing to replace, and an
      // ATTACH OR REPLACE could substitute itself for a same-named attach.
      expect(attach).not.toContain("OR REPLACE");
      expect(attach).toContain(
         `AS "${result.handle}" (TYPE postgres, READ_ONLY, SECRET ${pgAttachSecretName(result.handle)})`,
      );
      expect(attach).not.toContain('"src_pg"');
      // The credential is in the secret, not in the attach path.
      expect(attach).not.toContain("pw");
      expect(attach).not.toContain("user=");
      expect(sql).toContain(
         `CREATE OR REPLACE TEMPORARY SECRET ${pgAttachSecretName(result.handle)} (TYPE postgres, USER 'u', PASSWORD 'pw');`,
      );
   });

   it("postgres: attaches again in UTC only where the sessions are in another zone", async () => {
      const postgresConnection = {
         host: "h",
         port: 5432,
         databaseName: "d",
         statementTimeoutMilliseconds: 5000,
      } as components["schemas"]["PostgresConnection"];
      const attaches = async (zones: (string | undefined)[]) => {
         const { conn, sql } = stubbedConnection(zones);
         const { close } = await federateSourceForPassthrough(
            conn,
            "postgres",
            {
               name: "src_pg",
               postgresConnection,
            },
         );
         // One build at a time on a database: give its sessions back.
         await close?.();
         return sql.filter((s) => /^(ATTACH|DETACH)/.test(s));
      };
      for (const zone of ["UTC", "Etc/UTC", "GMT", "UCT"]) {
         const [attach, ...rest] = await attaches([zone]);
         expect(attach).toContain("-c statement_timeout=5000");
         expect(attach).not.toContain("TimeZone");
         expect(rest).toEqual([]);
      }
      const [first, detach, second, ...rest] = await attaches([
         "America/Denver",
         "UTC",
      ]);
      expect(first).not.toContain("TimeZone");
      expect(detach).toStartWith("DETACH DATABASE ");
      expect(second).toContain("-c statement_timeout=5000 -c TimeZone=UTC");
      expect(rest).toEqual([]);
   });

   /** Federates a Postgres whose first read of the zone fails with `message`. */
   async function federateUnread(message: string) {
      const { conn, sql } = stubbedConnection([undefined]);
      const run = conn.runSQL.bind(conn);
      conn.runSQL = (async (q: string) => {
         if (q.includes("current_setting")) throw new Error(message);
         return run(q);
      }) as typeof run;
      const warn = sinon.stub(logger, "warn");
      try {
         const error = await federateSourceForPassthrough(
            conn,
            "postgres",
            {
               name: "src_pg",
               postgresConnection: {
                  host: "h",
                  port: 5432,
                  databaseName: "d",
               } as components["schemas"]["PostgresConnection"],
            },
            { classifyBuildError },
         ).then(
            () => undefined,
            (e: unknown) => e as Error,
         );
         const warned = (warn.args as unknown[][]).map(([, fields]) => fields);
         return { error, warned, sql };
      } finally {
         warn.restore();
      }
   }

   for (const message of [
      "Invalid Error: Failed to prepare COPY: ERROR:  permission denied for function current_setting",
      "Binder Error: Failed to prepare query: ERROR:  function current_setting(unknown) does not exist",
      'IO Error: Failed to fetch header for COPY: ERROR:  unrecognized configuration parameter "TimeZone"',
   ]) {
      it(`postgres: warns and builds as before where the server refuses the read of the zone: ${message}`, async () => {
         const { error, warned, sql } = await federateUnread(message);
         expect(error).toBeUndefined();
         expect(warned).toEqual([
            {
               code: "postgres_build_time_zone_unread",
               connection: "src_pg",
               error: message,
            },
         ]);
         expect(sql.filter((q) => q.startsWith("ATTACH"))).toHaveLength(1);
         expect(sql.filter((q) => q.startsWith("DETACH"))).toEqual([]);
      });
   }

   for (const message of [
      "Binder Error: Failed to prepare query: server closed the connection unexpectedly",
      'IO Error: Unable to connect to Postgres at "host=h password=hidden": connection to server at "h", port 5432 failed: server closed the connection unexpectedly',
      'IO Error: Unable to connect to Postgres at "host=h": connection to server at "h", port 5432 failed: Connection refused',
      'IO Error: Unable to connect to Postgres at "host=h": connection to server at "h", port 5432 failed: ERROR:  no more connections allowed',
      "Binder Error: Failed to prepare query: ERROR:  canceling statement due to statement timeout",
      "Binder Error: Failed to prepare query: FEHLER:  keine Berechtigung",
      "a wording nobody knows",
   ]) {
      it(`postgres: fails the build, to be tried again, where the read of the zone fails otherwise: ${message}`, async () => {
         const { error, warned, sql } = await federateUnread(message);
         expect(error).toBeInstanceOf(ConnectionError);
         expect(classifyBuildError(error)).toBe(true);
         expect(error?.message).toContain("'src_pg'");
         expect(error?.message).not.toContain("hidden");
         expect(warned).toEqual([]);
         expect(sql.filter((q) => q.startsWith("DETACH"))).toHaveLength(1);
      });
   }

   it("postgres: refuses sessions that cannot be opened in UTC, naming what to set", async () => {
      const config = {
         name: "src_pg",
         postgresConnection: {
            host: "h",
            port: 5432,
            databaseName: "d",
         } as components["schemas"]["PostgresConnection"],
      };
      const still = stubbedConnection(["America/Denver", "America/Denver"]);
      const refused = stubbedConnection(["America/Denver"]);
      const run = refused.conn.runSQL.bind(refused.conn);
      refused.conn.runSQL = (async (q: string) => {
         if (q.startsWith("ATTACH") && q.includes("TimeZone")) {
            throw new Error(
               `Unable to connect to Postgres at "host=h options='-c a.b=it\\'s -c TimeZone=UTC'": unsupported startup parameter: options`,
            );
         }
         return run(q);
      }) as typeof run;
      const unnamed = stubbedConnection(["", ""]);
      const unread = stubbedConnection(["America/Denver", undefined]);
      for (const [{ conn }, why] of [
         [still, "asked for UTC, they are in America/Denver"],
         [refused, "unsupported startup parameter: options"],
         [unnamed, "asked for UTC, they are in (not reported)"],
         [unread, "opening them in UTC failed (permission denied)"],
      ] as const) {
         const error = (await federateSourceForPassthrough(
            conn,
            "postgres",
            config,
         ).catch((e: unknown) => e)) as Error;
         expect(error.message).toContain("'src_pg'");
         expect(error.message).toContain(why);
         expect(error.message).not.toContain("a.b=");
         expect(error.message).toContain(
            "ALTER USER <user> SET timezone = 'UTC'",
         );
      }
   });

   /** The options a session of `conninfo`, sent in UTC, starts with. */
   const optionsInUtc = (conninfo: string) =>
      pgConninfoParams(withUtcSessions(conninfo))?.get("options");

   it("adds UTC to the options a session has, last", async () => {
      expect(withUtcSessions("host=h")).toBe(
         "host=h options='-c TimeZone=UTC'",
      );
      expect(optionsInUtc("host=h options='-c a.b=c' port=1")).toBe(
         "-c a.b=c -c TimeZone=UTC",
      );
      expect(optionsInUtc("postgres://h/d?options=-c%20timezone%3DJapan")).toBe(
         "-c timezone=Japan -c TimeZone=UTC",
      );
      for (const nested of [
         "host=h dbname='dbname=d options=-ca.b=c'",
         "host=h dbname='postgres://h/d?options=-ca.b%3Dc'",
         `postgres://h/${encodeURIComponent("dbname=d options=-ca.b=c")}`,
      ]) {
         expect(optionsInUtc(nested)).toBe("-ca.b=c -c TimeZone=UTC");
      }
      await withEnv("PGOPTIONS", "-c a.b=c", () => {
         expect(optionsInUtc("host=h")).toBe("-c a.b=c -c TimeZone=UTC");
         expect(optionsInUtc("host=h options=-cd.e=f")).toBe(
            "-cd.e=f -c TimeZone=UTC",
         );
      });
   });

   it("adds no options that would hide a libpq service's own", async () => {
      const refusesServices = () => {
         for (const conninfo of [
            "service=s",
            "postgres://h/d?service=s",
            "host=h dbname='dbname=d service=s'",
         ]) {
            expect(() => withUtcSessions(conninfo)).toThrow(
               "a libpq service, whose own options would be lost",
            );
         }
      };
      refusesServices();
      // libpq reads the service's options before the environment's.
      await withEnv("PGOPTIONS", "-c a.b=c", refusesServices);
      await withEnv("PGSERVICE", "s", () =>
         expect(() => withUtcSessions("host=h")).toThrow("a libpq service"),
      );
      expect(optionsInUtc("service=s options='-c a.b=c'")).toBe(
         "-c a.b=c -c TimeZone=UTC",
      );
   });

   it("postgres: names PGTZ where it holds the sessions in another zone", async () => {
      const { conn } = stubbedConnection(["Asia/Tokyo", "Asia/Tokyo"]);
      await withEnv("PGTZ", "Asia/Tokyo", async () => {
         const error = (await federateSourceForPassthrough(conn, "postgres", {
            name: "src_pg",
            postgresConnection: {
               host: "h",
               port: 5432,
               databaseName: "d",
            } as components["schemas"]["PostgresConnection"],
         }).catch((e: unknown) => e)) as Error;
         expect(error.message).toContain("Unset PGTZ");
         expect(error.message).not.toContain("ALTER USER");
      });
   });

   it("postgres: no federated alias equals a destination or connection name", async () => {
      // Names a deployment could configure, including ones shaped like the
      // alias itself.
      const configured = [
         "lake",
         "LAKE",
         "src_pg",
         "my-pg",
         "duckdb",
         FEDERATED_SOURCE_ALIAS_PREFIX,
         `${FEDERATED_SOURCE_ALIAS_PREFIX}0`,
         `${FEDERATED_SOURCE_ALIAS_PREFIX}${"0".repeat(24)}`,
      ];
      const seen = new Set<string>();
      for (const name of configured) {
         for (let i = 0; i < 10; i++) {
            const { conn } = stubbedConnection();
            const federated = await federateSourceForPassthrough(
               conn,
               "postgres",
               {
                  name,
                  postgresConnection: {
                     host: "h",
                     port: 5432,
                     databaseName: "d",
                  } as components["schemas"]["PostgresConnection"],
               },
            );
            // One build at a time on a database: give its sessions back.
            await federated.close?.();
            const { handle } = federated;
            expect(handle).toMatch(FEDERATED_ALIAS);
            for (const other of configured) {
               expect(handle.toLowerCase()).not.toBe(other.toLowerCase());
               // Nor the credential secret a destination's catalog attach
               // names from the destination's own name.
               expect(pgAttachSecretName(handle)).not.toBe(
                  pgAttachSecretName(other),
               );
            }
            seen.add(handle);
         }
      }
      // Fresh per federation, so two federations never share one.
      expect(seen.size).toBe(configured.length * 10);
   });

   it("postgres: a failed attach names the connection, never the internal alias", async () => {
      const conn = new DuckDBConnection("build", ":memory:");
      sinon.stub(conn, "runSQL").callsFake(async (q: string) => {
         if (q.startsWith("ATTACH")) {
            const alias = /AS "([^"]+)"/.exec(q)![1];
            throw new Error(`Binder Error: Database "${alias}" is unreachable`);
         }
         // eslint-disable-next-line @typescript-eslint/no-explicit-any
         return { rows: [], totalRows: 0, runStats: {} } as any;
      });
      const err = await federateSourceForPassthrough(conn, "postgres", {
         name: "src_pg",
         postgresConnection: {
            host: "h",
            port: 5432,
            databaseName: "d",
         } as components["schemas"]["PostgresConnection"],
      }).catch((e: unknown) => e);
      expect((err as Error).message).toBe(
         'Binder Error: Database "src_pg" is unreachable',
      );
   });

   it("postgres: dialect-quotes the alias whatever the connection's name (e.g. a hyphen)", async () => {
      const { conn, sql } = stubbedConnection();
      const result = await federateSourceForPassthrough(conn, "postgres", {
         name: "my-pg",
         postgresConnection: {
            host: "h",
            port: 5432,
            databaseName: "d",
            userName: "u",
            password: "pw",
         } as components["schemas"]["PostgresConnection"],
      });
      expect(result.handle).toMatch(FEDERATED_ALIAS);
      const attach = sql.find((s) => s.startsWith("ATTACH"));
      expect(attach).toContain(
         `AS "${result.handle}" (TYPE postgres, READ_ONLY, SECRET ${pgAttachSecretName(result.handle)})`,
      );
   });

   it("postgres: a proxied source is federated through its tunnel, not at its own host", async () => {
      const { conn, sql } = stubbedConnection();
      let closed = 0;
      let dialled: { host: string; port: number } | undefined;
      const openProxy = async (
         _proxy: components["schemas"]["ConnectionProxy"],
         target: { host: string; port: number },
      ) => {
         dialled = target;
         return {
            host: "127.0.0.1",
            port: 54321,
            close: async () => {
               closed += 1;
            },
            onClose: () => {},
         };
      };
      const result = await federateSourceForPassthrough(
         conn,
         "postgres",
         {
            name: "src_pg",
            postgresConnection: {
               host: "db.internal.example",
               port: 5432,
               databaseName: "d",
               userName: "u",
               password: "pw",
            } as components["schemas"]["PostgresConnection"],
            proxy: {
               type: "ssh",
               ssh: { host: "bastion.example", port: 22, username: "tunnel" },
            } as components["schemas"]["ConnectionProxy"],
         },
         { openProxy },
      );
      // The tunnel is opened to the database's own host:port …
      expect(dialled).toEqual({ host: "db.internal.example", port: 5432 });
      // … and the ATTACH dials the tunnel's local endpoint (`hostaddr`), keeping
      // the database's own name as `host` for SNI and the certificate check.
      const attach = sql.find((s) => s.startsWith("ATTACH"));
      expect(attach).toContain(
         "host=db.internal.example hostaddr=127.0.0.1 port=54321",
      );
      expect(attach).not.toContain("host=127.0.0.1");
      expect(attach).toContain("dbname=d");
      expect(attach).not.toContain("password=");
      // Encrypt without verifying by default (a force-SSL target must not be
      // refused for plaintext; the query path defaults the same way).
      expect(attach).toContain("sslmode=require");
      expect(result.handle).toMatch(FEDERATED_ALIAS);
      expect(attach).toContain(
         `AS "${result.handle}" (TYPE postgres, READ_ONLY, SECRET ${pgAttachSecretName(result.handle)})`,
      );
      // The handle carries the tunnel's close for the build session's finally.
      expect(result.close).toBeDefined();
      await result.close!();
      expect(closed).toBe(1);
   });

   it("postgres: a proxied attach that fails closes the tunnel it opened", async () => {
      const conn = new DuckDBConnection("build", ":memory:");
      sinon.stub(conn, "runSQL").callsFake(async (q: string) => {
         if (q.startsWith("ATTACH")) throw new Error("boom");
         // eslint-disable-next-line @typescript-eslint/no-explicit-any
         return { rows: [], totalRows: 0, runStats: {} } as any;
      });
      let closed = 0;
      const openProxy = async () => ({
         host: "127.0.0.1",
         port: 54321,
         close: async () => {
            closed += 1;
         },
         onClose: () => {},
      });
      await expect(
         federateSourceForPassthrough(
            conn,
            "postgres",
            {
               name: "src_pg",
               postgresConnection: {
                  host: "h",
                  port: 5432,
               } as components["schemas"]["PostgresConnection"],
               proxy: {
                  type: "ssh",
                  ssh: { host: "b", port: 22, username: "t" },
               } as components["schemas"]["ConnectionProxy"],
            },
            { openProxy },
         ),
      ).rejects.toThrow("boom");
      expect(closed).toBe(1);
   });

   it("postgres: a refusal between opening the tunnel and the attach closes the tunnel", async () => {
      const { conn, sql } = stubbedConnection();
      let closed = 0;
      const openProxy = async () => ({
         host: "127.0.0.1",
         port: 54321,
         close: async () => {
            closed += 1;
         },
         onClose: () => {},
      });
      // verify-ca with no trusted bundle is refused AFTER the tunnel is open and
      // BEFORE any ATTACH: the tunnel must not be stranded by that refusal.
      await withCaBundle(undefined, async () => {
         await expect(
            federateSourceForPassthrough(
               conn,
               "postgres",
               {
                  name: "src_pg",
                  postgresConnection: {
                     host: "h",
                     port: 5432,
                     sslmode: "verify-ca",
                  } as components["schemas"]["PostgresConnection"],
                  proxy: {
                     type: "ssh",
                     ssh: { host: "b", port: 22, username: "t" },
                  } as components["schemas"]["ConnectionProxy"],
               },
               { openProxy },
            ),
         ).rejects.toThrow(/NODE_EXTRA_CA_CERTS/);
      });
      expect(sql.find((s) => s.startsWith("ATTACH"))).toBeUndefined();
      expect(closed).toBe(1);
   });

   it("postgres: an unproxied source still attaches at its own host, with no tunnel to close", async () => {
      const { conn, sql } = stubbedConnection();
      const result = await federateSourceForPassthrough(conn, "postgres", {
         name: "src_pg",
         postgresConnection: {
            host: "h",
            port: 5432,
         } as components["schemas"]["PostgresConnection"],
      });
      expect(sql.find((s) => s.startsWith("ATTACH"))).toContain(
         "host=h port=5432",
      );
      // Its close gives back the session reservation, and opens nothing.
      expect(typeof result.close).toBe("function");
      await result.close?.();
   });

   it("rejects a source type with no native passthrough", async () => {
      const { conn } = stubbedConnection();
      await expect(
         federateSourceForPassthrough(conn, "trino" as unknown as "postgres", {
            name: "x",
         }),
      ).rejects.toThrow(/no native query-passthrough/i);
   });

   it("fails loud when the configured credentials are missing", async () => {
      const { conn } = stubbedConnection();
      await expect(
         federateSourceForPassthrough(conn, "bigquery", { name: "x" }),
      ).rejects.toThrow(/BigQuery connection configuration missing/i);
   });

   describe("mysql", () => {
      /** A stubbed connection whose session reports `sqlMode`. */
      const mysqlConnection = (sqlMode: string) => {
         const conn = new DuckDBConnection("build", ":memory:");
         const sql: string[] = [];
         sinon.stub(conn, "runSQL").callsFake(async (q: string) => {
            sql.push(q);
            const rows = q.includes("@@SESSION.sql_mode")
               ? [{ sql_mode: sqlMode }]
               : [];
            // eslint-disable-next-line @typescript-eslint/no-explicit-any
            return { rows, totalRows: rows.length, runStats: {} } as any;
         });
         return { conn, sql };
      };
      const config = {
         name: "src_my",
         mysqlConnection: { host: "my.example", user: "u", password: "p" },
      };

      it("attaches READ_ONLY under a fresh alias, pins the read's session, and asks its sql_mode before any read", async () => {
         const { conn, sql } = mysqlConnection("STRICT_TRANS_TABLES");
         const result = await federateSourceForPassthrough(
            conn,
            "mysql",
            config,
         );
         expect(result.sourceType).toBe("mysql");
         expect(result.handle).toMatch(FEDERATED_ALIAS);
         expect(sql).toContain(
            "SET mysql_session_time_zone = '+00:00'; SET mysql_tinyint1_as_boolean = false; SET mysql_bit1_as_boolean = true;",
         );
         expect(sql.at(-1)).toBe(
            `SELECT * FROM mysql_query('${result.handle}', 'SELECT @@SESSION.sql_mode AS sql_mode')`,
         );
      });

      it("refuses a session that reads \\ in a string literal as itself, naming the connection", async () => {
         const { conn } = mysqlConnection(
            "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES",
         );
         await expect(
            federateSourceForPassthrough(conn, "mysql", config),
         ).rejects.toThrow(
            "MySQL reads \\ in a string literal as itself on src_my (sql_mode NO_BACKSLASH_ESCAPES), where an extract's SQL escapes with it: clear NO_BACKSLASH_ESCAPES from the server's global sql_mode",
         );
      });
   });
});

describe("attachDuckLakeReadWrite", () => {
   const ducklakeConfig = {
      catalog: {
         postgresConnection: {
            host: "cat-host",
            port: 5432,
            databaseName: "ducklake",
            userName: "ducklake",
            password: "secret",
         },
      },
      storage: { bucketUrl: "gs://org-env-ducklake/prefix" },
   } as unknown as components["schemas"]["DucklakeConnection"];

   it("attaches read-write: no READ_ONLY, no AUTOMATIC_MIGRATION, keeps OVERRIDE_DATA_PATH", async () => {
      const { conn, sql } = stubbedConnection();
      await attachDuckLakeReadWrite(conn, "lake", ducklakeConfig);
      const attach = sql.find((s) => s.includes("ATTACH OR REPLACE"));
      expect(attach).toBeDefined();
      expect(attach).toContain("OVERRIDE_DATA_PATH true");
      expect(attach).not.toContain("READ_ONLY");
      expect(attach).not.toContain("AUTOMATIC_MIGRATION");
      expect(attach).toContain('AS "lake"');
   });

   // A name the validator admits but DuckDB cannot parse unquoted; the error
   // would otherwise land after the catalog DSN in the same statement.
   it("quotes a hyphenated catalog alias", async () => {
      const { conn, sql } = stubbedConnection();
      await attachDuckLakeReadWrite(conn, "prod-lake", ducklakeConfig);
      const attach = sql.find((s) => s.includes("ATTACH OR REPLACE"));
      expect(attach).toContain('AS "prod-lake"');
   });

   // Both write bounds are covered in isolation by their own specs, which pass
   // whether or not anything calls them -- deleting a call site is invisible
   // there. This asserts the WIRING: that a read-write attach actually reaches
   // both. The read-only counterpart is not asserted here because that attach is
   // module-private and reachable only through the connection factory; the gate
   // itself is one `if (!options.readOnly)` that both calls sit inside.
   describe("write bounds reach the attach", () => {
      let restoreSettings: (() => void) | undefined;
      afterEach(() => {
         restoreSettings?.();
         restoreSettings = undefined;
      });

      it("read-write issues both configured catalog options", async () => {
         restoreSettings = installSettings({
            env: {
               PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES: "32MB",
               PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES: "256MB",
            },
         }).restore;
         const { conn, sql } = stubbedConnection();
         await attachDuckLakeReadWrite(conn, "lake", ducklakeConfig);
         expect(
            sql.some((s) =>
               s.includes(
                  "CALL \"lake\".set_option('parquet_row_group_size_bytes', '32MB')",
               ),
            ),
         ).toBe(true);
         expect(
            sql.some((s) =>
               s.includes(
                  "CALL \"lake\".set_option('target_file_size', '256MB')",
               ),
            ),
         ).toBe(true);
      });
   });
});

describe("buildProxiedPgAttachString", () => {
   const endpoint = {
      host: "127.0.0.1",
      port: 6000,
      close: async () => {},
      onClose: () => {},
   };
   const pg = (sslmode?: string) =>
      ({
         host: "real.example",
         port: 5432,
         databaseName: "d",
         userName: "u",
         password: "p",
         sslmode,
      }) as components["schemas"]["PostgresConnection"];
   it("dials the tunnel endpoint as hostaddr, keeps the real host, and defaults to sslmode=require", () => {
      const s = buildProxiedPgAttachString("c", pg(undefined), endpoint);
      expect(s).toBe(
         "host=real.example hostaddr=127.0.0.1 port=6000 dbname=d user=u password=p sslmode=require",
      );
   });

   it("carries the connection's statement timeout as a libpq server option", () => {
      expect(
         buildProxiedPgAttachString(
            "c",
            { ...pg(undefined), statementTimeoutMilliseconds: 5000 },
            endpoint,
         ),
      ).toBe(
         "host=real.example hostaddr=127.0.0.1 port=6000 dbname=d user=u password=p sslmode=require options='-c statement_timeout=5000'",
      );
   });

   it("maps disable and no-verify", () => {
      expect(
         buildProxiedPgAttachString("c", pg("disable"), endpoint),
      ).toContain("sslmode=disable");
      expect(
         buildProxiedPgAttachString("c", pg("no-verify"), endpoint),
      ).toContain("sslmode=require");
   });

   it("verify-ca needs the trusted CA bundle and passes it as sslrootcert", async () => {
      await withCaBundle(undefined, () => {
         expect(() =>
            buildProxiedPgAttachString("c", pg("verify-ca"), endpoint),
         ).toThrow(/NODE_EXTRA_CA_CERTS/);
      });
      await withCaBundle("/etc/ssl/rds.pem", () => {
         expect(
            buildProxiedPgAttachString("c", pg("verify-ca"), endpoint),
         ).toContain("sslmode=verify-ca sslrootcert=/etc/ssl/rds.pem");
      });
   });

   it("verify-full stays verify-full: chain against the ambient roots plus the bundle, hostname against the real host", () => {
      // No NODE_EXTRA_CA_CERTS: a publicly-trusted target still builds. libpq
      // checks the certificate against `host` (real.example) while dialling
      // `hostaddr`, so nothing is downgraded through the tunnel.
      const full = buildProxiedPgAttachString(
         "c",
         pg("verify-full"),
         endpoint,
         {
            caBundle: undefined,
            ambientBundle: () => "/tmp/ambient.pem",
         },
      );
      expect(full).toContain("host=real.example hostaddr=127.0.0.1");
      expect(full).toContain(
         "sslmode=verify-full sslrootcert=/tmp/ambient.pem",
      );
      expect(full).not.toContain("verify-ca");
      // With a bundle set, the union (ambient roots + bundle) is what libpq gets —
      // the query path's trust set — never the pinned bundle alone.
      const s = buildProxiedPgAttachString("c", pg("verify-full"), endpoint, {
         caBundle: "/etc/ssl/rds.pem",
         ambientBundle: () => "/tmp/ambient.pem",
      });
      expect(s).toContain("sslrootcert=/tmp/ambient.pem");
      expect(s).not.toContain("/etc/ssl/rds.pem");
   });

   it("quotes a value libpq would otherwise split or mis-parse", () => {
      const s = buildProxiedPgAttachString(
         "c",
         { ...pg(undefined), password: "p w'x\\y" },
         endpoint,
      );
      expect(s).toContain("user=u password='p w\\'x\\\\y' sslmode=require");
      expect(pgConninfoPair("k", "plain")).toBe("k=plain");
      expect(pgConninfoPair("k", "")).toBe("k=''");
      expect(pgConninfoPair("k", "a b")).toBe("k='a b'");
   });

   it("refuses an unknown sslmode", () => {
      expect(() =>
         buildProxiedPgAttachString("c", pg("prefer"), endpoint),
      ).toThrow(/unsupported sslmode/);
   });
});

describe("ambientTrustBundlePath", () => {
   it("writes the runtime's roots plus NODE_EXTRA_CA_CERTS to one file, once", async () => {
      const dir = mkdtempSync(join(tmpdir(), "ambient-ca-"));
      const extra = join(dir, "extra.pem");
      const marker =
         "-----BEGIN CERTIFICATE-----\nEXTRA-MARKER\n-----END CERTIFICATE-----";
      writeFileSync(extra, `${marker}\n`);
      await withCaBundle(extra, () => {
         const file = ambientTrustBundlePath();
         const pem = readFileSync(file, "utf8");
         expect(pem).toContain(tls.rootCertificates[0]);
         expect(pem).toContain(marker);
         expect(ambientTrustBundlePath()).toBe(file);
      });
      await withCaBundle(undefined, () => {
         const pem = readFileSync(ambientTrustBundlePath(), "utf8");
         expect(pem).toContain(tls.rootCertificates[0]);
         expect(pem).not.toContain("EXTRA-MARKER");
      });
   });

   it("hands libpq a file this process wrote, in a directory only it can enter", () => {
      const file = ambientTrustBundlePath();
      // A private mkdtemp directory: nothing pre-existing at a predictable path
      // can be picked up as the trust store. The directory name carries the
      // mkdtemp suffix, so it is not a fixed, guessable path.
      expect(join(file, "..")).toMatch(/publisher-ambient-ca-[^/\\]+$/);
      expect(file).not.toBe(join(tmpdir(), "publisher-ambient-ca.pem"));
      // POSIX permission bits; Windows has no equivalent in `mode`, so the
      // private-directory guarantee there is the unguessable name alone.
      if (process.platform !== "win32") {
         expect(statSync(join(file, "..")).mode & 0o777).toBe(0o700);
         expect(statSync(file).mode & 0o777).toBe(0o600);
      }
   });

   it("skips an unreadable NODE_EXTRA_CA_CERTS the way the runtime does, instead of failing the build", async () => {
      await withCaBundle(join(tmpdir(), "does-not-exist.pem"), () => {
         const pem = readFileSync(ambientTrustBundlePath(), "utf8");
         expect(pem).toContain(tls.rootCertificates[0]);
      });
   });
});
