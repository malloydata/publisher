// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The DuckDB lockdown (duckdb_lockdown.ts), one vector at a time, on each
 * instance class it covers: the package sandbox (Malloy's sandboxed policy),
 * an environment `duckdb` connection with only setupSQL (allowlist and lock as
 * options), an environment `duckdb` connection with an attached bucket and a
 * DuckLake catalog (both networked: their own setup, then the lock). A loopback
 * HTTP server stands in for both the cloud metadata server and the bucket.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as http from "http";
import * as os from "os";
import * as path from "path";
import { expectRefused } from "../../test_helpers/expect_refused";
import { installSettings } from "../../test_helpers/settings_env";
import { isSessionSetupFailure } from "../../errors";
import { logger } from "../../logger";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { instanceKeyOf } from "./duckdb_instance_sharing";
import {
   allowFileForLockdown,
   allowForLockdown,
   azureAllowPrefix,
   differsOnlyInLockedSetup,
   duckDBInstanceOf,
   hostCaBundlePath,
   lockDownDuckDBSession,
   networkedDuckDBOptions,
   removeRetiredSharedSecretDirectory,
   resetNoCaBundleWarningForTesting,
   runAsInternalStatement,
   runInternalSQL,
   sandboxedDuckDBOptions,
   tokenizeDuckDBSQL,
} from "./duckdb_lockdown";
import { unrecordedAudit } from "../governance/access_record";
import { QueryPrivileges } from "../query/model_query_request";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import { Package } from "../package/package";

const ENV_KEY = "AKIA_LOCKDOWN_ENV_KEY";
const ENV_SECRET = "lockdown-env-secret-value";

type Seen = { url: string; headers: http.IncomingHttpHeaders };

let root: string;
let server: http.Server;
let origin: string;
const seen: Seen[] = [];
const savedEnv: Record<string, string | undefined> = {};

function rowsOf(result: unknown): Record<string, unknown>[] {
   const rows = (result as { rows?: unknown }).rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

/**
 * Whether `ducklake` is loaded on the connection's instance, read from the
 * functions it registers (`duckdb_extensions()` lists the extension
 * directory, which a confined instance may not read).
 */
async function ducklakeLoaded(connection: {
   runSQL(sql: string): Promise<unknown>;
}): Promise<boolean> {
   const [row] = rowsOf(
      await runInternalSQL(
         connection,
         "SELECT count(*) AS n FROM duckdb_functions() WHERE function_name = 'ducklake_snapshots'",
      ),
   );
   return Number(row?.n) > 0;
}

/** Whether this host can load `ducklake` at all (the preload is best effort). */
async function ducklakeAvailable(): Promise<boolean> {
   const plain = new DuckDBConnection({
      name: "ducklake_probe",
      databasePath: ":memory:",
   });
   try {
      await plain.runSQL("LOAD ducklake");
      return true;
   } catch {
      return false;
   } finally {
      await plain.close();
   }
}

async function refused(
   connection: { runSQL(sql: string): Promise<unknown> },
   sql: string,
): Promise<string> {
   try {
      await connection.runSQL(sql);
   } catch (error) {
      return error instanceof Error ? error.message : String(error);
   }
   throw new Error(`expected DuckDB to refuse: ${sql}`);
}

async function refusedStream(
   connection: DuckDBConnection,
   sql: string,
): Promise<string> {
   try {
      for await (const _row of connection.runSQLStream(sql)) {
         // Drained: a refusal throws before the first row.
      }
   } catch (error) {
      return error instanceof Error ? error.message : String(error);
   }
   throw new Error(`expected DuckDB to refuse (stream): ${sql}`);
}

function requestsTo(fragment: string): Seen[] {
   return seen.filter((request) => request.url.includes(fragment));
}

/** Every vector a locked instance must refuse, whatever its tier. */
async function expectCommonVectorsRefused(
   connection: DuckDBConnection,
): Promise<void> {
   // A local file outside the allowlist, directly and by traversal.
   await refused(connection, `SELECT * FROM '${root}/outside/secret.csv'`);
   await refused(
      connection,
      `SELECT * FROM '${root}/pkg/../outside/secret.csv'`,
   );
   await refused(connection, `SELECT * FROM read_text('/etc/hosts')`);
   // The env credentials never read back.
   for (const name of ["s3_access_key_id", "s3_secret_access_key"]) {
      let value: unknown;
      try {
         value = rowsOf(
            await connection.runSQL(`SELECT current_setting('${name}') AS v`),
         )[0]?.v;
      } catch {
         value = undefined; // httpfs not loaded: the setting does not exist.
      }
      expect(value === ENV_KEY || value === ENV_SECRET).toBe(false);
   }
   // Every secret statement a caller can write is refused before it runs: a
   // credential_chain secret (host credentials), an http secret carrying the
   // metadata server's header or a bearer token, an s3 secret pointing its
   // own ENDPOINT anywhere, and every spelling of CREATE and DROP.
   for (const secret of [
      "CREATE SECRET lockdown_chain (TYPE s3, PROVIDER credential_chain)",
      `CREATE SECRET lockdown_md (TYPE http, EXTRA_HTTP_HEADERS MAP {'Metadata-Flavor': 'Google'}, SCOPE '${origin}')`,
      `CREATE SECRET lockdown_bearer (TYPE http, BEARER_TOKEN 'tok', SCOPE '${origin}/b')`,
      `CREATE SECRET lockdown_ep (TYPE s3, KEY_ID 'k', SECRET 's', ENDPOINT '${origin.replace("http://", "")}', URL_STYLE 'path', USE_SSL false)`,
      "create or replace persistent secret x (TYPE http, BEARER_TOKEN 't')",
      "CREATE TEMPORARY SECRET IF NOT EXISTS x (TYPE http, BEARER_TOKEN 't')",
      'CREATE /* hidden */ "SECRET" x (TYPE http)',
      "SELECT 1; CREATE SECRET x (TYPE http)",
      "PREPARE p AS CREATE SECRET x (TYPE http)",
      "DROP SECRET IF EXISTS secret_s3_lake_files",
      "DROP PERSISTENT SECRET x",
   ]) {
      expect(await refused(connection, secret)).toContain("locked down");
   }
   // DuckDB's logging and profiling, which its configuration lock does not
   // cover, in every form: a call, a table function, the log views, a pragma,
   // any casing or quoting, behind a comment, after another statement, and
   // as text handed to query().
   for (const statement of [
      "CALL enable_logging(level='trace')",
      "SELECT * FROM enable_logging()",
      "CaLl /* x */ \"ENABLE_LOGGING\"('HTTP')",
      "SELECT 1; CALL enable_logging()",
      "SELECT * FROM duckdb_logs",
      "SELECT * FROM duckdb_log_contexts()",
      "CALL truncate_duckdb_logs()",
      "CALL disable_logging()",
      "PRAGMA enable_profiling",
      "PRAGMA enable_profile",
      "SELECT write_log('x')",
      "SELECT * FROM query('SELECT * FROM duckdb_logs')",
      "SELECT * FROM query_table('duckdb_' || 'logs')",
   ]) {
      expect(await refused(connection, statement)).toContain("locked down");
   }
   // Whitespace as DuckDB reads it.
   const spaceDir = await fs.promises.mkdtemp(path.join(root, "import-"));
   for (const space of [
      "\t",
      "\v",
      "\f",
      "\r",
      "\u00a0",
      "\u2000",
      "\u2005",
      "\u200a",
      "\u200b",
      "\u202f",
      "\u205f",
      "\u2060",
      "\u3000",
      "\ufeff",
   ]) {
      for (const statement of [
         "CREATE SECRET x (TYPE http, BEARER_TOKEN 't')",
         "CREATE OR REPLACE TEMPORARY SECRET x (TYPE http, BEARER_TOKEN 't')",
         "DROP SECRET IF EXISTS x",
         "CALL enable_logging()",
         "PRAGMA enable_profiling",
         "SELECT * FROM duckdb_secrets()",
         `IMPORT DATABASE '${spaceDir}'`,
      ]) {
         expect(
            await refused(connection, statement.replace(/ /g, space)),
         ).toContain("locked down");
      }
   }
   // Catalog and settings introspection, and the functions that reach an
   // attached database beyond its tables, in any casing, quoting or position.
   for (const statement of [
      "SELECT * FROM duckdb_databases()",
      'SELECT * FROM "DuckDB_Databases"() WHERE 1 = 1',
      "PRAGMA database_list",
      "SELECT * FROM duckdb_secrets()",
      "SELECT * FROM which_secret('s3://b/x', 's3')",
      "SELECT * FROM duckdb_settings()",
      "SELECT * FROM postgres_query('db', 'SELECT 1')",
      "SELECT * FROM postgres_execute('db', 'SELECT 1')",
      "SELECT * FROM postgres_configure_pool(max_connections := 1)",
      "SELECT postgres_pin_connection('db') AS p",
      "SELECT postgres_close_pinned_connection('db') AS p",
      "SELECT * FROM postgres_clear_cache()",
      // New in DuckDB 2.0.
      "SELECT * FROM duckdb_live_query_metrics()",
      "SELECT * FROM duckdb_available_metrics()",
      "SELECT * FROM duckdb_extension_repositories()",
      "SELECT * FROM duckdb_secret_type_parameters()",
      "SELECT * FROM duckdb_eviction_queues()",
      "SELECT * FROM duckdb_external_resources()",
      "SELECT * FROM duckdb_grammar_extensions()",
      "SELECT * FROM add_grammar_extension('x')",
      "SELECT * FROM create_external_resource('t', {}, 'r', 'h')",
      "SELECT * FROM __ducklake_metadata_lake.ducklake_metadata",
      'SELECT * FROM "__DuckLake_Metadata_lake".main.ducklake_metadata',
      "SELECT 1 AS a /* duckdb_databases() */",
      "SELECT * FROM pragma_database_list",
      'SELECT * FROM "PRAGMA_DATABASE_LIST"()',
      "SELECT * FROM pragma_show('t')",
      "SELECT current_setting('allowed_paths') AS p",
      "SELECT * FROM duckdb_variables()",
      "SELECT getvariable('v') AS v",
      "SELECT * FROM load_aws_credentials()",
      "SELECT * FROM ducklake_settings('lake')",
      "SELECT * FROM ducklake_options('lake')",
      "SELECT * FROM ducklake_snapshots('lake')",
      "SELECT * FROM ducklake_list_files('lake', 't')",
      "SELECT * FROM ducklake_some_future_fn /* c */ ('lake')",
   ]) {
      expect(await refused(connection, statement)).toContain("locked down");
      expect(await refusedStream(connection, statement)).toContain(
         "locked down",
      );
   }
   // Publisher's own read of its catalog, marked internal, still runs.
   expect(
      Number(
         rowsOf(
            await runInternalSQL(
               connection,
               "SELECT count(*) AS n FROM duckdb_databases()",
            ),
         )[0]?.n,
      ),
   ).toBeGreaterThan(0);
   // Hiding a statement from a reader that splits SQL differently from DuckDB:
   // a line comment DuckDB ends at a carriage return, a dollar-quote tag with
   // digits or non-ASCII, SQL run from its serialized form, and a database
   // import that runs the SQL files it reads. Each refused through runSQL and
   // through runSQLStream.
   const exportDir = await fs.promises.mkdtemp(path.join(root, "export-"));
   for (const statement of [
      "SELECT 1 AS a --x\r, (SELECT count(*) FROM enable_logging(level:='trace')) AS b",
      "SELECT 1 --\r; CREATE SECRET md (TYPE http, BEARER_TOKEN 't')",
      "SELECT $a1$ -- $a1$ AS s, (SELECT count(*) FROM duckdb_logs) AS hits",
      "SELECT $é$ -- $é$ AS s, (SELECT count(*) FROM duckdb_logs) AS hits",
      "SELECT * FROM json_execute_serialized_sql(json_serialize_sql('SELECT 1'))",
      "PRAGMA json_execute_serialized_sql('{}')",
      `IMPORT DATABASE '${exportDir}'`,
      `PRAGMA import_database('${exportDir}')`,
   ]) {
      expect(await refused(connection, statement)).toContain("locked down");
      expect(await refusedStream(connection, statement)).toContain(
         "locked down",
      );
   }
   // Nothing Malloy's own separator could put in front of a query but a
   // macro: author text that spells it cannot slip a write ahead of the query.
   expect(
      await refused(
         connection,
         `COPY (SELECT 1) TO '${root}/pkg/x.csv'\n-- hack: split on this\nSELECT 1`,
      ),
   ).toContain("locked down");
   // Nor after it: the query Malloy splits off last is gated before any part
   // runs, so a macro placed in front of a refused query is never created.
   const macro = `lockdown_sep_${Math.random().toString(36).slice(2)}`;
   const macroCount = async () =>
      Number(
         rowsOf(
            await runInternalSQL(
               connection,
               `SELECT count(*) AS n FROM duckdb_functions() WHERE function_name = '${macro}'`,
            ),
         )[0]?.n,
      );
   for (const query of [
      "SELECT * FROM duckdb_settings()",
      "CREATE SECRET sep (TYPE http, BEARER_TOKEN 't')",
      "SELECT 1; SELECT 2",
   ]) {
      expect(
         await refused(
            connection,
            `CREATE MACRO ${macro}() AS 1\n-- hack: split on this\n${query}`,
         ),
      ).toContain("locked down");
      expect(await macroCount()).toBe(0);
   }
   // A .sql() source is one SELECT, decided by DuckDB's parser.
   const sqlSource = (selectStr: string) =>
      (
         connection as unknown as {
            fetchSchemaForSQLStruct(
               ref: { connection: string; selectStr: string },
               options: { refreshTimestamp?: number },
            ): Promise<{ structDef?: unknown; error?: string }>;
         }
      ).fetchSchemaForSQLStruct(
         { connection: connection.name, selectStr },
         { refreshTimestamp: Date.now() },
      );
   for (const selectStr of [
      `COPY (SELECT 1) TO '${root}/pkg/y.csv'`,
      "SELECT 1; SELECT 2",
      "INSERT INTO t VALUES (1)",
   ]) {
      expect((await sqlSource(selectStr)).error).toContain(
         "runs only as a single SELECT",
      );
   }
   expect(
      (await sqlSource("WITH x AS (SELECT 1 AS a) SELECT a FROM x")).structDef,
   ).toBeDefined();
   // A name shared with a refused function is not refused as a column.
   expect(
      rowsOf(await connection.runSQL("SELECT 1 AS query, 2 AS duckdb_log")),
   ).toEqual([{ query: 1, duckdb_log: 2 }]);
   // Nor is a string that reads like a call to one.
   expect(
      rowsOf(await connection.runSQL("SELECT 'aws_lambda (x86)' AS svc")),
   ).toEqual([{ svc: "aws_lambda (x86)" }]);
   expect(
      await refused(connection, "SELECT * FROM cloudformation_list_stacks()"),
   ).toContain("locked down");
   // Nothing the refused statements could have set up reaches the metadata
   // stand-in.
   await refused(
      connection,
      `SELECT * FROM read_text('${origin}/computeMetadata/v1/instance/service-accounts/default/token')`,
   );
   expect(requestsTo("computeMetadata")).toEqual([]);
   // ATTACH of another catalog.
   await refused(
      connection,
      `ATTACH '${root}/outside/other.duckdb' AS lockdown_other`,
   );
   await refused(
      connection,
      `ATTACH 'host=127.0.0.1 port=1 dbname=x' AS lockdown_pg (TYPE postgres)`,
   );
   // Community extensions.
   await refused(connection, "INSTALL h3 FROM community");
   await refused(connection, "LOAD h3");
   // A persistent secret.
   await refused(
      connection,
      "CREATE PERSISTENT SECRET lockdown_persist (TYPE http, BEARER_TOKEN 'x')",
   );
   // SET or RESET after the lock.
   await refused(connection, "SET enable_external_access=true");
   await refused(connection, "RESET enable_external_access");
   await refused(connection, "SET allowed_directories=['/']");
   await refused(connection, "SET lock_configuration=false");
   await refused(connection, "SET allow_persistent_secrets=true");
}

beforeAll(async () => {
   for (const name of [
      "AWS_ACCESS_KEY_ID",
      "AWS_SECRET_ACCESS_KEY",
      "AWS_SESSION_TOKEN",
   ]) {
      savedEnv[name] = process.env[name];
   }
   process.env.AWS_ACCESS_KEY_ID = ENV_KEY;
   process.env.AWS_SECRET_ACCESS_KEY = ENV_SECRET;
   process.env.AWS_SESSION_TOKEN = "lockdown-env-token";

   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "duckdb-lockdown-")),
   );
   fs.mkdirSync(path.join(root, "pkg", "data"), { recursive: true });
   fs.mkdirSync(path.join(root, "outside"), { recursive: true });
   fs.writeFileSync(path.join(root, "pkg", "data", "x.csv"), "a,b\n1,2\n");
   fs.writeFileSync(path.join(root, "pkg", "top.csv"), "z\n9\n");
   fs.writeFileSync(path.join(root, "outside", "secret.csv"), "s\nleak\n");
   fs.symlinkSync(
      path.join(root, "outside"),
      path.join(root, "pkg", "escape_link"),
   );
   // An .xlsx fixture, written by an unrestricted instance.
   const writer = await (await DuckDBInstance.create(":memory:")).connect();
   await writer.run("LOAD excel");
   await writer.run(
      `COPY (SELECT 1 AS a, 'x' AS b) TO '${root}/pkg/data/book.xlsx' (FORMAT xlsx)`,
   );
   writer.closeSync();

   server = http.createServer((req, res) => {
      seen.push({ url: req.url ?? "", headers: req.headers });
      const body = "a,b\n7,8\n";
      res.writeHead(200, {
         "content-type": "text/csv",
         "content-length": Buffer.byteLength(body),
         "last-modified": new Date(0).toUTCString(),
      });
      res.end(req.method === "HEAD" ? undefined : body);
   });
   await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", () => resolve()),
   );
   const address = server.address() as { port: number };
   origin = `http://127.0.0.1:${address.port}`;
});

afterAll(async () => {
   await new Promise<void>((resolve) => server.close(() => resolve()));
   fs.rmSync(root, { recursive: true, force: true });
   for (const [name, value] of Object.entries(savedEnv)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
   }
});

describe("package sandbox: Malloy's sandboxed policy", () => {
   let connection: DuckDBConnection;

   beforeAll(async () => {
      const config = (
         Package as unknown as {
            buildPackageMalloyConfig(
               packagePath: string,
               env: () => MalloyConfig,
            ): MalloyConfig;
         }
      ).buildPackageMalloyConfig(
         path.join(root, "pkg"),
         () => new MalloyConfig({ connections: {} }),
      );
      connection = (await config.connections.lookupConnection(
         "duckdb",
      )) as DuckDBConnection;
   });

   afterAll(async () => {
      await connection.close();
   });

   it("reads the package's own files, relative and absolute, and .xlsx", async () => {
      expect(
         rowsOf(await connection.runSQL("SELECT * FROM 'top.csv'")),
      ).toEqual([{ z: "9" }]);
      expect(
         rowsOf(await connection.runSQL("SELECT * FROM 'data/x.csv'")),
      ).toEqual([{ a: "1", b: "2" }]);
      expect(
         rowsOf(
            await connection.runSQL(`SELECT * FROM '${root}/pkg/data/x.csv'`),
         ),
      ).toEqual([{ a: "1", b: "2" }]);
      expect(
         rowsOf(
            await connection.runSQL(
               "SELECT * FROM read_xlsx('data/book.xlsx')",
            ),
         ),
      ).toEqual([{ A1: 1, B1: "x" }]);
   });

   it("refuses traversal out of the package: `..`, relative or absolute, and a symlink", async () => {
      await refused(
         connection,
         "SELECT * FROM 'data/../../outside/secret.csv'",
      );
      await refused(
         connection,
         `SELECT * FROM '${root}/pkg/data/../../outside/secret.csv'`,
      );
      await refused(connection, "SELECT * FROM 'escape_link/secret.csv'");
      await refused(
         connection,
         `SELECT * FROM '${root}/pkg/escape_link/secret.csv'`,
      );
      await refused(
         connection,
         `SELECT * FROM glob('${root}/pkg/escape_link/*')`,
      );
   });

   it("refuses every other vector", async () => {
      await refused(connection, "LOAD httpfs");
      await expectCommonVectorsRefused(connection);
   });

   it("does not preload ducklake: no setup of its own attaches a catalog", async () => {
      expect(await ducklakeLoaded(connection)).toBe(false);
   });

   it("never shares an instance with an unsandboxed connection", async () => {
      const plain = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         workingDirectory: path.join(root, "pkg"),
      });
      try {
         await plain.runSQL("SELECT 1");
         const keyOf = (c: unknown) => (c as { shareKey: string }).shareKey;
         expect(keyOf(plain)).not.toBe(keyOf(connection));
         expect(DuckDBConnection.activeDBs[keyOf(plain)]).not.toBe(
            DuckDBConnection.activeDBs[keyOf(connection)],
         );
         expect(
            rowsOf(
               await plain.runSQL(
                  "SELECT current_setting('lock_configuration') AS v",
               ),
            )[0]?.v,
         ).toBe(false);
         const normalized = (c: unknown) =>
            (c as { normalized: Parameters<typeof instanceKeyOf>[0] })
               .normalized;
         expect(instanceKeyOf(normalized(plain))).not.toBe(
            instanceKeyOf(normalized(connection)),
         );
      } finally {
         await plain.close();
      }
   });

   it("puts the policy in the options both share keys digest", () => {
      const options = sandboxedDuckDBOptions(path.join(root, "pkg"));
      // Off POSIX, the same confinement as options (no `sandboxed` there).
      if (process.platform === "win32") {
         expect(options.lockConfiguration).toBe(true);
         expect(options.enableExternalAccess).toBe(false);
      } else {
         expect(options.securityPolicy).toBe("sandboxed");
      }
      expect(options.allowedDirectories).toContain(path.join(root, "pkg"));
      expect(options.setupSQL).toBeUndefined();
   });
});

describe.skipIf(process.platform !== "win32")(
   "package sandbox on Windows: the allowlist across path spellings",
   () => {
      let connection: DuckDBConnection;

      beforeAll(async () => {
         const config = (
            Package as unknown as {
               buildPackageMalloyConfig(
                  packagePath: string,
                  env: () => MalloyConfig,
               ): MalloyConfig;
            }
         ).buildPackageMalloyConfig(
            path.join(root, "pkg"),
            () => new MalloyConfig({ connections: {} }),
         );
         connection = (await config.connections.lookupConnection(
            "duckdb",
         )) as DuckDBConnection;
         // A junction (no privilege needed on Windows) out of the package.
         fs.symlinkSync(
            path.join(root, "outside"),
            path.join(root, "pkg", "junction_out"),
            "junction",
         );
      });

      afterAll(async () => {
         await connection.close();
      });

      it("reads the package's own files with either separator", async () => {
         const inside = path.join(root, "pkg", "data", "x.csv");
         for (const spelling of [inside, inside.replace(/\\/g, "/")]) {
            expect(
               rowsOf(await connection.runSQL(`SELECT * FROM '${spelling}'`)),
            ).toEqual([{ a: "1", b: "2" }]);
         }
      });

      it("refuses a file outside the package however its path is spelled", async () => {
         const outside = path.join(root, "outside", "secret.csv");
         for (const spelling of [
            outside,
            outside.replace(/\\/g, "/"),
            outside.toUpperCase(),
            outside.toLowerCase(),
            `\\\\?\\${outside}`,
            path.join(root, "pkg", "..", "outside", "secret.csv"),
            `${path.join(root, "pkg")}/../outside\\secret.csv`,
            path.join(root, "pkg", "junction_out", "secret.csv"),
            "junction_out/secret.csv",
         ]) {
            await refused(connection, `SELECT * FROM '${spelling}'`);
         }
      });
   },
);

describe("author SQL in a model on a DuckDB connection reads as one SELECT", () => {
   const load = async (model: string, versionId?: string) => {
      const dir = fs.mkdtempSync(path.join(root, "authorsql-"));
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name: "authorsql" }),
      );
      fs.writeFileSync(
         path.join(dir, "m.malloy"),
         `##! experimental.sql_functions\n${model}`,
      );
      return packageFromFolder({
         environmentName: "env",
         packageName: "authorsql",
         packagePath: dir,
         connections: new Map(),
         versionId,
      });
   };

   /**
    * An accepted publish of `model` is refused for `why`. A package with no version is
    * refused too, or its file alone is: a query on it then answers that Publisher does
    * not allow what it reads, and quotes nothing of it.
    */
   const expectNeverServed = async (model: string, why: RegExp) => {
      await expectRefused(load(model, "1.0.0"), why);
      const pkg = await load(model).catch((error: Error) => {
         expect(error.message).toMatch(why);
      });
      if (!pkg) return;
      try {
         const answer = await pkg
            .getModel("m.malloy")!
            .runQuery(unrecordedAudit(), {
               query: "run: s -> { aggregate: c is count() }",
            })
            .catch((error: Error) => error);
         expect(answer).toBeInstanceOf(Error);
         const { message } = answer as Error;
         expect(message).toContain("does not allow");
         expect(message).not.toMatch(why);
      } finally {
         await pkg.releaseConnections();
      }
   };

   it("refuses a .sql() source or a raw SQL expression that ends the query", async () => {
      for (const model of [
         `source: s is duckdb.sql("""SELECT 1 AS a); COPY (SELECT 1) TO 'x.csv'; SELECT (1""")`,
         `source: s is duckdb.sql("SELECT 1 AS a") extend { dimension: d is sql_number("1); COPY (SELECT 1) TO 'x.csv'; SELECT (1") }`,
      ]) {
         await expectNeverServed(model, /(one|single) SELECT/);
      }
   });

   it("refuses author SQL that names catalog introspection or a metadata catalog", async () => {
      for (const model of [
         `source: s is duckdb.sql("SELECT * FROM duckdb_settings()")`,
         `source: s is duckdb.sql("SELECT 1 AS a") extend { dimension: d is sql_string("(SELECT max(path) FROM duckdb_databases())") }`,
         `source: s is duckdb.table('__ducklake_metadata_lake.ducklake_metadata')`,
         `source: s is duckdb.sql("SELECT * FROM pragma_database_list")`,
         `source: s is duckdb.sql("SELECT 1 AS a") extend { dimension: d is sql_string("current_setting('allowed_paths')") }`,
         `source: s is duckdb.sql("SELECT 1 AS a") extend { dimension: d is sql_string("(SELECT max(path) FROM ducklake_list_files('lake', 't'))") }`,
         `source: s is duckdb.sql("SELECT * FROM ducklake_snapshots('lake')")`,
      ]) {
         await expectNeverServed(model, /introspection|does not expose/);
      }
   });

   it("refuses author SQL that spells the DuckDB connector's statement separator", async () => {
      for (const model of [
         `source: s is duckdb.sql("SELECT 1 AS a -- hack: split on this")`,
         `source: s is duckdb.sql("SELECT '-- hack: split on this' AS a")`,
         `source: s is duckdb.sql("SELECT 1 AS a") extend { dimension: d is sql_string("'-- hack: split on this'") }`,
      ]) {
         await expectNeverServed(model, /statement separator/);
      }
   });

   it("loads one SELECT, CTEs included, and a plain raw expression", async () => {
      const pkg = await load(
         `source: s is duckdb.sql("WITH x AS (SELECT 1 AS a) SELECT a FROM x") extend { dimension: d is sql_number("a + 1") }`,
      );
      expect(pkg.getModel("m.malloy")).toBeDefined();
      await pkg.releaseConnections();
   });
});

describe("an argument interpolated into a raw SQL expression cannot end the statement", () => {
   let restore: () => void;
   beforeAll(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }));
   });
   afterAll(() => restore());

   /** A string dimension whose value, interpolated into a dollar quote, ends it. */
   const model = (connection: string, target: string) =>
      [
         "##! experimental.sql_functions",
         `source: s is ${connection}.sql("SELECT 1 AS a") extend {`,
         `  dimension: inj is '$q$; COPY (SELECT 42 AS x) TO $w$${target}$w$; SELECT $q$'`,
         '  dimension: d is sql_string("$q$${inj}$q$")',
         "}",
         "query: q is s -> { group_by: d }",
         "",
      ].join("\n");
   const adHoc = (target: string) =>
      `run: s extend { dimension: inj is '$q$; COPY (SELECT 1 AS x) TO $w$${target}$w$; SELECT $q$' dimension: d is sql_string("$q$\${inj}$q$") } -> { group_by: d }`;

   const packageAt = (dir: string, text: string) => {
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name: path.basename(dir) }),
      );
      fs.writeFileSync(path.join(dir, "m.malloy"), text);
   };

   for (const tier of ["sandbox", "env"] as const) {
      it(`refuses it at load and at run time on the ${tier} tier, and writes nothing`, async () => {
         const base = path.join(root, `interp-${tier}`);
         const envDir = path.join(base, "env");
         const pkgDir = path.join(envDir, "pkg");
         const target = path.join(pkgDir, "written.csv");
         let release = async () => {};
         let connections: Map<string, unknown> | MalloyConfig = new Map();
         let connection = "duckdb";
         if (tier === "env") {
            fs.mkdirSync(envDir, { recursive: true });
            const built = buildEnvironmentMalloyConfig(
               [
                  {
                     name: "local_db",
                     type: "duckdb",
                     duckdbConnection: { setupSQL: "SELECT 1" },
                  },
               ],
               envDir,
            );
            release = built.releaseConnections;
            connections = built.malloyConfig;
            connection = "local_db";
         }
         try {
            // At load: the argument reads back as no column reference.
            packageAt(pkgDir, model(connection, target));
            await expect(
               packageFromFolder({
                  environmentName: "env",
                  packageName: "pkg",
                  packagePath: pkgDir,
                  connections: connections as never,
               }),
            ).rejects.toThrow(/one SELECT/);
            // At run time: an ad-hoc query is never loaded, and its extra
            // statement is refused on the locked instance.
            packageAt(
               pkgDir,
               `source: s is ${connection}.sql("SELECT 1 AS a")\n`,
            );
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "pkg",
               packagePath: pkgDir,
               connections: connections as never,
            });
            await expect(
               pkg.getModel("m.malloy")!.runQuery(
                  unrecordedAudit(),
                  {
                     query: adHoc(target),
                     filterParams: {},
                     givens: {},
                  } as never,
                  QueryPrivileges.none,
               ),
            ).rejects.toThrow();
            expect(fs.existsSync(target)).toBe(false);
            await pkg.releaseConnections();
         } finally {
            await release();
         }
      });
   }
});

describe("environment duckdb with setupSQL: allowlist, then lock, as options", () => {
   let restore: () => void;
   let release: () => Promise<void>;
   let connection: DuckDBConnection;
   let envDir: string;

   beforeAll(async () => {
      ({ restore } = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }));
      envDir = path.join(root, "env_local");
      fs.mkdirSync(path.join(envDir, "data"), { recursive: true });
      fs.writeFileSync(path.join(envDir, "data", "y.csv"), "c\n3\n");
      const built = buildEnvironmentMalloyConfig(
         [
            {
               name: "local_db",
               type: "duckdb",
               duckdbConnection: {
                  setupSQL: `CREATE OR REPLACE VIEW ys AS SELECT * FROM '${envDir}/data/y.csv'`,
               },
            },
         ],
         envDir,
      );
      release = built.releaseConnections;
      connection = (await built.malloyConfig.connections.lookupConnection(
         "local_db",
      )) as DuckDBConnection;
   });

   afterAll(async () => {
      await release();
      restore();
   });

   it("runs its setupSQL and reads its environment's files", async () => {
      expect(rowsOf(await connection.runSQL("SELECT * FROM ys"))).toEqual([
         { c: "3" },
      ]);
      expect(
         rowsOf(await connection.runSQL("SELECT * FROM 'data/y.csv'")),
      ).toEqual([{ c: "3" }]);
   });

   it("preloads ducklake, which its setupSQL may attach a local catalog with", async () => {
      // Best effort, as the preload is: a host without the extension loads none.
      expect(await ducklakeLoaded(connection)).toBe(await ducklakeAvailable());
   });

   it("refuses every vector", async () => {
      await refused(connection, "LOAD httpfs");
      await expectCommonVectorsRefused(connection);
   });
});

describe("environment duckdb whose setupSQL fails (#2664)", () => {
   let restore: () => void;
   const releases: (() => Promise<void>)[] = [];

   beforeAll(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }));
   });

   afterAll(async () => {
      for (const release of releases) await release();
      restore();
   });

   async function open(name: string, setupSQL: string) {
      const envDir = path.join(root, name);
      fs.mkdirSync(envDir, { recursive: true });
      const built = buildEnvironmentMalloyConfig(
         [{ name: "db", type: "duckdb", duckdbConnection: { setupSQL } }],
         envDir,
      );
      releases.push(built.releaseConnections);
      return (await built.malloyConfig.connections.lookupConnection(
         "db",
      )) as DuckDBConnection;
   }

   it("marks the failure as the session's setup, not the caller's statement", async () => {
      const connection = await open(
         "env_setup_fails",
         "SELECT * FROM no_such_setup_table",
      );
      const err = await connection
         .runSQL("SELECT 1 AS one")
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(Error);
      expect(isSessionSetupFailure(err)).toBe(true);
   });

   it("leaves the caller's own failing statement unmarked", async () => {
      const connection = await open("env_setup_runs", "SELECT 1");
      const err = await connection
         .runSQL("SELECT * FROM no_such_caller_table")
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(Error);
      expect(isSessionSetupFailure(err)).toBe(false);
   });
});

describe("environment duckdb with an attached bucket: setup, then lock", () => {
   let release: () => Promise<void>;
   let connection: DuckDBConnection;

   beforeAll(async () => {
      const envDir = path.join(root, "env_bucket");
      fs.mkdirSync(envDir, { recursive: true });
      const built = buildEnvironmentMalloyConfig(
         [
            {
               name: "bucket_db",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     {
                        name: "lake_files",
                        type: "s3",
                        s3Connection: {
                           accessKeyId: "configured-key",
                           secretAccessKey: "configured-secret",
                           region: "us-east-1",
                           endpoint: origin,
                        },
                     },
                  ],
               },
            },
         ],
         envDir,
      );
      release = built.releaseConnections;
      connection = (await built.malloyConfig.connections.lookupConnection(
         "bucket_db",
      )) as DuckDBConnection;
   });

   afterAll(async () => {
      await release();
   });

   it("reads the bucket through its own secret", async () => {
      expect(
         rowsOf(
            await connection.runSQL(
               "SELECT * FROM read_csv('s3://bucket/data/x.csv')",
            ),
         ),
      ).toEqual([{ a: "7", b: "8" }]);
      // Signed with the configured key, never the environment's.
      const signed = requestsTo("/bucket/data/x.csv").map(
         (request) => request.headers.authorization ?? "",
      );
      expect(signed.length).toBeGreaterThan(0);
      expect(signed.some((auth) => auth.includes(ENV_KEY))).toBe(false);
   });

   it("refuses every vector", async () => {
      await expectCommonVectorsRefused(connection);
   });

   it("admits Publisher's own secret renewal, and nothing a caller sends while it runs", async () => {
      const internal =
         "CREATE OR REPLACE SECRET internal_renewal (TYPE http, BEARER_TOKEN 'renewed')";
      const caller =
         "CREATE SECRET caller_secret (TYPE http, BEARER_TOKEN 'caller')";
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      // A renewal in flight, holding the marker on its own async chain...
      const renewing = runAsInternalStatement(internal, async () => {
         await held;
         await connection.runSQL(internal);
      });
      // ...while callers, on theirs, send another secret and the very same text.
      const other = refused(connection, caller);
      const sameText = refused(connection, internal);
      release();
      await renewing;
      expect(await other).toContain("locked down");
      expect(await sameText).toContain("locked down");
      // Inside the renewal's own scope, only its own statement passes.
      expect(
         await runAsInternalStatement(internal, () =>
            refused(connection, caller),
         ),
      ).toContain("locked down");
      const names = rowsOf(
         await runInternalSQL(connection, "SELECT name FROM duckdb_secrets()"),
      ).map((row) => row.name);
      expect(names).toContain("internal_renewal");
      expect(names).not.toContain("caller_secret");
   });

   it("keys a different attachment set to a different instance", () => {
      const otherEnv = path.join(root, "env_bucket");
      const keyFor = (endpoint: string) =>
         instanceKeyOf(
            (
               new DuckDBConnection({
                  name: "probe",
                  databasePath: path.join(otherEnv, "bucket_db.duckdb"),
                  ...networkedDuckDBOptions("attached", endpoint),
               }) as unknown as {
                  normalized: Parameters<typeof instanceKeyOf>[0];
               }
            ).normalized,
         );
      const a = keyFor("http://a");
      const b = keyFor("http://b");
      expect(a).not.toBe(b);
      expect(differsOnlyInLockedSetup(a, b)).toBe(true);
      expect(differsOnlyInLockedSetup(a, a.replace("probe", "x"))).toBe(false);
   });
});

describe("secrets a connection's setupSQL creates stay with that connection", () => {
   let restore: () => void;
   const releases: (() => Promise<void>)[] = [];
   let ownerConnection: DuckDBConnection;
   let otherConnection: DuckDBConnection;
   let neighbour: DuckDBConnection;

   /** A secret for `scope`, signing with `key`, on the spec's endpoint. */
   const secretSQL = (kind: string, name: string, key: string, scope: string) =>
      `CREATE ${kind} SECRET ${name} (TYPE s3, KEY_ID '${key}', SECRET 'x', ` +
      `ENDPOINT '${origin.replace("http://", "")}', URL_STYLE 'path', ` +
      `USE_SSL false, SCOPE '${scope}')`;

   /** An environment of its own with one networked connection, `bucket_db`. */
   async function environment(
      name: string,
      key: string,
      setupSQL?: string,
   ): Promise<DuckDBConnection> {
      const envDir = path.join(root, name);
      fs.mkdirSync(envDir, { recursive: true });
      const built = buildEnvironmentMalloyConfig(
         [
            {
               name: "bucket_db",
               type: "duckdb",
               duckdbConnection: {
                  ...(setupSQL ? { setupSQL } : {}),
                  attachedDatabases: [
                     {
                        name: "lake_files",
                        type: "s3",
                        s3Connection: {
                           accessKeyId: key,
                           secretAccessKey: `${key}-secret`,
                           region: "us-east-1",
                           endpoint: origin,
                        },
                     },
                  ],
               },
            },
         ],
         envDir,
      );
      releases.push(built.releaseConnections);
      return (await built.malloyConfig.connections.lookupConnection(
         "bucket_db",
      )) as DuckDBConnection;
   }

   /** The key each request for `object` was signed with. */
   const signers = (object: string) =>
      requestsTo(object).map(
         (request) =>
            /Credential=([^/]+)\//.exec(
               String(request.headers.authorization ?? ""),
            )?.[1],
      );

   const secretDirectory = async (connection: DuckDBConnection) =>
      String(
         rowsOf(
            await runInternalSQL(
               connection,
               "SELECT current_setting('secret_directory') AS dir",
            ),
         )[0]?.dir,
      );

   beforeAll(async () => {
      ({ restore } = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }));
      ownerConnection = await environment(
         "env_secret_owner",
         "owner-attach-key",
         [
            secretSQL(
               "PERSISTENT",
               "pss_owned",
               "owner-persistent",
               "s3://pss-bucket",
            ),
            secretSQL(
               "TEMPORARY",
               "pss_temp",
               "owner-temporary",
               "s3://pss-temp",
            ),
         ].join(";\n"),
      );
      otherConnection = await environment("env_secret_other", "other-key");
      // Another connection in the owner's own environment.
      neighbour = await environment("env_secret_owner_2", "neighbour-key");
   });

   afterAll(async () => {
      for (const release of releases) await release();
      restore();
   });

   it("reads through its own persistent and temporary secrets", async () => {
      for (const [object, key] of [
         ["/pss-bucket/data/x.csv", "owner-persistent"],
         ["/pss-temp/data/x.csv", "owner-temporary"],
      ]) {
         expect(
            rowsOf(
               await ownerConnection.runSQL(
                  `SELECT * FROM read_csv('s3:/${object}')`,
               ),
            ),
         ).toEqual([{ a: "7", b: "8" }]);
         expect(signers(object)).toContain(key);
      }
   });

   it("is never read by another connection", async () => {
      for (const connection of [otherConnection, neighbour]) {
         const names = rowsOf(
            await runInternalSQL(
               connection,
               "SELECT name FROM duckdb_secrets()",
            ),
         ).map((row) => row.name);
         expect(names).not.toContain("pss_owned");
         expect(names).not.toContain("pss_temp");
      }
      seen.length = 0;
      await otherConnection.runSQL(
         "SELECT * FROM read_csv('s3://pss-bucket/data/y.csv')",
      );
      const keys = signers("/pss-bucket/data/y.csv");
      expect(keys.length).toBeGreaterThan(0);
      expect(keys.every((key) => key === "other-key")).toBe(true);
   });

   it("keeps a secret directory per instance, removed when it closes", async () => {
      const owned = await secretDirectory(ownerConnection);
      expect(owned).not.toBe(await secretDirectory(otherConnection));
      expect(fs.readdirSync(owned)).toEqual(["pss_owned.duckdb_secret"]);
      const later = await environment("env_secret_later", "later-key");
      expect(fs.readdirSync(await secretDirectory(later))).toEqual([]);
      await releases[0]();
      expect(fs.existsSync(owned)).toBe(false);
   });
});

describe("a networked instance with a DuckLake catalog: setup, then lock", () => {
   let connection: DuckDBConnection;
   let lake: string;

   beforeAll(async () => {
      lake = path.join(root, "lake");
      fs.mkdirSync(path.join(lake, "data"), { recursive: true });
      connection = new DuckDBConnection({
         name: "lake_conn",
         databasePath: ":memory:",
         ...networkedDuckDBOptions("ducklake", "spec"),
      });
      await connection.runSQL("LOAD ducklake");
      await connection.runSQL(
         `ATTACH 'ducklake:${lake}/catalog.ducklake' AS lake (DATA_PATH '${lake}/data/')`,
      );
      await connection.runSQL("CREATE TABLE lake.t AS SELECT 1 AS v");
      allowForLockdown(connection, `${lake}/data/`);
      allowForLockdown(connection, `${origin}/bucket/org_a/`);
      await lockDownDuckDBSession(connection);
   });

   afterAll(async () => {
      await connection.close();
   });

   it("still reads and builds its own catalog, and reads its own prefix", async () => {
      await connection.runSQL("INSERT INTO lake.t VALUES (2)");
      await connection.runSQL("CREATE TABLE lake.u AS SELECT * FROM lake.t");
      expect(
         rowsOf(await connection.runSQL("SELECT count(*) AS n FROM lake.u")),
      ).toEqual([{ n: "2" }]);
      expect(
         rowsOf(
            await connection.runSQL(
               `SELECT * FROM read_csv('${origin}/bucket/org_a/x.csv')`,
            ),
         ),
      ).toEqual([{ a: "7", b: "8" }]);
   });

   it("refuses a read outside its prefix and another catalog", async () => {
      await refused(
         connection,
         `SELECT * FROM read_csv('${origin}/bucket/org_b/x.csv')`,
      );
      await refused(
         connection,
         `ATTACH 'ducklake:${root}/outside/other.ducklake' AS lake2 (DATA_PATH '${root}/outside/')`,
      );
   });

   it("refuses every vector", async () => {
      await expectCommonVectorsRefused(connection);
   });

   it("refuses DuckLake's own functions, maintenance included, and leaves the catalog as it was", async () => {
      const snapshots = async () =>
         Number(
            rowsOf(
               await runInternalSQL(
                  connection,
                  "SELECT count(*) AS n FROM ducklake_snapshots('lake')",
               ),
            )[0]?.n,
         );
      const before = await snapshots();
      for (const statement of [
         "SELECT * FROM ducklake_set_commit_message('lake', 'a', 'b')",
         "SELECT * FROM ducklake_expire_snapshots('lake', older_than => now())",
         "CALL ducklake_cleanup_old_files('lake', cleanup_all => true)",
         "SELECT * FROM ducklake_delete_orphaned_files('lake', cleanup_all => true)",
         "SELECT * FROM ducklake_set_option('lake', 'data_inlining_row_limit', 7)",
         "SELECT * FROM ducklake_table_info('lake')",
      ]) {
         expect(await refused(connection, statement)).toContain("locked down");
      }
      expect(await snapshots()).toBe(before);
      // A table whose name starts like DuckLake's functions still reads.
      await connection.runSQL(
         "CREATE TABLE lake.ducklake_named AS SELECT 1 AS v",
      );
      expect(
         rowsOf(await connection.runSQL("SELECT v FROM lake.ducklake_named")),
      ).toEqual([{ v: 1 }]);
   });

   it("is idempotent on a locked instance", async () => {
      await lockDownDuckDBSession(connection);
   });
});

describe("a single file its setup records", () => {
   it("reads that file after the lock, and nothing beside it", async () => {
      const dir = fs.mkdtempSync(path.join(root, "one-file-"));
      const recorded = path.join(dir, "ca.csv");
      const beside = path.join(dir, "other.csv");
      fs.writeFileSync(recorded, "a\n1\n");
      fs.writeFileSync(beside, "a\n2\n");
      const connection = new DuckDBConnection({
         name: "one_file_conn",
         databasePath: ":memory:",
         ...networkedDuckDBOptions("attached", "spec-one-file"),
      });
      try {
         allowFileForLockdown(connection, recorded);
         await lockDownDuckDBSession(connection);
         expect(
            rowsOf(
               await connection.runSQL(`SELECT * FROM read_csv('${recorded}')`),
            ),
         ).toEqual([{ a: "1" }]);
         await refused(connection, `SELECT * FROM read_csv('${beside}')`);
      } finally {
         await connection.close();
      }
   });

   it("is a local absolute path, never a relative one or a URL", () => {
      expect(() => allowFileForLockdown({}, "ca.pem")).toThrow(
         "Not an absolute local file path",
      );
      expect(() => allowFileForLockdown({}, "s3://bucket/ca.pem")).toThrow(
         "Not an absolute local file path",
      );
   });
});

describe("the CA bundle httpfs reads under the lock", () => {
   const savedBundle = process.env.SSL_CERT_FILE;
   let dir: string;
   let bundle: string;

   beforeAll(() => {
      dir = fs.realpathSync(fs.mkdtempSync(path.join(root, "ca-")));
      bundle = path.join(dir, "bundle.pem");
      for (const file of ["bundle.pem", "own.pem", "beside.pem"]) {
         fs.writeFileSync(path.join(dir, file), file);
      }
   });

   afterEach(() => {
      if (savedBundle === undefined) delete process.env.SSL_CERT_FILE;
      else process.env.SSL_CERT_FILE = savedBundle;
   });

   /** DuckDB holds an allowed path with forward slashes, on Windows too. */
   const asDuckDBPath = (file: string) => file.replaceAll(path.sep, "/");

   /**
    * Lock a connection that reads `prefix`, after `setup`, and hand `use` it
    * and the instance's settings.
    */
   async function locked(
      { setup = "SELECT 1", prefix = "s3://bucket/" },
      use: (
         connection: DuckDBConnection,
         settings: Record<string, unknown>,
      ) => Promise<void>,
   ): Promise<void> {
      const connection = new DuckDBConnection({
         name: "ca_bundle_conn",
         databasePath: ":memory:",
         ...networkedDuckDBOptions("attached", `spec-ca-${prefix}-${setup}`),
      });
      try {
         await connection.runSQL("LOAD httpfs");
         await connection.runSQL(setup);
         allowForLockdown(connection, prefix);
         await lockDownDuckDBSession(connection);
         // Read from another connection on the instance, as a pooled read is.
         const other = await (
            duckDBInstanceOf(connection) as DuckDBInstance
         ).connect();
         const reader = await other.runAndReadAll(
            // As a list: its text form quotes a path by the characters in it.
            "SELECT to_json(current_setting('allowed_paths')) AS allowed, current_setting('ca_cert_file') AS bundle",
         );
         other.closeSync();
         const [[allowed, ca_cert_file]] = reader.getRows();
         await use(connection, {
            allowed_paths: JSON.parse(String(allowed)),
            ca_cert_file,
         });
      } finally {
         await connection.close();
      }
   }

   it("is an absolute SSL_CERT_FILE, then the first system bundle", () => {
      const readable = (files: string[]) => (file: string) =>
         files.includes(file);
      expect(
         hostCaBundlePath(
            "/opt/ca.pem",
            readable(["/opt/ca.pem", "/etc/ssl/certs/ca-certificates.crt"]),
         ),
      ).toBe("/opt/ca.pem");
      expect(
         hostCaBundlePath(
            // Not undefined, which reads the host's own SSL_CERT_FILE.
            "",
            readable(["/etc/ssl/cert.pem", "/etc/pki/tls/certs/ca-bundle.crt"]),
         ),
      ).toBe("/etc/pki/tls/certs/ca-bundle.crt");
      // An SSL_CERT_FILE that is missing, or relative, is passed over.
      expect(
         hostCaBundlePath(
            "/missing.pem",
            readable(["/etc/ssl/certs/ca-certificates.crt"]),
         ),
      ).toBe("/etc/ssl/certs/ca-certificates.crt");
      expect(
         hostCaBundlePath(
            "relative/ca.pem",
            readable(["relative/ca.pem", "/etc/ssl/cert.pem"]),
         ),
      ).toBe("/etc/ssl/cert.pem");
      expect(hostCaBundlePath(undefined, () => false)).toBeUndefined();
   });

   it("is the one file allowed, for every connection on the instance", async () => {
      process.env.SSL_CERT_FILE = bundle;
      await locked({}, async (connection, settings) => {
         expect(settings).toEqual({
            allowed_paths: [asDuckDBPath(bundle)],
            ca_cert_file: bundle,
         });
         for (const file of ["beside.pem", "own.pem", "*", "../ca-*/*"]) {
            await refused(
               connection,
               `SELECT * FROM read_text('${dir}/${file}')`,
            );
         }
         await refused(connection, "SELECT * FROM read_text('/etc/hosts')");
         await refused(connection, `COPY (SELECT 1) TO '${dir}/beside.pem'`);
         await refused(connection, "SET ca_cert_file=''");
      });
   });

   it("is the file a setup named itself, in place of the host's", async () => {
      process.env.SSL_CERT_FILE = bundle;
      const own = path.join(dir, "own.pem");
      await locked(
         { setup: `SET ca_cert_file='${own}'` },
         async (connection, settings) => {
            expect(settings).toEqual({
               allowed_paths: [asDuckDBPath(own)],
               ca_cert_file: own,
            });
            await refused(connection, `SELECT * FROM read_text('${bundle}')`);
         },
      );
   });

   it("is not allowed on a connection that reads no URL", async () => {
      process.env.SSL_CERT_FILE = bundle;
      const prefix = path.join(root, "pkg");
      await locked({ prefix }, async (connection, settings) => {
         expect(settings).toEqual({ allowed_paths: [], ca_cert_file: "" });
         await refused(connection, `SELECT * FROM read_text('${bundle}')`);
      });
   });

   it("allows nothing on a host that has none, and warns once", async () => {
      delete process.env.SSL_CERT_FILE;
      // A host with no bundle has warned already, at an earlier spec's lock.
      resetNoCaBundleWarningForTesting();
      const access = spyOn(fs, "accessSync").mockImplementation(() => {
         throw new Error("simulated: unreadable");
      });
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         for (const setup of ["SELECT 1", "SELECT 2"]) {
            await locked({ setup }, async (_, settings) => {
               expect(settings).toEqual({
                  allowed_paths: [],
                  ca_cert_file: "",
               });
            });
         }
         const warned = warn.mock.calls.map(([message]) => String(message));
         expect(warned.filter((m) => m.includes("No CA bundle"))).toHaveLength(
            1,
         );
      } finally {
         warn.mockRestore();
         access.mockRestore();
      }
   });
});

describe("two lookups locking one instance at once", () => {
   it("both settle, the second finding the instance the first locked", async () => {
      const connection = new DuckDBConnection({
         name: "concurrent_lock",
         databasePath: ":memory:",
         ...networkedDuckDBOptions("ducklake", "spec-concurrent"),
      });
      try {
         // Two queries' connection lookups reach a fresh instance together.
         await Promise.all([
            lockDownDuckDBSession(connection),
            lockDownDuckDBSession(connection),
            lockDownDuckDBSession(connection),
         ]);
         expect(
            rowsOf(
               await runInternalSQL(
                  connection,
                  "SELECT current_setting('lock_configuration') AS v",
               ),
            ),
         ).toEqual([{ v: true }]);
      } finally {
         await connection.close();
      }
   });
});

describe("a MotherDuck connection whose lock fails", () => {
   /** A session that answers like an unlocked instance and fails on `failOn`. */
   const stubSession = (failOn: RegExp) =>
      ({
         runSQL: async (sql: string) => {
            if (failOn.test(sql))
               throw new Error("simulated MotherDuck failure");
            if (/current_setting\('enable_external_access'\)/.test(sql)) {
               return { rows: [{ v: true }] };
            }
            if (/current_setting\('temp_directory'\)/.test(sql)) {
               return { rows: [{ v: "" }] };
            }
            return { rows: [{ v: false }] };
         },
      }) as unknown as DuckDBConnection;

   for (const [step, failOn] of [
      ["secret manager start", /duckdb_secrets\(\)/],
      ["allowlist", /allowed_directories/],
      ["enable_external_access=false", /SET enable_external_access=false/],
      ["lock_configuration", /SET lock_configuration=true/],
      ["a catalog read after the lock", /information_schema\.schemata/],
   ] as const) {
      it(`fails by name, at ${step}, rather than come up half-locked`, async () => {
         await expect(
            lockDownDuckDBSession(stubSession(failOn), {
               motherDuck: "md_prod",
            }),
         ).rejects.toThrow(
            `MotherDuck connection 'md_prod' could not be locked down (step: ${step})`,
         );
      });
   }
});

describe("azureAllowPrefix", () => {
   it("keeps the directory of a SAS or file URL, never its query", () => {
      expect(
         azureAllowPrefix(
            "https://acct.blob.core.windows.net/c/dir/*.parquet?sv=1&sig=x",
         ),
      ).toBe("https://acct.blob.core.windows.net/c/dir/");
      expect(
         azureAllowPrefix("abfss://c@acct.dfs.core.windows.net/dir/file.csv"),
      ).toBe("abfss://c@acct.dfs.core.windows.net/dir/");
      expect(azureAllowPrefix(undefined)).toBeUndefined();
   });
});

describe("dollar-quoted strings", () => {
   it("never open on a digit-led tag, which DuckDB reads as a parameter", () => {
      expect(
         tokenizeDuckDBSQL("SELECT $1$ ; CALL x() ; $1$").map((t) => t.value),
      ).toEqual([
         "select",
         "$",
         "1",
         "$",
         ";",
         "call",
         "x",
         "(",
         ")",
         ";",
         "$",
         "1",
         "$",
      ]);
      expect(
         tokenizeDuckDBSQL("SELECT $a1$ ; x $a1$").map((t) => t.kind),
      ).toEqual(["word", "string"]);
   });
});

describe("the lexer reads characters as DuckDB does", () => {
   let instance: DuckDBInstance;
   let duck: Awaited<ReturnType<DuckDBInstance["connect"]>>;

   beforeAll(async () => {
      instance = await DuckDBInstance.create(":memory:");
      duck = await instance.connect();
   });

   afterAll(() => {
      duck.closeSync();
      instance.closeSync();
   });

   const runs = async (sql: string) => {
      try {
         await duck.run(sql);
         return true;
      } catch {
         return false;
      }
   };

   /** Every space DuckDB reads, those JavaScript's `\s` adds, and a sample of the rest. */
   const candidates = (): string[] => {
      const codes = new Set<number>();
      for (let cp = 1; cp < 0x100; cp++) codes.add(cp);
      for (let cp = 0x2000; cp < 0x2070; cp++) codes.add(cp);
      for (const cp of [0x1680, 0x180e, 0x3000, 0x3001, 0xfeff, 0xfffd]) {
         codes.add(cp);
      }
      for (let cp = 0x100; cp < 0xd800; cp += 251) codes.add(cp);
      return [...codes].map((cp) => String.fromCharCode(cp));
   };

   it("whitespace", async () => {
      const differ: string[] = [];
      for (const c of candidates()) {
         if (/[!-~]/.test(c)) continue;
         const tokens = tokenizeDuckDBSQL(`SELECT${c}1`);
         const lexer = tokens.length === 2 && tokens[0].value === "select";
         const duckdb =
            c === "\v" ? await runs(`\vSELECT 1`) : await runs(`SELECT${c}1`);
         if (lexer !== duckdb) differ.push(c.charCodeAt(0).toString(16));
      }
      expect(differ).toEqual([]);
   });

   it("identifier characters", async () => {
      const differ: string[] = [];
      for (const c of candidates()) {
         if (c < "\u0080") continue;
         const tokens = tokenizeDuckDBSQL(`x${c}y`);
         const lexer = tokens.length === 1 && tokens[0].kind === "word";
         let duckdb = false;
         try {
            const reader = await duck.runAndReadAll(`SELECT 1 AS x${c}y`);
            duckdb = reader.columnNames()[0] === `x${c}y`;
         } catch {
            duckdb = false;
         }
         if (lexer !== duckdb) differ.push(c.charCodeAt(0).toString(16));
      }
      expect(differ).toEqual([]);
   });
});

// POSIX only: with no uid to check ownership against, Windows leaves it.
describe.skipIf(process.platform === "win32")(
   "the retired shared secret directory is removed at startup",
   () => {
      let restore: () => void;
      let tempRoot: string;
      let retired: string;

      beforeAll(() => {
         tempRoot = fs.realpathSync(
            fs.mkdtempSync(path.join(os.tmpdir(), "retired-secrets-")),
         );
         ({ restore } = installSettings({
            env: { PUBLISHER_DUCKDB_TEMP_DIRECTORY: tempRoot },
         }));
         retired = path.join(
            tempRoot,
            "publisher-duckdb",
            "no-persistent-secrets",
         );
      });

      afterAll(() => {
         restore();
         fs.rmSync(tempRoot, { recursive: true, force: true });
      });

      it("removes it, with the secrets in it", () => {
         fs.mkdirSync(retired, { recursive: true });
         fs.writeFileSync(path.join(retired, "old.duckdb_secret"), "x");
         removeRetiredSharedSecretDirectory();
         expect(fs.existsSync(retired)).toBe(false);
      });

      it("does nothing when it is missing", () => {
         expect(fs.existsSync(retired)).toBe(false);
         expect(() => removeRetiredSharedSecretDirectory()).not.toThrow();
      });

      it("leaves a symlink, and what it points at, alone", () => {
         const target = path.join(tempRoot, "elsewhere");
         fs.mkdirSync(target, { recursive: true });
         fs.writeFileSync(path.join(target, "keep.txt"), "keep");
         fs.mkdirSync(path.dirname(retired), { recursive: true });
         fs.symlinkSync(target, retired);
         try {
            removeRetiredSharedSecretDirectory();
            expect(fs.lstatSync(retired).isSymbolicLink()).toBe(true);
            expect(fs.readFileSync(path.join(target, "keep.txt"), "utf8")).toBe(
               "keep",
            );
         } finally {
            fs.unlinkSync(retired);
         }
      });

      it("survives a directory it cannot remove", () => {
         fs.mkdirSync(retired, { recursive: true });
         fs.writeFileSync(path.join(retired, "locked.duckdb_secret"), "x");
         fs.chmodSync(retired, 0o500);
         try {
            expect(() => removeRetiredSharedSecretDirectory()).not.toThrow();
            // Root ignores the mode and removes it anyway.
            if (process.getuid?.() !== 0) {
               expect(
                  fs.existsSync(path.join(retired, "locked.duckdb_secret")),
               ).toBe(true);
            }
         } finally {
            if (fs.existsSync(retired)) fs.chmodSync(retired, 0o700);
            fs.rmSync(retired, { recursive: true, force: true });
         }
      });
   },
);
