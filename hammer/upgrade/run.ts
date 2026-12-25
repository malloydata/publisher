#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The upgrade test: the last released Publisher builds materializations, and
// this checkout's build, started on the same server root and the same data,
// must keep serving them.
//
//   bun hammer/upgrade/run.ts                  # from npm's `latest`
//   bun hammer/upgrade/run.ts --from 0.14.2    # from a given release
//   bun hammer/upgrade/run.ts --keep           # leave the workdir and Postgres up
//
// 1. Install the released server (`npm view` resolves `latest` to a version
//    first, so the report names what ran) and start it on a fresh server root.
// 2. Build the fixture package (fixture/upgrade): every route there writes a
//    table, into the Postgres warehouse or the source's own DuckDB.
// 3. Change the source data, so a stored answer and a live one differ, and
//    record each probe's answer and which tier served it. Stop the server.
// 4. Start this checkout's build on the SAME server root, config and data,
//    without re-initializing storage.
// 5. Assert: it reaches `serving` with no load errors; every probe is answered
//    from the same tier with the same rows (a live answer would show the
//    change, so equal rows mean the stored table bound); every run record and
//    its manifest still reads.
// 6. Build again on the new server, then force a rebuild, and check both
//    succeed and the forced one serves the changed data from the same tiers.
// 7. Downgrade: stop this build and start the released server again on the
//    same root and data, now as this build left them (the store after its
//    migrations, run records, manifests, stored tables). It must reach
//    `serving` with no load errors, list the package, keep reading every run
//    record, and answer every probe from the same stored tier (never a silent
//    live answer), with either the answer it stored before the upgrade or the
//    changed data. The extract's DuckLake catalog, made by the released
//    server's DuckDB and written by this build, must still hold the format it
//    was made at. A catalog this build makes in the format it creates by
//    default (`ducklake.newCatalogFormat`), and one in format 1.1, must attach
//    on the released server, whose DuckDB then reads and writes it at the same
//    format, when that DuckDB reads the format; else the released server must
//    refuse it with an error naming the format. Skipped when a release
//    plan between the two declares a rollback floor above the released
//    server (hammer/lib/rollback_floor.ts); the report says which plan.
//
//   bun hammer/upgrade/run.ts --target 0.30.0  # the tree is headed for 0.30.0
//
// Without --target (main) no rollback floor applies and the downgrade always
// runs; a release/<x.y> branch passes x.y.0, and plan floors up to it apply.
//
// What it needs: Docker, for a throwaway Postgres source warehouse. No
// warehouse credentials, nothing from the network but npm.
//
// Assertions are on behaviour, never on a wire value a release may change on
// purpose. See KNOWN_DIFFERENCES below; add to it when a release renames one.
//
// With HAMMER_LOG_DIR set (CI sets it), writes upgrade-report.json and both
// servers' logs there; `bun hammer/upgrade/summary.ts` renders the report.

import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "fs";
import { cp } from "fs/promises";
import { createRequire } from "module";
import os from "os";
import path from "path";
import { writeConfig } from "../lib/config";
import { PortAllocator } from "../lib/ports";
import { reapStaleContainers, startPostgres } from "../lib/postgres";
import { Rest } from "../lib/rest";
import { buildServerIfNeeded, startServer } from "../lib/server";
import {
   isReleaseVersion,
   type DowngradeResult,
   type ProbeRecord,
   type UpgradeCheck,
   type UpgradeReport,
} from "../lib/upgrade_report";
import { floorFor, readPlanFloors } from "../lib/rollback_floor";
import { settings } from "../../packages/server/src/settings";
import { isCatalogFormatSupportedByEngine } from "../../packages/server/src/service/connections/types/ducklake_version";
import { log, runOrThrow } from "../lib/util";

const PACKAGE = "upgrade";
const MODEL = "upgrade.malloy";
const ENV = "upgrade";

/**
 * Wire values a release changed on purpose. A RELEASED server's values are
 * mapped to today's spelling before they are compared, so a rename is not read
 * as a regression; this checkout's values are not mapped, so a return to an
 * old spelling on main fails. Each entry names the release that made it.
 */
const KNOWN_DIFFERENCES = {
   /** `servedFrom` (0.15.0 renamed the colocated tier to database, #1859). */
   servedFrom: { colocated: "database" } as Record<string, string>,
};

/**
 * A release that rebuilds every stored table once, on purpose: an upgrade
 * from a release below it is a declared cold rebuild. 0.28.0's address flip
 * (docs/addressing-design.md, section 4.1) gives every stored source a new
 * address, so after the upgrade none has a table until it is rebuilt, and each
 * answers live (a rollup falls back to its base). Nothing is carried across.
 *
 * Keyed on the release upgraded FROM, since this checkout's version reads
 * 0.0.0-dev: once npm's `latest` is at or past it, the window closes by
 * itself and the strict assertions apply again. Raise it only for a release
 * whose upgrade guide declares a cold rebuild.
 *
 * Within the window each probe after the upgrade must be one of:
 * - warm: from the database tier with the same answer as before, as outside
 *   the window (a checkout from before the flip, such as today's main);
 * - cold: a live answer, equal to its live query's (the changed data).
 * Anything else fails: an error, a refusal, or a stored answer that is neither.
 * A cold probe must then be rebuilt by the ordinary build: served from the
 * database tier with the changed data. A warm probe is checked as outside.
 * Whether a checkout is cold is read from its answers, not declared, so the
 * same test passes both before and after the flip merges.
 */
const COLD_REBUILD_BELOW = "0.28.0";

/** Whether release `a` is below release `b`, by major, minor and patch. */
function releaseBelow(a: string, b: string): boolean {
   const parts = (v: string) =>
      v
         .split(/[-+]/)[0]
         .split(".")
         .map((n) => Number(n));
   const [x, y] = [parts(a), parts(b)];
   for (let i = 0; i < 3; i++) if (x[i] !== y[i]) return x[i] < y[i];
   // A prerelease of b is below b.
   return a.includes("-") && !b.includes("-");
}

/**
 * Differences this test deliberately does not assert on, because a release
 * may change them without breaking an upgrade:
 *
 * - table names and `sourceEntityId`s (content addresses): a release may name
 *   tables differently (0.15.0's readable names) or hash a source differently,
 *   which makes its next build write a new table rather than carry the old one
 *   forward. The test asserts the old tables still SERVE after the upgrade, and
 *   that a build succeeds; whether that build carried tables forward is
 *   reported, not asserted.
 * - a manifest's `origin` and other bookkeeping fields (0.15.0 changed
 *   manifest origins and host-owned versions);
 * - the path report's shape, beyond `servedBy.tier`, which is read when both
 *   versions report it.
 *
 * And differences in how the released server is driven, handled rather than
 * asserted:
 *
 * - flag and variable names: releases before 0.15.0 read `--server_root`,
 *   `--mcp_port`, `--init` and `PERSIST_STORAGE_MODE`, and ignore the derived
 *   names (`--root`, `--mcp-port`, `--initialize-storage`,
 *   `PUBLISHER_PERSIST_STORAGE_MODE`). Which a release reads is asked of its
 *   `--help`. A released server is told to serve stored tables by the name
 *   it reads; this tree always does and reads neither.
 * - `servedFrom` on the released server: some releases report no tier for a
 *   database table, so before the upgrade a stored answer is proven by its
 *   rows (the data changed after the build) and `servedFrom` is checked only
 *   when reported. After the upgrade both are asserted.
 *
 * The fixture is written for releases that read `#(rollup)` (0.15.0's name;
 * earlier releases read `#(preaggregate)`) and the named `#(materialize)
 * name=` form, so `--from` an older release fails those probes before the
 * upgrade, by design.
 */

/** The data each build reads, and the change made after the first build. */
const SEED = `
CREATE TABLE public.up_orders (
   order_id integer, order_date date, region text, category text, amount numeric
);
INSERT INTO public.up_orders VALUES
   (1, '2026-01-01', 'US', 'books', 100),
   (2, '2026-01-01', 'EU', 'books', 50),
   (3, '2026-01-02', 'US', 'tools', 200),
   (4, '2026-01-02', 'EU', 'tools', 25);
`;
const MUTATION = `INSERT INTO public.up_orders VALUES (99, '2026-01-01', 'US', 'books', 1000);`;

interface Probe {
   id: string;
   /** The route the probe reads, for the report. */
   route: string;
   /** The tier it must be answered from, in today's spelling. */
   tier: "database" | "extract";
   query: string;
   /** The same answer computed live, from the unannotated source. */
   live: string;
}

const PROBES: Probe[] = [
   {
      id: "materialize-named-database-postgres",
      route: '#(materialize) name="up_daily" on Postgres (database tier)',
      tier: "database",
      query: "run: daily_named -> { select: order_date, total_amount; order_by: order_date asc }",
      live: "run: live_orders -> { group_by: order_date; aggregate: total_amount is amount.sum(); order_by: order_date asc }",
   },
   {
      id: "materialize-database-postgres",
      route: "#(materialize) on Postgres (database tier)",
      tier: "database",
      query: "run: by_region -> { select: region, total_amount; order_by: region asc }",
      live: "run: live_orders -> { group_by: region; aggregate: total_amount is amount.sum(); order_by: region asc }",
   },
   {
      id: "rollup-database-postgres",
      route: '#(rollup) grain=["category"] on Postgres (database tier)',
      tier: "database",
      query: "run: orders -> { group_by: category; aggregate: total; order_by: category asc }",
      live: "run: live_orders -> { group_by: category; aggregate: total is amount.sum(); order_by: category asc }",
   },
   {
      id: "materialize-database-duckdb",
      route: "#(materialize) on DuckDB (database tier)",
      tier: "database",
      query: "run: duck_by_category -> { select: category, total_amount; order_by: category asc }",
      live: "run: live_orders -> { group_by: category; aggregate: total_amount is amount.sum(); order_by: category asc }",
   },
   {
      id: "materialize-named-database-duckdb",
      route: '#(materialize) name="up_duck_daily" on DuckDB (database tier)',
      tier: "database",
      query: "run: duck_daily -> { select: order_date, total_amount; order_by: order_date asc }",
      live: "run: live_orders -> { group_by: order_date; aggregate: total_amount is amount.sum(); order_by: order_date asc }",
   },
   {
      id: "extract-ducklake",
      route: '#(extract) into="credible.up_extract" (a managed DuckLake)',
      tier: "extract",
      query: "run: extract_by_region -> { select: region, order_count; order_by: region asc }",
      live: "run: live_orders -> { group_by: region; aggregate: order_count is count(); order_by: region asc }",
   },
];

type Check = UpgradeCheck;

interface Args {
   from?: string;
   /** The release this tree is headed for, when known (a release branch). */
   target?: string;
   keep: boolean;
}

function parseArgs(argv: string[]): Args {
   const a: Args = { keep: false };
   for (let i = 0; i < argv.length; i++) {
      if (argv[i] === "--from") a.from = argv[++i];
      else if (argv[i] === "--target") a.target = argv[++i];
      else if (argv[i] === "--keep") a.keep = true;
      else {
         console.error(
            "Usage: bun hammer/upgrade/run.ts [--from <version>] [--target <version>] [--keep]",
         );
         process.exit(2);
      }
   }
   return a;
}

/**
 * A RELEASED server's tier in today's spelling. Only the released server's
 * values go through this: this checkout's are asserted exactly, so a return
 * to an old spelling on main fails.
 */
const releasedTier = (t: string | null | undefined): string | null =>
   t ? (KNOWN_DIFFERENCES.servedFrom[t] ?? t) : null;

/**
 * An npm command, tried up to three times: as a release gate, a registry
 * hiccup must not read as an upgrade fault (a 2026-12-16 nightly failed on an
 * ETARGET for a dependency npm had not yet served).
 */
async function npm(
   cmd: string[],
   opts: Parameters<typeof runOrThrow>[1],
): ReturnType<typeof runOrThrow> {
   for (let attempt = 1; ; attempt++) {
      try {
         return await runOrThrow(cmd, opts);
      } catch (e) {
         if (attempt >= 3) throw e;
         // runOrThrow's message is the exit code, then stdout, then stderr:
         // the last line says why.
         const reason = (e as Error).message.trim().split("\n").pop();
         log.info(
            `${cmd.slice(0, 2).join(" ")} failed (attempt ${attempt} of 3: ${reason}), retrying in 20 s`,
         );
         await Bun.sleep(20_000);
      }
   }
}

/**
 * The catalogs this build makes for the downgraded server: one in the format
 * Publisher creates by default, and one in 1.1, which is the same one if the
 * default becomes 1.1.
 */
const NEW_CATALOGS = [
   ...new Set<string>([settings.get("ducklake.newCatalogFormat"), "1.1"]),
].map((format) => ({
   format,
   db: `up_catalog_${format.replace(".", "_")}`,
}));

/** Every request this test makes gives up after this long. */
const FETCH_TIMEOUT_MS = 60_000;

/** Rows compared as JSON, so a number and its string spelling differ. */
const same = (a: unknown, b: unknown): boolean =>
   JSON.stringify(a) === JSON.stringify(b);

async function queryProbe(rest: Rest, malloy: string): Promise<ProbeRecord> {
   const out = await rest.query(PACKAGE, MODEL, { query: malloy });
   let pathTier: string | undefined;
   try {
      const raw = await fetch(
         `${rest.baseUrl}/api/v0/environments/${ENV}/packages/${PACKAGE}/models/${MODEL}/query`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ query: malloy, compactJson: true }),
            signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
         },
      );
      const json = (await raw.json()) as {
         path?: { servedBy?: { tier?: string } };
      };
      pathTier = json.path?.servedBy?.tier;
   } catch {
      pathTier = undefined;
   }
   return {
      rows: out.rows,
      servedFrom: out.servedFrom ?? null,
      ...(pathTier ? { pathTier } : {}),
   };
}

/** A call's value, or its error's message, without a throw. */
async function attempt<T>(
   fn: () => Promise<T>,
): Promise<{ ok: true; value: T } | { ok: false; error: string }> {
   try {
      return { ok: true, value: await fn() };
   } catch (e) {
      return { ok: false, error: (e as Error).message };
   }
}

/** The format a DuckLake catalog in `db` records. */
async function catalogFormat(
   pg: Awaited<ReturnType<typeof startPostgres>>,
   db: string,
): Promise<string | undefined> {
   const rows = await pg.query(
      db,
      "SELECT value FROM ducklake_metadata WHERE key = 'version'",
   );
   return rows[0]?.value;
}

/**
 * Make a DuckLake catalog of `format` with this checkout's DuckDB, by the
 * option Publisher's own attach passes. In a process of its own: this one has
 * the released server's DuckDB loaded.
 */
async function makeCatalog(
   repoRoot: string,
   catalogUrl: string,
   dataPath: string,
   format: string,
): Promise<void> {
   const script = `
      const { DuckDBInstance } = require("@duckdb/node-api");
      (async () => {
         const c = await (await DuckDBInstance.create(":memory:")).connect();
         await c.run("INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;");
         await c.run("ATTACH '" + process.env.CATALOG_URL + "' AS lake (DATA_PATH '" + process.env.CATALOG_DATA + "', DUCKLAKE_VERSION '" + process.env.CATALOG_FORMAT + "')");
         await c.run("CREATE TABLE lake.main.t AS SELECT 1 AS id");
         c.closeSync();
      })().catch((e) => { console.error(e.message); process.exit(1); });
   `;
   await runOrThrow(["node", "-e", script], {
      cwd: path.join(repoRoot, "packages", "server"),
      env: {
         CATALOG_URL: catalogUrl,
         CATALOG_DATA: dataPath,
         CATALOG_FORMAT: format,
      },
      timeoutMs: 2 * 60_000,
   });
}

/** The ids in the catalog's table after the released server's DuckDB adds 2. */
async function readAndWriteCatalog(
   releasedEntry: string,
   catalogUrl: string,
   dataPath: string,
): Promise<number[]> {
   const { DuckDBInstance } = createRequire(releasedEntry)(
      "@duckdb/node-api",
   ) as typeof import("@duckdb/node-api");
   const instance = await DuckDBInstance.create(":memory:");
   const c = await instance.connect();
   try {
      await c.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await c.run(`ATTACH '${catalogUrl}' AS lake (DATA_PATH '${dataPath}')`);
      await c.run("INSERT INTO lake.main.t VALUES (2)");
      const read = await c.runAndReadAll(
         "SELECT id FROM lake.main.t ORDER BY id",
      );
      return read.getRows().map((r) => Number(r[0]));
   } finally {
      c.closeSync();
      instance.closeSync();
   }
}

async function statusErrors(rest: Rest): Promise<unknown[]> {
   const s = (await (
      await fetch(`${rest.baseUrl}/api/v0/status`, {
         signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      })
   ).json()) as {
      loadErrors?: unknown[];
   };
   return s.loadErrors ?? [];
}

async function main(): Promise<void> {
   const args = parseArgs(process.argv.slice(2));
   if (args.from !== undefined && !isReleaseVersion(args.from)) {
      console.error(
         `--from must be a release version (x.y.z or x.y.z-pre), got ${JSON.stringify(args.from)}`,
      );
      process.exit(2);
   }
   if (args.target !== undefined && !isReleaseVersion(args.target)) {
      console.error(
         `--target must be a release version (x.y.z), got ${JSON.stringify(args.target)}`,
      );
      process.exit(2);
   }
   const started = new Date();
   const repoRoot = path.resolve(import.meta.dir, "..", "..");
   const logDir = process.env.HAMMER_LOG_DIR;
   const workdir = mkdtempSync(path.join(os.tmpdir(), "publisher-upgrade-"));
   log.info(`workdir: ${workdir}`);

   const checks: Check[] = [];
   const notes: string[] = [];
   const probes: UpgradeReport["probes"] = Object.fromEntries(
      PROBES.map((p) => [p.id, { route: p.route }]),
   );
   const check = (
      phase: string,
      name: string,
      ok: boolean,
      detail?: string,
   ): boolean => {
      checks.push({ phase, name, ok, ...(ok || !detail ? {} : { detail }) });
      (ok ? log.ok : log.err)(
         `[${phase}] ${name}${ok || !detail ? "" : ` — ${detail}`}`,
      );
      return ok;
   };

   const toVersion = (
      (await Bun.file(
         path.join(repoRoot, "packages", "server", "package.json"),
      ).json()) as { version: string }
   ).version;
   let fromVersion = args.from ?? "";
   let harnessError: string | undefined;
   let downgrade: DowngradeResult = {
      status: "not run",
      reason: "the run ended before the upgrade passed",
   };
   const stops: (() => Promise<void>)[] = [];

   try {
      // 1. The released server, installed into its own directory rather than
      // run through npx's shared cache, so the version is exact and the
      // process is the server itself (npx would sit between it and SIGTERM).
      if (!fromVersion) {
         const r = await npm(
            ["npm", "view", "@malloy-publisher/server@latest", "version"],
            { timeoutMs: 60_000 },
         );
         const latest = r.stdout.trim();
         if (!isReleaseVersion(latest))
            throw new Error(
               `npm view returned ${JSON.stringify(latest)}, not a release version`,
            );
         fromVersion = latest;
      }
      log.step(`installing @malloy-publisher/server@${fromVersion}`);
      const releasedDir = path.join(workdir, "released");
      mkdirSync(releasedDir, { recursive: true });
      writeFileSync(path.join(releasedDir, "package.json"), '{"private":true}');
      await npm(
         [
            "npm",
            "install",
            "--no-audit",
            "--no-fund",
            "--loglevel=error",
            `@malloy-publisher/server@${fromVersion}`,
         ],
         // Three tries must fit the job's 30 minutes.
         { cwd: releasedDir, timeoutMs: 6 * 60_000 },
      );
      const releasedEntry = path.join(
         releasedDir,
         "node_modules",
         "@malloy-publisher",
         "server",
         "dist",
         "server.mjs",
      );
      if (!existsSync(releasedEntry))
         throw new Error(`the install has no ${releasedEntry}`);

      await buildServerIfNeeded(repoRoot);

      // The data both servers share: one Postgres source warehouse and the
      // server root.
      await reapStaleContainers();
      const pg = await startPostgres({ keep: args.keep });
      stops.push(() => (args.keep ? Promise.resolve() : pg.stop()));
      await pg.resetDbs([
         "up_source",
         "up_catalog",
         ...NEW_CATALOGS.map((c) => c.db),
      ]);
      await pg.sql("up_source", SEED);
      const dataDir = path.join(workdir, "data");
      const serverRoot = path.join(workdir, "server-root");
      mkdirSync(serverRoot, { recursive: true });
      const pkgDir = path.join(dataDir, "packages", PACKAGE);
      await cp(path.join(import.meta.dir, "fixture", PACKAGE), pkgDir, {
         recursive: true,
      });
      const pgConn = {
         host: pg.host,
         port: pg.hostPort,
         databaseName: "up_source",
         userName: pg.user,
         password: pg.password,
      };
      // The extract's DuckLake: a catalog in Postgres, files under the workdir,
      // and the destination's own schema, made before either server starts.
      const lakeData = `${path.join(workdir, "lake")}/`;
      mkdirSync(lakeData, { recursive: true });
      const catalog = {
         postgresConnection: { ...pgConn, databaseName: "up_catalog" },
      };
      // By the released server's own DuckDB: a newer engine would make a catalog
      // of a newer DuckLake format, which the released server cannot attach.
      let releasedDuckDB: string;
      {
         const { DuckDBInstance } = createRequire(releasedEntry)(
            "@duckdb/node-api",
         ) as typeof import("@duckdb/node-api");
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.hostPort} dbname=up_catalog user=${pg.user} password=${pg.password}' AS lake (DATA_PATH '${lakeData}')`,
         );
         await w.run("CREATE SCHEMA lake.extracts");
         const v = await w.runAndReadAll("SELECT version()");
         releasedDuckDB = String(v.getRows()[0][0]);
         w.closeSync();
         instance.closeSync();
      }
      const madeAtFormat = await catalogFormat(pg, "up_catalog");
      const configPath = path.join(dataDir, "publisher.config.json");
      await writeConfig({
         configPath,
         environments: [
            {
               name: ENV,
               packages: [{ name: PACKAGE, location: pkgDir }],
               connections: [
                  {
                     name: "orders_pg",
                     type: "postgres",
                     postgresConnection: pgConn,
                  },
                  {
                     name: "duck",
                     type: "duckdb",
                     duckdbConnection: {
                        attachedDatabases: [
                           {
                              name: "pgsrc",
                              type: "postgres",
                              postgresConnection: pgConn,
                           },
                        ],
                     },
                  },
                  {
                     name: "credible",
                     type: "ducklake",
                     managed: true,
                     ducklakeConnection: {
                        catalog,
                        storage: { bucketUrl: lakeData },
                     },
                  },
               ],
               storageDestinations: [
                  {
                     name: "lake",
                     type: "ducklake",
                     ducklakeConnection: {
                        catalog,
                        storage: { bucketUrl: lakeData },
                        destinationSchema: "extracts",
                     },
                  },
               ],
            },
         ],
      });

      const ports = new PortAllocator();
      // A release before 0.15.0 reads only the old flag and variable names
      // (KNOWN_DIFFERENCES); asked of its --help, not of its version number.
      const help = await runOrThrow(["node", releasedEntry, "--help"], {
         cwd: workdir,
         timeoutMs: 60_000,
      });
      const legacyFlags = !/--root\b/.test(help.stdout + help.stderr);
      if (legacyFlags)
         notes.push(
            `${fromVersion} reads the pre-0.15.0 flag names; started with them`,
         );
      const boot = async (label: string, released: boolean, init: boolean) => {
         const [port, mcpPort] = await ports.allocate(2);
         const legacy = released && legacyFlags;
         const server = await startServer({
            repoRoot,
            serverRoot,
            configPath,
            port,
            mcpPort,
            init,
            extraEnv: {
               PUBLISHER_NO_MCP_CONFIG: "1",
               // A released server predates materialization and storage
               // serving always on, so it is told to, by the names it reads;
               // this tree reads none of them.
               ...(released
                  ? {
                       PUBLISHER_MATERIALIZE: "true",
                       [legacy
                          ? "PERSIST_STORAGE_MODE"
                          : "PUBLISHER_PERSIST_STORAGE_MODE"]: "on",
                    }
                  : {}),
            },
            logFile: path.join(workdir, `${label}.log`),
            ...(released
               ? { command: ["node", releasedEntry], cwd: workdir }
               : {}),
            legacyFlags: legacy,
         });
         stops.push(server.stop);
         return {
            server,
            rest: new Rest(server.baseUrl, ENV),
            ports: [port, mcpPort],
         };
      };

      // 2-3. The released server builds, the data changes, the answers are
      // recorded.
      const before = await boot("released", true, true);
      const phase1 = `before (${fromVersion})`;
      const errsBefore = await statusErrors(before.rest);
      check(
         phase1,
         "starts with no load errors",
         same(errsBefore, []),
         JSON.stringify(errsBefore),
      );
      const built = await attempt(() => before.rest.build(PACKAGE));
      check(
         phase1,
         "builds the package",
         built.ok,
         built.ok ? undefined : built.error,
      );
      // Nothing after this means anything without the first build.
      if (!built.ok) throw new Error("the released server's build failed");
      const firstBuild = built.value;
      await pg.sql("up_source", MUTATION);
      // Probes whose stored answer differed from live before the upgrade:
      // only for these can equal rows afterwards show the table still binds.
      const stale = new Set<string>();
      for (const p of PROBES) {
         const rec = await queryProbe(before.rest, p.query);
         const live = await queryProbe(before.rest, p.live);
         probes[p.id].before = rec;
         // The evidence a table answered, and the precondition the comparison
         // after the upgrade rests on: the data changed after the build, so
         // only a stored table can still give the old answer, and were the two
         // equal, equal rows after the upgrade would prove nothing.
         if (
            check(
               phase1,
               `${p.id}: answered from its stored table (not live)`,
               !same(rec.rows, live.rows),
               `stored and live both ${JSON.stringify(rec.rows)}`,
            )
         )
            stale.add(p.id);
         // `servedFrom` is checked when the release reports it; some older
         // releases report no tier for a database table.
         if (rec.servedFrom === null)
            notes.push(`${p.id}: ${fromVersion} reported no servedFrom`);
         else
            check(
               phase1,
               `${p.id}: servedFrom names ${p.tier}`,
               releasedTier(rec.servedFrom) === p.tier,
               `servedFrom ${rec.servedFrom}`,
            );
      }
      const runsBefore = await before.rest.listMaterializations(PACKAGE);
      check(
         phase1,
         "the build's run record lists",
         runsBefore.some((r) => r.id === firstBuild.id),
         `runs: ${JSON.stringify(runsBefore.map((r) => r.id))}`,
      );
      await before.server.stop();
      ports.release(before.ports);

      // 4-5. This checkout's build on the same root and data.
      const after = await boot("current", false, false);
      const phase2 = `after (${toVersion} from this checkout)`;
      const coldWindow = releaseBelow(fromVersion, COLD_REBUILD_BELOW);
      if (coldWindow)
         notes.push(
            `${fromVersion} is below ${COLD_REBUILD_BELOW}, a declared cold rebuild: each probe may answer live after the upgrade, and must then be rebuilt`,
         );
      // Probes answered live after the upgrade (only within the window).
      const cold = new Set<string>();
      const errs = await statusErrors(after.rest);
      check(
         phase2,
         "starts with no load errors",
         same(errs, []),
         JSON.stringify(errs),
      );
      for (const p of PROBES) {
         const rec: ProbeRecord = await queryProbe(after.rest, p.query).catch(
            (e: Error) => ({ rows: [], servedFrom: null, error: e.message }),
         );
         probes[p.id].after = rec;
         const before = probes[p.id].before!;
         if (coldWindow && !rec.error && rec.servedFrom !== p.tier) {
            // Cold: the declared rebuild has not happened yet, so the
            // answer must be the live one, never an error or a refusal.
            const live = await queryProbe(after.rest, p.live).catch(() => null);
            check(
               phase2,
               `${p.id}: answers live until rebuilt (declared cold rebuild)`,
               !!live && same(rec.rows, live.rows),
               `servedFrom ${rec.servedFrom}, rows ${JSON.stringify(rec.rows)}, live ${JSON.stringify(live?.rows)}`,
            );
            cold.add(p.id);
            continue;
         }
         check(
            phase2,
            `${p.id}: still served from ${p.tier}`,
            rec.servedFrom === p.tier,
            rec.error
               ? `query failed: ${rec.error}`
               : `servedFrom ${rec.servedFrom}`,
         );
         // Without the precondition (failed above) equal rows prove nothing.
         if (stale.has(p.id))
            check(
               phase2,
               `${p.id}: same answer as before the upgrade`,
               same(rec.rows, before.rows),
               `before ${JSON.stringify(before.rows)}, after ${JSON.stringify(rec.rows)}`,
            );
         else
            notes.push(
               `${p.id}: answer not compared after the upgrade, since before it the stored and live answers were the same`,
            );
         if (before.pathTier && rec.pathTier)
            check(
               phase2,
               `${p.id}: path report names the same tier`,
               rec.pathTier === releasedTier(before.pathTier),
               `before ${before.pathTier}, after ${rec.pathTier}`,
            );
      }
      const runsAfter = await after.rest.listMaterializations(PACKAGE);
      for (const r of runsBefore) {
         const id = String(r.id);
         const listed = runsAfter.find((x) => x.id === r.id);
         check(phase2, `run ${id}: listed`, !!listed, `not in the list after`);
         const read = await attempt(() =>
            after.rest.getMaterialization(PACKAGE, id),
         );
         const rec = read.ok ? read.value : {};
         check(
            phase2,
            `run ${id}: reads, with its status`,
            read.ok && rec.status === r.status,
            read.ok
               ? `status ${String(rec.status)}, was ${String(r.status)}`
               : read.error,
         );
         const entries = (rec as { manifest?: { entries?: object } }).manifest
            ?.entries;
         const entriesBefore = (r as { manifest?: { entries?: object } })
            .manifest?.entries;
         if (r.status === "MANIFEST_FILE_READY")
            check(
               phase2,
               `run ${id}: manifest reads, with every entry`,
               !!entries &&
                  Object.keys(entries).length ===
                     Object.keys(entriesBefore ?? {}).length,
               `entries ${JSON.stringify(entries && Object.keys(entries))}`,
            );
      }

      // 6. Build on the new server: the ordinary build (skip-if-unchanged),
      // then a forced one, which must store the changed data.
      const rebuild = await attempt(() => after.rest.build(PACKAGE));
      check(
         "rebuild",
         "an ordinary build succeeds",
         rebuild.ok,
         rebuild.ok ? undefined : rebuild.error,
      );
      // Whether that build carried each old table forward or wrote a new one
      // is the content address's business (see the header): reported only.
      // Told apart only where the stored answer was stale before: the old
      // table still gives the old rows, a new one the changed data.
      // A probe the cold rebuild left live must be rebuilt by this build.
      for (const p of PROBES) {
         if (!cold.has(p.id)) continue;
         const rec: ProbeRecord = await queryProbe(after.rest, p.query).catch(
            (e: Error) => ({ rows: [], servedFrom: null, error: e.message }),
         );
         const live = await queryProbe(after.rest, p.live).catch(() => null);
         check(
            "rebuild",
            `${p.id}: the ordinary build rebuilds it (declared cold rebuild)`,
            rec.servedFrom === p.tier && !!live && same(rec.rows, live.rows),
            rec.error
               ? `query failed: ${rec.error}`
               : `servedFrom ${rec.servedFrom}, rows ${JSON.stringify(rec.rows)}, live ${JSON.stringify(live?.rows)}`,
         );
      }
      for (const p of PROBES) {
         if (!stale.has(p.id) || cold.has(p.id)) continue;
         const rec = await queryProbe(after.rest, p.query).catch(() => null);
         if (!rec) continue;
         const live = await queryProbe(after.rest, p.live).catch(() => null);
         const verdict = same(rec.rows, probes[p.id].before!.rows)
            ? "kept serving the old table (carried forward)"
            : live && same(rec.rows, live.rows)
              ? "serves a new table with the changed data"
              : "serves neither the old answer nor the live one";
         notes.push(`${p.id}: after the ordinary build, ${verdict}`);
      }
      const forced = await attempt(() =>
         after.rest.build(PACKAGE, { forceRefresh: true }),
      );
      check(
         "rebuild",
         "a forced build succeeds",
         forced.ok,
         forced.ok ? undefined : forced.error,
      );
      const runsWritten = await after.rest.listMaterializations(PACKAGE);
      for (const p of PROBES) {
         const rec = await queryProbe(after.rest, p.query);
         const live = await queryProbe(after.rest, p.live);
         probes[p.id].afterRebuild = rec;
         check(
            "rebuild",
            `${p.id}: served from ${p.tier}`,
            rec.servedFrom === p.tier,
            `servedFrom ${rec.servedFrom}`,
         );
         check(
            "rebuild",
            `${p.id}: answer is the changed data`,
            same(rec.rows, live.rows),
            `stored ${JSON.stringify(rec.rows)}, live ${JSON.stringify(live.rows)}`,
         );
      }

      // 7. The released server again, on what this tree wrote.
      // A release branch gives its target, and plan floors up to it apply.
      // main gives none: its next release is a patch of the baseline's line,
      // which must stay readable by the baseline, so the step always runs.
      notes.push(
         args.target
            ? `rollback floors read from the plans above ${fromVersion} up to ${args.target}`
            : `no target (main): no rollback floor applies`,
      );
      const verdict = floorFor(
         fromVersion,
         readPlanFloors(repoRoot),
         args.target,
      );
      if (verdict.skip) {
         downgrade = { status: "skipped", reason: verdict.reason };
         notes.push(`downgrade skipped: ${verdict.reason}`);
      } else if (!checks.every((c) => c.ok)) {
         downgrade = { status: "not run", reason: "the upgrade failed" };
      } else {
         await after.server.stop();
         ports.release(after.ports);
         const newCatalogs = NEW_CATALOGS.map((c) => ({
            ...c,
            url: `ducklake:postgres:host=${pg.host} port=${pg.hostPort} dbname=${c.db} user=${pg.user} password=${pg.password}`,
            lake: `${path.join(workdir, c.db)}/`,
         }));
         for (const c of newCatalogs) {
            mkdirSync(c.lake, { recursive: true });
            await makeCatalog(repoRoot, c.url, c.lake, c.format);
         }
         const phase3 = `downgrade (${fromVersion} again)`;
         const firstDowngradeCheck = checks.length;
         try {
            const back = await boot("downgraded", true, false);
            const errsBack = await statusErrors(back.rest);
            check(
               phase3,
               "starts with no load errors",
               same(errsBack, []),
               JSON.stringify(errsBack),
            );
            const listed = await attempt(() => back.rest.getPackage(PACKAGE));
            check(
               phase3,
               "the package reads",
               listed.ok,
               listed.ok ? undefined : listed.error,
            );
            for (const p of PROBES) {
               const rec: ProbeRecord = await queryProbe(
                  back.rest,
                  p.query,
               ).catch((e: Error) => ({
                  rows: [],
                  servedFrom: null,
                  error: e.message,
               }));
               probes[p.id].afterDowngrade = rec;
               // Where it answered from: the stored table or extract, never a
               // silent live answer. Only a release that reported no tier
               // before the upgrade either is let off, with a note.
               if (
                  rec.servedFrom === null &&
                  !rec.error &&
                  probes[p.id].before!.servedFrom === null
               )
                  notes.push(
                     `${p.id}: ${fromVersion} reported no servedFrom after the downgrade`,
                  );
               else
                  check(
                     phase3,
                     `${p.id}: still served from ${p.tier}`,
                     releasedTier(rec.servedFrom) === p.tier,
                     rec.error
                        ? `query failed: ${rec.error}`
                        : `servedFrom ${rec.servedFrom}`,
                  );
               const live = await queryProbe(back.rest, p.live).catch(
                  () => null,
               );
               // The table it built before the upgrade, a table this tree
               // built, or live: each is a right answer. An error, or rows
               // that are none of them, is not.
               check(
                  phase3,
                  `${p.id}: answers, with its old stored answer or the changed data`,
                  !rec.error &&
                     (same(rec.rows, probes[p.id].before!.rows) ||
                        (!!live && same(rec.rows, live.rows))),
                  rec.error
                     ? `query failed: ${rec.error}`
                     : `rows ${JSON.stringify(rec.rows)}, live ${JSON.stringify(live?.rows)}, before ${JSON.stringify(probes[p.id].before!.rows)}`,
               );
            }
            const formatNow = await catalogFormat(pg, "up_catalog");
            check(
               phase3,
               "the extract's DuckLake catalog keeps the format it was made at",
               formatNow !== undefined && formatNow === madeAtFormat,
               `made at ${madeAtFormat}, now ${formatNow}`,
            );
            notes.push(
               `DuckLake after the downgrade (DuckDB ${releasedDuckDB}): the catalog it made is format ${formatNow}`,
            );
            for (const c of newCatalogs) {
               const made = await catalogFormat(pg, c.db);
               check(
                  phase3,
                  `this build's DuckDB made ${c.db} in format ${c.format}`,
                  made === c.format,
                  `format ${made}`,
               );
               const tested = (await (
                  await fetch(
                     `${back.server.baseUrl}/api/v0/connections/test`,
                     {
                        method: "POST",
                        headers: { "content-type": "application/json" },
                        body: JSON.stringify({
                           name: "up_new",
                           type: "ducklake",
                           ducklakeConnection: {
                              catalog: {
                                 postgresConnection: {
                                    ...pgConn,
                                    databaseName: c.db,
                                 },
                              },
                              storage: { bucketUrl: c.lake },
                           },
                        }),
                        signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
                     },
                  )
               ).json()) as { status?: string; errorMessage?: string };
               const readable = isCatalogFormatSupportedByEngine(
                  c.format,
                  releasedDuckDB,
               );
               check(
                  phase3,
                  readable
                     ? `attaches a DuckLake catalog of format ${c.format} this build made`
                     : `refuses a DuckLake catalog of format ${c.format} this build made, naming its format`,
                  readable
                     ? tested.status === "ok"
                     : tested.status === "failed" &&
                          !!tested.errorMessage?.includes(
                             `format version ${c.format}`,
                          ),
                  `DuckDB ${releasedDuckDB}: ${JSON.stringify(tested)}`,
               );
               if (readable) {
                  const wrote = await attempt(() =>
                     readAndWriteCatalog(releasedEntry, c.url, c.lake),
                  );
                  const after = await catalogFormat(pg, c.db);
                  check(
                     phase3,
                     `its DuckDB reads and writes that catalog, still format ${c.format}`,
                     wrote.ok &&
                        same(wrote.value, [1, 2]) &&
                        after === c.format,
                     `${wrote.ok ? JSON.stringify(wrote.value) : wrote.error}, format ${after}`,
                  );
               }
               notes.push(
                  `a catalog of format ${c.format} this build made: ${readable ? "readable" : "refused"} after the downgrade`,
               );
            }
            const runsBack = await attempt(() =>
               back.rest.listMaterializations(PACKAGE),
            );
            check(
               phase3,
               "the run records list",
               runsBack.ok,
               runsBack.ok ? undefined : runsBack.error,
            );
            for (const r of runsWritten) {
               const id = String(r.id);
               const read = await attempt(() =>
                  back.rest.getMaterialization(PACKAGE, id),
               );
               check(
                  phase3,
                  `run ${id}: reads, with its status`,
                  read.ok && read.value.status === r.status,
                  read.ok
                     ? `status ${String(read.value.status)}, was ${String(r.status)}`
                     : read.error,
               );
            }
         } catch (e) {
            check(phase3, "starts and serves", false, (e as Error).message);
         }
         downgrade = checks.slice(firstDowngradeCheck).every((c) => c.ok)
            ? { status: "passed" }
            : { status: "failed" };
      }
   } catch (e) {
      harnessError = (e as Error).message;
      log.err(`harness error: ${harnessError}`);
   } finally {
      for (const stop of stops.reverse()) await stop().catch(() => {});
      if (logDir) {
         mkdirSync(logDir, { recursive: true });
         for (const f of ["released.log", "current.log", "downgraded.log"]) {
            const src = path.join(workdir, f);
            // A log that cannot be copied must not cost the report.
            if (existsSync(src))
               await cp(src, path.join(logDir, `upgrade-${f}`)).catch(
                  (e: Error) => log.err(`could not keep ${f}: ${e.message}`),
               );
         }
      }
      if (args.keep) log.info(`--keep: left ${workdir}`);
      else
         try {
            rmSync(workdir, { recursive: true, force: true });
         } catch (e) {
            log.err(`could not remove ${workdir}: ${(e as Error).message}`);
         }
   }

   const report: UpgradeReport = {
      version: 1,
      ok: !harnessError && checks.length > 0 && checks.every((c) => c.ok),
      fromVersion,
      toVersion,
      startedAt: started.toISOString(),
      durationMs: Date.now() - started.getTime(),
      ...(harnessError ? { harnessError } : {}),
      downgrade,
      checks,
      probes,
      notes,
   };
   if (logDir)
      writeFileSync(
         path.join(logDir, "upgrade-report.json"),
         `${JSON.stringify(report, null, 2)}\n`,
      );
   const failed = checks.filter((c) => !c.ok);
   console.log(
      `\nupgrade ${fromVersion} -> ${toVersion}: ${report.ok ? "PASSED" : "FAILED"} ` +
         `(${checks.length - failed.length}/${checks.length} checks` +
         `${harnessError ? `; harness error: ${harnessError}` : ""}; ` +
         `downgrade ${downgrade.status}${downgrade.reason ? `: ${downgrade.reason}` : ""})`,
   );
   process.exit(report.ok ? 0 : 1);
}

void main();
