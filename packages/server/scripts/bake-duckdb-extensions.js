#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Pre-download ("bake") the DuckDB extensions the server loads at runtime so
 * they are on disk before any query runs.
 *
 * DuckDB fetches extensions on first use from extensions.duckdb.org and caches
 * them under ~/.duckdb/extensions/v<version>/<platform>/. Some hosts cannot
 * reach that CDN (notably the macOS GitHub Actions fleet), so an on-demand
 * fetch at query time fails and takes the query (or a test) down. Baking
 * populates the cache via the same @duckdb/node-api engine the runtime uses,
 * so later INSTALL/LOAD calls are served from disk.
 *
 * Runs as the last step of this package's build (`build` / `build:server-only`),
 * so local dev and CI bake the same set. The Docker image runs this same script
 * in its own `duckdb-extensions` stage, keyed on the production dependencies
 * rather than the server source, so the baked tree ships as a layer that keeps
 * its digest from one release to the next; its builder runs
 * `build:server-only:bundle`, which stops short of the bake.
 *
 * Each extension is baked independently, with a few attempts so a transient CDN
 * error is retried: a failure that outlasts them (an offline build, say) is
 * logged and skipped, never aborting the others or the build.
 * Where CI_DUCKDB_EXTENSION_MIRROR is set (Credible's runners set it to a mirror
 * of DuckDB's two repositories inside their own network) and the bake is the
 * Docker image's (DUCKDB_BAKE_STRICT=1), an extension the CDN did not serve
 * within its attempts is installed from `<mirror>/core` or
 * `<mirror>/community` instead, once. Any other bake (a test job's) installs
 * from the CDN only, the repository every spec's and tool's INSTALL names. The CDN comes first because DuckDB 2.0
 * records where an extension came from and refuses a later plain INSTALL from
 * another repository ("the extension is already installed but the origin is
 * different"), which every INSTALL in the server and its specs is: an
 * extension baked from the mirror would refuse them all.
 * installAndLoadExtension tolerates that refusal and LOADs the baked copy, so
 * a mirror fallback still serves. DuckDB checks an extension's signature when
 * it loads it, whichever repository it came from.
 * With DUCKDB_BAKE_STRICT=1, which the Docker image's stage sets, the script
 * still tries every extension but exits non-zero if any failed: that stage's
 * output is cached across builds, so a skipped extension would not come back
 * on the next one.
 */

import { DuckDBInstance } from "@duckdb/node-api";

const STRICT = process.env.DUCKDB_BAKE_STRICT === "1";
// Attempts per extension, waiting ATTEMPT_DELAY_MS times the attempt number in
// between: 5 s, then 10 s.
const ATTEMPTS = 3;
const ATTEMPT_DELAY_MS = 5000;
// Only a plain http(s) URL is used: it goes into the INSTALL statement verbatim.
const MIRROR = (process.env.CI_DUCKDB_EXTENSION_MIRROR ?? "").replace(
   /\/+$/,
   "",
);
// Only the Docker image's stage (STRICT) falls back to the mirror: a copy from
// the mirror refuses every later plain INSTALL (see the header), which the
// server tolerates but a spec's or a tool's own INSTALL does not.
const USE_MIRROR = STRICT && /^https?:\/\/[^\s']+$/.test(MIRROR);

// Every extension the connection layer (packages/server/src/service/connections/connection.ts)
// and storage manager INSTALL/LOAD at runtime, for cloud attach, the per-package
// sandbox, federated-database attach, and the materialization catalog. Keep this
// in sync with the install sites in those files. `excel` is the exception: it
// has no INSTALL site because DuckDB autoloads it when a package reads an
// .xlsx file, so baking is what makes those reads work offline.
//
// `community: true` marks the community-repo extensions (bigquery, snowflake);
// the rest are core extensions installed by name. The bake deliberately uses
// `FORCE INSTALL ... FROM community` to (re)populate the build cache from the
// CDN at build time; the *runtime* install (connection.ts) uses a plain,
// local-first `INSTALL` that no-ops against this baked cache.
// `registered` is the name the extension reports in duckdb_extensions() when it
// differs from the INSTALL name (only postgres -> postgres_scanner).
const EXTENSIONS = [
   { name: "httpfs", community: false }, // cloud storage (gcs/s3/azure) + per-package sandbox
   { name: "aws", community: false }, // s3 credential chain
   { name: "azure", community: false }, // azure blob storage
   { name: "postgres", community: false, registered: "postgres_scanner" }, // postgres attach + ducklake postgres catalog
   { name: "mysql", community: false, registered: "mysql_scanner" }, // an extract's MySQL origin read
   { name: "ducklake", community: false }, // materialization catalog
   { name: "excel", community: false }, // .xlsx reads in per-package sandboxes (autoloaded on demand)
   { name: "bigquery", community: true },
   { name: "snowflake", community: true },
];

async function main() {
   const instance = await DuckDBInstance.create(":memory:");
   const connection = await instance.connect();

   const results = [];
   for (const { name, community, registered } of EXTENSIONS) {
      try {
         const install = community
            ? `FORCE INSTALL '${name}' FROM community;`
            : `INSTALL ${name};`;
         let fromMirror = false;
         // A copy an earlier bake took from the mirror is replaced from the CDN.
         let statement = install;
         for (let attempt = 1; ; attempt++) {
            try {
               await connection.run(`${statement} LOAD ${name};`);
               break;
            } catch (err) {
               const message = err instanceof Error ? err.message : String(err);
               if (/origin is different/i.test(message) && !community) {
                  statement = `FORCE INSTALL ${name};`;
               }
               if (attempt < ATTEMPTS) {
                  console.warn(
                     `DuckDB extension "${name}" attempt ${attempt}/${ATTEMPTS} failed, retrying: ${message}`,
                  );
                  await new Promise((r) =>
                     setTimeout(r, attempt * ATTEMPT_DELAY_MS),
                  );
                  continue;
               }
               if (!USE_MIRROR) throw err;
               console.warn(
                  `DuckDB extension "${name}" not installed from the CDN, falling back to the mirror: ${message}`,
               );
               const repository = `${MIRROR}/${community ? "community" : "core"}`;
               await connection.run(
                  `${community ? "FORCE " : ""}INSTALL '${name}' FROM '${repository}'; LOAD ${name};`,
               );
               fromMirror = true;
               break;
            }
         }

         // Verify the extension actually reports as loaded, rather than trusting
         // that INSTALL/LOAD returned without error.
         const reader = await connection.runAndReadAll(
            `SELECT loaded, installed FROM duckdb_extensions() WHERE extension_name = '${registered ?? name}';`,
         );
         const row = reader.getRowObjectsJS()[0];
         const loaded = row?.loaded === true;
         const installed = row?.installed === true;

         results.push({ name, installed, loaded });
         if (loaded) {
            console.log(
               `baked DuckDB extension: ${name} (loaded${fromMirror ? ", from the mirror" : ""})`,
            );
         } else {
            console.warn(
               `DuckDB extension "${name}" installed=${installed} but not loaded`,
            );
         }
      } catch (err) {
         const message = err instanceof Error ? err.message : String(err);
         results.push({
            name,
            installed: false,
            loaded: false,
            error: message,
         });
         console.warn(`skipped DuckDB extension "${name}": ${message}`);
      }
   }

   const ok = results.filter((r) => r.loaded).map((r) => r.name);
   const missing = results.filter((r) => !r.loaded).map((r) => r.name);
   console.log(
      `DuckDB extensions baked: ${ok.length}/${results.length} loaded` +
         (ok.length ? ` [${ok.join(", ")}]` : "") +
         (missing.length ? `; not loaded [${missing.join(", ")}]` : ""),
   );

   connection.closeSync();
   instance.closeSync();

   if (STRICT && missing.length) {
      console.error(
         `DUCKDB_BAKE_STRICT: failing the bake, ${missing.length} extension(s) not loaded`,
      );
      process.exitCode = 1;
   }
}

main().catch((err) => {
   // Never fail the build on a bake error -- the extensions are an optimization,
   // not a correctness requirement (the runtime can still fetch on demand where
   // the network allows). Strict mode is the exception; see the header.
   const message = err instanceof Error ? err.message : String(err);
   if (STRICT) {
      console.error(`DUCKDB_BAKE_STRICT: failing the bake: ${message}`);
      process.exitCode = 1;
   } else {
      console.warn(`DuckDB extension bake skipped: ${message}`);
   }
});
