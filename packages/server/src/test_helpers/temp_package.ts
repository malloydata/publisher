// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package on disk, loaded through the real production path
 * (`Package.create`, which compiles in the package-load worker pool), over an
 * in-memory DuckDB. For specs that need what a served package actually does,
 * not a hand-built model.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   MalloyConfig,
   type Connection,
} from "@malloydata/malloy";
import { afterAll, beforeAll } from "bun:test";
import { randomUUID } from "crypto";
import fs from "fs";
import os from "os";
import path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../service/package/load/package_load_pool";
import type { Model } from "../service/package/model";
import { modelFromFile } from "./model_from_file";
import { packageFromFolder } from "../service/package/load_package";
import type { Package } from "../service/package/package";

/**
 * An in-memory DuckDB named `duckdb`, with `seedSql` (`;`-separated
 * statements) already run on it. Only this process sees the seeded tables: a
 * package-load worker opens its own DuckDB, so a package loaded through the
 * pool reads inline `duckdb.sql(...)` rows instead.
 *
 * Each call gets its own database. db-duckdb pools `:memory:` connections
 * with the same config into one database for as long as any of them is open,
 * so two specs seeding a table of the same name would read each other's.
 * The temp directory is part of the pool's key, so a fresh one per call keeps
 * this connection out of the pool; nothing here spills, so it is never
 * created.
 */
export async function seededDuckdb(seedSql = ""): Promise<DuckDBConnection> {
   const duckdb = new DuckDBConnection({
      name: "duckdb",
      databasePath: ":memory:",
      workingDirectory: ".",
      tempDirectory: path.join(os.tmpdir(), `seeded-duckdb-${randomUUID()}`),
   });
   for (const statement of seedSql.split(";")) {
      if (statement.trim()) await duckdb.runSQL(statement.trim() + ";");
   }
   return duckdb;
}

/** An in-memory DuckDB as the `duckdb` connection of a MalloyConfig. */
export function duckdbMalloyConfig(duckdb?: DuckDBConnection): {
   malloyConfig: MalloyConfig;
   duckdb: DuckDBConnection;
} {
   const connection = duckdb ?? new DuckDBConnection("duckdb", ":memory:");
   const connections = new FixedConnectionMap(
      new Map([["duckdb", connection]]),
      "duckdb",
   );
   const malloyConfig = new MalloyConfig({ connections: {} });
   malloyConfig.wrapConnections(() => connections);
   return { malloyConfig, duckdb: connection };
}

interface TempPackageOptions {
   /** The package name; also written to publisher.json unless `manifest` is given. */
   name?: string;
   /** publisher.json contents. Defaults to `{ name }`. */
   manifest?: Record<string, unknown>;
   /** Directory-name prefix under the OS temp dir. */
   prefix?: string;
}

/**
 * Write `files` (relative path → contents) plus a publisher.json into `dir`,
 * creating it if needed: an `installPackage` staging directory, say.
 */
export function writePackageFiles(
   dir: string,
   files: Record<string, string>,
   { name = "pkg", manifest }: Omit<TempPackageOptions, "prefix"> = {},
): void {
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify(manifest ?? { name }),
   );
   for (const [relative, contents] of Object.entries(files)) {
      const target = path.join(dir, relative);
      fs.mkdirSync(path.dirname(target), { recursive: true });
      fs.writeFileSync(target, contents);
   }
}

/**
 * {@link writePackageFiles} into a fresh temp directory. `cleanup` removes it.
 */
export function writeTempPackage(
   files: Record<string, string>,
   { prefix = "publisher-pkg-", ...options }: TempPackageOptions = {},
): { dir: string; cleanup: () => void } {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
   writePackageFiles(dir, files, options);
   return {
      dir,
      cleanup: () => fs.rmSync(dir, { recursive: true, force: true }),
   };
}

export interface LoadedTempPackage {
   pkg: Package;
   dir: string;
   malloyConfig: MalloyConfig;
   duckdb: DuckDBConnection;
   /**
    * Releases the package's connections, closes the DuckDB connection and
    * removes the directory.
    */
   cleanup: () => Promise<void>;
}

/** {@link writeTempPackage}, then load it with `Package.create`. */
export async function loadTempPackage(
   files: Record<string, string>,
   options: TempPackageOptions & {
      environmentName?: string;
      duckdb?: DuckDBConnection;
   } = {},
): Promise<LoadedTempPackage> {
   const { dir, cleanup: removeDir } = writeTempPackage(files, options);
   return loadPackageDir(dir, removeDir, options);
}

/**
 * Copy the package at `sourceDir` (a committed fixture) to a fresh temp
 * directory and load the copy with `Package.create`, so the load never writes
 * into the source tree.
 */
export async function loadPackageCopy(
   sourceDir: string,
   options: {
      name?: string;
      environmentName?: string;
      /** Replaces the copy's publisher.json. */
      manifest?: Record<string, unknown>;
      /** Written into the copy (relative path → contents) before it loads. */
      files?: Record<string, string>;
      /**
       * Rewrite CRLF line endings to LF in the copy's text files (`.malloy`,
       * `.json`, `.md`), so a checkout that converted them (git's autocrlf
       * on Windows) loads the same docs as any other.
       */
      lf?: boolean;
   } = {},
): Promise<LoadedTempPackage> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-pkg-copy-"));
   fs.cpSync(sourceDir, dir, { recursive: true });
   if (options.lf) {
      const walk = (at: string) => {
         for (const entry of fs.readdirSync(at, { withFileTypes: true })) {
            const p = path.join(at, entry.name);
            if (entry.isDirectory()) walk(p);
            else if (/\.(malloy|json|md)$/.test(entry.name)) {
               const text = fs.readFileSync(p, "utf8");
               if (text.includes("\r\n")) {
                  fs.writeFileSync(p, text.replace(/\r\n/g, "\n"));
               }
            }
         }
      };
      walk(dir);
   }
   if (options.manifest) {
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify(options.manifest, null, 2),
      );
   }
   for (const [rel, text] of Object.entries(options.files ?? {})) {
      fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
      fs.writeFileSync(path.join(dir, rel), text);
   }
   return loadPackageDir(
      dir,
      () => fs.rmSync(dir, { recursive: true, force: true }),
      options,
   );
}

async function loadPackageDir(
   dir: string,
   removeDir: () => void,
   options: {
      name?: string;
      environmentName?: string;
      duckdb?: DuckDBConnection;
   },
): Promise<LoadedTempPackage> {
   const { malloyConfig, duckdb } = duckdbMalloyConfig(options.duckdb);
   const cleanup = async () => {
      await duckdb.close();
      removeDir();
   };
   try {
      const pkg = await packageFromFolder({
         environmentName: options.environmentName ?? "env",
         packageName: options.name ?? "pkg",
         packagePath: dir,
         connections: malloyConfig,
      });
      return {
         pkg,
         dir,
         malloyConfig,
         duckdb,
         cleanup: async () => {
            await pkg.releaseConnections();
            await cleanup();
         },
      };
   } catch (error) {
      await cleanup();
      throw error;
   }
}

export interface TempModel {
   model: Model;
   dir: string;
   duckdb: DuckDBConnection;
   /** Closes the DuckDB connection and removes the directory. */
   cleanup: () => Promise<void>;
}

/**
 * {@link writeTempPackage}, then compile one model of it in process with
 * `Model.create` over `duckdb` (default: a fresh in-memory one). For specs
 * that drive a single `Model` rather than a whole served package.
 */
export async function createTempModel(
   files: Record<string, string>,
   entry: string,
   options: TempPackageOptions & { duckdb?: DuckDBConnection } = {},
): Promise<TempModel> {
   const { dir, cleanup: removeDir } = writeTempPackage(files, options);
   const duckdb = options.duckdb ?? (await seededDuckdb());
   const cleanup = async () => {
      await duckdb.close();
      removeDir();
   };
   try {
      const model = await modelFromFile({
         packageName: options.name ?? "pkg",
         packagePath: dir,
         modelPath: entry,
         connections: new Map<string, Connection>([["duckdb", duckdb]]),
      });
      return { model, dir, duckdb, cleanup };
   } catch (error) {
      await cleanup();
      throw error;
   }
}

/**
 * Route this file's `Package.create` calls through a one-worker
 * {@link PackageLoadPool}, the production load path. Registers
 * `beforeAll`/`afterAll` in the calling scope. One pool per file: a fresh
 * worker per test crashes Bun, because DuckDB's native bindings do not
 * tolerate being loaded into several worker isolates of one process at once.
 */
export function usePackageLoadPool(): {
   /** The live pool (a new one after {@link restore}). */
   readonly pool: PackageLoadPool;
   /** Install a fresh live pool, e.g. after a test swapped in a dead one. */
   restore: () => Promise<void>;
} {
   let pool: PackageLoadPool;
   const restore = async () => {
      pool = new PackageLoadPool(1);
      await __setPackageLoadPoolForTests(pool);
   };
   beforeAll(restore);
   afterAll(async () => {
      await __setPackageLoadPoolForTests(null);
   });
   return {
      get pool() {
         return pool;
      },
      restore,
   };
}
