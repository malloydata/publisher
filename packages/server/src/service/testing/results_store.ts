// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The latest result of every test, per package version (docs/testing.md,
 * "Results"; open question 6, option b): what `GET …/test-results`, the
 * package's warnings and `get_context` read. A standalone server keeps it in
 * memory and in one JSON file per package version under its root, so a
 * restart keeps the last results. A hosted deployment with several replicas
 * needs a location every replica reads, which the host provides; that
 * contract is not built yet.
 *
 * Results are never mixed across packages or versions, and are kept against
 * the content they ran on: a result recorded for other content (a watched
 * package saved since) is not served. Records are {@link StoredTestResult}s:
 * counts and codes, never a row value, each with the gate of the source it
 * read, so a read withholds a gated source's counts from a reader its gate
 * refuses (D6). One replica for now: runs live in this process's memory.
 */

import { digest } from "../address/digest";
import fs from "fs";
import path from "path";
import { logger } from "../../logger";
import type { StoredTestResult } from "./results";

/** The latest results of one package version. */
export interface PackageTestResults {
   environment: string;
   package: string;
   /** Absent: an unversioned (watched) package. */
   versionId?: string;
   /** The package content the results ran on. */
   contentSha: string;
   /**
    * Where the package's `publisher.json` is, and its `tests` block as the
    * run read it: givens and overrides change a verdict, so a result is not
    * served once they change.
    */
   testsConfig?: { packageDir: string; sha: string };
   /** The latest result of each test, by name. */
   results: Record<string, StoredTestResult>;
}

const UNVERSIONED = "_unversioned";

/** A hash of a `publisher.json` `tests` block (givens, overrides, fixtures, joins). */
export function testsBlockSha(tests: unknown): string {
   return digest(["publisher-tests-config/1", tests ?? null]);
}

/**
 * The hash of a package's `publisher.json` `tests` block: what a run reads
 * besides the models. A file that is missing or does not parse hashes as no
 * block.
 */
export async function readTestsConfigSha(packageDir: string): Promise<string> {
   let tests: unknown = null;
   try {
      const text = await fs.promises.readFile(
         path.join(packageDir, "publisher.json"),
         "utf8",
      );
      tests = (JSON.parse(text) as { tests?: unknown })?.tests ?? null;
   } catch {
      tests = null;
   }
   return testsBlockSha(tests);
}

function keyOf(env: string, pkg: string, versionId?: string): string {
   return JSON.stringify([env, pkg, versionId ?? UNVERSIONED]);
}

/** A name as one safe path segment. */
function segment(name: string): string {
   return encodeURIComponent(name).replace(/\./g, "%2E");
}

export class TestResultsStore {
   /**
    * Each package version's `tests` block hash as last read: at a load or
    * reload, a watched save of its `publisher.json`, and a run. A read
    * compares against it, so the `/status` poll reads no file.
    */
   private readonly configShas = new Map<string, string>();

   /** The `tests` block hash a package version has now. */
   noteConfig(
      where: { environment: string; package: string; versionId?: string },
      sha: string,
   ): void {
      this.configShas.set(
         keyOf(where.environment, where.package, where.versionId),
         sha,
      );
   }

   /** Read a package version's `tests` block again, note its hash, and answer it. */
   async refreshConfig(
      where: { environment: string; package: string; versionId?: string },
      packageDir: string,
   ): Promise<string> {
      const sha = await readTestsConfigSha(packageDir);
      this.noteConfig(where, sha);
      return sha;
   }

   private readonly byKey = new Map<string, PackageTestResults>();
   private root?: string;

   /** Keep results on disk under `root` too, and read what is there. */
   configure(root: string | undefined): void {
      this.root = root;
      this.byKey.clear();
      if (!root || !fs.existsSync(root)) return;
      for (const file of walk(root)) {
         if (!file.endsWith(".json")) continue;
         try {
            const record = JSON.parse(
               fs.readFileSync(file, "utf8"),
            ) as PackageTestResults;
            const results = wellFormedResults(record.results);
            const config = record.testsConfig as unknown;
            if (
               typeof record.environment === "string" &&
               typeof record.package === "string" &&
               typeof record.contentSha === "string" &&
               results !== undefined &&
               // Absent, or a package directory and a hash.
               (config === undefined ||
                  (config !== null &&
                     typeof config === "object" &&
                     typeof (config as { packageDir?: unknown }).packageDir ===
                        "string" &&
                     typeof (config as { sha?: unknown }).sha === "string"))
            ) {
               this.byKey.set(
                  keyOf(record.environment, record.package, record.versionId),
                  { ...record, results },
               );
            } else {
               logger.warn(
                  "A test results file is not a results record; it is ignored",
                  { file },
               );
            }
         } catch (error) {
            logger.warn("A test results file did not read; it is ignored", {
               file,
               error: error instanceof Error ? error.message : String(error),
            });
         }
      }
   }

   /**
    * Record a run's results as the latest of each test it ran. A run on
    * other content than the stored results replaces them.
    */
   record(
      where: { environment: string; package: string; versionId?: string },
      contentSha: string,
      results: readonly StoredTestResult[],
      testsConfig?: { packageDir: string; sha: string },
   ): void {
      const key = keyOf(where.environment, where.package, where.versionId);
      const prior = this.byKey.get(key);
      const kept =
         prior &&
         prior.contentSha === contentSha &&
         prior.testsConfig?.sha === testsConfig?.sha
            ? prior.results
            : {};
      const next: PackageTestResults = {
         environment: where.environment,
         package: where.package,
         ...(where.versionId !== undefined
            ? { versionId: where.versionId }
            : {}),
         contentSha,
         ...(testsConfig ? { testsConfig } : {}),
         // A dictionary with no prototype: a test named `__proto__` is an
         // entry like any other, not the object's prototype.
         results: Object.assign(
            Object.create(null) as Record<string, StoredTestResult>,
            kept,
         ),
      };
      for (const r of results) next.results[r.name] = r;
      this.byKey.set(key, next);
      this.persist(next);
   }

   /**
    * The latest results, when they ran on `contentSha` and on the
    * `publisher.json` `tests` block the package has now, as last noted.
    */
   latest(
      environment: string,
      pkg: string,
      versionId: string | undefined,
      contentSha: string,
   ): readonly StoredTestResult[] {
      const record = this.byKey.get(keyOf(environment, pkg, versionId));
      if (!record || record.contentSha !== contentSha) return [];
      // A map lookup, never a file read: this runs on every `/status` poll.
      if (
         record.testsConfig &&
         this.configShas.get(keyOf(environment, pkg, versionId)) !==
            record.testsConfig.sha
      ) {
         return [];
      }
      return Object.values(record.results).sort((a, b) =>
         a.name.localeCompare(b.name),
      );
   }

   /**
    * Forget a package's results and its noted `tests` block hash (it was
    * deleted, or a version was deleted or archived), every version or one.
    */
   forget(environment: string, pkg: string, versionId?: string): void {
      for (const key of [...this.configShas.keys()]) {
         const [env, name, version] = JSON.parse(key) as [
            string,
            string,
            string,
         ];
         if (
            env === environment &&
            name === pkg &&
            (versionId === undefined || version === versionId)
         ) {
            this.configShas.delete(key);
         }
      }
      for (const [key, record] of [...this.byKey]) {
         if (
            record.environment === environment &&
            record.package === pkg &&
            (versionId === undefined || record.versionId === versionId)
         ) {
            this.byKey.delete(key);
            const file = this.fileOf(record);
            if (!file) continue;
            // The package is already gone: a file that will not go is said,
            // and the rest are still removed.
            try {
               fs.rmSync(file, { force: true });
            } catch (error) {
               logger.warn(
                  "A deleted package's test results file was not removed; remove it before a restart reads it",
                  {
                     file,
                     error:
                        error instanceof Error ? error.message : String(error),
                  },
               );
            }
         }
      }
   }

   private fileOf(record: PackageTestResults): string | undefined {
      if (!this.root) return undefined;
      return path.join(
         this.root,
         segment(record.environment),
         segment(record.package),
         `${segment(record.versionId ?? UNVERSIONED)}.json`,
      );
   }

   private persist(record: PackageTestResults): void {
      const file = this.fileOf(record);
      if (!file) return;
      try {
         fs.mkdirSync(path.dirname(file), { recursive: true });
         const tmp = `${file}.${process.pid}.tmp`;
         fs.writeFileSync(tmp, JSON.stringify(record, null, 2));
         fs.renameSync(tmp, file);
      } catch (error) {
         // Results stay in memory; only a restart would lose them.
         logger.warn("Test results could not be written to disk", {
            file,
            error: error instanceof Error ? error.message : String(error),
         });
      }
   }
}

/**
 * A stored record's results as a dictionary with no prototype, when every
 * entry is a result; undefined for anything else (`null`, a list), so a
 * damaged file is skipped at startup rather than failing a later read.
 */
function wellFormedResults(
   value: unknown,
): Record<string, StoredTestResult> | undefined {
   if (value === null || typeof value !== "object" || Array.isArray(value)) {
      return undefined;
   }
   const out = Object.create(null) as Record<string, StoredTestResult>;
   for (const [name, r] of Object.entries(value)) {
      if (
         r === null ||
         typeof r !== "object" ||
         typeof (r as { name?: unknown }).name !== "string" ||
         typeof (r as { status?: unknown }).status !== "string"
      ) {
         return undefined;
      }
      out[name] = r as StoredTestResult;
   }
   return out;
}

/** Every file under `dir`; a directory that cannot be read is skipped, and said. */
function walk(dir: string): string[] {
   const out: string[] = [];
   let entries: fs.Dirent[];
   try {
      entries = fs.readdirSync(dir, { withFileTypes: true });
   } catch (error) {
      logger.warn("A test results directory did not read; it is skipped", {
         dir,
         error: error instanceof Error ? error.message : String(error),
      });
      return out;
   }
   for (const entry of entries) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) out.push(...walk(full));
      else out.push(full);
   }
   return out;
}

/** The process's one store: the routes, the MCP tools and the packages read it. */
export const testResults = new TestResultsStore();
