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
 * package saved since) is not served. Records are {@link SharedTestResult}s:
 * counts and codes, never a row value.
 */

import fs from "fs";
import path from "path";
import { logger } from "../../logger";
import type { SharedTestResult } from "./results";

/** The latest results of one package version. */
export interface PackageTestResults {
   environment: string;
   package: string;
   /** Absent: an unversioned (watched) package. */
   versionId?: string;
   /** The package content the results ran on. */
   contentSha: string;
   /** The latest result of each test, by name. */
   results: Record<string, SharedTestResult>;
}

const UNVERSIONED = "_unversioned";

function keyOf(env: string, pkg: string, versionId?: string): string {
   return JSON.stringify([env, pkg, versionId ?? UNVERSIONED]);
}

/** A name as one safe path segment. */
function segment(name: string): string {
   return encodeURIComponent(name).replace(/\./g, "%2E");
}

export class TestResultsStore {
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
            if (
               typeof record.environment === "string" &&
               typeof record.package === "string" &&
               typeof record.results === "object"
            ) {
               this.byKey.set(
                  keyOf(record.environment, record.package, record.versionId),
                  record,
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
      results: readonly SharedTestResult[],
   ): void {
      const key = keyOf(where.environment, where.package, where.versionId);
      const prior = this.byKey.get(key);
      const kept =
         prior && prior.contentSha === contentSha ? prior.results : {};
      const next: PackageTestResults = {
         environment: where.environment,
         package: where.package,
         ...(where.versionId !== undefined
            ? { versionId: where.versionId }
            : {}),
         contentSha,
         results: { ...kept },
      };
      for (const r of results) next.results[r.name] = r;
      this.byKey.set(key, next);
      this.persist(next);
   }

   /** The latest results, when they ran on `contentSha`. */
   latest(
      environment: string,
      pkg: string,
      versionId: string | undefined,
      contentSha: string,
   ): readonly SharedTestResult[] {
      const record = this.byKey.get(keyOf(environment, pkg, versionId));
      if (!record || record.contentSha !== contentSha) return [];
      return Object.values(record.results).sort((a, b) =>
         a.name.localeCompare(b.name),
      );
   }

   /** Forget a package's results (it was deleted), every version or one. */
   forget(environment: string, pkg: string, versionId?: string): void {
      for (const [key, record] of [...this.byKey]) {
         if (
            record.environment === environment &&
            record.package === pkg &&
            (versionId === undefined || record.versionId === versionId)
         ) {
            this.byKey.delete(key);
            const file = this.fileOf(record);
            if (file) fs.rmSync(file, { force: true });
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

function walk(dir: string): string[] {
   const out: string[] = [];
   for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) out.push(...walk(full));
      else out.push(full);
   }
   return out;
}

/** The process's one store: the routes, the MCP tools and the packages read it. */
export const testResults = new TestResultsStore();
