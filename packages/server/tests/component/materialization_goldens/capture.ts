// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the materialization goldens record, read off the real code paths:
 *
 *  - every generated Malloy file, captured where it is handed to the compiler
 *    (the overlay of `createModelRuntime`, or a corpus model's runtime
 *    factory), so a build copy, a companion, a served copy and each rollup
 *    or view variant is frozen byte for byte without the code under test
 *    exposing it;
 *  - each planned source's content address, compiler key, address SQL and
 *    build SQL, in build order;
 *  - the internal plans (`MaterializePlan`, the rollup plans), each planned
 *    source's kind, the stored-table key checks, and the plan's refusals and
 *    findings.
 */

import { runSavesJob } from "../../../src/service/compile/saves/whole_saves";
import { spyOn } from "bun:test";
import { PackageLoadPool } from "../../../src/service/package/load/package_load_pool";
import * as fs from "fs";
import { type CompiledBuildPlan } from "../../../src/service/materialization/plan/build_plan";
import { materializePlansOf } from "../../../src/service/materialization/domain/compiled_build_plan";
import { diskFile } from "../../../src/service/core/compile_root";
import * as modelRuntime from "../../../src/service/model/model_runtime";
import type { Normalizer } from "./normalize";
import {
   fixedDigest,
   type SourceAddressing,
} from "../../../src/test_helpers/corpus_plan";

export {
   addressesOf,
   fixedDigest,
   fixedTextAddresses,
   type SourceAddressing,
} from "../../../src/test_helpers/corpus_plan";

/**
 * Generated files by URL, each URL's distinct texts in the order first seen.
 * A file identical to the one on disk at its URL is the author's, passed
 * through an overlay, and is not recorded.
 */
export class GeneratedFiles {
   private readonly files = new Map<string, string[]>();

   add(url: string, text: string, packagePath?: string): void {
      if (packagePath && onDisk(packagePath, url) === text) return;
      const texts = this.files.get(url) ?? [];
      if (!texts.includes(text)) texts.push(text);
      this.files.set(url, texts);
   }

   /** `packagePath` is the package's folder, when its files are on disk. */
   addAll(
      overlay: ReadonlyMap<string, string> | undefined,
      packagePath?: string,
   ): void {
      for (const [url, text] of overlay ?? []) {
         this.add(url, text, packagePath);
      }
   }

   get size(): number {
      return this.files.size;
   }

   /**
    * The files as one text, sorted by normalised URL, each headed by it, or
    * undefined when nothing was generated.
    */
   render(
      normalizer: Normalizer,
      title: string,
      comment = "//",
   ): string | undefined {
      if (this.files.size === 0) return undefined;
      const entries = [...this.files].map(
         ([url, texts]) => [normalizer.text(url), texts] as const,
      );
      entries.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
      const out = [`${comment} ${title}`];
      for (const [url, texts] of entries) {
         texts.forEach((text, i) => {
            out.push(
               "",
               `${comment} ==== ${url}${texts.length > 1 ? ` (text ${i + 1} of ${texts.length})` : ""}`,
               normalizer.text(text).replace(/\n+$/, ""),
            );
         });
      }
      return out.join("\n");
   }
}

function onDisk(packagePath: string, url: string): string | undefined {
   try {
      return fs.readFileSync(diskFile(packagePath, url), "utf8");
   } catch {
      return undefined;
   }
}

/**
 * Record every overlay handed to `createModelRuntime` while `run` runs: the
 * build plan's companions and build copies, and the served copy's and the
 * variants' generated files; and the files of each served-copy pass a load
 * worker takes instead. Calls run sequentially in these specs, so what `run`
 * triggers is what is recorded.
 */
export async function recordingOverlays<T>(
   into: GeneratedFiles,
   run: () => Promise<T>,
): Promise<T> {
   const original = modelRuntime.createModelRuntime;
   const spy = spyOn(modelRuntime, "createModelRuntime").mockImplementation(
      (...args: Parameters<typeof original>) => {
         into.addAll(args[3]?.overlay, args[0]);
         return original(...args);
      },
   );
   const offered = PackageLoadPool.prototype.compileServedCopy;
   const offThread = spyOn(
      PackageLoadPool.prototype,
      "compileServedCopy",
   ).mockImplementation(function (
      this: PackageLoadPool,
      ...args: Parameters<typeof offered>
   ) {
      const taken = offered.apply(this, args);
      if (taken) into.addAll(args[0].files, args[0].packagePath);
      return taken;
   });
   // Of the models over the stored tables, which a worker saves: here, on this thread.
   const saves = PackageLoadPool.prototype.makeSaves;
   const saving = spyOn(
      PackageLoadPool.prototype,
      "makeSaves",
   ).mockImplementation(function (this: PackageLoadPool, request) {
      return (request.job as { written?: unknown }).written
         ? runSavesJob(request.job, request.read)
         : saves.call(this, request);
   });
   try {
      return await run();
   } finally {
      saving.mockRestore();
      spy.mockRestore();
      offThread.mockRestore();
   }
}

/**
 * Teach `normalizer` each real address and compiler key, so any output that
 * carries one (the wire plan, a path report, a table id) reads the fixed one.
 */
export function learnAddresses(
   normalizer: Normalizer,
   addresses: readonly SourceAddressing[],
): void {
   for (const a of addresses) {
      if (a.realAddress && a.address) {
         normalizer.addReplacement(a.realAddress, a.address);
      }
      if (a.realKey) {
         normalizer.addReplacement(a.realKey, a.key ?? "<compiler-key>");
      }
   }
}

/** The build-plan text golden: addresses and SQL per source, then the generated files. */
export function renderBuild(
   title: string,
   normalizer: Normalizer,
   addresses: readonly SourceAddressing[],
   generated: GeneratedFiles,
): string {
   const out: string[] = [
      `-- ${title}`,
      `-- Addresses are computed with a fixed connection digest (${fixedDigest("<connection>")}),`,
      "-- so they move exactly when the SQL or the folded layout moves.",
   ];
   if (addresses.length === 0) out.push("", "-- (no planned source)");
   for (const a of addresses) {
      out.push(
         "",
         `-- ==== source ${a.name}`,
         `-- sourceID: ${normalizer.text(a.sourceID)}`,
         `-- connection: ${a.connectionName}`,
      );
      if (a.reads.length > 0) {
         out.push(
            `-- reads: ${a.reads.map((r) => normalizer.text(r)).join(", ")}`,
         );
      }
      if (a.unkeyable !== undefined) {
         out.push(`-- unkeyable: ${normalizer.text(a.unkeyable)}`);
         continue;
      }
      out.push(`-- sourceEntityId: ${a.address}`);
      out.push(
         a.keyIsNotSqlDigest
            ? "-- compiler key: NOT makeDigest(digest, address SQL)"
            : `-- compiler key: ${a.key}${a.key === a.address ? " (the sourceEntityId)" : ""}`,
      );
      const sql = (s: string | undefined) => normalizer.text(s ?? "").trim();
      if (sql(a.addressSQL) !== sql(a.buildSQL)) {
         out.push("-- address SQL:", sql(a.addressSQL));
      }
      out.push("-- build SQL:", sql(a.buildSQL));
      if (sql(a.chainedBuildSQL) !== sql(a.buildSQL)) {
         out.push(
            "-- build SQL with every other planned source built:",
            sql(a.chainedBuildSQL),
         );
      }
   }
   const files = generated.render(normalizer, "generated files", "--");
   if (files) out.push("", files);
   return out.join("\n");
}

/** The internal plan state a golden keeps, beside the wire plan. */
export function internalPlans(compiled: CompiledBuildPlan): unknown {
   const tables = Object.entries(compiled.tables);
   const each = <T>(read: (table: (typeof tables)[number][1]) => T) =>
      Object.fromEntries(
         tables.flatMap(([sourceID, table]) => {
            const value = read(table);
            return value === undefined ? [] : [[sourceID, value]];
         }),
      );
   return {
      // What each planned table is, as the build and its telemetry read it.
      kinds: each((table) => table.kind),
      materializePlans: materializePlansOf(compiled.tables),
      rollupPlans: each((table) => table.rollup),
      sourceGateOutcomes: each((table) => table.gate),
      annotationFindings: compiled.annotationFindings ?? [],
      sourceModelPaths: each((table) => table.modelPath),
      builds: compiled.builds,
   };
}

/** A SQL text as a short, stable fingerprint, for JSON goldens that point at the text golden. */
export function sqlFingerprint(normalizer: Normalizer, sql: unknown): unknown {
   if (typeof sql !== "string") return sql;
   return `sha256:${new Bun.CryptoHasher("sha256")
      .update(normalizer.text(sql))
      .digest("hex")
      .slice(0, 16)}`;
}
