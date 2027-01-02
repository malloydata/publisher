// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The model files that a run goes without, and what becomes of the tables that they
 * declare. Such a file's sources are in no plan, so no address says that a table is
 * still declared. Each run therefore records which file declares each table that its
 * manifest names, with a digest of that file's text. A later run that goes without the
 * file keeps those tables in its manifest while the text is the same: the file then
 * declares what it declared at the build.
 *
 * An extract most of all needs the text to be the same: a bind serves each extract
 * that a manifest names, without looking at a plan.
 */

import { redactSecrets } from "../../../redaction";
import { parseRelativeSourceID } from "../../core/source_identity";
import { COMPILE_ROOT } from "../../core/compile_root";
import { authorModelOfGenerated } from "../domain/table_name";
import type { ManifestEntry } from "../domain/types";
import { entryDestination, type TableRecord } from "../domain/physical_table";
import { TABLE_OWNERS_KEY, tableIdentity } from "../domain/serving_line";
import type { BuildFile, FileLeftOut } from "../domain/build_file";
import { packageRelativeSourceID } from "../text/read_text";

/**
 * What a run records under `TABLE_OWNERS_KEY`, by a table's content address: the file
 * that declares it, and `BuildFile.texts` of it.
 */
export type TableOwners = Record<string, { file: string; texts: string }>;

/** The model files of a run. */
export interface RunFiles {
   /** Those it goes without that declare a stored table, or may. */
   leftOut: readonly FileLeftOut[];
   byPath: Readonly<Record<string, BuildFile>>;
}

/** Of a plan that this thread compiled, which only a spec's run has. */
export const NO_FILES: RunFiles = { leftOut: [], byPath: {} };

export function runFilesOf({
   built,
   leftOut = [],
}: {
   built: { files?: RunFiles["byPath"] };
   leftOut?: readonly FileLeftOut[];
}): RunFiles {
   const byPath = built.files ?? {};
   return {
      leftOut: leftOut.filter(({ path }) => byPath[path]?.storesTables),
      byPath,
   };
}

/** What `metadata` records of the owners; nothing where it is not of that shape. */
export function tableOwnersIn(
   metadata: Record<string, unknown> | null | undefined,
): TableOwners {
   const value = metadata?.[TABLE_OWNERS_KEY];
   if (!value || typeof value !== "object" || Array.isArray(value)) return {};
   return Object.fromEntries(
      Object.entries(value as Record<string, unknown>).flatMap(
         ([address, one]) => {
            const { file, texts } = (one ?? {}) as Record<string, unknown>;
            return typeof file === "string" && typeof texts === "string"
               ? [[address, { file, texts }] as const]
               : [];
         },
      ),
   );
}

/** The author's file that declares a source, a generated one too. */
export function declaringFile(sourceID: string): string | undefined {
   const relative = packageRelativeSourceID(COMPILE_ROOT, sourceID);
   const file = parseRelativeSourceID(relative)?.file;
   return authorModelOfGenerated(file);
}

/** The file that declares each planned table. `planned`: its address by sourceID. */
export function tableOwnersOf(
   planned: Iterable<readonly [sourceID: string, address: string]>,
   { byPath }: RunFiles,
): TableOwners {
   const owners: TableOwners = {};
   for (const [sourceID, address] of planned) {
      const file = declaringFile(sourceID);
      const texts = file ? byPath[file]?.texts : undefined;
      if (file && texts) owners[address] ??= { file, texts };
   }
   return owners;
}

/**
 * The entries of the manifest in force that a run keeps because it goes without the
 * file that declares them. `owners`: as the run that committed that manifest recorded
 * them. `placed`: every table that this run's plan names, for one of those may no
 * longer hold what an older entry says.
 */
export function keptForLeftOut(
   prior: Readonly<Record<string, ManifestEntry>>,
   owners: TableOwners,
   { leftOut, byPath }: RunFiles,
   placed: Iterable<TableRecord>,
): Record<string, ManifestEntry> {
   if (leftOut.length === 0) return {};
   const without = new Set(leftOut.map(({ path }) => path));
   const keyOf = (table: TableRecord) =>
      JSON.stringify([
         table.connectionName ?? "",
         entryDestination(table) ?? "",
         tableIdentity(table.physicalTableName),
      ]);
   const taken = new Set([...placed].map(keyOf));
   return Object.fromEntries(
      Object.entries(prior).filter(([address, entry]) => {
         const owner = owners[address];
         return (
            owner !== undefined &&
            without.has(owner.file) &&
            byPath[owner.file]?.texts === owner.texts &&
            !taken.has(keyOf(entry))
         );
      }),
   );
}

/** A file that a run goes without, as the run's record tells it. */
export interface ToldFile {
   name: string;
   why: string;
   canRetry: boolean;
}

const DOES_NOT_COMPILE =
   "It does not compile. The server's log gives the message.";

/**
 * Never quotes the file: a compile message holds lines of it, and the server's log
 * gives that message (`start/run_inputs.ts`). `isPublished`: whether the package lists
 * the file; one that it does not list is not named, nor is what it reads.
 */
export function toldOf(
   { path, why, doesNotCompile, canRetry }: FileLeftOut,
   isPublished: boolean,
): ToldFile {
   if (!isPublished)
      return {
         name: "a file that the package does not publish",
         why: doesNotCompile
            ? DOES_NOT_COMPILE
            : "It reads what could not be read.",
         canRetry,
      };
   return {
      name: `the file ${path}`,
      why: doesNotCompile ? DOES_NOT_COMPILE : redactSecrets(why),
      canRetry,
   };
}

/** What a run says that fails since it goes without files, and builds and keeps no other table. */
export const nothingBuiltWithout = (leftOut: readonly ToldFile[]): string =>
   `Nothing is built, since the run goes without each file that declares a stored table which it could not use: ${[
      ...new Set(leftOut.map(({ name, why }) => `${name}: ${why}`)),
   ].join(" ")}`;
