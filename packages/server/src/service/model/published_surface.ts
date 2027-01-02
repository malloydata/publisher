// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which names a caller may reach in each file of a package, worked out from the
 * names its files export. A compiled model says them, and so does the file of a
 * version, so no model need be in memory.
 */

import type { ReportLayout } from "../reports/report";
import { MODEL_FILE_SUFFIX } from "../../constants";
import type { QueryBoundaryPolicy } from "./model_policy";

/** A name a file exports, and which definition it stands for. */
export interface ExportedDefinition {
   name: string;
   /** {@link definitionIdentityAt}. Absent: Malloy gives no place. */
   identity?: string;
}

/** What the surface reads of one file. */
export interface SurfaceFile {
   path: string;
   /** The names its export closure lists. Asked only of a file on the surface. */
   exports(): {
      sources: readonly ExportedDefinition[];
      queries: readonly ExportedDefinition[];
   };
   /** Of a `.malloy` file served as a report. */
   report?: { layout: ReportLayout; text?: string };
}

/** Where a name is declared, as one text: equal texts are one definition. */
export function definitionIdentityAt(
   url: string,
   start: { line?: number; character?: number } | undefined,
): string {
   return `${url}#${start?.line ?? -1}:${start?.character ?? -1}`;
}

/**
 * The boundary of each file, and the file and name each definition on the
 * surface is served as, by its identity.
 *
 * The surface is package-wide: the union of the export closures of the files in
 * `explores`, so a queryable source stays queryable through a model that
 * imports it (agents often post every query to one model path). It is keyed by
 * name to definition identities, never by the bare name: by name alone, a
 * listed file exporting `customers` would admit a different, hidden
 * `customers` that another file resolves.
 */
export function publishedSurface(
   files: readonly SurfaceFile[],
   settings: {
      mode: "declared" | "all";
      /** The files the package lists. Null: it lists none, so nothing is curated. */
      explores: ReadonlySet<string> | null;
      /** Whether the list is the package's root index model, for a refusal's words. */
      indexModel: boolean;
   },
): {
   boundaries: Map<string, QueryBoundaryPolicy>;
   sourceAddresses: Map<string, { modelFilePath: string; sourceName: string }>;
   /**
    * Each source a listed file exports, by its identity, whatever a query may
    * reach. Undefined: the package lists no files, so every source is listed.
    */
   listedSources: Set<string> | undefined;
} {
   const { mode, explores, indexModel } = settings;
   const curated = mode === "declared" && explores !== null;
   const sources = new Map<string, Set<string>>();
   const queries = new Map<string, Set<string>>();
   const sourceAddresses = new Map<
      string,
      { modelFilePath: string; sourceName: string }
   >();
   const listedSources = explores ? new Set<string>() : undefined;
   if (explores) {
      const add = (
         into: Map<string, Set<string>>,
         { name, identity }: ExportedDefinition,
      ): void => {
         // With no place there is nothing to prove identity with, so the name is
         // left to each model's own closure.
         if (!name || !identity) return;
         const existing = into.get(name);
         if (existing) existing.add(identity);
         else into.set(name, new Set([identity]));
      };
      // In path order, so the first file to export a declaration is the one its
      // served address names.
      const byPath = [...files].sort((a, b) =>
         a.path < b.path ? -1 : a.path > b.path ? 1 : 0,
      );
      for (const file of byPath) {
         // Only .malloy files curate a surface: a listed notebook is invalid.
         if (!file.path.endsWith(MODEL_FILE_SUFFIX)) continue;
         if (!explores.has(file.path)) continue;
         // Nor does a report, even when listed: it reads the surface.
         if (file.report) continue;
         const exported = file.exports();
         for (const source of exported.sources) {
            const { name, identity } = source;
            if (identity) listedSources?.add(identity);
            if (!curated) continue;
            add(sources, source);
            if (name && identity && !sourceAddresses.has(identity)) {
               sourceAddresses.set(identity, {
                  modelFilePath: file.path,
                  sourceName: name,
               });
            }
         }
         for (const query of exported.queries) add(queries, query);
      }
   }
   const boundaries = new Map<string, QueryBoundaryPolicy>();
   for (const { path, report } of files) {
      boundaries.set(path, {
         mode,
         exploresDeclared: explores !== null,
         // A served report is always an entry point: it is always listed, and
         // the model marks it as admitting nothing of its own.
         isQueryEntryPoint:
            explores === null || explores.has(path) || report !== undefined,
         packageCuratedSources: curated ? sources : undefined,
         packageCuratedQueries: curated ? queries : undefined,
         offSurface: curated
            ? { indexModel, files: [...explores].sort() }
            : undefined,
         layout: report?.layout,
         derivationText: report?.text,
      });
   }
   return { boundaries, sourceAddresses, listedSources };
}
