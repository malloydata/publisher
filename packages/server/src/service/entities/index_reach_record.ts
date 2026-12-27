// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The recorded lookups of an `#(index)` dimension's upstreams (`BuildPlan.indexes`): the
 * build ID of every persistent struct the dimension's fingerprint query
 * compiles through, recorded from Malloy's own manifest lookups.
 *
 * The fingerprint's prepared query is compiled a second time, after its SQL
 * is hashed, with a manifest whose `entries` answers no lookup and remembers
 * each key it was asked. Every lookup misses, so Malloy falls through to
 * each persistent struct's own SQL and looks up the structs beneath it in
 * turn (`persistedTableFor`): what is recorded is every build ID the query
 * may be substituted under, transitively, and only for what its SQL emits.
 *
 * Load-bearing: `PreparedQuery.getPreparedResult` is called directly
 * (`compileFactsNow`, never the runtime's materializer). The
 * runtime's materializer drops an empty, non-strict manifest, and ignores or
 * refuses any manifest on a model without `##! experimental.persistence`
 * (`runtime.js`), either of which would record nothing and read as "reaches
 * no table" (index_upstreams_pins.spec.ts pins both).
 *
 * Never throws: a failure is recorded as unknown.
 */

import { compileFactsNow } from "../model/compile_facts";
import type {
   InfoConnection,
   LookupConnection,
   ModelDef,
   PreparedQuery,
} from "@malloydata/malloy";
import type {
   IndexedDimension,
   RecordedBuildIds,
} from "../materialization/domain/index_upstreams";
import type { ModelCompileResult } from "./internal_types";

/** How deep {@link persistConnections} walks a model's IR. */
const MAX_DEPTH = 200;

/**
 * The connections of every struct marked persistent anywhere in `modelDef`
 * (its own and every import's), each once; `undefined` when the walk
 * reached its depth limit, so one may be missing.
 */
function persistConnections(modelDef: ModelDef): Set<string> | undefined {
   const names = new Set<string>();
   const seen = new Set<object>();
   let tooDeep = false;
   const walk = (node: unknown, depth: number): void => {
      if (node === null || typeof node !== "object" || seen.has(node)) return;
      if (depth > MAX_DEPTH) {
         tooDeep = true;
         return;
      }
      seen.add(node);
      if (Array.isArray(node)) {
         for (const item of node) walk(item, depth + 1);
         return;
      }
      const record = node as Record<string, unknown>;
      if (record.persistent === true && typeof record.connection === "string") {
         names.add(record.connection);
      }
      for (const value of Object.values(record)) walk(value, depth + 1);
   };
   walk(modelDef.contents, 0);
   return tooDeep ? undefined : names;
}

/** A model's persist digests by connection name, or why they cannot all be read. */
export type PersistDigests =
   | { digests: Record<string, string> }
   | Extract<RecordedBuildIds, { unknown: unknown }>;

/**
 * The digests Malloy's lookups are keyed by, for every connection a
 * persistent struct of the model builds on, read once per model file; or why
 * they cannot all be read. The plan reads the same digests (`getDigest`,
 * fingerprint-aware), so the IDs recorded are the ones it addresses by
 * (index_upstreams.spec.ts pins it).
 */
export async function persistDigests(
   modelDef: ModelDef,
   connections: LookupConnection<InfoConnection>,
): Promise<PersistDigests> {
   const names = persistConnections(modelDef);
   if (names === undefined) return { unknown: "depth_limit" };
   const digests: Record<string, string> = Object.create(null);
   for (const name of names) {
      try {
         const connection = (await connections.lookupConnection(name)) as {
            getDigest?: () => string | Promise<string>;
         };
         const digest = await connection.getDigest?.();
         if (typeof digest !== "string") return { unknown: "digest_missing" };
         digests[name] = digest;
      } catch {
         return { unknown: "digest_missing" };
      }
   }
   return { digests };
}

/**
 * Every build ID Malloy looks up while compiling `prepared` against a
 * manifest that holds none, sorted.
 */
export function recordBuildIds(
   prepared: PreparedQuery,
   digests: Record<string, string>,
): RecordedBuildIds {
   const asked = new Set<string>();
   const entries = new Proxy(Object.create(null) as Record<string, never>, {
      get(_target, key) {
         if (typeof key === "string") asked.add(key);
         return undefined;
      },
   });
   try {
      // An inspection: the lookups are the answer, the SQL is not.
      compileFactsNow(prepared, {
         buildManifest: { entries, strict: false },
         connectionDigests: digests,
      });
   } catch {
      return { unknown: "threw" };
   }
   return { buildIds: [...asked].sort() };
}

/**
 * Every fingerprinted `#(index)` dimension in `results`, named as
 * `…/entities` names its field (`source`, `name`), with what its fingerprint
 * compile recorded.
 */
export function indexedDimensionsOf(
   results: readonly ModelCompileResult[],
): IndexedDimension[] {
   const dimensions: IndexedDimension[] = [];
   for (const result of results) {
      if (result.compileStatus !== "SUCCESS") continue;
      for (const entity of result.entities) {
         const fingerprint = entity.dim_index_fingerprint;
         if (!fingerprint) continue;
         dimensions.push({
            modelPath: result.modelFilePath,
            sourceName: entity.source ?? "",
            fieldName: entity.name,
            sqlHash: fingerprint.sql_fingerprint,
            requiredFilterDimensions: fingerprint.required_filter_dimensions,
            ...(fingerprint.recorded_build_ids && {
               recorded: fingerprint.recorded_build_ids,
            }),
         });
      }
   }
   return dimensions;
}
