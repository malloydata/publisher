// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One persist-corpus model planned as a package load plans a model, and each
 * planned source's addressing under a fixed connection digest: the shared
 * core of the materialization corpus goldens and the address-parity spec,
 * which compares today's addresses with the ones the goldens recorded.
 */

import {
   FixedConnectionMap,
   makeDigest,
   type PersistSource,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import * as path from "path";
import { pathToFileURL } from "url";
import { chainBuildStringReads } from "../service/materialization";
import {
   buildSQLOf,
   compilerBuildId,
   computeSourceEntityId,
} from "../service/materialization/plan/addressing";
import {
   collectModelBuildPlan,
   emptyBuildPlanParts,
   finishBuildPlan,
   type CompiledBuildPlan,
   type FinishedBuildPlan,
} from "../service/materialization/plan/build_plan";
import { overlayKey } from "../service/overlay_key";
import { type CorpusModel, HAMMER_URL } from "./persist_corpus";

/** The digest every golden address is computed with, per connection. */
export function fixedDigest(connectionName: string): string {
   return `golden-digest:${connectionName}`;
}

/** One planned source's addressing, as the build would compute it. */
export interface SourceAddressing {
   sourceID: string;
   name: string;
   connectionName: string;
   /** The sourceIDs on the tables it reads (the plan's build edges). */
   reads: string[];
   /** Why it cannot be keyed, when it cannot (no address, no SQL). */
   unkeyable?: string;
   /** The real address and compiler key, mapped to the fixed-digest ones. */
   realAddress?: string;
   address?: string;
   realKey?: string;
   key?: string;
   /** The compiler key is not `makeDigest(digest, sql)`: unexpected. */
   keyIsNotSqlDigest?: true;
   addressSQL?: string;
   buildSQL?: string;
   /** The build SQL with every other planned source built (a chained read). */
   chainedBuildSQL?: string;
}

/** Each planned source's addressing, in build order, each source once. */
export function addressesOf(compiled: CompiledBuildPlan): SourceAddressing[] {
   const digests = compiled.connectionDigests;
   const fixed: Record<string, string> = {};
   const seen = new Set<string>();
   const ordered: { source: PersistSource; reads: string[] }[] = [];
   for (const build of compiled.builds) {
      for (const sourceID of build.order) {
         const source = compiled.tables[sourceID]?.source;
         if (!source || seen.has(sourceID)) continue;
         seen.add(sourceID);
         fixed[source.connectionName] = fixedDigest(source.connectionName);
         ordered.push({ source, reads: build.dependsOn[sourceID] ?? [] });
      }
   }
   // Keys first, so each source's chained build SQL can read the others.
   const keys = new Map<string, string>();
   for (const { source } of ordered) {
      try {
         keys.set(
            source.sourceID,
            compilerBuildId(source, compiled.tables[source.sourceID]?.target),
         );
      } catch {
         // Unkeyable: reported below.
      }
   }
   return ordered.map(({ source, reads }) => {
      const base = {
         sourceID: source.sourceID,
         name: source.name,
         connectionName: source.connectionName,
         reads,
      };
      const target = compiled.tables[source.sourceID]?.target;
      try {
         const folds = compiled.tableFolds;
         // The upstream readings are folded on both sides: only the
         // digest is fixed.
         const realAddress = computeSourceEntityId(
            source,
            digests,
            target,
            folds,
            compiled.upstreamSchemas,
         );
         const address = computeSourceEntityId(
            source,
            fixed,
            target,
            folds,
            compiled.upstreamSchemas,
         );
         const addressSQL = target
            ? target.sql
            : buildSQLOf(source, { entries: {} });
         const realKey = keys.get(source.sourceID);
         const digest = digests[source.connectionName];
         const keyIsSqlDigest =
            realKey !== undefined &&
            digest !== undefined &&
            realKey === makeDigest(digest, addressSQL);
         const buildSQL = buildSQLOf(source, { entries: {} }, target);
         const others: Record<string, { tableName: string }> = {};
         for (const other of ordered) {
            const key = keys.get(other.source.sourceID);
            if (other.source === source || key === undefined) continue;
            others[key] = { tableName: `built.${other.source.name}` };
         }
         const chainedBuildSQL = buildSQLOf(
            source,
            { entries: others },
            target,
         );
         return {
            ...base,
            realAddress,
            address,
            realKey,
            key: keyIsSqlDigest
               ? makeDigest(fixed[source.connectionName], addressSQL)
               : undefined,
            ...(keyIsSqlDigest ? {} : { keyIsNotSqlDigest: true as const }),
            addressSQL,
            buildSQL,
            chainedBuildSQL,
         };
      } catch (error) {
         return {
            ...base,
            unkeyable: error instanceof Error ? error.message : String(error),
         };
      }
   });
}

/** A reader over `files`, with `overlay` (keyed by `overlayKey`) in front. */
function readerOf(
   files: ReadonlyMap<string, string>,
   overlay: ReadonlyMap<string, string> = new Map(),
): URLReader {
   return {
      readURL: async (url: URL) => {
         const text = overlay.get(overlayKey(url)) ?? files.get(url.href);
         if (text === undefined) throw new Error(`not found: ${url.href}`);
         return text;
      },
   };
}

/**
 * Plan one corpus model as a package load plans a model, under `root`: its
 * files are rehomed from the corpus's `HAMMER_URL` URLs to real paths, so
 * the companion URLs the planner derives from a package path agree on every
 * platform. `onOverlay` sees every generated file set handed to a compile.
 * Throws when the model does not compile.
 */
export async function planCorpusModel(
   model: CorpusModel,
   root: string,
   onOverlay: (overlay: ReadonlyMap<string, string>) => void = () => {},
): Promise<FinishedBuildPlan> {
   const rehome = (url: string) =>
      pathToFileURL(path.join(root, ...url.slice(HAMMER_URL.length).split("/")))
         .href;
   const files = new Map(
      [...model.files].map(([url, text]) => [rehome(url), text] as const),
   );
   const relative = model.entry.slice(HAMMER_URL.length).split("/");
   const packagePath = path.join(root, relative[0]);
   const modelPath = relative.slice(1).join("/");
   const entry = new URL(rehome(model.entry));
   const connections = new FixedConnectionMap(
      new Map([...model.connections]),
      [...model.connections.keys()][0],
   );
   const runtimeOver = (overlay?: ReadonlyMap<string, string>) =>
      new Runtime({ urlReader: readerOf(files, overlay), connections });
   const runtime = runtimeOver();
   const materializer = runtime.loadModel(entry);
   const malloyModel = await materializer.getModel();
   const parts = emptyBuildPlanParts();
   await collectModelBuildPlan(parts, {
      modelPath,
      packagePath,
      materializer,
      malloyModel,
      runtime,
      getRuntime: async (overlay) => {
         onOverlay(overlay);
         return {
            runtime: runtimeOver(overlay),
            importBaseURL: new URL(".", entry),
         };
      },
      // As a package load reads them: the strings a stacked build compares.
      stringReads: { read: chainBuildStringReads },
   });
   const connectionDigests: Record<string, string> = {};
   for (const [name, c] of model.connections) {
      connectionDigests[name] = await c.getDigest();
   }
   // As a package's plan is: each `name=` its own table, before anything
   // reads an address, and every author collision refused.
   return finishBuildPlan(parts, {
      connectionDigests,
      connections: new Map([...model.connections]),
      versionScoped: false,
      keepIncrementalUnbuildable: true,
   });
}
