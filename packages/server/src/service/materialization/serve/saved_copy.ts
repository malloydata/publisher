// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A compiled served copy, and the compiled variant of one stored result, as plain
 * data that a save holds, and back. So a query reads one that was compiled before,
 * with no compile.
 *
 * A saved copy names each table by its handle, never by its real name, which a
 * rebuild can change: {@link servedCopyOf} takes the names from the tables bound
 * then. What is kept beside its model is what the answer checks read of the
 * compile (served_copy_checks.ts).
 */

import type { ModelDef, ModelMaterializer } from "@malloydata/malloy";
import { errMessage } from "../../../utils";
import { buildIdOver } from "../../model/compile_facts";
import { parametersOf } from "../../model/ir/source_graph";
import {
   makeHydrationRuntime,
   toMalloyConfig,
   type ModelConnectionInput,
} from "../../model/model_runtime";
import type { Binding, WrittenSaves } from "../domain/binding";
import type { Compiled } from "./served_copy_types";
import type { CompiledVariant } from "./variant_compile_cache";

/** What of a copy is not saved: its model, saved beside, and what one server or one query adds. */
type NotKept =
   | "key"
   | "generation"
   | "over"
   | "escaped"
   | "retryDue"
   | "materializer"
   | "modelDef"
   | "runtime"
   | "rerooted"
   | "authorModelDef"
   | "declined"
   | "pairGatesRead";

/** A `Map` or a `Set` as a save can hold it, at any depth. */
type Plain<T> =
   T extends ReadonlyMap<infer K, infer V>
      ? { map: [K, Plain<V>][] }
      : T extends ReadonlySet<infer V>
        ? { set: Plain<V>[] }
        : T extends readonly (infer V)[]
          ? Plain<V>[]
          : T extends object
            ? { [K in keyof T]: Plain<T[K]> }
            : T;

type KeptCopy = Omit<Compiled, NotKept> & {
   /** The handles of the tables the copy reads. */
   rerooted: string[];
};

/** A served copy as it is saved. */
export interface SavedServedCopy {
   /** Absent: the copy reads no stored table, and `copy.problems` says why. */
   model?: ModelDef;
   copy: Plain<KeptCopy>;
}

/** The variant of one stored result as it is saved. */
export interface SavedVariant {
   model?: ModelDef;
   variant: Pick<CompiledVariant, "error" | "refusal"> & {
      /** Why the stored rollup leaves columns out. */
      unreadDetail?: string;
      /**
       * The build that the model reads the table of, which Malloy finds it by: its
       * connection, and its SQL as the compiler writes it. Absent: the model names
       * the table by its handle.
       */
      build?: { connectionName: string; sql: string };
   };
}

/** A variant of either kind, opened. */
type OpenedVariant = CompiledVariant & {
   unreadDetail?: string;
   /** The key that Malloy looks its table up by in a build manifest. */
   compilerKey?: string;
};

/** What a caller is told of a stored result whose save could not be read. */
export const UNREAD_DETAIL =
   "the model that reads its stored result could not be loaded; the next query tries again";

/** What a saved model is opened with: the package's folder and its connections. */
interface OpenedOver {
   packagePath: string;
   config: ModelConnectionInput;
}

/** `compiled`, made over bindings whose `tablePath` is their handle. */
export function savedCopyOf(compiled: Compiled): SavedServedCopy {
   const {
      key: _key,
      generation: _generation,
      over: _over,
      escaped: _escaped,
      retryDue: _retryDue,
      materializer: _materializer,
      modelDef,
      runtime: _runtime,
      rerooted,
      authorModelDef: _author,
      declined: _declined,
      pairGatesRead: _read,
      parameterized,
      ...kept
   } = compiled;
   return {
      ...(modelDef !== undefined && { model: modelDef as ModelDef }),
      copy: plainOf({
         ...kept,
         rerooted: rerooted.map(({ virtualHandle }) => virtualHandle),
         ...(parameterized && {
            parameterized: new Map(
               [...parameterized].map(([handle, { sourceID, authorDef }]) => [
                  handle,
                  // Its parameters are all that is read of the definition.
                  {
                     sourceID,
                     authorDef: { parameters: { ...parametersOf(authorDef) } },
                  },
               ]),
            ),
         }),
      } satisfies KeptCopy) as Plain<KeptCopy>,
   };
}

/**
 * The copy that was saved, over `bindings`, the tables bound now. `lanes` names it
 * to the cache that keeps it. Every table that it reads must be among `bindings`.
 */
export function servedCopyOf(
   saved: SavedServedCopy,
   bindings: readonly Binding[],
   {
      authorModelDef,
      over,
      authorIDOf,
      ...lanes
   }: Pick<Compiled, "key" | "generation"> & {
      authorModelDef: unknown;
      over: OpenedOver;
      /** The author's sourceID of the source that a plan names by `id`. */
      authorIDOf: (id: string) => string;
   },
): Compiled {
   const byHandle = new Map(bindings.map((b) => [b.virtualHandle, b]));
   const bound = (handle: string): Binding => {
      const binding = byHandle.get(handle);
      if (!binding) {
         throw new Error("A saved model reads a table that is not bound.");
      }
      return binding;
   };
   const pathOf = (handle: string) => bound(handle).tablePath;
   const renamed = <V>(byTable: ReadonlyMap<string, V> | undefined) =>
      byTable && new Map([...byTable].map(([h, v]) => [pathOf(h), v]));
   const renamedSet = (tables: ReadonlySet<string> | undefined) =>
      tables && new Set([...tables].map(pathOf));
   const { rerooted, ...kept } = ofPlain(saved.copy) as KeptCopy;
   const { computedTables, leftOutTables, parameterized, inlinedJoins } = kept;
   return {
      ...kept,
      ...lanes,
      over: bindings,
      rerooted: readAs(rerooted.map(bound), bindings, kept, authorIDOf),
      ...(computedTables && { computedTables: renamedSet(computedTables) }),
      ...(leftOutTables && { leftOutTables: renamedSet(leftOutTables) }),
      ...(parameterized && { parameterized: renamed(parameterized) }),
      ...(inlinedJoins && { inlinedJoins: renamed(inlinedJoins) }),
      ...(kept.pairs && {
         pairs: kept.pairs.map((pair) => ({
            ...pair,
            tablePath: pathOf(pair.tablePath),
         })),
      }),
      ...(saved.model && {
         modelDef: saved.model,
         authorModelDef,
         ...openedModel(saved.model, over),
      }),
   };
}

/**
 * The bindings of the tables of `tables`, which has one for each source that the copy
 * reads from its table. Sources whose builds are the same SQL share a table: each is
 * bound under its own name, and `tables`, found by the handle alone, does not tell them
 * apart. The copy names the ones that it reads. Throws where they are not as many.
 */
function readAs(
   tables: readonly Binding[],
   bindings: readonly Binding[],
   {
      rerootedSourceIDs = new Set(),
      throughBase = [],
   }: Pick<Compiled, "rerootedSourceIDs" | "throughBase">,
   authorIDOf: (id: string) => string,
): Binding[] {
   const through = new Set(throughBase.map(({ sourceID }) => sourceID));
   const isOneOf =
      (holds: (id: string) => boolean) =>
      ({ sourceIDs }: Binding) =>
         // One that names no source is its name's alone.
         !sourceIDs || sourceIDs.map(authorIDOf).some(holds);
   return [...new Set(tables.map((table) => table.virtualHandle))].flatMap(
      (handle) => {
         const isIts = (b: Binding) => b.virtualHandle === handle;
         const count = tables.filter(isIts).length;
         let read = bindings.filter(
            (b) => isIts(b) && isOneOf((id) => rerootedSourceIDs.has(id))(b),
         );
         if (read.length > count) {
            // An extension can be named for its base's table, and not read its own.
            read = read.filter(isOneOf((id) => !through.has(id)));
         }
         if (read.length !== count) {
            throw new Error(
               "A saved model reads a table as a source that is not bound.",
            );
         }
         return read;
      },
   );
}

/** `variant` as it is saved. */
export function savedVariantOf({
   modelDef,
   error,
   refusal,
   unreadDetail,
   build,
}: CompiledVariant &
   Pick<SavedVariant["variant"], "unreadDetail" | "build">): SavedVariant {
   return {
      ...(modelDef && { model: modelDef }),
      variant: {
         ...(error !== undefined && { error }),
         ...(refusal !== undefined && { refusal }),
         ...(unreadDetail !== undefined && { unreadDetail }),
         ...(build && { build }),
      },
   };
}

/** `cacheScope` names its grafts to their cache. */
async function variantOf(
   { model, variant: { build, ...variant } }: SavedVariant,
   cacheScope: string,
   over: OpenedOver,
): Promise<OpenedVariant> {
   if (!model) return variant;
   return {
      ...variant,
      ...(build && {
         compilerKey: await buildIdOver(
            toMalloyConfig(over.config).connections,
            build,
         ),
      }),
      cacheScope,
      modelDef: model,
      ...openedModel(model, over),
   };
}

/** The variants of one leg that were saved, opened once for all queries over the same tables. */
export class SavedVariants {
   private opened = new WeakMap<
      WrittenSaves,
      Map<string, Promise<OpenedVariant>>
   >();
   /** Those whose save could not be read: one object each, which is warned of once. */
   private unread = new WeakMap<WrittenSaves, Map<string, OpenedVariant>>();
   private generation = 0;

   /** Forgets every one: they are opened over other connections from now on. */
   invalidate(): void {
      this.generation++;
      this.opened = new WeakMap();
      this.unread = new WeakMap();
   }

   /** Of the stored result that `sourceID` names. */
   of(
      models: WrittenSaves,
      modelPath: string,
      sourceID: string,
      over: OpenedOver,
   ): Promise<OpenedVariant> {
      const { generation } = this;
      const variants = this.opened.get(models) ?? new Map();
      this.opened.set(models, variants);
      let variant = variants.get(sourceID);
      if (!variant) {
         variant = models.small(modelPath, sourceID).then((save) => {
            if (!save) throw new Error("No model was written for it.");
            const scope = `saved\u0000${generation}\u0000${save.key}`;
            return variantOf(save.value as SavedVariant, scope, over);
         });
         variants.set(sourceID, variant);
         // The next query reads again what could not be read.
         variant.catch(() => variants.delete(sourceID));
      }
      return variant.catch((error: unknown) => {
         const unread = this.unread.get(models) ?? new Map();
         this.unread.set(models, unread);
         const known = unread.get(sourceID) ?? { unread: true };
         unread.set(sourceID, known);
         return Object.assign(known, { error: errMessage(error) });
      });
   }
}

export function openedModel(
   model: ModelDef,
   { packagePath, config }: OpenedOver,
): {
   materializer: ModelMaterializer;
   runtime: ReturnType<typeof makeHydrationRuntime>;
} {
   const runtime = makeHydrationRuntime(packagePath, config);
   return { materializer: runtime._loadModelFromModelDef(model), runtime };
}

function plainOf(value: unknown): unknown {
   if (value instanceof Map) {
      return {
         map: [...value].map(([k, v]) =>
            v === undefined ? [k] : [k, plainOf(v)],
         ),
      };
   }
   if (value instanceof Set) return { set: [...value].map(plainOf) };
   if (Array.isArray(value)) return value.map(plainOf);
   if (value === null || typeof value !== "object") return value;
   return Object.fromEntries(
      Object.entries(value).flatMap(([k, v]) =>
         v === undefined ? [] : [[k, plainOf(v)]],
      ),
   );
}

function ofPlain(value: unknown): unknown {
   if (Array.isArray(value)) return value.map(ofPlain);
   if (value === null || typeof value !== "object") return value;
   const { map, set } = value as { map?: unknown; set?: unknown };
   const alone = Object.keys(value).length === 1;
   if (alone && Array.isArray(map)) {
      return new Map(map.map(([k, v]) => [k, ofPlain(v)]));
   }
   if (alone && Array.isArray(set)) return new Set(set.map(ofPlain));
   return Object.fromEntries(
      Object.entries(value).map(([k, v]) => [k, ofPlain(v)]),
   );
}
