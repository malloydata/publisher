// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The published surface as a namespace. Caller text compiles as an extension
 * of the model it is sent to, so it sees every name that model declares or
 * imports, published or not. A surface view is the same model with every
 * source and query a caller may not reach taken out of its namespace, so
 * caller text compiled against it reads such a name exactly as a name the
 * model does not declare: the compiler's own answer, in every position.
 *
 * What stays is decided by the query boundary (`Model.isOnSurface`); a
 * given, a function, a connection and a user type always stay. Sources and
 * queries that stay keep their compiled IR unchanged, gates included, so
 * every check that reads a compiled query reads what it read before.
 *
 * Every compile of caller text resolves its materializer through
 * {@link surfaceOf}, inside the request's {@link withSurface}: the
 * live compile, each stored leg (served copy, rollups, persisted views and
 * queries) and a gate's graft recompile. A request that may reach hidden
 * names (`includeHiddenFilesAndSources`), and a model with no surface, runs
 * with no rule and compiles against the whole model.
 */

import { AsyncLocalStorage } from "async_hooks";
import {
   isSourceDef,
   type ModelDef,
   type ModelMaterializer,
} from "@malloydata/malloy";
import { modelDefOfModel } from "./governance/ir/compiled_model";

/** Whether a caller may reach the source or query named `name`. */
export type SurfaceRule = (name: string) => boolean;

const requestRule = new AsyncLocalStorage<SurfaceRule | undefined>();

/** Run `fn` with caller text compiled against `rule`'s surface. */
export function withSurface<T>(
   rule: SurfaceRule | undefined,
   fn: () => Promise<T>,
): Promise<T> {
   return requestRule.run(rule, fn);
}

/** The rule caller text compiles under in this request, if any. */
export function currentSurfaceRule(): SurfaceRule | undefined {
   return requestRule.getStore();
}

let viewsOffForSpec = false;

/**
 * Specs only: compile caller text against the whole model, as before views
 * existed, so a spec can show it fails without them.
 */
export function setSurfaceViewsOffForSpec(off: boolean): void {
   viewsOffForSpec = off;
}

/** Per rule (one per model), per materializer: its view. */
const views = new WeakMap<
   SurfaceRule,
   WeakMap<ModelMaterializer, ModelMaterializer>
>();

/**
 * The materializer caller text compiles against: `materializer` itself with
 * no rule in force (or `rule`, when given), otherwise its surface view, built
 * once per materializer.
 */
export async function surfaceOf(
   materializer: ModelMaterializer,
   rule: SurfaceRule | undefined = currentSurfaceRule(),
): Promise<ModelMaterializer> {
   if (!rule || viewsOffForSpec) return materializer;
   let byMaterializer = views.get(rule);
   if (!byMaterializer) {
      byMaterializer = new WeakMap();
      views.set(rule, byMaterializer);
   }
   const known = byMaterializer.get(materializer);
   if (known) return known;
   const view = await surfaceMaterializer(materializer, rule);
   byMaterializer.set(materializer, view);
   return view;
}

/** Per rule, per model: its view's model. */
const viewDefs = new WeakMap<SurfaceRule, WeakMap<ModelDef, ModelDef>>();

/**
 * `modelDef` as caller text sees it in this request: its surface view's
 * model under a rule, otherwise itself. For a check that looks a name up in a
 * model the caller's text compiled against.
 */
export function callerModelDef<T extends ModelDef | undefined>(
   modelDef: T,
   rule: SurfaceRule | undefined = currentSurfaceRule(),
): T {
   if (!modelDef || !rule || viewsOffForSpec) return modelDef;
   let byModel = viewDefs.get(rule);
   if (!byModel) {
      byModel = new WeakMap();
      viewDefs.set(rule, byModel);
   }
   let view = byModel.get(modelDef);
   if (!view) {
      view = surfaceModelDef(modelDef, rule) ?? modelDef;
      byModel.set(modelDef, view);
   }
   return view as T;
}

async function surfaceMaterializer(
   materializer: ModelMaterializer,
   rule: SurfaceRule,
): Promise<ModelMaterializer> {
   const modelDef = modelDefOfModel(await materializer.getModel());
   const view = callerModelDef(modelDef, rule);
   if (view === modelDef) return materializer;
   // MALLOY-GAP(unfiled): a way to extend a model through its exports only,
   // as an importer sees it (`loadRestrictedQuery(text, { namespace:
   // "exports" })`). Until then the view is loaded through the runtime and
   // options the materializer was made with, which Malloy keeps protected.
   return materializer["runtime"]._loadModelFromModelDef(
      view,
      materializer["compileQueryOptions"],
   );
}

/**
 * `modelDef` with every source and query `rule` does not admit taken out of
 * its namespace, or undefined when it admits them all.
 *
 * A name taken out stays where Malloy keeps a source no namespace names (an
 * import's unexported dependency): in `sourceRegistry` by value, and inlined
 * where an entry that stays refers to it by name (a named query's
 * `structRef`), so what stays compiles and runs as before.
 */
export function surfaceModelDef(
   modelDef: ModelDef,
   rule: SurfaceRule,
): ModelDef | undefined {
   const removed = new Map<string, unknown>();
   for (const [name, entry] of Object.entries(modelDef.contents)) {
      if (!entry) continue;
      const kind = (entry as { type?: string }).type;
      const named = kind === "query" || isSourceDef(entry as never);
      if (named && !rule(name)) removed.set(name, entry);
   }
   if (removed.size === 0) return undefined;

   // A removed entry, with its own references to removed names inlined.
   const inlined = new Map<string, unknown>();
   const resolving = new Set<string>();
   const resolve = (name: string): unknown => {
      const done = inlined.get(name);
      if (done !== undefined) return done;
      // A cycle cannot compile; leave the reference as it is.
      if (resolving.has(name)) return name;
      resolving.add(name);
      const value = inline(removed.get(name));
      resolving.delete(name);
      inlined.set(name, value);
      return value;
   };
   // Copy on write: an object is copied only when something under it changes.
   const inline = (value: unknown): unknown => {
      if (Array.isArray(value)) {
         let out: unknown[] | undefined;
         value.forEach((item, i) => {
            const next = inline(item);
            if (next !== item) {
               out ??= [...value];
               out[i] = next;
            }
         });
         return out ?? value;
      }
      if (value === null || typeof value !== "object") return value;
      let out: Record<string, unknown> | undefined;
      for (const [key, item] of Object.entries(value)) {
         const next =
            key === "structRef" && typeof item === "string" && removed.has(item)
               ? resolve(item)
               : inline(item);
         if (next !== item) {
            out ??= { ...(value as Record<string, unknown>) };
            out[key] = next;
         }
      }
      return out ?? value;
   };

   // Null-prototype, as Malloy's own `contents` is, so a name such as
   // `__proto__` is an own entry like any other.
   const contents: Record<string, unknown> = Object.create(null);
   for (const [name, entry] of Object.entries(modelDef.contents)) {
      if (!removed.has(name)) contents[name] = inline(entry);
   }
   const sourceRegistry: Record<string, unknown> = Object.create(null);
   for (const [id, value] of Object.entries(modelDef.sourceRegistry ?? {})) {
      const entry = value.entry as { type?: string; name?: string };
      sourceRegistry[id] =
         entry.type === "source_registry_reference" &&
         entry.name !== undefined &&
         removed.has(entry.name)
            ? { ...value, entry: resolve(entry.name) }
            : value;
   }
   return {
      ...modelDef,
      contents: contents as ModelDef["contents"],
      sourceRegistry: sourceRegistry as ModelDef["sourceRegistry"],
      exports: modelDef.exports.filter((name) => !removed.has(name)),
      ...(modelDef.queryList
         ? { queryList: inline(modelDef.queryList) as ModelDef["queryList"] }
         : {}),
   };
}

/** Per compile: it with the model's sources off the surface held. */
const withHeld = new WeakMap<ModelDef, ModelDef>();

/** What {@link withHiddenSourcesBack} reads from a full model. */
interface FullModelIndex {
   /** Each source in `contents` with a `sourceID`, and its own name. */
   sources: { name: string; id: string; as: unknown; entry: unknown }[];
   /** Every entry of `contents`. */
   contents: [string, unknown][];
}

/**
 * Per full model: its index, built once. The full model is the governor's,
 * which lives as long as the loaded package, so this hits on every request.
 */
const fullIndexes = new WeakMap<ModelDef, FullModelIndex>();

function fullModelIndex(full: ModelDef): FullModelIndex {
   const known = fullIndexes.get(full);
   if (known) return known;
   const index: FullModelIndex = { sources: [], contents: [] };
   for (const [name, entry] of Object.entries(full.contents)) {
      if (!entry) continue;
      index.contents.push([name, entry]);
      if (!isSourceDef(entry as never)) continue;
      const id = (entry as { sourceID?: unknown }).sourceID;
      if (typeof id !== "string") continue;
      index.sources.push({
         name,
         id,
         as: (entry as { as?: unknown }).as,
         entry,
      });
   }
   fullIndexes.set(full, index);
   return index;
}

/**
 * A compile of caller text (`compiled`), as the server's own checks read it:
 * every source the surface took out of its namespace put back, for a check
 * that walks a struct to its declaration (an inherited `where:` or an
 * `#(access_filter)` bound to the source that declares it, a `#(filter)`
 * traced to the ancestor that wrote it). A source the caller cannot name is
 * still the model's. Never for resolving a name the caller wrote: the caller
 * cannot write one (its text compiled against the surface), and a source the
 * caller declares under a name the surface freed is kept, as written.
 *
 * - In `sourceRegistry`, by `sourceID`: each source of `full`, the model it
 *   extended, not in the compile's namespace, as Malloy holds an import's
 *   unexported dependency.
 * - In `contents`, by name: each source the registry holds under its own
 *   name (`as`) that no other registered source shares, then each of
 *   `full`'s. The surface view keeps a removed source in the registry by
 *   value (see {@link surfaceModelDef}), so a base only the extended file
 *   reaches comes back too.
 *
 * `compiled` itself with no rule in force. Built once per compile; what it
 * reads from `full` is built once per full model.
 */
export function withHiddenSourcesBack(
   compiled: ModelDef,
   full: ModelDef | undefined,
): ModelDef {
   if (!currentSurfaceRule() || viewsOffForSpec) return compiled;
   const known = withHeld.get(compiled);
   if (known) return known;
   const index = full ? fullModelIndex(full) : { sources: [], contents: [] };
   const registry: ModelDef["sourceRegistry"] = Object.assign(
      Object.create(null),
      compiled.sourceRegistry ?? {},
   );
   const contents: ModelDef["contents"] = Object.assign(
      Object.create(null),
      compiled.contents,
   );
   // The registry's sources by name: the compile's own, then each of
   // `full`'s it gains. A name the compile already holds is never restored,
   // so it is not counted.
   const byName = new Map<string, unknown>();
   const note = (name: unknown, entry: unknown) => {
      if (typeof name !== "string") return;
      if (Object.hasOwn(compiled.contents, name)) return;
      byName.set(name, byName.has(name) ? null : entry);
   };
   for (const value of Object.values(registry)) {
      const entry = (value as { entry?: unknown } | undefined)?.entry;
      if (isSourceDef(entry as never))
         note((entry as { as?: unknown }).as, entry);
   }
   let added = false;
   for (const { name, id, as, entry } of index.sources) {
      if (Object.hasOwn(compiled.contents, name)) continue;
      if (Object.hasOwn(registry, id)) continue;
      registry[id] = { entry: entry as never };
      note(as, entry);
      added = true;
   }
   for (const [name, entry] of byName) {
      if (entry === null || Object.hasOwn(contents, name)) continue;
      contents[name] = entry as never;
      added = true;
   }
   for (const [name, entry] of index.contents) {
      if (Object.hasOwn(contents, name)) continue;
      contents[name] = entry as never;
      added = true;
   }
   const result = added
      ? { ...compiled, sourceRegistry: registry, contents }
      : compiled;
   withHeld.set(compiled, result);
   return result;
}
