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

/**
 * A compile of caller text (`compiled`), with each source of `full`, the
 * model it extended, that the surface took out of the namespace held in its
 * `sourceRegistry` by value, under its `sourceID`: where Malloy holds an
 * import's unexported dependency. The extension's own registry covers only
 * what its namespace reaches, so without this a check that walks a struct
 * back to its declaration could not find a source off the surface that an
 * exported one is built on. `compiled` itself with no rule in force.
 */
export function withHeldSources(
   compiled: ModelDef,
   full: ModelDef | undefined,
): ModelDef {
   if (!full || !currentSurfaceRule() || viewsOffForSpec) return compiled;
   const known = withHeld.get(compiled);
   if (known) return known;
   const registry: ModelDef["sourceRegistry"] = Object.assign(
      Object.create(null),
      compiled.sourceRegistry ?? {},
   );
   let added = false;
   for (const [name, entry] of Object.entries(full.contents)) {
      if (!entry || Object.hasOwn(compiled.contents, name)) continue;
      if (!isSourceDef(entry as never)) continue;
      const id = (entry as { sourceID?: unknown }).sourceID;
      if (typeof id !== "string" || Object.hasOwn(registry, id)) continue;
      registry[id] = { entry: entry as never };
      added = true;
   }
   const result = added ? { ...compiled, sourceRegistry: registry } : compiled;
   withHeld.set(compiled, result);
   return result;
}

/**
 * `compiled` with the names a surface view took out of its namespace put
 * back, for the server's own proofs only: an inherited `where:` bound to the
 * source that declares it, a `#(filter)` traced to its declaring source. A
 * source the caller cannot name is still the model's, and such a proof finds
 * a declaration by its name. Never for resolving a name the caller wrote.
 *
 * A removed source stays in the compile's `sourceRegistry` by value (see
 * {@link surfaceModelDef}), so each comes back under its own name when no
 * other registered source shares it; `full` (the model the request is
 * governed by) fills in the rest. `compiled` itself with no rule in force.
 */
export function withWholeNamespace(
   compiled: ModelDef | undefined,
   full: ModelDef | undefined,
): ModelDef | undefined {
   if (!compiled || !currentSurfaceRule() || viewsOffForSpec) return compiled;
   const contents: ModelDef["contents"] = Object.assign(
      Object.create(null),
      compiled.contents,
   );
   const byName = new Map<string, unknown[]>();
   for (const value of Object.values(compiled.sourceRegistry ?? {})) {
      const entry = (value as { entry?: unknown } | undefined)?.entry;
      const name =
         (entry as { as?: unknown; name?: unknown } | undefined)?.as ??
         (entry as { name?: unknown } | undefined)?.name;
      if (typeof name !== "string" || !isSourceDef(entry as never)) continue;
      byName.set(name, [...(byName.get(name) ?? []), entry]);
   }
   let added = false;
   for (const [name, entries] of byName) {
      if (entries.length !== 1 || Object.hasOwn(contents, name)) continue;
      contents[name] = entries[0] as never;
      added = true;
   }
   for (const [name, entry] of Object.entries(full?.contents ?? {})) {
      if (!entry || Object.hasOwn(contents, name)) continue;
      contents[name] = entry;
      added = true;
   }
   return added ? { ...compiled, contents } : compiled;
}
