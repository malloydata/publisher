// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The layered settings a persist source's plan entry resolves: freshness and
 * query metadata, each read from the source's tag, its model's tags and the
 * package's materialization config, most specific first.
 */

import { routeGroup } from "../../annotation_reader";
import type { PersistSource } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";
import { components } from "../../../api";
import { readRoute } from "./declaration";
import {
   freshnessWindowSeconds,
   isFreshnessFallback,
   type DeclaredFreshness,
} from "../domain/freshness";

type WireFreshness = components["schemas"]["Freshness"];
type QueryMetadata = components["schemas"]["QueryMetadata"];
export type WirePackageMaterialization =
   components["schemas"]["PackageMaterializationConfig"];

/** One layer's contribution to the resolved freshness (all optional). */
type FreshnessLayer = DeclaredFreshness;

/** A layer's tag; a group in it is read through `routeGroup`. */
export type ReadableTag = Tag;

/**
 * Read `freshness.window` / `freshness.fallback` from one tag layer, keeping only
 * recognized values. Nested keys, so {@link deriveAnnotationFields} misses them.
 * Per-source `sharing`/`schedule` are retired keys that fail every load
 * (`<route>-retired-key`, `PUBLISHER_ROUTES` in annotation_reader.ts), not
 * resolved here.
 */
export function tagFreshnessLayer(
   tag: ReadableTag | undefined,
): FreshnessLayer {
   if (!tag || typeof tag.text !== "function") return {};
   const layer: FreshnessLayer = {};
   const window = tag.text("freshness", "window");
   if (typeof window === "string") layer.window = window;
   const fallback = tag.text("freshness", "fallback");
   if (isFreshnessFallback(fallback)) layer.fallback = fallback;
   const max = tag.text("freshness", "max");
   if (typeof max === "string") layer.max = max;
   return layer;
}

/**
 * The two homes a model-file (`##`) knob can be declared in: the
 * `materialization` envelope (mirroring the manifest's shape), then the bare form
 * (`## freshness.window="24h"`), still read so already-published packages keep
 * resolving. Callers resolve per property, so each home can set different knobs.
 */
function modelTagLayers(
   tag: ReadableTag | undefined,
): (ReadableTag | undefined)[] {
   const envelope = routeGroup(tag, "materialization");
   return [envelope, tag];
}

/**
 * The model-file (`##`) freshness layer, from the model's own `##` tag: the
 * `materialization` envelope first, then the bare form, per key, as
 * {@link resolveFreshness} reads it.
 */
export function modelFreshnessLayer(
   tag: ReadableTag | undefined,
): FreshnessLayer {
   // `freshness.max` is read from the source's own declaration only.
   const [envelope, bare] = modelTagLayers(tag).map(tagFreshnessLayer);
   return {
      ...(bare.window !== undefined ? { window: bare.window } : {}),
      ...(envelope.window !== undefined ? { window: envelope.window } : {}),
      ...(bare.fallback !== undefined ? { fallback: bare.fallback } : {}),
      ...(envelope.fallback !== undefined
         ? { fallback: envelope.fallback }
         : {}),
   };
}

/** The package-level `materialization.freshness` as a resolution layer. */
function packageFreshnessLayer(
   cfg: WirePackageMaterialization | null | undefined,
): FreshnessLayer {
   if (!cfg) return {};
   const layer: FreshnessLayer = {};
   if (cfg.freshness?.window) layer.window = cfg.freshness.window;
   const fallback: unknown = cfg.freshness?.fallback;
   if (isFreshnessFallback(fallback)) layer.fallback = fallback;
   return layer;
}

/** The source's `#@` tag, or undefined if it fails to parse (degrade to unset). */
function safeSourceTag(source: PersistSource): ReadableTag | undefined {
   try {
      return readRoute(source.annotations, "@").tag as ReadableTag;
   } catch {
      return undefined;
   }
}

/**
 * The model-file-level (`##`) tag resolved for the source, or undefined on a
 * parse failure. The model-file layer sits between the source annotation and
 * the package default in most-specific-wins resolution.
 */
function safeModelTag(source: PersistSource): ReadableTag | undefined {
   try {
      return readRoute(source.modelAnnotations).tag as ReadableTag;
   } catch {
      return undefined;
   }
}

/**
 * Resolve a source's EFFECTIVE freshness, most-specific-wins per field: source >
 * model-file > package. Null when unset everywhere, so the control plane can tell
 * "unset" from a declaration. Invalid `fallback` values are dropped, never
 * defaulted.
 *
 * A rollup's source layer is `rollup`: what its own declaration says, over
 * what its base's own declaration says (rollup_plan.ts). Its generated
 * `#@ persist` line declares none, so a rollup and its base go stale together
 * unless the rollup says otherwise.
 */
export function resolveFreshness(
   source: PersistSource,
   packageMaterialization: WirePackageMaterialization | null | undefined,
   rollup?: DeclaredFreshness,
): WireFreshness | null {
   const layers: FreshnessLayer[] = [
      // `#@ persist` declares knobs bare: it IS the materialization declaration.
      rollup ?? tagFreshnessLayer(safeSourceTag(source)),
      ...modelTagLayers(safeModelTag(source)).map(tagFreshnessLayer),
      packageFreshnessLayer(packageMaterialization),
   ];

   const window = layers.map((l) => l.window).find((v) => v !== undefined);
   const fallback = layers.map((l) => l.fallback).find((v) => v !== undefined);

   if (window === undefined && fallback === undefined) return null;
   const freshness: WireFreshness = {};
   if (window !== undefined) freshness.window = window;
   if (fallback !== undefined) freshness.fallback = fallback;
   return freshness;
}

/**
 * The `freshness.max=` a source's own declaration gives, in seconds: the
 * rollup's own declaration for a rollup, else the source's tag. Never
 * inherited from the model file or the package (the declaration owns it,
 * docs/freshness.md). Undefined when it declares none, or one that is not
 * a duration (refused at load).
 */
export function declaredFreshnessMaxSeconds(
   source: PersistSource,
   rollup?: DeclaredFreshness,
): number | undefined {
   const max = rollup
      ? rollup.max
      : tagFreshnessLayer(safeSourceTag(source)).max;
   return max === undefined ? undefined : freshnessWindowSeconds(max);
}

/**
 * Read the `query_metadata` property collection (block or dotted form) from
 * one tag layer. Its property names are the author's, never checked for
 * snake_case. Every string property is kept verbatim, even ones violating Malloy's
 * bag contract: publish warns and the runtime clamps, so a typo stays visible.
 */
function tagQueryMetadataLayer(tag: ReadableTag | undefined): QueryMetadata {
   const subtree = routeGroup(tag, "query_metadata");
   if (!subtree) return {};
   const layer: QueryMetadata = {};
   try {
      for (const [name, value] of subtree.entries()) {
         // A deleted property is not written, whatever it held.
         if (!subtree.has(name)) continue;
         const text = value.text();
         if (text !== undefined) layer[name] = text;
      }
   } catch {
      return {};
   }
   return layer;
}

/**
 * Resolve a source's EFFECTIVE per-query metadata for the build path (see
 * {@link composeDeclaredQueryMetadata} for precedence). Attached to every
 * statement the build issues, and deliberately absent from the content address:
 * changing a tag must never re-address a table.
 */
export function resolveQueryMetadata(
   source: PersistSource,
   packageMaterialization: WirePackageMaterialization | null | undefined,
): QueryMetadata | null {
   return composeDeclaredQueryMetadata({
      packageDeclaration: packageMaterialization?.queryMetadata ?? null,
      modelTag: safeModelTag(source),
      sourceTag: safeSourceTag(source),
   });
}

/**
 * The author-declared layers of one statement's metadata, composed
 * most-specific-wins PER PROPERTY: source `#@ query_metadata.*` > model-file
 * `## query_metadata.*` > package `queryMetadata`. The model file's
 * `## materialization.queryMetadata.*` and the camelCase key are old key
 * forms, which fail the load with their rewrite (old_key_forms.ts).
 *
 * Takes tags rather than a {@link PersistSource} so the serve path can compose
 * the same layers from a loaded model. An absent layer contributes nothing, so a
 * package-wide `team` survives a source that only overrides `workload`. Null when
 * no layer declares anything.
 */
export function composeDeclaredQueryMetadata(layers: {
   /** The package's declared bag, not the materialization policy carrying it. */
   packageDeclaration?: QueryMetadata | null;
   modelTag?: ReadableTag;
   sourceTag?: ReadableTag;
}): QueryMetadata | null {
   return layerDeclaredQueryMetadata(
      layers.packageDeclaration,
      tagQueryMetadataLayer(layers.modelTag),
      tagQueryMetadataLayer(layers.sourceTag),
   );
}

/**
 * Author-declared bags (package, model file, source), least specific first,
 * composed into the one `model` layer a merge takes: each later bag
 * overwrites property by property. Null when none declares anything.
 */
export function layerDeclaredQueryMetadata(
   ...layers: (QueryMetadata | null | undefined)[]
): QueryMetadata | null {
   const resolved: QueryMetadata = Object.assign({}, ...layers);
   return Object.keys(resolved).length > 0 ? resolved : null;
}
