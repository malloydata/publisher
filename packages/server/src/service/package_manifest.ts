// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reading publisher.json: {@link readPackageManifest} is the one reader of the
 * file, and the rest is pure parsing of its `materialization` block and
 * discovery surface (`explores`), which unit-tests alone.
 */

import * as path from "path";
import { pathToFileURL } from "url";
import {
   INDEX_MODEL_NAME,
   normalizeModelPath,
   PACKAGE_MANIFEST_NAME,
} from "../constants";
import { PackageManifestError } from "../errors";
import { ImportOutsidePackageError, readPackageURL } from "../utils";
import { codedLine } from "./annotation_reader";
import {
   PLAIN_PROPERTY,
   QUERY_METADATA_INVALID_CODE,
   queryMetadataValueProblem,
} from "./materialization/domain/query_metadata_group";
import {
   freshnessFallbackProblem,
   freshnessKeyProblem,
   type FreshnessFallback,
   isFreshnessFallback,
} from "./materialization/domain/freshness";

/** A package's publisher.json as read, or why it cannot be read as a manifest. */
export type PackageManifestRead =
   | { manifest: Record<string, unknown> }
   | {
        /** `unreadable`: a link out of the package, to anything or nothing. */
        problem: "unreadable" | "not_json" | "not_object";
        /** The load's refusal, naming the fix. */
        message: string;
     };

/**
 * Read the publisher.json of the package at `packagePath`: inside the package
 * only, and a JSON object or nothing. Every reader of the file goes through
 * here, so a file one reader refuses is never read as a manifest by another.
 * A filesystem error (ENOENT for no manifest, EACCES) is thrown as it is.
 */
export async function readPackageManifest(
   packagePath: string,
): Promise<PackageManifestRead> {
   let text: string;
   try {
      text = await readPackageURL(
         packagePath,
         pathToFileURL(path.join(packagePath, PACKAGE_MANIFEST_NAME)),
      );
   } catch (error) {
      // The package's own file it may not read keeps its errno for the
      // operator; a refusal (a link out, to anything or nothing) says nothing
      // of what it holds or where it leads.
      if (!(error instanceof ImportOutsidePackageError)) throw error;
      return {
         problem: "unreadable",
         message:
            `${PACKAGE_MANIFEST_NAME} could not be read. It must be a readable ` +
            `file inside the package.`,
      };
   }
   let parsed: unknown;
   try {
      parsed = JSON.parse(text);
   } catch {
      // The parser's message quotes the text, so it is not repeated.
      return {
         problem: "not_json",
         message:
            `Invalid ${PACKAGE_MANIFEST_NAME}: it is not valid JSON. ` +
            `The package is not served until the file parses. Fix: make it ` +
            `valid JSON; a trailing comma or an unquoted key is the usual cause.`,
      };
   }
   if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      return {
         problem: "not_object",
         message:
            `Invalid ${PACKAGE_MANIFEST_NAME}: expected a JSON object, got ` +
            `${Array.isArray(parsed) ? "an array" : parsed === null ? "null" : `a ${typeof parsed}`}. ` +
            `Fix: { "name": "my-package" }.`,
      };
   }
   return { manifest: parsed as Record<string, unknown> };
}

/**
 * The materialization scope the package at `packagePath` declares, read as a
 * load resolves it (both homes, see {@link resolvePackageScope}); undefined
 * when the manifest cannot be read or resolved, which its load reports.
 */
export async function declaredPackageScope(
   packagePath: string,
): Promise<PackageScope | undefined> {
   try {
      const read = await readPackageManifest(packagePath);
      if (!("manifest" in read)) return undefined;
      return resolvePackageScope(
         read.manifest.scope,
         read.manifest.materialization,
      ).scope;
   } catch {
      return undefined;
   }
}

/**
 * Package-level Malloy Persistence scope, applied to every persist source and
 * index. `package` (default): artifacts are reused across versions when fresh;
 * `version`: each artifact is owned by one published version (the only mode a
 * `materialization.schedule` is legal in).
 */
export const PACKAGE_SCOPES = ["version", "package"] as const;
export type PackageScope = (typeof PACKAGE_SCOPES)[number];

/**
 * Read a `scope` value, defaulting to `"package"` when absent or null. Any other
 * value throws: scope decides cross-version reuse, so a typo must not silently
 * pick a default.
 */
export function parsePackageScope(raw: unknown): PackageScope {
   if (raw === undefined || raw === null) {
      return "package";
   }
   if ((PACKAGE_SCOPES as readonly unknown[]).includes(raw)) {
      return raw as PackageScope;
   }
   throw new PackageManifestError(
      `Invalid "scope" in the package manifest: ${JSON.stringify(raw)}. ` +
         `Expected "version" or "package" (default "package").`,
   );
}

/**
 * Resolve the package's scope from `materialization.scope` (canonical, with
 * the other build knobs) and the manifest root (deprecated, still read for
 * already-published packages). Different values in the two homes throw:
 * guessing could share a table across versions that was never meant to be.
 *
 * Only a root-ONLY declaration warns. Both homes agreeing is what
 * `writePackageManifest` itself writes, for older publishers that read the root.
 */
export function resolvePackageScope(
   rootRaw: unknown,
   materializationRaw: unknown,
): { scope: PackageScope; warnings: string[] } {
   const envelopeRaw =
      materializationRaw && typeof materializationRaw === "object"
         ? (materializationRaw as { scope?: unknown }).scope
         : undefined;
   const rootDeclared = rootRaw !== undefined && rootRaw !== null;
   const envelopeDeclared = envelopeRaw !== undefined && envelopeRaw !== null;

   // Validate both homes before comparing, so a typo is reported as a typo
   // rather than as a conflict.
   const rootScope = parsePackageScope(rootRaw);
   const envelopeScope = parsePackageScope(envelopeRaw);

   if (rootDeclared && envelopeDeclared) {
      if (rootScope !== envelopeScope) {
         // Names the fix: this fails the load, and /status loadErrors is the
         // package's only trace, so the message is the whole diagnosis.
         throw new PackageManifestError(
            `Conflicting "scope" in publisher.json: root "${rootScope}" vs ` +
               `"materialization.scope" "${envelopeScope}". The package cannot ` +
               `load until they agree. Edit "materialization": { "scope": ... } ` +
               `to the value you want and delete the root-level "scope" (the ` +
               `server rewrites both homes on its next manifest write).`,
         );
      }
      return { scope: envelopeScope, warnings: [] };
   }
   if (rootDeclared) {
      return { scope: rootScope, warnings: [SCOPE_ROOT_DEPRECATION] };
   }
   return { scope: envelopeScope, warnings: [] };
}

const SCOPE_ROOT_DEPRECATION =
   `"scope" at the manifest root is deprecated: declare it as ` +
   `"materialization": { "scope": ... } alongside the other build knobs. The ` +
   `root form still works and will be removed in a future release; until then ` +
   `the server keeps both homes in sync when it writes the manifest, so an ` +
   `older publisher still reads the right value.`;

/**
 * Resolve per-query metadata from the manifest root (canonical: the properties
 * ride every statement, not just builds) and `materialization.queryMetadata`
 * (deprecated).
 *
 * A conflict WARNS and prefers the root, where scope throws: a tag is
 * observability only (outside `sourceEntityId` and build identity), and a tag
 * must never be the reason something refuses to run.
 */
export function resolvePackageQueryMetadata(
   rootRaw: unknown,
   materializationRaw: unknown,
): { queryMetadata: unknown; home: QueryMetadataHome; warnings: string[] } {
   const envelopeRaw =
      materializationRaw && typeof materializationRaw === "object"
         ? (materializationRaw as { queryMetadata?: unknown }).queryMetadata
         : undefined;
   const rootDeclared = rootRaw !== undefined && rootRaw !== null;
   const envelopeDeclared = envelopeRaw !== undefined && envelopeRaw !== null;

   if (rootDeclared && envelopeDeclared) {
      // Both homes agreeing is what the server itself writes; no warning.
      if (sameQueryMetadataBag(rootRaw, envelopeRaw)) {
         return { queryMetadata: rootRaw, home: "root", warnings: [] };
      }
      return {
         queryMetadata: rootRaw,
         home: "root",
         warnings: [QUERY_METADATA_CONFLICT],
      };
   }
   if (envelopeDeclared) {
      return {
         queryMetadata: envelopeRaw,
         home: "envelope",
         warnings: [QUERY_METADATA_ENVELOPE_DEPRECATION],
      };
   }
   return { queryMetadata: rootRaw, home: "root", warnings: [] };
}

/**
 * Whether two raw `queryMetadata` declarations are equal regardless of key
 * order. The input is pre-validation, so the comparison recurses through any
 * JSON shape rather than assuming a flat string map.
 */
function sameQueryMetadataBag(a: unknown, b: unknown): boolean {
   return keySortedJson(a) === keySortedJson(b);
}

function keySortedJson(value: unknown): string {
   if (value === null || typeof value !== "object") {
      // `undefined` has no JSON form; name it so two absent values still match.
      return JSON.stringify(value) ?? "undefined";
   }
   if (Array.isArray(value)) {
      return `[${value.map(keySortedJson).join(",")}]`;
   }
   const entries = Object.entries(value as Record<string, unknown>).sort(
      ([left], [right]) => (left < right ? -1 : left > right ? 1 : 0),
   );
   return `{${entries
      .map(
         ([name, nested]) => `${JSON.stringify(name)}:${keySortedJson(nested)}`,
      )
      .join(",")}}`;
}

/** Which home a resolved bag came from, so warnings name the one the author wrote. */
export type QueryMetadataHome = "root" | "envelope";

const QUERY_METADATA_HOME_LABELS: Record<QueryMetadataHome, string> = {
   root: "queryMetadata",
   envelope: "materialization.queryMetadata",
};

const QUERY_METADATA_ENVELOPE_DEPRECATION =
   `"queryMetadata" inside "materialization" is deprecated: declare it at the ` +
   `manifest root instead. It is not a build setting — the properties ride ` +
   `every statement the package's sources issue, including served queries. The ` +
   `enveloped form still works and will be removed in a future release; until ` +
   `then the server keeps both homes in sync when it writes the manifest, so an ` +
   `older publisher still reads the right value.`;

const QUERY_METADATA_CONFLICT =
   `Conflicting "queryMetadata" in publisher.json: the manifest root and ` +
   `"materialization.queryMetadata" declare different bags, and the root wins. ` +
   `Delete "materialization": { "queryMetadata": ... } — the server rewrites ` +
   `both homes on its next manifest write, so an older publisher still reads ` +
   `the right value.`;

/**
 * `materialization.freshness`, surfaced for the control plane (which owns
 * scheduling and query-time gating). An invalid field is dropped, never
 * defaulted, so absence on the wire means "not declared".
 */
export interface PackageFreshnessConfig {
   /** Maximum acceptable staleness, as a duration string (e.g. "24h"). */
   window?: string;
   /** Declared query-time behavior when the window is missed. */
   fallback?: FreshnessFallback;
}

export interface PackageMaterializationConfig {
   /**
    * 5-field cron for version-level re-materialization; null when absent or not
    * a string. Publish-gated: every persist source must resolve to explicit
    * `sharing=private` (see Package.scheduleWarnings).
    */
   schedule: string | null;
   /** Null when none is declared, distinct from `{}` (a policy with no valid fields). */
   freshness: PackageFreshnessConfig | null;
   /**
    * Package-level per-query metadata, the least specific layer (overridden by
    * model-file, source and per-request declarations); null when none. Every
    * string property is kept, conforming or not, so publish can warn about a
    * bad one and the runtime clamp it with a metric, rather than it vanishing.
    */
   queryMetadata: Record<string, string> | null;
}

/**
 * The manifest's `materialization.freshness`. A `window` that is not a
 * positive duration, or a `fallback` other than `live` or `refuse` (the
 * retired `fail` included; the retired `stale_ok` still reads, with its
 * load warning `freshness-stale-ok-retired`), throws, which fails the load (a publish answers
 * 400, as the same mistake on an annotation does): it is refused, never
 * dropped or read as another value.
 */
function parseFreshness(raw: unknown): PackageFreshnessConfig | null {
   if (!raw || typeof raw !== "object") {
      return null;
   }
   const { window, fallback } = raw as { window?: unknown; fallback?: unknown };
   const freshness: PackageFreshnessConfig = {};
   if (window !== undefined && window !== null) {
      const problem = freshnessKeyProblem("window", window);
      if (problem !== undefined) {
         throw new PackageManifestError(
            `materialization.freshness in ${PACKAGE_MANIFEST_NAME}: ${problem}`,
            400,
         );
      }
      freshness.window = window as string;
   }
   if (fallback !== undefined && fallback !== null) {
      if (!isFreshnessFallback(fallback)) {
         throw new PackageManifestError(
            `materialization.freshness in ${PACKAGE_MANIFEST_NAME}: ${freshnessFallbackProblem(fallback)}`,
            400,
         );
      }
      freshness.fallback = fallback;
   }
   return freshness;
}

/**
 * String-valued `queryMetadata` properties verbatim; null when there are none.
 * A name that is not plain or a value that is not a string fails the load
 * (`query-metadata-invalid`), as one in a model's `query_metadata` does: it
 * is refused, never dropped.
 */
function parseQueryMetadata(
   raw: unknown,
   label = QUERY_METADATA_HOME_LABELS.envelope,
): Record<string, string> | null {
   if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
   const out: Record<string, string> = {};
   for (const [name, value] of Object.entries(raw as Record<string, unknown>)) {
      if (typeof value !== "string" || !PLAIN_PROPERTY.test(name)) {
         throw new PackageManifestError(
            codedLine(
               `${label} in ${PACKAGE_MANIFEST_NAME}: ${queryMetadataValueProblem(name)}`,
               QUERY_METADATA_INVALID_CODE,
            ),
            400,
         );
      }
      out[name] = value;
   }
   return Object.keys(out).length > 0 ? out : null;
}

/**
 * Fail the load for a property of the winning `queryMetadata` home whose
 * value is not a string, named after that home.
 */
export function assertQueryMetadataStrings(
   raw: unknown,
   home: QueryMetadataHome = "root",
): void {
   parseQueryMetadata(raw, QUERY_METADATA_HOME_LABELS[home]);
}

/**
 * Read the manifest's `materialization` object, keeping only recognized fields;
 * null when the block is absent. `scope` is read by {@link resolvePackageScope}.
 */
export function parsePackageMaterialization(
   raw: unknown,
): PackageMaterializationConfig | null {
   if (!raw || typeof raw !== "object") {
      return null;
   }
   const { schedule, freshness, queryMetadata } = raw as {
      schedule?: unknown;
      freshness?: unknown;
      queryMetadata?: unknown;
   };
   return {
      schedule: typeof schedule === "string" ? schedule : null,
      freshness: parseFreshness(freshness),
      queryMetadata: parseQueryMetadata(queryMetadata),
   };
}

/** Any key under `materialization` the package does not read (check 7). */
export const MATERIALIZATION_KEY_UNKNOWN_CODE = "materialization-key-unknown";
/** Any key in `materialization.freshness` the package does not read (check 8). */
export const MANIFEST_FRESHNESS_KEY_UNKNOWN_CODE = "freshness-key-unknown";

/** The keys `materialization` takes; `queryMetadata` is deprecated, and warns there. */
const MATERIALIZATION_KEYS: ReadonlySet<string> = new Set([
   "scope",
   "schedule",
   "freshness",
   "queryMetadata",
]);
/** The keys `materialization.freshness` takes: the package default. */
const PACKAGE_FRESHNESS_KEYS: ReadonlySet<string> = new Set([
   "window",
   "fallback",
]);

/**
 * The keys under `materialization` in publisher.json that nothing reads, one
 * coded finding each (docs/freshness.md, §3.6, checks 7 and 8): any key
 * other than `scope`, `schedule`, `freshness` and the deprecated
 * `queryMetadata` (`materialization-key-unknown`), and any key in
 * `freshness` other than `window` and `fallback` (`freshness-key-unknown`).
 * `freshness.max` gets its own message, pointing to the table's own
 * annotation, where a bound is declared. Each fails the publish and the load
 * ({@link refuseUnknownMaterializationKeys}).
 */
export function materializationKeyFindings(
   raw: unknown,
): { code: string; message: string }[] {
   if (!raw || typeof raw !== "object" || Array.isArray(raw)) return [];
   const out: { code: string; message: string }[] = [];
   const block = raw as Record<string, unknown>;
   for (const key of Object.keys(block)) {
      if (MATERIALIZATION_KEYS.has(key)) continue;
      out.push({
         code: MATERIALIZATION_KEY_UNKNOWN_CODE,
         message:
            `"materialization.${key}" in ${PACKAGE_MANIFEST_NAME} is not read: ` +
            `"materialization" takes "scope", "schedule" and "freshness" ` +
            `(with "window" and "fallback"). Remove it.`,
      });
   }
   const freshness = block.freshness;
   if (
      !freshness ||
      typeof freshness !== "object" ||
      Array.isArray(freshness)
   ) {
      return out;
   }
   for (const key of Object.keys(freshness)) {
      if (PACKAGE_FRESHNESS_KEYS.has(key)) continue;
      if (key === "max") {
         out.push({
            code: MATERIALIZATION_KEY_UNKNOWN_CODE,
            message:
               `"materialization.freshness.max" in ${PACKAGE_MANIFEST_NAME} is ` +
               `not read: a bound is declared on the table it holds, as ` +
               `#(materialize) freshness.max="48h" (or on #(rollup), ` +
               `#(extract)), and defaults to twice the window. Remove it, and ` +
               `declare freshness.max on each table that needs one.`,
         });
         continue;
      }
      out.push({
         code: MANIFEST_FRESHNESS_KEY_UNKNOWN_CODE,
         message:
            `"materialization.freshness.${key}" in ${PACKAGE_MANIFEST_NAME} is ` +
            `not read: the package default takes only "window" and ` +
            `"fallback". Remove it.`,
      });
   }
   return out;
}

/**
 * Fails the load, and so the publish, when `materialization` in
 * publisher.json holds a key nothing reads
 * ({@link materializationKeyFindings}): every one, one coded line each, so
 * one edit fixes them all.
 */
export function refuseUnknownMaterializationKeys(raw: unknown): void {
   const findings = materializationKeyFindings(raw);
   if (findings.length === 0) return;
   throw new PackageManifestError(
      findings.map((f) => codedLine(f.message, f.code)).join("\n"),
      400,
   );
}

/**
 * The materialization config with `queryMetadata` from whichever home won (see
 * {@link resolvePackageQueryMetadata}), so callers read one accessor. Non-null
 * without a `materialization` block when the root declares tags.
 */
export function materializationWithQueryMetadata(
   parsed: PackageMaterializationConfig | null,
   queryMetadataRaw: unknown,
): PackageMaterializationConfig | null {
   const queryMetadata = parseQueryMetadata(
      queryMetadataRaw,
      QUERY_METADATA_HOME_LABELS.root,
   );
   if (!parsed && !queryMetadata) return null;
   return {
      schedule: parsed?.schedule ?? null,
      freshness: parsed?.freshness ?? null,
      queryMetadata,
   };
}

// ──────────────────────────────────────────────────────────────────────
// The discovery surface: `explores`, and the `index.malloy` convention
// ──────────────────────────────────────────────────────────────────────

/**
 * Whether a package's query boundary restricts anything: a surface (a
 * non-empty resolved `explores`) AND `queryableSources` not `"all"`.
 */
export function queryBoundaryActive(metadata: {
   explores?: readonly string[];
   queryableSources?: "declared" | "all";
}): boolean {
   if (metadata.queryableSources === "all") return false;
   return !!(metadata.explores && metadata.explores.length > 0);
}

/**
 * Resolve a package's discovery surface from an explicit `explores` in
 * publisher.json or, where the manifest is silent, the `index.malloy`
 * convention. The convention only defaults that one field: nothing downstream
 * knows where a surface came from, so the two cannot behave differently. An
 * explicit `explores: []` still counts as explicit (every model is listed).
 *
 * Only a root `index.malloy` spelled exactly counts; a root file differing
 * only in case gets a warning. Warnings are at most two sentences: what is
 * wrong, then `Fix:` and the one edit.
 *
 * Precedence never throws (conflicting intent is a warning); a MALFORMED
 * `explores` does, and fails the load (see below).
 */
export function resolveExplores(input: {
   /** The raw `explores` value as it appeared in publisher.json. */
   declaredExplores: unknown;
   /**
    * The raw `queryableSources` value, or undefined when absent. Raw because
    * `"all"` and `"declared"` need different deprecation advice.
    */
   declaredQueryableSources: unknown;
   /** Package-relative model paths, as produced by `filterModelPaths`. */
   modelPaths: readonly string[];
   /**
    * Which declared entries are reports (`report.ts`); a report needs no
    * `explores` entry. Absent means none are.
    */
   reportPaths?: ReadonlySet<string>;
}): { explores: string[] | undefined; warnings: string[] } {
   const { declaredExplores, declaredQueryableSources, modelPaths } = input;
   const reportPaths = input.reportPaths ?? new Set<string>();
   const hasIndexModel = modelPaths.includes(INDEX_MODEL_NAME);
   const warnings: string[] = [];

   // Anything but an array of strings fails the load. `explores` decides what
   // is REACHABLE: ignoring a bad value widens the surface, and keeping the
   // parseable entries or coercing invents intent. A refused package shows in
   // `loadErrors`; a silently-uncurated one would not.
   if (
      declaredExplores !== undefined &&
      !(
         Array.isArray(declaredExplores) &&
         declaredExplores.every((entry) => typeof entry === "string")
      )
   ) {
      throw new PackageManifestError(
         `Invalid "explores" in publisher.json: it must be a list of file ` +
            `names, but is ${JSON.stringify(declaredExplores)}. The package ` +
            `was not loaded. Fix: delete "explores" and add an ` +
            `${INDEX_MODEL_NAME}.`,
      );
   }
   const declared = Array.isArray(declaredExplores)
      ? declaredExplores.map((entry) => normalizeModelPath(entry as string))
      : undefined;

   // `"all"` is not warned about: it is the only way to curate listings
   // without refusing queries, so it has no replacement.
   if (
      declaredQueryableSources !== undefined &&
      declaredQueryableSources !== "all"
   ) {
      warnings.push(QUERYABLE_SOURCES_DEPRECATION);
   }

   if (declared !== undefined) {
      // Every use is deprecated; each shape gets the edit that replaces it.
      if (declared.length === 0) {
         warnings.push(
            hasIndexModel
               ? EXPLORES_EMPTY_SUPPRESSES_CONVENTION
               : EXPLORES_EMPTY_IS_UNCURATED,
         );
      } else {
         warnings.push(
            exploresDeprecation(declared, hasIndexModel, reportPaths),
         );
      }
      // In addition to the deprecation: the key is overriding the file.
      if (
         hasIndexModel &&
         declared.length > 0 &&
         !declared.includes(INDEX_MODEL_NAME)
      ) {
         warnings.push(EXPLORES_OMITS_INDEX_MODEL);
      }
      return { explores: declared, warnings };
   }

   if (!hasIndexModel) {
      for (const modelPath of modelPaths) {
         if (
            !modelPath.includes("/") &&
            modelPath.toLowerCase() === INDEX_MODEL_NAME
         ) {
            warnings.push(
               `${modelPath} is ignored: only a root file named exactly ` +
                  `${INDEX_MODEL_NAME} decides what is published. Fix: rename ` +
                  `it to ${INDEX_MODEL_NAME}.`,
            );
         }
      }
      return { explores: undefined, warnings };
   }

   return { explores: [INDEX_MODEL_NAME], warnings };
}

/** `a.malloy`, `a.malloy and b.malloy`, `a.malloy, b.malloy and c.malloy`. */
function listFiles(files: readonly string[]): string {
   return files.length <= 1
      ? (files[0] ?? "")
      : `${files.slice(0, -1).join(", ")} and ${files[files.length - 1]}`;
}

/**
 * The deprecation for a non-empty `explores`, with the edit that replaces it.
 * Entries for index.malloy and reports need no replacement; the rest are what
 * index.malloy has to import.
 */
function exploresDeprecation(
   declared: readonly string[],
   hasIndexModel: boolean,
   reportPaths: ReadonlySet<string>,
): string {
   const lead = `"explores" in publisher.json is deprecated.`;
   const files = declared.filter(
      (entry) => entry !== INDEX_MODEL_NAME && !reportPaths.has(entry),
   );
   if (files.length > 0) {
      return hasIndexModel
         ? `${lead} Fix: import ${listFiles(files)} into ${INDEX_MODEL_NAME}, ` +
              `export the sources you publish from it, then delete "explores".`
         : `${lead} Fix: add an ${INDEX_MODEL_NAME} at the package root that ` +
              `imports ${listFiles(files)} and exports the sources you want to ` +
              `publish, then delete "explores".`;
   }
   if (declared.includes(INDEX_MODEL_NAME)) {
      return (
         `${lead} ${INDEX_MODEL_NAME} already publishes the same thing. ` +
         `Fix: delete "explores".`
      );
   }
   return hasIndexModel
      ? `${lead} Fix: delete "explores", so ${INDEX_MODEL_NAME} decides what is published.`
      : `${lead} Fix: add an ${INDEX_MODEL_NAME} at the package root that ` +
           `exports the sources you want to publish, then delete "explores".`;
}

/** A root index.malloy that the explicit key leaves out, and so ignores. */
const EXPLORES_OMITS_INDEX_MODEL =
   `${INDEX_MODEL_NAME} is ignored because "explores" in publisher.json ` +
   `doesn't list it. Fix: delete "explores" to publish what ` +
   `${INDEX_MODEL_NAME} exports, or rename ${INDEX_MODEL_NAME} (and any import ` +
   `of it) if it isn't meant to decide what is published.`;

/** The old opt-out: an empty array beside an index.malloy. The fix names the
 *  imports because a broken import fails the whole package's compile. */
const EXPLORES_EMPTY_SUPPRESSES_CONVENTION =
   `"explores" in publisher.json is deprecated. Here it stops ` +
   `${INDEX_MODEL_NAME} from limiting what this package publishes. Fix: to ` +
   `publish everything, rename ${INDEX_MODEL_NAME}, point any import of it at ` +
   `the new name, then delete "explores".`;

/** An empty array with no index.malloy: the package is uncurated anyway. */
const EXPLORES_EMPTY_IS_UNCURATED = `"explores": [] in publisher.json does nothing. Fix: delete it.`;

/** `"declared"` is the default, so the key changes nothing. */
const QUERYABLE_SOURCES_DEPRECATION = `"queryableSources" in publisher.json does nothing. Fix: delete it.`;
