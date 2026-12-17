// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `retrieval` block of a package's publisher.json: how THIS package is
 * searched and indexed. The server operator's side (credentials, egress,
 * ceilings) is publisher.config.json; see ../retrieval/config.ts. A package
 * can switch a feature on, never past what the operator allows.
 *
 * Only keys whose code exists are accepted. Any other key is an error naming
 * the valid ones, so a typo (or a key from a later release) does not silently
 * do nothing. The one exception is a key an earlier release read and this one
 * does not (see {@link IGNORED_RETRIEVAL_KEYS}): it loads, is ignored, and
 * {@link ignoredRetrievalWarnings} says so, so a package written for the
 * earlier release keeps serving.
 */

import { createHash } from "crypto";
import * as fs from "fs";
import * as path from "path";
import { PackageManifestError } from "../errors";
import { stepsOutside } from "../path_safety";
import { confinedPackagePath, ImportOutsidePackageError } from "../utils";
import { pathToFileURL } from "url";
import { callerVisibleText } from "../package_relative_text";

/**
 * `auto`: on when the operator has an LLM configured, off otherwise.
 * `true`: always on; a package that says so on a server with no LLM does not
 * load. `false`: off.
 */
export type StageEnabled = "auto" | boolean;

const RETRIEVAL_KEYS = ["sourceSummary", "prompts", "perSource"] as const;
/**
 * The name `retrieval.perSource` had before it was renamed. A package that
 * still uses it loads as if it said `perSource`, with a warning; when it
 * says both, `perSource` wins.
 */
const RENAMED_PER_SOURCE_KEY = "fcj";

/** The `perSource` block of a `retrieval` object, under its new name or its old one. */
function perSourceBlock(obj: Record<string, unknown>): unknown {
   const block = obj.perSource;
   return block === undefined || block === null
      ? obj[RENAMED_PER_SOURCE_KEY]
      : block;
}
const PROMPT_KEYS = ["sourceSummary", "judge"] as const;
export type PromptKey = (typeof PROMPT_KEYS)[number];
const SOURCE_SUMMARY_KEYS = ["enabled"] as const;

/**
 * Keys of `retrieval` that an earlier release read and this one does not: the
 * search it configured is gone, so there is one engine (`retrieval.perSource`). Each
 * still loads, whatever its value, and is reported by
 * {@link ignoredRetrievalWarnings}. The value is the sentence that says what
 * took its place.
 */
const IGNORED_RETRIEVAL_KEYS: Readonly<Record<string, string>> = {
   representation:
      "the search index no longer keeps a per-entity text representation.",
   keyphrases:
      "retrieval.perSource.keyphrases now switches the index's keyphrases.",
   refine:
      "the engine's judge step replaces it (retrieval.perSource.judge turns that step off).",
   rerank:
      "the engine's judge step replaces it (retrieval.perSource.judge turns that step off).",
   sourceMatch:
      "the engine's judge step replaces it (retrieval.perSource.judge turns that step off).",
};

/** Keys of `retrieval.prompts` that an earlier release read and this one does not. */
const IGNORED_PROMPT_KEYS: Readonly<Record<string, string>> = {
   keyphrase: "the keyphrase prompt is fixed and no longer configurable.",
   docParts:
      "the search index no longer splits docs: a field's whole doc is searched.",
   questions: "the search index no longer writes questions.",
   refine:
      "the refine step is gone; retrieval.prompts.judge replaces the judge's instructions.",
   rerank:
      "the rerank step is gone; retrieval.prompts.judge replaces the judge's instructions.",
   sourceMatch:
      "the source match step is gone; retrieval.prompts.judge replaces the judge's instructions.",
};

/** A prompt a package overrides: the text, read at package load. */
export interface PackagePrompt {
   /** The path as written in publisher.json, for messages. */
   path: string;
   text: string;
   /** sha256 of the text; part of the key that invalidates stored output. */
   hash: string;
}

export interface SourceSummaryConfig {
   enabled: StageEnabled;
}

/**
 * A package's search settings, from `retrieval.perSource`. Every key is optional
 * and has a default; see DEFAULT_PER_SOURCE_SETTINGS. Each is something a package
 * author has a reason to set: what the index build may send to the LLM or
 * the embedding provider, how many values it reads, and whether the final
 * ranking step runs.
 */
export interface PerSourceSettings {
   /**
    * Index-time keyphrases written by the LLM for a field whose doc is long
    * or missing (retrieval/index/keyphrases.ts). `false` keeps the package's
    * docs, code and field names off the chat provider at index time: each
    * such field is searched by its doc, or its name in words.
    */
   keyphrases: StageEnabled;
   /** The value index of `#(index)` dimensions. */
   values: boolean;
   /** Most distinct values indexed per dimension, the most frequent kept. */
   valueCap: number;
   /**
    * On by default. With `values` on, the stored values are also embedded at
    * index time (`value_embeddings`), and search ranks dimensions by the
    * meaning of a value target's text as a fourth list, beside the spelling
    * match. A gated source's values are embedded only when it is keyed by
    * the givens `retrieval.dimensionValues.givens` lists
    * (CatalogSource.partitionKey). Off: spelling only, and no stored value
    * is sent to the embedding provider.
    */
   valueEmbeddings: boolean;
   /** The final ranking step's model calls (box 5). Off: search's order. */
   judge: StageEnabled;
}

/**
 * Keys of `retrieval.perSource` that an earlier release read and this one does
 * not: the connect modes, their tuning and the experiments around them are
 * gone, so there is one engine (docs/retrieval.md). Each still loads,
 * whatever its value, and is reported by {@link ignoredRetrievalWarnings}.
 */
const IGNORED_PER_SOURCE_KEYS: readonly string[] = [
   "perTarget",
   "hopDiscount",
   "coverFraction",
   "measureWeight",
   "maxClusters",
   "clusterTopK",
   "reachDepth",
   "keyword",
   "contenderShare",
   "collapseCopies",
   "connect",
   "listTopK",
   "questionsPrompt",
   "questionsPerNode",
   "alsoLikely",
   "alsoLikelyTwins",
   "joinedCopies",
   "listRoutes",
   "dropRoutesAt",
   "unservedCopies",
   "splitBundles",
   "splitItemPicks",
   "dateRange",
   "listUnion",
   "readingsRule",
   "twinRule",
   "judgeLlm",
];

/**
 * Keys of `retrieval.perSource` that switched an index-time step this release
 * removed. Each still loads and is reported, with the sentence that says
 * what happened to its step; both set to false read as `keyphrases: false`.
 */
const RETIRED_INDEX_STEP_KEYS: Readonly<Record<string, string>> = {
   questions:
      "the search index no longer writes questions. retrieval.perSource.keyphrases: false keeps a package's content off the chat provider at index time.",
   docParts:
      "the search index no longer splits docs. retrieval.perSource.keyphrases: false keeps a package's content off the chat provider at index time.",
};

export const DEFAULT_PER_SOURCE_SETTINGS: PerSourceSettings = {
   keyphrases: "auto",
   values: true,
   valueCap: 5_000,
   valueEmbeddings: true,
   judge: "auto",
};

export interface PackageRetrievalSettings {
   /** The engine's knobs; absent means DEFAULT_PER_SOURCE_SETTINGS. */
   perSource?: PerSourceSettings;
   /**
    * Absent means the default: `{ enabled: "auto" }`. An index-time stage: the
    * search index build writes each source's summary, so it runs only on a
    * server that has an LLM.
    */
   sourceSummary?: SourceSummaryConfig;
   prompts: { [K in PromptKey]?: PackagePrompt };
}

export const DEFAULT_PACKAGE_RETRIEVAL: PackageRetrievalSettings = {
   prompts: {},
};

/** The source-summary settings in force: the package's, or the defaults. */
export function sourceSummaryConfigOf(
   retrieval: PackageRetrievalSettings,
): SourceSummaryConfig {
   return retrieval.sourceSummary ?? { enabled: "auto" };
}

/** The perSource knobs in force: the package's, or the defaults. */
export function perSourceSettingsOf(
   retrieval: PackageRetrievalSettings | undefined,
): PerSourceSettings {
   return retrieval?.perSource ?? DEFAULT_PER_SOURCE_SETTINGS;
}

function fail(message: string): never {
   throw new PackageManifestError(message);
}

function describe(value: unknown): string {
   return JSON.stringify(value) ?? "nothing";
}

/**
 * `rel` as a path inside `packageRoot`, or a PackageManifestError. Rejects an
 * absolute path, a NUL byte, and anything that resolves outside the package
 * directory, including through a symlink: the check runs on the real paths
 * once the file exists.
 */
export function resolvePromptPath(
   packageRoot: string,
   rel: string,
   promptKey: PromptKey = "judge",
): string {
   const key = `retrieval.prompts.${promptKey}`;
   const fix = `Fix: use a path inside the package, e.g. "prompts/${promptKey}.md".`;
   if (
      rel.includes("\0") ||
      path.isAbsolute(rel) ||
      /^[A-Za-z]:[\\/]/.test(rel) ||
      rel.startsWith("\\")
   ) {
      fail(
         `Invalid publisher.json ${key}: ${describe(rel)} is an absolute path. ${fix}`,
      );
   }
   const root = path.resolve(packageRoot);
   const resolved = path.resolve(root, rel);
   const within = path.relative(root, resolved);
   if (within === "" || stepsOutside(within)) {
      fail(
         `Invalid publisher.json ${key}: ${describe(rel)} resolves outside the package directory. ${fix}`,
      );
   }
   return resolved;
}

function objectBlock(
   raw: unknown,
   key: string,
   valid: readonly string[],
   fix: string,
): Record<string, unknown> {
   if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
      fail(
         `Invalid publisher.json ${key}: expected an object, got ${describe(raw)}. Fix: ${fix}`,
      );
   }
   const obj = raw as Record<string, unknown>;
   const unknown = Object.keys(obj).filter((k) => !valid.includes(k));
   if (unknown.length > 0) {
      fail(
         `Invalid publisher.json ${key}: unknown key ${unknown.map((k) => `'${k}'`).join(", ")}. ` +
            `Valid keys: ${valid.join(", ")}.`,
      );
   }
   return obj;
}

function parseEnabled(value: unknown, key: string): StageEnabled {
   if (value === undefined || value === null) return "auto";
   if (value === "auto" || value === true || value === false) return value;
   return fail(
      `Invalid publisher.json ${key}: expected "auto", true or false, got ${describe(value)}. ` +
         `Fix: "enabled": "auto" (on when the server has an LLM), true (require one) or false.`,
   );
}

function parseSourceSummary(raw: unknown): SourceSummaryConfig {
   const obj = objectBlock(
      raw,
      "retrieval.sourceSummary",
      SOURCE_SUMMARY_KEYS,
      `"sourceSummary": { "enabled": "auto" }`,
   );
   return {
      enabled: parseEnabled(obj.enabled, "retrieval.sourceSummary.enabled"),
   };
}

const PER_SOURCE_KEYS = Object.keys(DEFAULT_PER_SOURCE_SETTINGS);

/** A number setting of `retrieval.perSource`, with a message that says what fits. */
function perSourceNumber(
   obj: Record<string, unknown>,
   key: keyof PerSourceSettings,
   check: { min: number; max: number; integer: boolean },
): number {
   const value = obj[key] ?? DEFAULT_PER_SOURCE_SETTINGS[key];
   const ok =
      typeof value === "number" &&
      Number.isFinite(value) &&
      value >= check.min &&
      value <= check.max &&
      (!check.integer || Number.isSafeInteger(value));
   if (!ok) {
      fail(
         `Invalid publisher.json retrieval.perSource.${key}: expected ${check.integer ? "an integer" : "a number"} from ${check.min} to ${check.max}, got ${describe(obj[key])}. ` +
            `Fix: "${key}": ${JSON.stringify(DEFAULT_PER_SOURCE_SETTINGS[key])}`,
      );
   }
   return value as number;
}

function perSourceBoolean(
   obj: Record<string, unknown>,
   key: keyof PerSourceSettings,
): boolean {
   const value = obj[key] ?? DEFAULT_PER_SOURCE_SETTINGS[key];
   if (typeof value !== "boolean") {
      fail(
         `Invalid publisher.json retrieval.perSource.${key}: expected true or false, got ${describe(obj[key])}. ` +
            `Fix: "${key}": ${JSON.stringify(DEFAULT_PER_SOURCE_SETTINGS[key])}`,
      );
   }
   return value as boolean;
}

function parsePerSource(raw: unknown): PerSourceSettings {
   const obj = objectBlock(
      raw,
      "retrieval.perSource",
      [
         ...PER_SOURCE_KEYS,
         ...IGNORED_PER_SOURCE_KEYS,
         ...Object.keys(RETIRED_INDEX_STEP_KEYS),
      ],
      `"perSource": { "values": true }`,
   );
   const int = (key: keyof PerSourceSettings, min: number, max: number) =>
      perSourceNumber(obj, key, { min, max, integer: true });
   // A package written for the release before switched its index-time LLM
   // steps off with both of these; it keeps its content off the chat
   // provider now, as keyphrases: false.
   const optedOut =
      obj.keyphrases === undefined &&
      obj.questions === false &&
      obj.docParts === false;
   return {
      // Unset means the default, which for these three is "auto".
      keyphrases: optedOut
         ? false
         : parseEnabled(obj.keyphrases, "retrieval.perSource.keyphrases"),
      values: perSourceBoolean(obj, "values"),
      valueCap: int("valueCap", 1, 1_000_000),
      valueEmbeddings: perSourceBoolean(obj, "valueEmbeddings"),
      judge: parseEnabled(obj.judge, "retrieval.perSource.judge"),
   };
}

/**
 * Validate the block's shape and return what it says, with the prompt path
 * still unread. Throws a PackageManifestError (424: the package is not served
 * until the author fixes the file) naming the key and a fix. A key an earlier
 * release read ({@link IGNORED_RETRIEVAL_KEYS}) is not validated and never
 * throws.
 */
export function parsePackageRetrieval(raw: unknown): {
   perSource?: PerSourceSettings;
   sourceSummary?: SourceSummaryConfig;
   promptPaths: { [K in PromptKey]?: string };
} {
   if (raw === undefined || raw === null) {
      return { promptPaths: {} };
   }
   if (typeof raw !== "object" || Array.isArray(raw)) {
      fail(
         `Invalid publisher.json retrieval: expected an object, got ${describe(raw)}. ` +
            `Fix: "retrieval": { "perSource": { "values": true } }`,
      );
   }
   const obj = raw as Record<string, unknown>;
   const unknown = Object.keys(obj).filter(
      (k) =>
         !(RETRIEVAL_KEYS as readonly string[]).includes(k) &&
         k !== RENAMED_PER_SOURCE_KEY &&
         !(k in IGNORED_RETRIEVAL_KEYS),
   );
   if (unknown.length > 0) {
      fail(
         `Invalid publisher.json retrieval: unknown key ${unknown.map((k) => `'${k}'`).join(", ")}. ` +
            `Valid keys: ${RETRIEVAL_KEYS.join(", ")}.`,
      );
   }

   const sourceSummary =
      obj.sourceSummary === undefined || obj.sourceSummary === null
         ? undefined
         : parseSourceSummary(obj.sourceSummary);
   const block = perSourceBlock(obj);
   const perSource =
      block === undefined || block === null ? undefined : parsePerSource(block);

   const promptPaths: { [K in PromptKey]?: string } = {};
   if (obj.prompts !== undefined && obj.prompts !== null) {
      if (typeof obj.prompts !== "object" || Array.isArray(obj.prompts)) {
         fail(
            `Invalid publisher.json retrieval.prompts: expected an object, got ${describe(obj.prompts)}. ` +
               `Fix: "prompts": { "judge": "prompts/judge.md" }`,
         );
      }
      const prompts = obj.prompts as Record<string, unknown>;
      const badPrompt = Object.keys(prompts).filter(
         (k) =>
            !(PROMPT_KEYS as readonly string[]).includes(k) &&
            !(k in IGNORED_PROMPT_KEYS),
      );
      if (badPrompt.length > 0) {
         fail(
            `Invalid publisher.json retrieval.prompts: unknown key ${badPrompt.map((k) => `'${k}'`).join(", ")}. ` +
               `Valid keys: ${PROMPT_KEYS.join(", ")}.`,
         );
      }
      for (const key of PROMPT_KEYS) {
         const value = prompts[key];
         if (value === undefined || value === null) continue;
         if (typeof value !== "string" || value.trim() === "") {
            fail(
               `Invalid publisher.json retrieval.prompts.${key}: expected a file path inside the package, got ${describe(value)}. ` +
                  `Fix: "${key}": "prompts/${key}.md"`,
            );
         }
         promptPaths[key] = value;
      }
   }
   return {
      ...(perSource ? { perSource } : {}),
      ...(sourceSummary ? { sourceSummary } : {}),
      promptPaths,
   };
}

/**
 * One warning for each key of a package's `retrieval` block that an earlier
 * release read and this one ignores, naming the key and saying it no longer
 * does anything. Empty for a block with none. Never throws: the block's shape
 * is checked by {@link parsePackageRetrieval}.
 */
export function ignoredRetrievalWarnings(raw: unknown): string[] {
   if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return [];
   const obj = raw as Record<string, unknown>;
   const warnings: string[] = [];
   for (const [key, why] of Object.entries(IGNORED_RETRIEVAL_KEYS)) {
      if (obj[key] !== undefined && obj[key] !== null) {
         warnings.push(ignoredKeyWarning(`retrieval.${key}`, why));
      }
   }
   const old = obj[RENAMED_PER_SOURCE_KEY];
   if (old !== undefined && old !== null) {
      const both = obj.perSource !== undefined && obj.perSource !== null;
      warnings.push(
         both
            ? `publisher.json retrieval.${RENAMED_PER_SOURCE_KEY} is ignored: retrieval.perSource, its new name, is also set and wins. Fix: remove retrieval.${RENAMED_PER_SOURCE_KEY}.`
            : `publisher.json retrieval.${RENAMED_PER_SOURCE_KEY} is renamed retrieval.perSource; it is read as retrieval.perSource for now. Fix: rename the key to "perSource".`,
      );
   }
   const perSource = perSourceBlock(obj);
   // Named as the package wrote it, so the warning points at its own key.
   const blockName =
      obj.perSource === undefined || obj.perSource === null
         ? RENAMED_PER_SOURCE_KEY
         : "perSource";
   if (
      typeof perSource === "object" &&
      perSource !== null &&
      !Array.isArray(perSource)
   ) {
      for (const key of IGNORED_PER_SOURCE_KEYS) {
         if ((perSource as Record<string, unknown>)[key] !== undefined) {
            warnings.push(
               ignoredKeyWarning(
                  `retrieval.${blockName}.${key}`,
                  "the search engine it tuned is gone; get_context now ranks by source with one judge call per source.",
               ),
            );
         }
      }
      const block = perSource as Record<string, unknown>;
      if (
         block.keyphrases === undefined &&
         block.questions === false &&
         block.docParts === false
      ) {
         // The one use left of the old pair: it switches keyphrases off.
         warnings.push(
            `publisher.json retrieval.${blockName}.questions and retrieval.${blockName}.docParts are both false, which is read as retrieval.${blockName}.keyphrases: false: no field's content goes to the chat provider at index time. Fix: replace them with "keyphrases": false.`,
         );
      } else {
         for (const [key, why] of Object.entries(RETIRED_INDEX_STEP_KEYS)) {
            if (block[key] !== undefined) {
               warnings.push(
                  ignoredKeyWarning(`retrieval.${blockName}.${key}`, why),
               );
            }
         }
      }
   }
   const prompts = obj.prompts;
   if (typeof prompts === "object" && prompts !== null) {
      for (const [key, why] of Object.entries(IGNORED_PROMPT_KEYS)) {
         const value = (prompts as Record<string, unknown>)[key];
         if (value !== undefined && value !== null) {
            warnings.push(ignoredKeyWarning(`retrieval.prompts.${key}`, why));
         }
      }
   }
   return warnings;
}

function ignoredKeyWarning(key: string, why: string): string {
   return `publisher.json ${key} no longer does anything and is ignored: ${why} Fix: remove the key.`;
}

async function readPromptFile(
   packageRoot: string,
   key: PromptKey,
   rel: string,
): Promise<PackagePrompt> {
   const file = resolvePromptPath(packageRoot, rel, key);
   const at = `retrieval.prompts.${key}`;
   let text: string;
   try {
      // Resolved by the package's own walk, which never looks outside it: a
      // symlink in the package can point anywhere, and one that leads out is
      // refused the same whether or not what it names exists.
      let realFile: string;
      try {
         realFile = await confinedPackagePath(packageRoot, pathToFileURL(file));
      } catch (error) {
         if (!(error instanceof ImportOutsidePackageError)) throw error;
         return fail(
            `Invalid publisher.json ${at}: ${describe(rel)} resolves outside the package directory through a link. ` +
               `Fix: copy the file into the package.`,
         );
      }
      text = await fs.promises.readFile(realFile, "utf8");
   } catch (error) {
      if (error instanceof PackageManifestError) throw error;
      return fail(
         `Invalid publisher.json ${at}: cannot read ${describe(rel)} (${callerVisibleText((error as Error).message, packageRoot)}). ` +
            `Fix: create the file inside the package or remove the key.`,
      );
   }
   if (text.trim() === "") {
      fail(
         `Invalid publisher.json ${at}: ${describe(rel)} is empty. ` +
            `Fix: write the prompt, or remove the key to use the built-in one.`,
      );
   }
   return {
      path: rel,
      text,
      hash: createHash("sha256").update(text).digest("hex"),
   };
}

/**
 * Parse the block and read the prompt files it names. Called when the package
 * loads, so an edit takes effect on reload and a bad path stops the load with
 * a message naming the file.
 */
export async function readPackageRetrieval(
   packageRoot: string,
   raw: unknown,
): Promise<PackageRetrievalSettings> {
   const parsed = parsePackageRetrieval(raw);
   const prompts: PackageRetrievalSettings["prompts"] = {};
   for (const key of PROMPT_KEYS) {
      const rel = parsed.promptPaths[key];
      if (rel !== undefined) {
         prompts[key] = await readPromptFile(packageRoot, key, rel);
      }
   }
   return {
      ...(parsed.perSource ? { perSource: parsed.perSource } : {}),
      ...(parsed.sourceSummary ? { sourceSummary: parsed.sourceSummary } : {}),
      prompts,
   };
}

/**
 * A package that sets the summary stage to `true` needs the operator's LLM.
 * With none configured the package does not load, with a message that names
 * both fixes, rather than serving answers that quietly skip the stage it
 * asked for. `auto` and `false` never fail here.
 */
export function assertRequiredStagesAvailable(
   retrieval: PackageRetrievalSettings,
   llmConfigured: boolean,
): void {
   if (llmConfigured) return;
   if (retrieval.sourceSummary?.enabled === true) {
      fail(
         `Invalid publisher.json retrieval.sourceSummary.enabled: true needs an LLM, and this server has none configured. ` +
            `Fix: set retrieval.llm in publisher.config.json and PUBLISHER_RETRIEVAL_LLM_API_KEY in the server's environment, ` +
            `or set "enabled": "auto" (on only when an LLM is configured) or false.`,
      );
   }
   if (retrieval.perSource?.keyphrases === true) {
      fail(
         `Invalid publisher.json retrieval.perSource.keyphrases: true needs an LLM, and this server has none configured. ` +
            `Fix: set retrieval.llm in publisher.config.json and PUBLISHER_RETRIEVAL_LLM_API_KEY in the server's environment, ` +
            `or set "keyphrases": "auto" (on only when an LLM is configured) or false.`,
      );
   }
}
