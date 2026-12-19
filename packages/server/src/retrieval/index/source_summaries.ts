// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Index-time source summaries: for each source, a dense paragraph that names
 * its fields and a one-line label, written once by the LLM and stored.
 * get_context shows the one-liner on a source's card, the full summary when the
 * request pins the source (or a source search matched only it), and the source
 * match stage shows the summary to the model that picks sources.
 *
 * What is sent for one source: its name, doc text (see docOnlyText), and its
 * fields grouped by kind as `name (type): doc`, with joined sources nested.
 * Never code, never an access predicate: doc text is doc-only and scrubbed
 * again here.
 *
 * Inputs are a pure function of the entity list, so the readiness fingerprint
 * includes them (see sourceSummaryInputsDigest). A source is identified by file
 * and name. A stored summary is reused only while its input hash (message,
 * prompt, model) matches; after a sync, a row that no longer matches is deleted
 * rather than served, and between a reload and the next sync a request serves
 * only matching rows (see loadSourceSummaries).
 *
 * The message is bounded (SOURCE_SUMMARY_MAX_PROMPT_CHARS) by showing fewer
 * joined sources, then fewer fields, because a message past the model's context
 * window gets a 400 no retry can fix.
 */

import { logger } from "../../logger";
import {
   DEFAULT_SOURCE_SUMMARY_INSTRUCTIONS,
   ONE_LINE_SUMMARY_MAX_CHARS,
   renderSourceSummaryUserPrompt,
   sourceSummaryPromptHash,
   undocumentedOneLine,
} from "../llm/prompts/source_summary";
import type { ChatModelSlot } from "../llm/chat_model_slot";
import type { Package } from "../../service/package/package";
import {
   DEFAULT_PACKAGE_RETRIEVAL,
   sourceSummaryConfigOf,
} from "../../service/package/package_retrieval_settings";
import type { ChatModel } from "../llm/types";
import { publicMessage } from "../../http_retry";
import type {
   DuckDBConnection,
   TransactionQueries,
} from "../../storage/duckdb/DuckDBConnection";
import { KEY_SEPARATOR, type EmbeddableEntity } from "./embedding_index";
import {
   SyncBudgetReached,
   SyncRequestBudget,
   runPooled,
} from "../llm/llm_calls";
import { scrubForEgress } from "../shared";
import { sha256Hex, sha256Stream } from "../../service/address/digest";

/** Most fields rendered for one source (and for each joined source). */
export const SOURCE_SUMMARY_MAX_FIELDS = 200;
/** Most joined sources rendered under one source. */
export const SOURCE_SUMMARY_MAX_JOINED_SOURCES = 20;
/** Deepest join chain rendered under one source. */
export const SOURCE_SUMMARY_JOIN_DEPTH = 3;
/** One field's (or the source's own) doc text is cut to this many characters. */
export const SOURCE_SUMMARY_MAX_FIELD_DOC_CHARS = 500;
/** The longest message for one source (about 15,000 tokens; fits hosted models). */
export const SOURCE_SUMMARY_MAX_PROMPT_CHARS = 60_000;
/**
 * The cap for Ollama, whose default 2–4K-token context silently truncates a
 * longer prompt; about 1,500 tokens, leaving room for instructions and reply.
 */
export const SOURCE_SUMMARY_SMALL_CONTEXT_PROMPT_CHARS = 6_000;
/** A summary longer than this is refused; the prompt asks for far less. */
export const SOURCE_SUMMARY_MAX_CHARS = 4000;
/** Reply budget: 500 tokens of prose, the one-liner and the JSON around them. */
const SOURCE_SUMMARY_MAX_TOKENS = 1000;

/** The source summary step failed. The sync reports it with the stage name `source_summary`. */
export class SourceSummaryStageError extends Error {
   readonly stage = "source_summary" as const;
   constructor(
      message: string,
      cause?: unknown,
      /** The same failure worded for a caller: no endpoint. See publicMessage. */
      readonly publicMessage?: string,
   ) {
      super(message, { cause });
      this.name = "SourceSummaryStageError";
   }
}

/** What the step needs to run, resolved once per sync. */
export interface SourceSummarySettings {
   chat: ChatModel;
   /** Stored with each summary: `provider/model`. */
   modelId: string;
   /** The instructions in force: the package's prompt file or the built-in one. */
   instructions: string;
   /** See sourceSummaryPromptHash. */
   promptHash: string;
   concurrency: number;
   maxCallsPerSync: number;
   /**
    * The longest message sent for one source; default
    * SOURCE_SUMMARY_MAX_PROMPT_CHARS. Part of the input hash, because it
    * decides how much of the field list the model sees.
    */
   maxPromptChars?: number;
}

/**
 * The summary settings for a package instance, or undefined when summaries
 * will not be generated: the package turns them off, or the operator has no
 * LLM configured (which is how `auto` quietly acts as off). A stand-in
 * without the accessor gets the defaults.
 *
 * It combines the package's own `retrieval.sourceSummary` (publisher.json,
 * a SourceSummaryConfig) with what the operator allows
 * (publisher.config.json). Resolved once per call from the loaded package,
 * never derived in a loop. `chatSlot` is the registry's chat model slot: the LLM
 * settings in force and the model built from them.
 */
export function resolveSourceSummarySettings(
   pkg: Package | undefined,
   chatSlot: ChatModelSlot,
): SourceSummarySettings | undefined {
   const retrieval =
      (pkg as Partial<Package> | undefined)?.getRetrievalSettings?.() ??
      DEFAULT_PACKAGE_RETRIEVAL;
   if (sourceSummaryConfigOf(retrieval).enabled === false) return undefined;
   const llm = chatSlot.settings();
   if (!llm) return undefined;
   let chat;
   try {
      chat = chatSlot.model();
   } catch (error) {
      logger.warn(
         "[get_context] The LLM is configured but its client could not be built; source summaries are off",
         { error: error instanceof Error ? error.message : String(error) },
      );
      return undefined;
   }
   if (!chat) return undefined;
   const instructions =
      retrieval.prompts.sourceSummary?.text ??
      DEFAULT_SOURCE_SUMMARY_INSTRUCTIONS;
   return {
      chat,
      modelId: `${llm.provider}/${llm.model}`,
      instructions,
      promptHash: sourceSummaryPromptHash(instructions),
      concurrency: llm.concurrency,
      maxCallsPerSync: llm.maxCallsPerSync,
      // A local model runs at a small default context window and cuts a longer
      // prompt without saying so; see SOURCE_SUMMARY_SMALL_CONTEXT_PROMPT_CHARS.
      ...(llm.provider === "ollama"
         ? { maxPromptChars: SOURCE_SUMMARY_SMALL_CONTEXT_PROMPT_CHARS }
         : {}),
   };
}

// ---------------------------------------------------------------------------
// Rendering a source's fields
// ---------------------------------------------------------------------------

/** The entity fields rendering reads; a subset of EmbeddableEntity. */
type SummaryEntity = Pick<
   EmbeddableEntity,
   | "kind"
   | "name"
   | "source"
   | "modelPath"
   | "embedDoc"
   | "dataType"
   | "relationship"
   | "joinTarget"
   | "joinTargetModelPath"
   | "joinPath"
   | "recordPath"
>;

/**
 * The key a source's summary is stored under: its file and its name. Same form
 * as sourceContextKey in package_entities, so a card finds its own summary.
 */
export function summaryKey(modelPath: string, source: string): string {
   return [modelPath, source].join(KEY_SEPARATOR);
}

const FIELD_KINDS = ["dimension", "measure", "view", "join"] as const;
const GROUPS = [
   { kind: "dimension", title: "Dimensions" },
   { kind: "measure", title: "Measures" },
   { kind: "view", title: "Views" },
   { kind: "join", title: "Joins" },
] as const;

const isFieldKind = (kind: string): boolean =>
   (FIELD_KINDS as readonly string[]).includes(kind);

/**
 * Text on one line, cut to `max` characters with "..." when it was longer.
 * Not package_entities' truncateDoc: this text is part of the summary
 * message, and so of its input hash, so a different cut would regenerate
 * every stored summary.
 */
function clipDoc(text: string, max: number): string {
   return text.length > max ? `${text.slice(0, max)}...` : text;
}

/** Finds the source a join leads to, or undefined when it is not one the package indexes. */
type ResolveJoin = (join: SummaryEntity) => SourceFields | undefined;

/**
 * `name (type): description`, leaving out the parts a field does not have. A
 * join names its target only when `resolve` finds it: an unindexed target is
 * hidden or denied, and its name must not reach the model through the join.
 */
function fieldLine(e: SummaryEntity, resolve: ResolveJoin): string {
   const doc = clipDoc(
      scrubForEgress(e.embedDoc ?? ""),
      SOURCE_SUMMARY_MAX_FIELD_DOC_CHARS,
   );
   let type = e.dataType ?? "";
   if (e.kind === "join") {
      type = [
         e.relationship,
         e.joinTarget && resolve(e) ? `source ${e.joinTarget}` : "",
      ]
         .filter(Boolean)
         .join(", ");
   }
   return `- ${e.name}${type ? ` (${type})` : ""}${doc ? `: ${doc}` : ""}`;
}

/**
 * The lines of one source's field groups, at most `SOURCE_SUMMARY_MAX_FIELDS`
 * of them. When there are more, the cap is spread over the groups (one field
 * from each in turn) so no group is cut away entirely, and a final line says
 * how many are shown.
 */
function renderGroups(
   fields: readonly SummaryEntity[],
   includeJoins: boolean,
   indent: string,
   resolve: ResolveJoin,
   maxFields: number,
): string[] {
   const groups = GROUPS.filter((g) => includeJoins || g.kind !== "join").map(
      (g) => ({
         title: g.title,
         // A record's members after the group's other fields, so a wide
         // record cannot use up the cap before them.
         lines: fields
            .filter((f) => f.kind === g.kind)
            .sort((a, b) => Number(!!a.recordPath) - Number(!!b.recordPath))
            .map((f) => fieldLine(f, resolve)),
      }),
   );
   const total = groups.reduce((n, g) => n + g.lines.length, 0);
   const keep = groups.map((g) => (total > maxFields ? 0 : g.lines.length));
   if (total > maxFields) {
      let left = maxFields;
      for (let round = 0; left > 0; round++) {
         let took = false;
         groups.forEach((g, i) => {
            if (left > 0 && round < g.lines.length) {
               keep[i] += 1;
               left -= 1;
               took = true;
            }
         });
         if (!took) break;
      }
   }
   const out: string[] = [];
   groups.forEach((g, i) => {
      if (g.lines.length === 0) return;
      out.push(`${indent}${g.title}:`);
      for (const line of g.lines.slice(0, keep[i])) out.push(indent + line);
   });
   if (total > maxFields) {
      out.push(
         `${indent}(Showing ${maxFields} of ${total} fields. The rest are not shown.)`,
      );
   }
   return out;
}

/** One source's entities and where its joins lead, indexed once per package. */
interface SourceFields {
   modelPath: string;
   source: string;
   fields: SummaryEntity[];
}

function indexSources(entities: readonly SummaryEntity[]): {
   byKey: Map<string, SourceFields>;
   resolve: ResolveJoin;
} {
   const byKey = new Map<string, SourceFields>();
   const byName = new Map<string, SourceFields[]>();
   for (const e of entities) {
      if (e.kind !== "source") continue;
      const entry: SourceFields = {
         modelPath: e.modelPath,
         source: e.name,
         fields: [],
      };
      byKey.set(summaryKey(e.modelPath, e.name), entry);
      byName.set(e.name, [...(byName.get(e.name) ?? []), entry]);
   }
   for (const e of entities) {
      // A joined copy (`buyer.name`) is not a field of the source: the join
      // that leads to it is listed, and the joined source is nested under it.
      if (!isFieldKind(e.kind) || e.source === undefined || e.joinPath) {
         continue;
      }
      byKey.get(summaryKey(e.modelPath, e.source))?.fields.push(e);
   }
   // A join names its target's file when the compiled model said so. With no
   // file recorded it resolves only when one source has that name: guessing
   // among several would nest another file's fields.
   const resolve: ResolveJoin = (join) => {
      if (!join.joinTarget) return undefined;
      if (join.joinTargetModelPath !== undefined) {
         return byKey.get(
            summaryKey(join.joinTargetModelPath, join.joinTarget),
         );
      }
      const named = byName.get(join.joinTarget) ?? [];
      return named.length === 1 ? named[0] : undefined;
   };
   return { byKey, resolve };
}

/** How much of a source's fields and joins one rendering shows. */
interface RenderLimits {
   maxFields: number;
   maxJoinedSources: number;
}

/**
 * The field list for one source: its own groups, then each joined source it
 * reaches (breadth first, up to SOURCE_SUMMARY_JOIN_DEPTH deep and
 * `maxJoinedSources` in all) with that source's own fields, nested under a
 * header that names the join path. A join whose target is not in the package,
 * or one that would loop back to a source already on its path, is listed under
 * Joins and not expanded.
 */
function renderSourceFields(
   root: SourceFields,
   resolve: ResolveJoin,
   limits: RenderLimits,
): string {
   const lines = renderGroups(root.fields, true, "", resolve, limits.maxFields);
   const queue: Array<{
      from: SourceFields;
      path: string[];
      chain: string[];
   }> = [
      {
         from: root,
         path: [],
         chain: [summaryKey(root.modelPath, root.source)],
      },
   ];
   let shown = 0;
   let skipped = 0;
   while (queue.length > 0) {
      const { from, path, chain } = queue.shift() as (typeof queue)[number];
      for (const join of from.fields.filter((f) => f.kind === "join")) {
         const target = resolve(join);
         const targetKey = target
            ? summaryKey(target.modelPath, target.source)
            : undefined;
         if (!target || !targetKey || chain.includes(targetKey)) continue;
         const nextPath = [...path, join.name];
         if (shown >= limits.maxJoinedSources) {
            skipped += 1;
            continue;
         }
         shown += 1;
         lines.push(
            "",
            `Joined source ${target.source} as ${nextPath.join(".")}${join.relationship ? ` (${join.relationship})` : ""}:`,
            ...renderGroups(
               target.fields,
               false,
               "  ",
               resolve,
               limits.maxFields,
            ),
         );
         if (nextPath.length < SOURCE_SUMMARY_JOIN_DEPTH) {
            queue.push({
               from: target,
               path: nextPath,
               chain: [...chain, targetKey],
            });
         }
      }
   }
   if (skipped > 0) {
      lines.push(
         "",
         `(${skipped} more joined ${skipped === 1 ? "source is" : "sources are"} not shown.)`,
      );
   }
   return lines.join("\n");
}

/** What one source's summary is made from. */
interface SourceSummaryInput {
   source: string;
   modelPath: string;
   /** True when the source has doc text. */
   hasDoc: boolean;
   /** The exact user message the model is sent. */
   prompt: string;
}

/**
 * The sources that get a summary, with the message each is sent. A source with
 * no fields of its own is skipped.
 */
export function buildSourceSummaryInputs(
   entities: readonly SummaryEntity[],
   maxPromptChars: number = SOURCE_SUMMARY_MAX_PROMPT_CHARS,
): SourceSummaryInput[] {
   const { byKey, resolve } = indexSources(entities);
   const out: SourceSummaryInput[] = [];
   const seen = new Set<string>();
   for (const e of entities) {
      const key = summaryKey(e.modelPath, e.name);
      if (e.kind !== "source" || seen.has(key)) continue;
      seen.add(key);
      const own = byKey.get(key);
      if (!own || own.fields.length === 0) continue;
      const doc = scrubForEgress(e.embedDoc ?? "");
      out.push({
         source: e.name,
         modelPath: e.modelPath,
         hasDoc: doc !== "",
         prompt: boundedPrompt(e.name, doc, own, resolve, maxPromptChars),
      });
   }
   return out;
}

/**
 * The message for one source, at most `maxPromptChars` long: halve the joined
 * sources down to none, then the fields (never under 5), until it fits. The
 * "not shown" lines stay in so the model does not take a part for the whole.
 */
function boundedPrompt(
   name: string,
   doc: string,
   own: SourceFields,
   resolve: ResolveJoin,
   maxPromptChars: number,
): string {
   const limits: RenderLimits = {
      maxFields: SOURCE_SUMMARY_MAX_FIELDS,
      maxJoinedSources: SOURCE_SUMMARY_MAX_JOINED_SOURCES,
   };
   const docText = clipDoc(doc, SOURCE_SUMMARY_MAX_FIELD_DOC_CHARS);
   for (;;) {
      const prompt = renderSourceSummaryUserPrompt({
         source: name,
         doc: docText,
         fields: renderSourceFields(own, resolve, limits),
      });
      if (prompt.length <= maxPromptChars) return prompt;
      if (limits.maxJoinedSources > 0) {
         limits.maxJoinedSources = Math.floor(limits.maxJoinedSources / 2);
      } else if (limits.maxFields > 5) {
         limits.maxFields = Math.max(5, Math.floor(limits.maxFields / 2));
      } else {
         // Only reachable under a small-context cap. Cut hard rather than loop.
         return prompt.slice(0, maxPromptChars);
      }
   }
}

/** Hash of everything that decides a stored summary: the message, the prompt and the model. */
export function sourceSummaryInputHash(
   input: SourceSummaryInput,
   settings: Pick<SourceSummarySettings, "promptHash" | "modelId">,
): string {
   // Its own NUL framing, kept: a stored summary's cache key.
   return sha256Stream()
      .update(settings.promptHash)
      .update("\u0000")
      .update(settings.modelId)
      .update("\u0000")
      .update(input.prompt)
      .hex();
}

/**
 * Extra inputs the readiness fingerprint must see. The fingerprint is built
 * from row texts, which carry names and docs but not field types, join targets
 * or the prompt; with summaries on, those also decide a stored summary, so
 * they are folded in. Empty string when summaries are off.
 */
export function sourceSummaryInputsDigest(
   entities: readonly SummaryEntity[],
   settings:
      | Pick<SourceSummarySettings, "promptHash" | "modelId" | "maxPromptChars">
      | undefined,
): string {
   if (!settings) return "";
   const rows = buildSourceSummaryInputs(entities, settings.maxPromptChars).map(
      (i) =>
         `${i.modelPath}\u0000${i.source}\u0000${sourceSummaryInputHash(i, settings)}`,
   );
   rows.sort();
   // Its own line framing, kept: part of the stored readiness fingerprint.
   return sha256Hex(rows.join("\n"));
}

/** Current input hashes per frozen entity list, by prompt-and-model variant (RetrievalRegistry.summaryHashes). */
export type SummaryHashesCache = WeakMap<
   readonly SummaryEntity[],
   Map<string, Map<string, string>>
>;

/**
 * The input hash a stored summary must carry to be current, by summaryKey.
 * Read per request, so for a frozen entity list (the package index's) it is
 * cached per prompt and model in `hashesCache`.
 */
export function currentSummaryHashes(
   entities: readonly SummaryEntity[],
   settings: Pick<
      SourceSummarySettings,
      "promptHash" | "modelId" | "maxPromptChars"
   >,
   hashesCache: SummaryHashesCache,
): ReadonlyMap<string, string> {
   const frozen = Object.isFrozen(entities);
   const variant = `${settings.promptHash}\u0000${settings.modelId}\u0000${settings.maxPromptChars ?? ""}`;
   const cached = frozen ? hashesCache.get(entities)?.get(variant) : undefined;
   if (cached) return cached;
   const hashes = new Map(
      buildSourceSummaryInputs(entities, settings.maxPromptChars).map((i) => [
         summaryKey(i.modelPath, i.source),
         sourceSummaryInputHash(i, settings),
      ]),
   );
   if (frozen) {
      const byVariant = hashesCache.get(entities) ?? new Map();
      byVariant.set(variant, hashes);
      hashesCache.set(entities, byVariant);
   }
   return hashes;
}

/** How many sources get a summary: the progress denominator. */
export function countSummarizableSources(
   entities: readonly SummaryEntity[],
): number {
   return buildSourceSummaryInputs(entities).length;
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

interface GeneratedSummary {
   summary: string;
   oneLineSummary: string;
}

/**
 * Validate a reply: `{summary, one_line_summary}`, naming every problem in one
 * message for the provider's single re-ask. An undocumented source's one-liner
 * is fixed (undocumentedOneLine) so the model cannot invent a purpose; the
 * validator writes it itself rather than spend a re-ask on a miss.
 */
export function validateSourceSummary(source: string, hasDoc: boolean) {
   return (value: unknown): GeneratedSummary => {
      if (typeof value !== "object" || value === null || Array.isArray(value)) {
         throw new Error(
            'expected a JSON object {"summary": "...", "one_line_summary": "..."}',
         );
      }
      const reply = value as Record<string, unknown>;
      const problems: string[] = [];

      let summary = "";
      if (typeof reply.summary !== "string" || reply.summary.trim() === "") {
         problems.push('"summary" is missing or is not a non-empty string');
      } else {
         summary = reply.summary.replace(/\r\n?/g, "\n").trim();
         if (summary.length > SOURCE_SUMMARY_MAX_CHARS) {
            problems.push(
               `"summary" is ${summary.length} characters; the limit is ${SOURCE_SUMMARY_MAX_CHARS} (aim for 200 to 500 tokens)`,
            );
         }
      }

      let oneLine = "";
      if (!hasDoc) {
         oneLine = undocumentedOneLine(source);
      } else if (
         typeof reply.one_line_summary !== "string" ||
         reply.one_line_summary.trim() === ""
      ) {
         problems.push(
            '"one_line_summary" is missing or is not a non-empty string',
         );
      } else {
         oneLine = reply.one_line_summary.trim();
         if (/[\r\n]/.test(oneLine)) {
            problems.push('"one_line_summary" must be one line');
         } else if (oneLine.length > ONE_LINE_SUMMARY_MAX_CHARS) {
            problems.push(
               `"one_line_summary" is ${oneLine.length} characters; the limit is ${ONE_LINE_SUMMARY_MAX_CHARS}`,
            );
         }
      }

      if (problems.length > 0) throw new Error(problems.join("; "));
      return { summary, oneLineSummary: oneLine };
   };
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

interface StoredSummaryRow {
   model_path: string;
   source_name: string;
   input_hash: string;
   summary: string;
   one_line_summary: string;
}

async function loadRows(
   db: DuckDBConnection,
   environmentName: string,
   packageName: string,
): Promise<StoredSummaryRow[]> {
   return db.all<StoredSummaryRow>(
      `SELECT model_path, source_name, input_hash, summary, one_line_summary
       FROM source_summaries
       WHERE environment_name = ? AND package_name = ?`,
      [environmentName, packageName],
   );
}

async function saveRow(
   db: DuckDBConnection,
   environmentName: string,
   packageName: string,
   input: SourceSummaryInput,
   inputHash: string,
   modelId: string,
   generated: GeneratedSummary,
): Promise<void> {
   await db.run(
      `INSERT INTO source_summaries (
         environment_name, package_name, model_path, source_name, input_hash,
         model, summary, one_line_summary, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT (environment_name, package_name, model_path, source_name)
       DO UPDATE SET
         input_hash = EXCLUDED.input_hash,
         model = EXCLUDED.model,
         summary = EXCLUDED.summary,
         one_line_summary = EXCLUDED.one_line_summary,
         created_at = EXCLUDED.created_at`,
      [
         environmentName,
         packageName,
         input.modelPath,
         input.source,
         inputHash,
         modelId,
         generated.summary,
         generated.oneLineSummary,
         new Date().toISOString(),
      ],
   );
}

async function deleteSources(
   db: DuckDBConnection,
   environmentName: string,
   packageName: string,
   rows: Array<{ modelPath: string; source: string }>,
): Promise<void> {
   for (let i = 0; i < rows.length; i += 100) {
      const chunk = rows.slice(i, i + 100);
      await db.run(
         `DELETE FROM source_summaries
          WHERE environment_name = ? AND package_name = ?
            AND (${chunk.map(() => "(model_path = ? AND source_name = ?)").join(" OR ")})`,
         [
            environmentName,
            packageName,
            ...chunk.flatMap((r) => [r.modelPath, r.source]),
         ],
      );
   }
}

/** Remove a deleted package's summaries. */
export async function deletePackageSourceSummaries(
   db: Pick<TransactionQueries, "run">,
   environmentName: string,
   packageName: string,
): Promise<void> {
   await db.run(
      `DELETE FROM source_summaries
       WHERE environment_name = ? AND package_name = ?`,
      [environmentName, packageName],
   );
}

/** Remove a deleted environment's summaries. */
export async function deleteEnvironmentSourceSummaries(
   db: Pick<TransactionQueries, "run">,
   environmentName: string,
): Promise<void> {
   await db.run(`DELETE FROM source_summaries WHERE environment_name = ?`, [
      environmentName,
   ]);
}

/** A stored summary, as get_context reads it. */
export interface StoredSourceSummary {
   summary: string;
   oneLineSummary: string;
}

/**
 * Every stored summary of a package, by {@link summaryKey}. With `current`
 * (see currentSummaryHashes), only rows whose input hash is current are kept:
 * a reload leaves old rows until the next sync, and a request that skips the
 * readiness gate would otherwise serve them as current.
 */
export async function loadSourceSummaries(
   db: DuckDBConnection,
   environmentName: string,
   packageName: string,
   current?: ReadonlyMap<string, string>,
): Promise<Map<string, StoredSourceSummary>> {
   const rows = await loadRows(db, environmentName, packageName);
   return new Map(
      rows.flatMap((r): Array<[string, StoredSourceSummary]> => {
         const key = summaryKey(r.model_path, r.source_name);
         if (current && current.get(key) !== r.input_hash) return [];
         return [
            [key, { summary: r.summary, oneLineSummary: r.one_line_summary }],
         ];
      }),
   );
}

// ---------------------------------------------------------------------------
// Generation
// ---------------------------------------------------------------------------

interface SourceSummaryProgress {
   /** Sources that get a summary and have a current one stored. */
   done: number;
   /** Sources that get a summary. */
   total: number;
   /** True when maxCallsPerSync stopped the step before every source had one. */
   capped: boolean;
}

interface SourceSummaryOutcome {
   progress: SourceSummaryProgress;
   /** Chat calls made, counted against the sync's `maxCallsPerSync`. */
   calls: number;
}

/**
 * Bring the stored summaries in line with the package: keep rows whose input
 * hash matches, delete the rest, and write one new summary per remaining
 * source, saved as each returns. Calls draw on the sync's shared request
 * budget; sources it does not reach are reported through `progress.capped`. A
 * failed call stops the step with a {@link SourceSummaryStageError} (loud,
 * never a silent downgrade); what was saved stays.
 */
export async function resolveSourceSummaries(args: {
   db: DuckDBConnection;
   environmentName: string;
   packageName: string;
   /**
    * Every entity of the package, one per model file; not deduplicated, since
    * two files defining `orders` each get their own summary.
    */
   entities: readonly EmbeddableEntity[];
   settings: SourceSummarySettings;
   /**
    * The build's request budget, shared with its other LLM steps. Absent: a
    * fresh one of the settings' `maxCallsPerSync` requests.
    */
   budget?: SyncRequestBudget;
   /** True when the package is going away: no further request is sent. */
   shouldStop?: () => boolean;
   onProgress?: (progress: SourceSummaryProgress) => void;
}): Promise<SourceSummaryOutcome> {
   const { db, environmentName, packageName, entities, settings, onProgress } =
      args;
   const budget =
      args.budget ?? new SyncRequestBudget(settings.maxCallsPerSync);
   const requestsBefore = budget.requests;
   const inputs = buildSourceSummaryInputs(entities, settings.maxPromptChars);
   const stored = await loadRows(db, environmentName, packageName);
   const storedByKey = new Map(
      stored.map((r) => [summaryKey(r.model_path, r.source_name), r]),
   );

   const pending: Array<{ input: SourceSummaryInput; hash: string }> = [];
   const stale = new Map(
      stored.map((r) => [
         summaryKey(r.model_path, r.source_name),
         { modelPath: r.model_path, source: r.source_name },
      ]),
   );
   for (const input of inputs) {
      const key = summaryKey(input.modelPath, input.source);
      const hash = sourceSummaryInputHash(input, settings);
      if (storedByKey.get(key)?.input_hash === hash) {
         stale.delete(key);
      } else {
         pending.push({ input, hash });
      }
   }
   // A row whose inputs changed, or whose source left or no longer qualifies,
   // is removed before anything is regenerated, so nothing stale is ever served.
   if (stale.size > 0) {
      await deleteSources(db, environmentName, packageName, [
         ...stale.values(),
      ]);
   }

   const progress: SourceSummaryProgress = {
      done: inputs.length - pending.length,
      total: inputs.length,
      capped: false,
   };
   onProgress?.({ ...progress });
   if (pending.length === 0) return { progress, calls: 0 };

   try {
      await runPooled(
         pending,
         settings.concurrency,
         async ({ input, hash }) => {
            // Out of budget, or the package is going away: this source and the
            // rest are left for the next sync, which resumes from what is stored.
            if (args.shouldStop?.() || budget.exhausted) return;
            let reply;
            try {
               reply = await budget.spend((onRequest) =>
                  settings.chat.completeJson({
                     system: settings.instructions,
                     prompt: input.prompt,
                     maxTokens: SOURCE_SUMMARY_MAX_TOKENS,
                     validate: validateSourceSummary(
                        input.source,
                        input.hasDoc,
                     ),
                     onRequest,
                  }),
               );
            } catch (error) {
               if (error instanceof SyncBudgetReached) return;
               throw error;
            }
            await saveRow(
               db,
               environmentName,
               packageName,
               input,
               hash,
               settings.modelId,
               reply.value,
            );
            progress.done += 1;
            onProgress?.({ ...progress });
         },
      );
   } catch (failure) {
      const message =
         failure instanceof Error ? failure.message : String(failure);
      const after = `Source summary generation failed after ${progress.done} of ${progress.total} sources`;
      throw new SourceSummaryStageError(
         `${after}: ${message}`,
         failure,
         `${after}: ${publicMessage(failure)}`,
      );
   }
   // Published through onProgress: the sync captured progress before this
   // step, so a `capped` set only here would never be seen.
   if (progress.done < progress.total && !args.shouldStop?.()) {
      progress.capped = true;
      onProgress?.({ ...progress });
      logger.warn(
         "[get_context] Source summary generation stopped at the per-sync call limit; the rest are left for the next sync",
         {
            environmentName,
            packageName,
            limit: settings.maxCallsPerSync,
            setting: "retrieval.llm.maxCallsPerSync",
            remainingSources: progress.total - progress.done,
         },
      );
   }
   return { progress, calls: budget.requests - requestsBefore };
}
