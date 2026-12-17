// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One keyphrase per field: the only text the search index embeds for it.
 *
 * - A field whose doc is short (at most 8 words, or 12 for a view) is its own
 *   keyphrase.
 * - Any other field, one with no doc included, gets a keyphrase the chat
 *   model writes from the field's name, kind, type, doc and code, the file
 *   that defines its source and the names of its source's other fields
 *   (llm/prompts/keyphrase.ts).
 * - With no chat model, a package that turned keyphrases off
 *   (`retrieval.perSource.keyphrases: false`), a local model whose context
 *   cannot hold the prompt, a failed call or a spent call budget, such a
 *   field is searched by its doc's first sentence, or its name in words.
 *
 * A written keyphrase is stored by the hash of what the model was shown about
 * the field itself (`field_keyphrases`), so a build reuses it until those
 * inputs change, and putting an edit back finds the phrase written before the
 * edit. The names of the source's other fields are shown to the model but are
 * not part of that hash: adding a field does not write every other field's
 * keyphrase again.
 *
 * A written keyphrase is only searched: it is never shown as the field's doc.
 */

import type { ChatModel } from "../llm/types";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { logger } from "../../logger";
import { publicMessage } from "../../service/http_retry";
import { LlmJsonError } from "../llm/json";
import {
   runPooled,
   SyncBudgetReached,
   type SyncRequestBudget,
} from "../llm/llm_calls";
import {
   KEYPHRASE_PROMPT,
   KEYPHRASE_SYSTEM,
   renderKeyphrasePrompt,
   type KeyphraseInputs,
} from "../llm/prompts/keyphrase";
import type { Catalog, CatalogNode } from "../model/catalog";
import { scrubForEgress } from "../shared";
import { humanizeName } from "./embedding_index";
import {
   SOURCE_SUMMARY_MAX_FIELD_DOC_CHARS,
   SOURCE_SUMMARY_MAX_FIELDS,
   SOURCE_SUMMARY_SMALL_CONTEXT_PROMPT_CHARS,
} from "./source_summaries";
import { sha256 } from "./vectors";

/** A doc of at most this many words is the field's keyphrase as written. */
export const KEYPHRASE_DOC_MAX_WORDS = 8;
/** The same, for a view. */
export const KEYPHRASE_VIEW_DOC_MAX_WORDS = 12;
/** A field's code is cut to this many characters in the prompt. */
export const KEYPHRASE_MAX_CODE_CHARS = 1_000;
/** A stored keyphrase no build has used for this long is deleted. */
const UNUSED_KEYPHRASE_TTL_MS = 30 * 24 * 60 * 60 * 1000;
/** Most tokens one keyphrase reply may take. */
const KEYPHRASE_MAX_TOKENS = 200;

/** What the keyphrase step did, for the build report. */
export interface KeyphraseReport {
   /** Fields that have a keyphrase (every field). */
   fields: number;
   /** Fields whose short doc is their keyphrase. */
   fromDoc: number;
   /** Model-written keyphrases found stored. */
   reused: number;
   /** Model-written keyphrases this build wrote. */
   written: number;
   /** Fields that needed one and got their doc or name instead. */
   fallback: number;
   /** Why a field fell back, when one did. */
   skipped?: string;
   /** The first failed call, worded for a log or a status page. */
   failure?: string;
}

/** The fields of the catalog: every node but a source. */
export function keyphraseNodes(catalog: Catalog): CatalogNode[] {
   return [...catalog.nodes.values()].filter((n) => n.kind !== "source");
}

/** The words of a doc, split on whitespace. */
function wordCount(doc: string): number {
   return doc.split(/\s+/).filter(Boolean).length;
}

/** A doc short enough to be the field's keyphrase as written, or undefined. */
export function docKeyphrase(node: CatalogNode): string | undefined {
   const doc = node.doc.replace(/\s+/g, " ").trim();
   if (doc === "") return undefined;
   const max =
      node.kind === "view"
         ? KEYPHRASE_VIEW_DOC_MAX_WORDS
         : KEYPHRASE_DOC_MAX_WORDS;
   return wordCount(doc) <= max ? doc : undefined;
}

/**
 * The keyphrase of a field with no model one: its doc's first sentence (a
 * long doc's later sentences are usually rules, "exclude test orders", that
 * say nothing about what the field is), or its name in words with no doc.
 */
export function fallbackKeyphrase(node: CatalogNode): string {
   const doc = node.doc.replace(/\s+/g, " ").trim();
   if (doc === "") return humanizeName(node.name) || node.name;
   const end = doc.search(/[.!?](\s|$)/);
   return end === -1 ? doc : doc.slice(0, end + 1);
}

/** The group each kind's names are listed under in the schema the prompt shows. */
const SCHEMA_GROUPS: Readonly<Record<string, string>> = {
   dimension: "Dimensions",
   measure: "Measures",
   view: "Views",
   query: "Views",
   join: "Joins",
};

/**
 * Each source's own field names, grouped by kind, as compact JSON, at most
 * {@link SOURCE_SUMMARY_MAX_FIELDS} of them. A field reached through a join
 * is not listed.
 */
function schemaBySource(catalog: Catalog): Map<string, string> {
   const groups = new Map<string, Record<string, string[]>>();
   const counts = new Map<string, number>();
   for (const node of catalog.nodes.values()) {
      if (node.kind === "source" || node.joinPath) continue;
      const group = SCHEMA_GROUPS[node.kind];
      if (!group) continue;
      const count = counts.get(node.sourceKey) ?? 0;
      if (count >= SOURCE_SUMMARY_MAX_FIELDS) continue;
      counts.set(node.sourceKey, count + 1);
      const bySource = groups.get(node.sourceKey) ?? {
         Columns: [],
         Dimensions: [],
         Measures: [],
         Views: [],
         Joins: [],
      };
      bySource[group]!.push(node.name);
      groups.set(node.sourceKey, bySource);
   }
   return new Map(
      [...groups].map(([key, value]) => [key, JSON.stringify(value)]),
   );
}

/** The hash of the fixed prompt text, so a change to it sends every field again. */
const PROMPT_HASH = sha256(`${KEYPHRASE_SYSTEM}\u0000${KEYPHRASE_PROMPT}`);

/** Cut a text to at most `max` characters. */
function cut(text: string, max: number): string {
   return text.length <= max ? text : `${text.slice(0, max)}…`;
}

/** What the prompt is filled with for one field, each part bounded. */
function inputsFor(
   catalog: Catalog,
   node: CatalogNode,
   schema: string | undefined,
): KeyphraseInputs {
   // The file that defines the field's source, not the first file that
   // imports it.
   const definedIn =
      catalog.sources?.get(node.sourceKey)?.definedIn ?? node.modelPaths[0];
   return {
      source: node.source,
      name: node.name,
      type: node.kind,
      dataType: node.dataType ?? "unknown",
      description: cut(
         scrubForEgress(node.doc),
         SOURCE_SUMMARY_MAX_FIELD_DOC_CHARS,
      ),
      schema: schema ?? "",
      modelFilePath: definedIn ?? "unknown",
      code: node.code
         ? cut(node.code, KEYPHRASE_MAX_CODE_CHARS)
         : "No code, this is a raw database column",
   };
}

/**
 * The key a written keyphrase is stored under: the fixed prompt and what the
 * model is shown about the field itself. The source's field list is left out
 * on purpose: adding, removing or renaming one field must not send every
 * other field of the source again.
 */
function inputKey(inputs: KeyphraseInputs): string {
   return sha256(
      JSON.stringify([
         PROMPT_HASH,
         inputs.source,
         inputs.name,
         inputs.type,
         inputs.dataType,
         inputs.description,
         inputs.modelFilePath,
         inputs.code,
      ]),
   );
}

/** Check a keyphrase reply: one JSON object with a non-empty `keyphrase`. */
function keyphraseOf(value: unknown): string {
   const k =
      typeof value === "object" && value !== null
         ? (value as { keyphrase?: unknown }).keyphrase
         : undefined;
   if (typeof k !== "string" || k.trim() === "") {
      throw new Error(
         'Reply with one JSON object {"keyphrase": "<one short keyphrase>"} and nothing else.',
      );
   }
   return k.replace(/\s+/g, " ").trim();
}

/**
 * The keyphrase of every field of `catalog`, by node key. Never throws for a
 * model failure: a field it could not get one for falls back to its doc.
 * `incomplete` is true when fields fell back because the call budget ran out
 * or the provider failed, so a later build may still write them.
 */
export async function resolveKeyphrases(args: {
   catalog: Catalog;
   db: DuckDBConnection;
   environmentName: string;
   packageName: string;
   llm?: {
      chat: ChatModel;
      concurrency: number;
      budget: SyncRequestBudget;
   };
   /** Why there is no `llm`, for the report. */
   noLlmReason?: string;
   shouldStop?: () => boolean;
}): Promise<{
   keyphrases: Map<string, string>;
   report: KeyphraseReport;
   incomplete: boolean;
}> {
   const { catalog, db, environmentName, packageName } = args;
   const nodes = keyphraseNodes(catalog);
   const keyphrases = new Map<string, string>();
   const report: KeyphraseReport = {
      fields: nodes.length,
      fromDoc: 0,
      reused: 0,
      written: 0,
      fallback: 0,
   };
   // A local model's default context cannot hold the fixed prompt (about
   // 13,000 characters): it would cut it without saying so, and the cut
   // reply would be stored. Such a server writes no keyphrase.
   const smallContext = args.llm?.chat.provider === "ollama";
   const llm = smallContext ? undefined : args.llm;
   const noLlmReason = smallContext
      ? `a local model's context (about ${SOURCE_SUMMARY_SMALL_CONTEXT_PROMPT_CHARS} characters) cannot hold the keyphrase prompt`
      : (args.noLlmReason ?? "no LLM is configured");

   // Which fields need a model keyphrase, and what each would be shown. With
   // no LLM nothing is keyed: every such field falls back below.
   const schemas = llm ? schemaBySource(catalog) : new Map<string, string>();
   const wanted = new Map<
      string,
      { inputs: KeyphraseInputs; nodes: CatalogNode[] }
   >();
   const unkeyed: CatalogNode[] = [];
   const model = llm ? `${llm.chat.provider}:${llm.chat.model}` : "";
   for (const node of nodes) {
      const short = docKeyphrase(node);
      if (short !== undefined) {
         keyphrases.set(node.key, short);
         report.fromDoc += 1;
         continue;
      }
      if (!llm) {
         unkeyed.push(node);
         continue;
      }
      const inputs = inputsFor(catalog, node, schemas.get(node.sourceKey));
      const hash = inputKey(inputs);
      const entry = wanted.get(hash) ?? { inputs, nodes: [] };
      entry.nodes.push(node);
      wanted.set(hash, entry);
   }

   // Stored keyphrases: any row whose hash a field wants now, written by this
   // model. A row is keyed by its inputs, so a row for inputs seen before
   // (an edit put back) is found again.
   const stored = new Map<string, string>();
   if (llm && wanted.size > 0) {
      const rows = await db.all<{ input_hash: string; keyphrase: string }>(
         `SELECT input_hash, keyphrase FROM field_keyphrases
          WHERE environment_name = ? AND package_name = ? AND model = ?`,
         [environmentName, packageName, model],
      );
      for (const r of rows) {
         if (wanted.has(r.input_hash)) stored.set(r.input_hash, r.keyphrase);
      }
   }

   const pending: string[] = [];
   for (const [hash, entry] of wanted) {
      const kept = stored.get(hash);
      if (kept === undefined) {
         pending.push(hash);
         continue;
      }
      for (const node of entry.nodes) keyphrases.set(node.key, kept);
      report.reused += entry.nodes.length;
   }

   let incomplete = false;
   if (llm && pending.length > 0) {
      let failure: unknown;
      let unusable: unknown;
      let capped = false;
      await runPooled(
         pending,
         llm.concurrency,
         async (hash) => {
            const entry = wanted.get(hash)!;
            let keyphrase: string;
            try {
               const reply = await llm.budget.spend((onRequest) =>
                  llm.chat.completeJson({
                     system: KEYPHRASE_SYSTEM,
                     // Rendered only for a field that is sent.
                     prompt: renderKeyphrasePrompt(entry.inputs),
                     maxTokens: KEYPHRASE_MAX_TOKENS,
                     validate: keyphraseOf,
                     onRequest,
                  }),
               );
               keyphrase = reply.value;
            } catch (error) {
               if (error instanceof SyncBudgetReached) capped = true;
               // A reply the model could not make usable is this field's
               // problem: it falls back alone, and the rest are still sent.
               else if (error instanceof LlmJsonError) unusable ??= error;
               else failure ??= error;
               return;
            }
            // The reply is kept whatever happens to its row below.
            for (const node of entry.nodes) keyphrases.set(node.key, keyphrase);
            report.written += entry.nodes.length;
            // A stopping build may be writing for a model already replaced:
            // it keeps what it got and stores nothing.
            if (args.shouldStop?.()) return;
            try {
               await db.run(
                  `INSERT INTO field_keyphrases (environment_name, package_name, input_hash, model, keyphrase, used_at)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT (environment_name, package_name, input_hash) DO UPDATE SET
                     model = EXCLUDED.model, keyphrase = EXCLUDED.keyphrase, used_at = EXCLUDED.used_at`,
                  [
                     environmentName,
                     packageName,
                     hash,
                     model,
                     keyphrase,
                     new Date().toISOString(),
                  ],
               );
            } catch (error) {
               // Not stored: this build serves it, and the next writes it.
               logger.warn("[get_context] A keyphrase could not be stored", {
                  environmentName,
                  packageName,
                  error: error instanceof Error ? error.message : String(error),
               });
            }
         },
         // The provider is down or refusing, or the budget is spent: more
         // calls would only cost time.
         () => failure !== undefined || capped || args.shouldStop?.() === true,
      );
      const first = failure ?? unusable;
      if (first !== undefined) report.failure = publicMessage(first);
      if (capped) report.skipped = "the per-sync LLM call limit ran out";
      // A budget of none (no LLM key now) is not retried on a timer: the
      // key's arrival starts the next build (engine_state.ts).
      incomplete = (capped && llm.budget.limit > 0) || failure !== undefined;
   } else if (unkeyed.length > 0) {
      report.skipped = noLlmReason;
   }

   // Every field still without one falls back to its doc.
   for (const node of unkeyed) {
      keyphrases.set(node.key, fallbackKeyphrase(node));
      report.fallback += 1;
   }
   for (const hash of pending) {
      for (const node of wanted.get(hash)!.nodes) {
         if (keyphrases.has(node.key)) continue;
         keyphrases.set(node.key, fallbackKeyphrase(node));
         report.fallback += 1;
      }
   }

   if (llm && !args.shouldStop?.()) {
      await touchAndPrune(db, environmentName, packageName, [...stored.keys()]);
   }
   return { keyphrases, report, incomplete };
}

/**
 * Mark the stored rows this build reused as used now, and delete this
 * package's rows no build has used for {@link UNUSED_KEYPHRASE_TTL_MS}.
 * Exported for its spec.
 */
export async function touchAndPrune(
   db: DuckDBConnection,
   environmentName: string,
   packageName: string,
   reused: readonly string[],
   now: Date = new Date(),
): Promise<void> {
   const CHUNK = 500;
   for (let i = 0; i < reused.length; i += CHUNK) {
      const chunk = reused.slice(i, i + CHUNK);
      await db.run(
         `UPDATE field_keyphrases SET used_at = ?
          WHERE environment_name = ? AND package_name = ?
            AND input_hash IN (${chunk.map(() => "?").join(", ")})`,
         [now.toISOString(), environmentName, packageName, ...chunk],
      );
   }
   await db.run(
      `DELETE FROM field_keyphrases
       WHERE environment_name = ? AND package_name = ? AND used_at < ?`,
      [
         environmentName,
         packageName,
         new Date(now.getTime() - UNUSED_KEYPHRASE_TTL_MS).toISOString(),
      ],
   );
}
