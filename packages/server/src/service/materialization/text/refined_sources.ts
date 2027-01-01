// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every source that what a query reads is built on: for a table that must not
 * be answered live, whether a query reads the source it stores.
 *
 * A compiled query names the sources it reads, never all that they refine:
 * Malloy records no base for an extension of a table-backed source, and gives a
 * source written in place (`join_one: s is orders extend { … }`) no
 * `sourceID`. What the compiled model shows of either comes from the source
 * map, and the rest from the declaration's own text, as the served copy reads
 * it (kept_ancestors.ts).
 *
 * Pure.
 */

import {
   type DeclarationLookup,
   declaredBaseID,
   declaredStageBase,
   type FileScopes,
   keptAncestorChainOrDeclared,
} from "./kept_ancestors";
import {
   declarationSpans,
   nameDeclaredAt,
   namesWritten,
   writtenBaseName,
} from "./declaration_text";
import type { SourceBase } from "../domain/package_plan";
import type { SavedBases } from "../domain/saved_bases";
import { mkSourceID } from "../../core/source_identity";
import { textAt } from "../../core/text_span";
import { detachedNode, type SourceMap } from "./source_map";

/** Where a model's declarations and their text are read. */
interface DeclarationTexts {
   map: SourceMap;
   fileText(url: string): string | undefined;
   /** A declaration `map` does not hold. */
   elsewhere?: DeclarationLookup;
   /** What the names of each file mean, read once for every source asked of. */
   scopes?: FileScopes;
}

/** A compiled source, as the walks here read one. */
interface CompiledSource {
   sourceID?: unknown;
   as?: unknown;
   name?: unknown;
   fields?: unknown;
   location?: {
      url?: unknown;
      range?: Parameters<typeof writtenBaseName>[1];
   };
}

/** What a compiled query reads, and where the sources it names were declared. */
export interface QueryReads {
   /** The `sourceID`s it names. */
   ids: Iterable<string>;
   /** The compiled sources it reads. */
   sources: readonly unknown[];
   /** The query's own text. */
   text?: string;
   /**
    * Whether it was compiled over the served copy, whose places are not the
    * author's: a source written in place is then found by its name in the
    * author's declaration.
    */
   ofCopy?: boolean;
   /** Whether a stored table answers for `sourceID`: what it is built on is not read. */
   answered?(sourceID: string): boolean;
   /**
    * Whether the rows of `sourceID`, as the answer compiled it, come from stored tables
    * alone. Undefined for a source that the answer does not hold.
    */
   fromTables?(sourceID: string): boolean | undefined;
   /** What the version's plan saved, for a source that the model does not hold. */
   saved?: SavedBases;
}

/**
 * The `sourceID`s that what a query reads is built on, those it names
 * included. A base that nothing shows is left out.
 */
export function sourcesBuiltOn(
   reads: QueryReads,
   inModel: DeclarationTexts,
): Set<string> {
   const { saved } = reads;
   // One that no model here holds is known by its name alone: its steps are saved.
   const texts: DeclarationTexts = saved
      ? {
           ...inModel,
           elsewhere: (id) =>
              inModel.elsewhere?.(id) ??
              (saved.known.has(id) ? { sourceID: id } : undefined),
        }
      : inModel;
   const { map, fileText, elsewhere, scopes } = texts;
   const out = new Set<string>();
   const next = [
      ...reads.ids,
      ...writtenInPlace(reads, texts),
      ...namedByCaller(reads, texts),
   ];
   // What a source whose rows come from stored tables is written over. Read last: a
   // source that is reached in another way too is walked in full.
   const behind: string[] = [];
   for (;;) {
      const inFull = next.length > 0;
      const id = (inFull ? next : behind).pop();
      if (id === undefined) break;
      if (out.has(id)) continue;
      out.add(id);
      if (reads.answered?.(id)) continue;
      if (saved && Object.hasOwn(saved.bases, id)) {
         const steps = saved.bases[id]!.map(({ base }) => base);
         // The author's model can show what the table is made from, and not the stored
         // source between: a file that imports an extension of it by name.
         if (reads.fromTables?.(id) ?? !inFull) {
            behind.push(...steps);
            continue;
         }
         next.push(...steps);
      }
      const def = nodeOf(id, texts)?.def;
      const url = (def as CompiledSource | undefined)?.location?.url;
      if (!def || typeof url !== "string") continue;
      const kept = keptAncestorChainOrDeclared(
         map,
         id,
         url,
         fileText,
         elsewhere,
         scopes,
      );
      // One that its text alone shows, whatever follows the name (`include { … }`).
      const written = baseWritten(def as CompiledSource, texts);
      const stage = declaredStageBase(
         map,
         def,
         url,
         fileText,
         elsewhere,
         scopes,
      );
      // Each nearest first, and none past the first whose table answers.
      const chains = [map.chainOf(def), kept.map((a) => a.sourceID)].map(
         (chain) => {
            const at = chain.findIndex((up) => reads.answered?.(up));
            return at < 0 ? chain : chain.slice(0, at + 1);
         },
      );
      next.push(...chains.flat());
      const cut = chains.flat().some((up) => reads.answered?.(up));
      if (!cut) {
         next.push(...[written, stage].filter((up) => up !== undefined));
      }
   }
   return out;
}

/**
 * What `sourceID` is written over, one step up, where its own file's model and text are
 * read (`CompiledBuildPlan.sourceBases`). The base that Malloy records or the text names;
 * without either, and unless the text shows that there is none, the inferred one.
 */
export function basesOf(
   sourceID: string,
   texts: DeclarationTexts,
): SourceBase[] {
   const node = texts.map.node(sourceID);
   if (!node) return [];
   const { base, def } = node;
   const by = base?.hop === "query" ? "query" : "extend";
   // Of these hops, Malloy records all but an extension of a table-backed source.
   const isRecorded =
      base?.hop !== "extends" || typeof def.extends === "string";
   const shown =
      (isRecorded ? base?.sourceID : undefined) ??
      baseWritten(def as CompiledSource, texts);
   if (shown !== undefined) return [{ base: shown, by }];
   const inferred = texts.map.queryInputSourceID(sourceID) ?? base?.sourceID;
   return inferred === undefined || isOverTable(def as CompiledSource, texts)
      ? []
      : [{ base: inferred, by, inferred: true }];
}

/** Whether the text of `source` begins with a connection's table or SQL, and so names no source. */
function isOverTable(
   { location: { url, range } = {} }: CompiledSource,
   { fileText }: DeclarationTexts,
): boolean {
   const text = typeof url === "string" ? fileText(url) : undefined;
   const written = text && range ? textAt(text, range) : undefined;
   return (
      written !== undefined &&
      declarationSpans(written)?.connectionBased === true
   );
}

function nodeOf(sourceID: string, { map, elsewhere }: DeclarationTexts) {
   return map.node(sourceID) ?? detachedNode(elsewhere?.(sourceID));
}

/** What the sources a query reads that no file declares under a name are built on. */
function writtenInPlace(reads: QueryReads, texts: DeclarationTexts): string[] {
   const out: string[] = [];
   const seen = new Set<unknown>();
   const visit = (read: CompiledSource, inFile: CompiledSource | undefined) => {
      if (seen.has(read)) return;
      seen.add(read);
      const declared =
         typeof read.sourceID === "string"
            ? nodeOf(read.sourceID, texts)?.def
            : undefined;
      // As the model's author wrote it.
      const own = reads.ofCopy ? inFile : read;
      const base = declared || !own ? undefined : baseWritten(own, texts);
      if (base !== undefined) out.push(base);
      const written = (declared ?? own) as CompiledSource | undefined;
      for (const join of joinsOf(read)) {
         visit(
            join,
            joinsOf(written).find((j) => nameOf(j) === nameOf(join)),
         );
      }
   };
   for (const read of reads.sources as readonly CompiledSource[]) {
      // Of the copy, under a name: one inside another is visited there.
      if (typeof read.sourceID === "string" || !reads.ofCopy) {
         visit(read, undefined);
      }
   }
   return out;
}

/**
 * Every source of the model that the query's own text names, when the query
 * writes a source it reads (`source: mine is orders extend { … }`, a join over an
 * extension). The compiled query does not say what such a source is built on, and
 * a query reaches a source of the model only by its name. So nothing is missed,
 * and too much can be named: a source the text declares and does not read, or a
 * field or an alias that has a source's name.
 */
function namedByCaller(reads: QueryReads, { map }: DeclarationTexts): string[] {
   const { sources, text } = reads;
   if (text === undefined || !sources.some(isCallers)) return [];
   const names = namesWritten(text);
   // Not to be read: any of them.
   if (!names) return map.nodes().map((n) => n.sourceID);
   return names
      .map((name) => map.sourceIDOf(name))
      .filter((id) => id !== undefined);
}

/**
 * The source of the model that `source`, one that a query's own `text` writes,
 * is written over there, through any others that the text declares: its
 * `sourceID`. `contents` is the query's own, where every name it can use is.
 * Undefined for a source that no query writes, and where the text does not show
 * one name as its base.
 */
export function baseWrittenInQuery(
   source: unknown,
   text: string,
   contents: Readonly<Record<string, unknown>>,
): string | undefined {
   let at = source as CompiledSource | undefined;
   for (let hops = 0; at && isCallers(at) && hops < 64; hops++) {
      const range = at.location?.range;
      const name = range && writtenBaseName(text, range);
      at =
         name !== undefined && Object.hasOwn(contents, name)
            ? (contents[name] as CompiledSource)
            : undefined;
      if (at && !isCallers(at)) {
         return typeof at.sourceID === "string" ? at.sourceID : undefined;
      }
   }
   return undefined;
}

/** Whether the text of a query writes `source`, and no file of the package. */
function isCallers(source: unknown): boolean {
   const url = (source as CompiledSource).location?.url;
   return typeof url === "string" && url.startsWith("internal://query/");
}

const nameOf = (field: CompiledSource) => field.as ?? field.name;

function joinsOf(source: CompiledSource | undefined): CompiledSource[] {
   return Array.isArray(source?.fields)
      ? source.fields.filter((f) => typeof f?.join === "string")
      : [];
}

/**
 * What a source is built on by its own place: the declaration it was compiled
 * from, whose place it keeps when a query extends one, else the base that the
 * text of its file names there.
 */
function baseWritten(
   source: CompiledSource,
   { map, fileText, elsewhere, scopes }: DeclarationTexts,
): string | undefined {
   const { url, range } = source.location ?? {};
   if (typeof url !== "string" || !range) return undefined;
   const same = map
      .declaredAt(url, range.start)
      .find((n) => n.sourceID !== source.sourceID);
   if (same) return same.sourceID;
   const text = fileText(url);
   if (text !== undefined && source.sourceID === undefined) {
      // Of a file that the model holds no source of: by the name declared there.
      const declared = nameDeclaredAt(text, range.start);
      const id = declared && mkSourceID(declared, url);
      if (id && nodeOf(id, { map, fileText, elsewhere })) return id;
   }
   const name = text === undefined ? undefined : writtenBaseName(text, range);
   return text === undefined || name === undefined
      ? undefined
      : declaredBaseID(
           name,
           url,
           text,
           fileText,
           (id) => nodeOf(id, { map, fileText, elsewhere }),
           scopes,
        );
}
