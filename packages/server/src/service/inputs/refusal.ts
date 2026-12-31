// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The refusal provider (docs/inputs.md, §3 and §5): each input a published
 * version reads is bound, or bound to the refusal provider when its binding
 * check fails. A refusal is a flag per `{connection, handle}`, set with no
 * reload and no recompile, and read by one hook before a query runs.
 *
 * **Refusal is whole-source.** A query is refused when anything it reads
 * reaches a refused handle: its source, every source it extends or joins (at
 * any depth, used by the query or not), the query a query-shaped source runs,
 * and the sources a nest or a named query reads. A compiled source carries
 * all of these as structs (an import's too), so one walk over the compiled
 * query finds them.
 *
 * **A check that could not finish** (`load-check-incomplete`) never heals a
 * refused handle and never refuses a bound one: the handle keeps the verdict
 * it had (decided 2026-12-12).
 *
 * Pure: reads only what it is handed.
 */

import { inputKey } from "../model/ir/column_reads";
import { isObj, isSqlWithSegments, type Obj } from "../model/ir/sql_embeds";
import type { InputContract, VersionContract } from "./contract";
import { statusFinding, type LoadFinding } from "./binding_check";
import { awaitsCheck, type InputVerdict } from "./verdict";

export type { BindingReason, InputVerdict } from "./verdict";

/** A compiled query, and the contents of the model it was compiled in. */
export interface CompiledQuery {
   query: unknown;
   contents: Readonly<Record<string, unknown>> | undefined;
   /** The model's givens: a default may hold SQL. */
   givens?: unknown;
   /**
    * It fills a table, compiled with a strict manifest: each stored source it
    * reads is read from its table, never from what that table was built from.
    */
   build?: boolean;
   /**
    * The same query over the author's own model, where `query` reads stored
    * tables. There an SQL text with a stored source inside it, `%{ … }`, is
    * another text, which no contract holds: it is judged as its author wrote it.
    */
   asWritten?: Pick<CompiledQuery, "query" | "contents">;
   /** By `inputKey`, what it reads beside what `query` shows: an extract's shows its target. */
   inputs?: readonly string[];
}

/** The finding codes that never decide a verdict. */
const UNDECIDED = new Set(["load-check-incomplete"]);

/** The handle key of a finding about one input, or undefined for any other. */
function findingKey(finding: LoadFinding): string | undefined {
   const handle = finding.detail?.virtualName;
   const connection = finding.detail?.connection;
   return typeof handle === "string" && typeof connection === "string"
      ? inputKey(connection, handle)
      : undefined;
}

/**
 * A version's verdicts, one per handle its contract holds, from a check's
 * `findings`. An error finding refuses its handle. A handle whose check did
 * not finish keeps its `previous` verdict (bound, when it had none), and so
 * does one the check did not read: when `checked` is given, a handle not in
 * it (by {@link inputKey}). A handle refused before and passing now is
 * `healed`.
 */
export function verdictsOf(
   contract: VersionContract,
   findings: readonly LoadFinding[],
   previous: ReadonlyMap<string, InputVerdict> | undefined,
   at: Date,
   checked?: ReadonlySet<string>,
): Map<string, InputVerdict> {
   const errors = new Map<string, LoadFinding[]>();
   const incomplete = new Set<string>();
   for (const finding of findings) {
      const key = findingKey(finding);
      if (key === undefined) continue;
      if (UNDECIDED.has(finding.code)) {
         incomplete.add(key);
         continue;
      }
      if (finding.severity !== "error") continue;
      const list = errors.get(key) ?? [];
      list.push(finding);
      errors.set(key, list);
   }
   const verdicts = new Map<string, InputVerdict>();
   const handles = new Map<string, InputContract>();
   for (const input of contract.inputs) {
      handles.set(inputKey(input.connectionName, input.handle), input);
   }
   if (checked) {
      for (const key of handles.keys()) {
         if (!checked.has(key)) incomplete.add(key);
      }
   }
   for (const [key, input] of handles) {
      const before = previous?.get(key);
      const refusing = errors.get(key);
      let verdict: InputVerdict;
      if (refusing) {
         verdict = {
            connectionName: input.connectionName,
            handle: input.handle,
            verdict: "refused",
            reason: "refused",
            findings: refusing,
            at: at.toISOString(),
         };
      } else if (incomplete.has(key) && before) {
         // Unknown: the verdict stands, refused or bound.
         verdict = before;
      } else {
         verdict = {
            connectionName: input.connectionName,
            handle: input.handle,
            verdict: "bound",
            reason:
               before?.verdict === "refused" &&
               !awaitsCheck(before) &&
               !incomplete.has(key)
                  ? "healed"
                  : "runtime-default",
            findings: [],
            at: at.toISOString(),
         };
      }
      verdicts.set(key, verdict);
   }
   return verdicts;
}

/** The handle key of a relation struct, or undefined for anything else. */
export function relationKey(struct: Obj): string | undefined {
   const connection = struct.connection;
   if (typeof connection !== "string") return undefined;
   switch (struct.type) {
      case "table":
         return typeof struct.tablePath === "string"
            ? inputKey(connection, struct.tablePath)
            : undefined;
      case "virtual":
         return typeof struct.name === "string"
            ? inputKey(connection, struct.name)
            : undefined;
      case "sql_select":
         return typeof struct.name === "string"
            ? inputKey(connection, `sql:${struct.name}`)
            : undefined;
      default:
         return undefined;
   }
}

/**
 * Every `sourceID` `root` reaches, by the same walk as
 * {@link relationsReached}: each struct's own and the one it refines
 * (`extends`, `referenceID`), the sources it joins at any depth, a
 * query-shaped source's query, and each source a `structRef` names.
 * Over-approximates, as whole-source refusal requires.
 */
export function sourceIDsReached(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
): Set<string> {
   const reached = new Set<string>();
   walkStructs(root, contents, (struct) => {
      // Its own, and the sources it refines (an extension's `extends`, a
      // rename's `referenceID`).
      for (const id of [struct.sourceID, struct.extends, struct.referenceID]) {
         if (typeof id === "string") reached.add(id);
      }
   });
   return reached;
}

/** Every compiled source `root` reaches, by the walk of {@link sourceIDsReached}. */
export function sourcesReached(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
): unknown[] {
   const reached: unknown[] = [];
   walkStructs(root, contents, (struct) => {
      if (Array.isArray(struct.fields) && isObj(struct.location)) {
         reached.push(struct);
      }
   });
   return reached;
}

/** Visit every object `root` reaches, and each source a `structRef` in it names. */
function walkStructs(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
   visitStruct: (struct: Obj) => void,
   /** Whether a struct is read from its table: only what it adds is walked. */
   isTable: (struct: Obj) => boolean = () => false,
): void {
   const seen = new WeakSet<object>();
   // A stack, not recursion: an expression can nest deeper than a call stack
   // should, and none of it may go unread.
   const stack: unknown[] = [root];
   while (stack.length > 0) {
      const value = stack.pop();
      if (!isObj(value) || seen.has(value)) continue;
      seen.add(value);
      if (Array.isArray(value)) {
         for (const item of value) stack.push(item);
         continue;
      }
      const table = isTable(value);
      if (!table) visitStruct(value);
      const ref = value.structRef;
      if (typeof ref === "string" && contents) stack.push(contents[ref]);
      for (const [field, child] of Object.entries(value)) {
         if (field === "location" || field === "annotation") continue;
         if (table && (field === "query" || field === "selectSegments")) {
            continue;
         }
         if (isObj(child)) stack.push(child);
      }
   }
}

/** The name in `contents` of every source `root` reaches by a `structRef`. */
export function sourcesNamed(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
): Set<string> {
   const named = new Set<string>();
   walkStructs(root, contents, ({ structRef }) => {
      if (typeof structRef === "string") named.add(structRef);
   });
   return named;
}

/**
 * Every relation `root` reaches, as handle keys: the relation of each struct
 * in it (a source's own, each join's, at any depth, a query-shaped source's
 * query), and of each source it names by a `structRef` in `contents` (a named
 * query's, a nest's). Over-approximates: a relation a struct names is
 * reached whether or not a query uses it, as whole-source refusal requires.
 * Of a stored source that a `build` reads, only what its `extend` joins.
 * An SQL text that holds a stored table counts as what it is `asWritten`, and
 * as itself where nothing there has its words.
 */
export function relationsReached(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
   {
      build = false,
      asWritten,
   }: Pick<CompiledQuery, "build" | "asWritten"> = {},
): Set<string> {
   const reached = new Set<string>();
   const written = asWritten && textsWithEmbeds(asWritten);
   walkStructs(
      root,
      contents,
      (struct) => {
         const key = relationKey(struct);
         if (!key) return;
         const words = written && wordsAroundEmbeds(struct);
         const own = words === undefined ? undefined : written?.get(words);
         for (const one of own ?? [key]) reached.add(one);
      },
      build ? (struct) => isStoredUpstream(struct, root) : undefined,
   );
   return reached;
}

/** By connection, each dialect that the relations of a model's `contents` were compiled in. */
export function dialectsOf(
   contents: Readonly<Record<string, unknown>> | undefined,
): Map<string, Set<string>> {
   const dialects = new Map<string, Set<string>>();
   walkStructs(contents, contents, (struct) => {
      const { connection, dialect } = struct;
      if (typeof dialect !== "string" || !relationKey(struct)) return;
      const held = dialects.get(connection as string) ?? new Set();
      dialects.set(connection as string, held.add(dialect));
   });
   return dialects;
}

/**
 * The first connection that `query` reaches a relation on and that is of another
 * dialect now than the one the relation was compiled in, by the walk of
 * {@link relationsReached}. One whose dialect `dialectNow` does not tell is passed over.
 */
export function changedDialect(
   { query, contents, build = false }: CompiledQuery,
   dialectNow: (connectionName: string) => string | undefined,
): { connectionName: string; expected: string; found: string } | undefined {
   let changed: ReturnType<typeof changedDialect>;
   walkStructs(
      query,
      contents,
      (struct) => {
         const { connection, dialect } = struct;
         if (changed || typeof dialect !== "string" || !relationKey(struct)) {
            return;
         }
         const found = dialectNow(connection as string);
         if (found !== undefined && found !== dialect) {
            changed = {
               connectionName: connection as string,
               expected: dialect,
               found,
            };
         }
      },
      build ? (struct) => isStoredUpstream(struct, query) : undefined,
   );
   return changed;
}

/**
 * The handle keys of the SQL texts with something inside them that a query
 * reaches, by {@link wordsAroundEmbeds}. Texts with the same words share an
 * entry, so that what reads one of them is judged by all.
 */
function textsWithEmbeds({
   query,
   contents,
}: Pick<CompiledQuery, "query" | "contents">): Map<string, Set<string>> {
   const texts = new Map<string, Set<string>>();
   walkStructs(query, contents, (struct) => {
      const words = wordsAroundEmbeds(struct);
      const key = words && relationKey(struct);
      if (!words || !key) return;
      const keys = texts.get(words) ?? new Set();
      texts.set(words, keys.add(key));
   });
   return texts;
}

/**
 * What the author of an SQL text wrote around each `%{ … }` in it, with its
 * connection: a stored table in its place changes neither. Undefined for
 * anything else, and for a text with none.
 */
function wordsAroundEmbeds(struct: Obj): string | undefined {
   if (!isSqlWithSegments(struct)) return undefined;
   const words = [""];
   for (const segment of struct.selectSegments as Obj[]) {
      if (typeof segment.sql === "string" && !("type" in segment)) {
         words[words.length - 1] += segment.sql;
      } else {
         words.push("");
      }
   }
   return words.length === 1
      ? undefined
      : JSON.stringify([struct.connection, ...words]);
}

/**
 * Whether a build of `root` reads `struct` from its table. The test that
 * Malloy makes as it writes the SQL: a source that is marked persistent, other
 * than the one being built, is looked up in the manifest, and a strict one
 * throws when it holds no table for it.
 */
function isStoredUpstream(struct: Obj, root: unknown): boolean {
   return (
      struct.persistent === true &&
      (struct.type === "query_source" || struct.type === "sql_select") &&
      struct !== root &&
      struct.sourceID !== (root as Obj | undefined)?.sourceID
   );
}

/**
 * The refusal a query whose compiled form is `query` (in a model whose
 * contents are `contents`) meets, or undefined: the first refused handle it
 * reaches, with its first finding, in the caller's form.
 */
export function refusalOf(
   query: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
   verdicts: ReadonlyMap<string, InputVerdict>,
   how?: Pick<CompiledQuery, "build" | "asWritten">,
): { verdict: InputVerdict; finding: LoadFinding } | undefined {
   if (![...verdicts.values()].some((v) => v.verdict === "refused")) {
      return undefined;
   }
   const reached = [...relationsReached(query, contents, how)].sort();
   for (const key of reached) {
      const verdict = verdicts.get(key);
      if (verdict?.verdict === "refused" && verdict.findings[0]) {
         return { verdict, finding: statusFinding(verdict.findings[0]) };
      }
   }
   return undefined;
}

/**
 * The finding a refusal of source `sourceName` names, in the caller's form:
 * the verdict's first finding located on that source when it has one
 * (`readThrough` false), else its first finding, which belongs to a source
 * the named one reads, a join's or a base's (`readThrough` true).
 */
export function refusalFindingFor(
   verdict: InputVerdict,
   sourceName: string,
): { finding: LoadFinding; readThrough: boolean } | undefined {
   const own = verdict.findings.find(
      (f) => f.location?.sourceName === sourceName,
   );
   const chosen = own ?? verdict.findings[0];
   if (!chosen) return undefined;
   return { finding: statusFinding(chosen), readThrough: !own };
}

/**
 * Each source of a compiled model `contents` that reaches a refused handle,
 * by name, with the verdict that refuses it: what `/status` reports as
 * degraded, and what `load-nothing-servable` counts.
 */
export function refusedSourcesOf(
   contents: Readonly<Record<string, unknown>>,
   verdicts: ReadonlyMap<string, InputVerdict>,
): Map<string, InputVerdict> {
   const refused = new Map<string, InputVerdict>();
   if (![...verdicts.values()].some((v) => v.verdict === "refused")) {
      return refused;
   }
   for (const [name, entry] of Object.entries(contents)) {
      if (!isObj(entry)) continue;
      for (const key of relationsReached(entry, contents)) {
         const verdict = verdicts.get(key);
         if (verdict?.verdict === "refused") {
            refused.set(name, verdict);
            break;
         }
      }
   }
   return refused;
}
