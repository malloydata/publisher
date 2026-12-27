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
import type { InputContract, VersionContract } from "./contract";
import {
   statusFinding,
   type CheckRead,
   type LoadFinding,
} from "./binding_check";
import { awaitsCheck, type InputVerdict } from "./verdict";

export type { BindingReason, InputVerdict } from "./verdict";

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

/** The findings that are about the columns they name, and nothing else. */
const COLUMN_CODES = new Set([
   "load-type-field-missing",
   "load-type-field-mismatch",
]);

/**
 * `verdicts` as a model's own sources meet them, a live query's or a stored
 * table's: without a refusal that is only about columns no model reads,
 * which an extract's own query alone put in the contract
 * ({@link CheckRead.extractOnlyColumns}). A finding of another code, one
 * that names no column, and a handle two inputs share keep the refusal.
 */
export function refusedToModels(
   verdicts: ReadonlyMap<string, InputVerdict>,
   reads: readonly CheckRead[],
): ReadonlyMap<string, InputVerdict> {
   if (![...verdicts.values()].some((v) => v.verdict === "refused")) {
      return verdicts;
   }
   const extractOnly = new Map<string, ReadonlySet<string>>();
   for (const read of reads) {
      const key = inputKey(read.connectionName, read.handle);
      extractOnly.set(
         key,
         new Set(extractOnly.has(key) ? [] : read.extractOnlyColumns),
      );
   }
   const met = new Map(verdicts);
   for (const [key, { verdict, findings }] of verdicts) {
      const columns = extractOnly.get(key);
      if (verdict !== "refused" || !columns?.size || !findings.length) continue;
      const spares = findings.every((finding) => {
         const named = finding.detail?.tableColumns;
         return (
            COLUMN_CODES.has(finding.code) &&
            Array.isArray(named) &&
            named.length > 0 &&
            named.every((c) => typeof c === "string" && columns.has(c))
         );
      });
      if (spares) met.delete(key);
   }
   return met;
}

type Obj = Record<string, unknown>;

function isObj(value: unknown): value is Obj {
   return value !== null && typeof value === "object";
}

/** Deep enough for any real model; a backstop against a shape the walk does not expect. */
const MAX_DEPTH = 200;

/** The handle key of a relation struct, or undefined for anything else. */
function relationKey(struct: Obj): string | undefined {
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

/** Visit every object `root` reaches, and each source a `structRef` in it names. */
function walkStructs(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
   visitStruct: (struct: Obj) => void,
): void {
   const seen = new WeakSet<object>();
   const named = new Set<string>();
   const visit = (value: unknown, depth: number): void => {
      if (!isObj(value) || depth > MAX_DEPTH) return;
      if (seen.has(value)) return;
      seen.add(value);
      if (Array.isArray(value)) {
         for (const item of value) visit(item, depth + 1);
         return;
      }
      visitStruct(value);
      const ref = value.structRef;
      if (typeof ref === "string" && contents && !named.has(ref)) {
         named.add(ref);
         visit(contents[ref], depth + 1);
      }
      for (const [field, child] of Object.entries(value)) {
         if (field === "location" || field === "annotation") continue;
         if (isObj(child)) visit(child, depth + 1);
      }
   };
   visit(root, 0);
}

/**
 * Every relation `root` reaches, as handle keys: the relation of each struct
 * in it (a source's own, each join's, at any depth, a query-shaped source's
 * query), and of each source it names by a `structRef` in `contents` (a named
 * query's, a nest's). Over-approximates: a relation a struct names is
 * reached whether or not a query uses it, as whole-source refusal requires.
 */
export function relationsReached(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
): Set<string> {
   const reached = new Set<string>();
   walkStructs(root, contents, (struct) => {
      const key = relationKey(struct);
      if (key) reached.add(key);
   });
   return reached;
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
): { verdict: InputVerdict; finding: LoadFinding } | undefined {
   if (![...verdicts.values()].some((v) => v.verdict === "refused")) {
      return undefined;
   }
   const reached = [...relationsReached(query, contents)].sort();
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
