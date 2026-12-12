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

import { inputKey } from "../governance/ir/column_reads";
import type { InputContract, VersionContract } from "./contract";
import { statusFinding, type LoadFinding } from "./binding_check";

/** Why a handle is bound as it is (docs/inputs.md, §3, the binding record). */
export type BindingReason =
   | "fixture"
   | "provider"
   | "environment"
   | "runtime-default"
   | "refused"
   | "healed";

/** One handle's binding: bound, or refused with the findings that refused it. */
export interface InputVerdict {
   connectionName: string;
   handle: string;
   verdict: "bound" | "refused";
   reason: BindingReason;
   /** The error findings that refused it; empty when bound. */
   findings: LoadFinding[];
   /** When this verdict was reached (ISO 8601). */
   at: string;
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
 * not finish keeps its `previous` verdict (bound, when it had none). A
 * handle refused before and passing now is `healed`.
 */
export function verdictsOf(
   contract: VersionContract,
   findings: readonly LoadFinding[],
   previous: ReadonlyMap<string, InputVerdict> | undefined,
   at: Date,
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
               before?.verdict === "refused" && !incomplete.has(key)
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
      const key = relationKey(value);
      if (key) reached.add(key);
      // A source named by reference: a named query's, a refinement's.
      const ref = value.structRef;
      if (typeof ref === "string" && contents && !named.has(ref)) {
         named.add(ref);
         visit(contents[ref], depth + 1);
      }
      for (const [field, child] of Object.entries(value)) {
         // A location or annotation never names a relation.
         if (field === "location" || field === "annotation") continue;
         if (isObj(child)) visit(child, depth + 1);
      }
   };
   visit(root, 0);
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
