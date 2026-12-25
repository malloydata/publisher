// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One handle's binding (docs/inputs.md, §3, the binding record): the type
 * the refusal provider (refusal.ts) and a load's inputs share. A leaf
 * module, so it imports nothing of the inputs modules.
 */

import type { components } from "../../api";

type LoadFinding = components["schemas"]["LoadFinding"];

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

/**
 * The verdicts a host's binding record set (docs/inputs.md, §3, I13), each
 * with the refusal this server's own check had reached for its handle when
 * the record covered it, or null. Kept by identity: a check that does not
 * finish carries a verdict on as the same object, so what set it carries
 * with it. In memory only: a stored check holds no host's refusal.
 */
const recordedVerdicts = new WeakMap<InputVerdict, InputVerdict | null>();

/** Mark `verdict` as one a host's binding record set. */
export function markRecorded(verdict: InputVerdict): InputVerdict {
   recordedVerdicts.set(verdict, null);
   return verdict;
}

/**
 * `recorded` (a host's verdict) set on a handle whose verdict was `before`:
 * a host's refusal over a refusal this server's own check reached keeps
 * that refusal beneath it, since the server's finding governs its own
 * re-check ({@link ownRefusalOf}).
 */
export function coverVerdict(
   recorded: InputVerdict,
   before: InputVerdict | undefined,
): InputVerdict {
   const own =
      recorded.verdict === "refused" && before
         ? ownRefusalOf(before)
         : undefined;
   if (!own) return recorded;
   const covering = { ...recorded };
   recordedVerdicts.set(covering, own);
   return covering;
}

/**
 * The refusal this server's own check reached for a handle whose verdict is
 * `verdict`, or undefined: a host's verdict holds one only when it covered
 * one ({@link coverVerdict}).
 */
export function ownRefusalOf(verdict: InputVerdict): InputVerdict | undefined {
   if (recordedVerdicts.has(verdict)) {
      return recordedVerdicts.get(verdict) ?? undefined;
   }
   return verdict.verdict === "refused" ? verdict : undefined;
}

/**
 * Whether `verdict` refuses its handle only until a check reads it: no
 * check found anything wrong with it.
 */
export function awaitsCheck(verdict: InputVerdict): boolean {
   return (
      verdict.verdict === "refused" &&
      verdict.findings.length > 0 &&
      verdict.findings.every((f) => f.code === "load-check-incomplete")
   );
}

/**
 * Whether `after` refuses a handle `before` did not: what a query-started
 * re-check must find to count as drift, not the query's own mistake. A
 * version that already held a refusal, re-checked to the same refusals,
 * found nothing new (docs/inputs.md, §4, "At query time").
 */
export function refusesAnyNew(
   before: ReadonlyMap<string, InputVerdict> | undefined,
   after: ReadonlyMap<string, InputVerdict> | undefined,
): boolean {
   for (const [key, verdict] of after ?? []) {
      if (
         verdict.verdict === "refused" &&
         before?.get(key)?.verdict !== "refused"
      ) {
         return true;
      }
   }
   return false;
}

/** One thing an extract's describe found at its origin (docs/extracts.md, "Findings"). */
interface OriginCheckFinding {
   code: string;
   message: string;
   why?: string;
   detail?: string;
   fix?: components["schemas"]["ExtractFix"][];
}

/** What a version's last binding check found. */
export interface InputCheckState {
   /** When the check ended (ISO 8601). */
   checkedAt: string;
   /** The contract it held the inputs to (`contractIdentity`, check_state.ts); absent for a version with none. */
   contract?: string;
   findings: LoadFinding[];
   /** The inputs it read, by `inputKey`; absent when nothing was checked. */
   checked?: string[];
   /** The `.sql()` inputs a check has ever read here under this contract, by `inputKey`; absent for none. */
   read?: string[];
   /** Each input's verdict; absent when nothing is refused (`refuseOnDrift` off). */
   verdicts?: InputVerdict[];
   /** What each extract's describe found, by the extract's address: none, when it found nothing. */
   extracts: Record<string, OriginCheckFinding[]>;
}
