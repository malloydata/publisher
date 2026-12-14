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
 * with it. In memory only, like the verdicts themselves.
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
