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
