// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one name a gate refusal takes on every mechanism: a declaration
 * refused for a row-level gate is named by the gate's kind, whichever
 * planner refused it (a `#@ persist` or `#(materialize)` source, a rollup, a
 * persisted view or query).
 *
 * | Gates that refused it                     | `reason`        |
 * | ----------------------------------------- | --------------- |
 * | any row filter (`#(access_filter)`)        | `access_filter` |
 * | only locks (`#(authorize)`), or unreadable | `authorize`     |
 *
 * A row filter wins over a lock: it is the gate a table holding every
 * caller's rows could not keep. A gate that cannot be read is named a lock,
 * as the gate walk fails closed to a deny.
 *
 * An extract whose copied query part reads a gate or a given is refused
 * under its own finding code, {@link EXTRACT_GATE_REFUSAL}, whatever the
 * gate's kind: the copy is built for no caller, so it is refused at load
 * before any caller asks (gate_policy.ts, `extractKeepsGate`).
 *
 * Pure.
 */

import type { RefusedReason } from "./types";

/** The finding code of an extract refused for a gate or given its copied query part reads. */
export const EXTRACT_GATE_REFUSAL = "extract-caller-dependent";

/** The two names a gate refusal takes. */
export type GateRefusalReason = Extract<
   RefusedReason,
   "access_filter" | "authorize"
>;

/**
 * The refusal reason for a declaration refused for the gates on these
 * routes (each gate's annotation route: `access_filter` or `authorize`).
 */
export function gateRefusalReason(
   routes: Iterable<string | undefined>,
): GateRefusalReason {
   for (const route of routes) {
      if (route === "access_filter") return "access_filter";
   }
   return "authorize";
}

/**
 * The gate a refusal's `reason` names, as its message names it, so the prose
 * never names one kind of gate while the reason carries the other.
 */
export function gateKindName(reason: GateRefusalReason): string {
   return reason === "access_filter" ? "#(access_filter)" : "#(authorize)";
}

/**
 * Every gate kind on these routes, as a message names them: `#(access_filter)`,
 * `#(authorize)`, or `#(access_filter) and an #(authorize)` when both are
 * there, so an author who fixes one is not then refused for the other. Read
 * after "an" and before "gate". Routes as {@link gateRefusalReason} reads
 * them; none reads as a lock. `code` quotes each kind in backticks.
 */
export function gateKindsName(
   routes: Iterable<string | undefined>,
   code = false,
): string {
   let filter = false;
   let lock = false;
   for (const route of routes) {
      if (route === "access_filter") filter = true;
      else lock = true;
   }
   const kinds = [
      ...(filter ? [gateKindName("access_filter")] : []),
      ...(lock || !filter ? [gateKindName("authorize")] : []),
   ];
   const quoted = kinds.map((k) =>
      // malloy-text: an annotation name quoted in a message, not Malloy
      code ? `\`${k}\`` : k,
   );
   return quoted.join(" and an ");
}
