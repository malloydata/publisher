// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a tolerant load refused, one finding per refused part
 * (docs/schema-drift.md, section 2): a problem in the shared check format
 * with `scope`, `cause`, `phase`, `detectedAt` and `id` added. `message`,
 * `why`, `fix` and `location` name files, sources, queries and fields as the
 * model writes them; physical names and the dependency are only in `detail`,
 * which operator surfaces carry and a caller's copy ({@link callerFinding})
 * drops.
 */
import { createHash } from "crypto";
import type { components } from "../api";

export type LoadFinding = components["schemas"]["LoadFinding"];
export type LoadFindingScope = LoadFinding["scope"];
export type LoadFindingCause = LoadFinding["cause"];
export type LoadFindingDetail = NonNullable<LoadFinding["detail"]>;
export type LoadFindingLocation = NonNullable<LoadFinding["location"]>;

/** The `load-` codes (docs/schema-drift.md, "Codes"). */
export const LOAD_FINDING_CODES = [
   "load-compile-failed",
   "load-table-missing",
   "load-table-unreadable",
   "load-connection-unavailable",
   "load-import-refused",
   "load-dependency-refused",
   "load-gate-compare-changed",
   "load-type-changed",
   "load-refusal-unbounded",
   "load-curation-refused",
   "load-nothing-servable",
] as const;

export type LoadFindingCode = (typeof LOAD_FINDING_CODES)[number];

/** The parts of a finding its `id` is computed from, besides where it was loaded. */
export interface FindingIdentity {
   environment: string;
   package: string;
   versionId: string | undefined;
   scope: LoadFindingScope;
   code: string;
   /** The refused part's canonical name: source, `source.view`, query, file, extract target or package. */
   subject: string;
   location?: LoadFindingLocation;
   /** The connection's name, for a finding about a connection. */
   connection?: string;
}

/**
 * The finding's `id`: the first 16 hex characters of the SHA-256 of the
 * eleven-element JSON array the design fixes, serialized with no whitespace
 * and non-ASCII written as itself (what `JSON.stringify` produces). An absent
 * value is `null` in its position, so the array always has eleven elements.
 */
export function loadFindingId(identity: FindingIdentity): string {
   const location = identity.location;
   const array = [
      identity.environment,
      identity.package,
      identity.versionId ?? null,
      identity.scope,
      identity.code,
      identity.subject,
      location?.file ?? null,
      location?.line ?? null,
      location?.character ?? null,
      location?.column ?? null,
      identity.connection ?? null,
   ];
   return createHash("sha256")
      .update(JSON.stringify(array), "utf8")
      .digest("hex")
      .slice(0, 16);
}

/** The finding as a caller reads it (a 409 body, `get_context`): no `detail`. */
export function callerFinding(finding: LoadFinding): LoadFinding {
   // eslint-disable-next-line @typescript-eslint/no-unused-vars
   const { detail, ...rest } = finding;
   return rest;
}

/** The sentence `/status` `degraded` and the load log carry for a version's findings. */
export function degradedMessage(
   packageName: string,
   versionId: string | undefined,
   findings: readonly LoadFinding[],
): string {
   const refused = findings.filter((f) => f.severity === "error");
   const baseline = findings.some((f) => f.code === "baseline-from-first-load")
      ? `; ${versionId !== undefined ? `${packageName} ${versionId}` : packageName}'s column baseline is its first load's (baseline-from-first-load)`
      : "";
   if (refused.length === 0) {
      return baseline.slice(2);
   }
   const parts = refused.map((f) => {
      const what = f.location?.sourceName
         ? `source ${f.location.sourceName}`
         : f.location?.queryName
           ? `query ${f.location.queryName}`
           : f.scope === "extract"
             ? `extract ${f.location?.target ?? ""}`.trimEnd()
             : f.scope === "model"
               ? "model"
               : f.scope;
      return f.location?.file ? `${what} (${f.location.file})` : what;
   });
   const subject =
      versionId !== undefined ? `${packageName} ${versionId}` : packageName;
   const count = refused.length;
   return (
      `${count} part${count === 1 ? "" : "s"} of ${subject} ` +
      `${count === 1 ? "is" : "are"} refused: ${parts.join(", ")}` +
      baseline
   );
}

/** The distinct codes of `findings`, in first-seen order. */
export function findingCodes(findings: readonly LoadFinding[]): string[] {
   return [...new Set(findings.map((f) => f.code))];
}
