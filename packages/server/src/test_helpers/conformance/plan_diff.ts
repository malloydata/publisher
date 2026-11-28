// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan-diff classifier: two snapshots of one package's build plan (the
 * base Publisher's and the candidate's, `plan_snapshot.ts`) compared fact by
 * fact, keyed by `sourceID`, and each difference classed as one of the
 * changes the native `#@ persist` planner is expected to make, or as
 * `unexpected`.
 *
 * The expected classes are the persist-v2 design's E1 to E9
 * (its "The plan-diff" section; scripts/README.md lists them). Every other
 * difference is a bug until shown otherwise: a moved address, compiler key,
 * SQL, table name or edge; a changed refusal reason; a new or missing
 * finding; a plan or load that fails on one side only.
 *
 * Two plans from the same planner differ in nothing, so before the planner
 * changes a clean diff is the empty list.
 */

import type {
   PlanSnapshot,
   SnapshotFinding,
   SnapshotSource,
} from "./plan_snapshot";

/** The classes a difference can take. */
export const DIFF_CLASSES = [
   "E1_inherited_only_left_plan",
   "E2_materialize_on_inherited_planned",
   "E3_shared_address_advisory_gone",
   "E4_omission_code_renamed",
   "E5_not_materializable_on_declarer_only",
   "E6_base_unrefused",
   "E7_persist_over_materialize_planned",
   "E8_sql_upstream_stored",
   "E9_preaggregate_warning_text",
   "unexpected",
] as const;

export type DiffClass = (typeof DIFF_CLASSES)[number];

/** One difference. `sourceID` names a source, a file, or a finding's subject. */
export interface DiffRow {
   sourceID: string;
   class: DiffClass;
   detail: string;
}

/** The facts compared on a source both plans hold, each a move when it differs. */
const SOURCE_FACTS: (keyof SnapshotSource)[] = [
   "origin",
   "kind",
   "modelPath",
   "sourceEntityId",
   "compilerKey",
   "sql",
   "tableName",
   "annotationFields",
   "freshness",
   "refresh",
   "gate",
];

const same = (a: unknown, b: unknown) =>
   JSON.stringify(a ?? null) === JSON.stringify(b ?? null);

/** Diff `base` against `candidate`. Rows are sorted by sourceID, then class. */
export function diffPlans(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): DiffRow[] {
   const rows: DiffRow[] = [];
   if (base.loadFailed !== candidate.loadFailed) {
      rows.push({
         sourceID: "",
         class: "unexpected",
         detail: `the load ${base.loadFailed ? "failed" : "succeeded"} on the base and ${candidate.loadFailed ? "failed" : "succeeded"} on the candidate`,
      });
   }
   if (base.planUnavailable !== candidate.planUnavailable) {
      rows.push({
         sourceID: "",
         class: "unexpected",
         detail: `the build plan is ${base.planUnavailable ? "unavailable" : "available"} on the base and ${candidate.planUnavailable ? "unavailable" : "available"} on the candidate`,
      });
   }
   const e1Addresses = new Set<string>();
   diffSources(base, candidate, rows, e1Addresses);
   diffRefusals(base, candidate, rows);
   diffOmissions(base, candidate, rows);
   diffFindings(base, candidate, rows, e1Addresses);
   return rows.sort(
      (a, b) =>
         a.sourceID.localeCompare(b.sourceID) ||
         a.class.localeCompare(b.class) ||
         a.detail.localeCompare(b.detail),
   );
}

/** Whether `rows` holds only expected classes. */
export function onlyExpected(rows: readonly DiffRow[]): boolean {
   return rows.every((r) => r.class !== "unexpected");
}

function diffSources(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: DiffRow[],
   e1Addresses: Set<string>,
): void {
   const retained = new Set(
      Object.entries(candidate.sources)
         .filter(([id]) => id in base.sources)
         .map(([, s]) => s.sourceEntityId),
   );
   for (const [id, b] of Object.entries(base.sources)) {
      const c = candidate.sources[id];
      if (c) {
         diffSource(id, b, c, base, candidate, rows);
         continue;
      }
      if (b.origin === "persist" && retained.has(b.sourceEntityId)) {
         e1Addresses.add(b.sourceEntityId);
         rows.push({
            sourceID: id,
            class: "E1_inherited_only_left_plan",
            detail: `left the plan; its address ${b.sourceEntityId} is still held by a retained source`,
         });
      } else if (candidate.refused[id] || isOmitted(candidate, id)) {
         // Reported by the refusal or omission diff.
      } else {
         rows.push({
            sourceID: id,
            class: "unexpected",
            detail: `planned on the base (${b.origin}) and absent on the candidate`,
         });
      }
   }
   for (const [id, c] of Object.entries(candidate.sources)) {
      if (id in base.sources) continue;
      const refusal = base.refused[id];
      if (refusal?.reason === "inherited_persist" && c.origin !== "persist") {
         rows.push({
            sourceID: id,
            class: "E2_materialize_on_inherited_planned",
            detail: `refused inherited_persist on the base, planned as ${c.origin} on the candidate`,
         });
      } else if (
         refusal?.reason === "upstream_table_unusable" &&
         c.origin === "persist" &&
         storageOf(c) !== undefined
      ) {
         rows.push({
            sourceID: id,
            class: "E7_persist_over_materialize_planned",
            detail: `refused upstream_table_unusable on the base, planned over its upstream's table on the candidate (reads ${c.dependsOn.join(", ") || "nothing"})`,
         });
      } else if (refusal?.message?.includes("it shares its table with")) {
         rows.push({
            sourceID: id,
            class: "E6_base_unrefused",
            detail: `refused on the base only through a source sharing its table (${refusal.reason}), planned on the candidate`,
         });
      } else if (isOmitted(base, id) || refusal) {
         rows.push({
            sourceID: id,
            class: "unexpected",
            detail: `${refusal ? `refused ${refusal.reason}` : "omitted"} on the base, planned on the candidate`,
         });
      } else {
         rows.push({
            sourceID: id,
            class: "unexpected",
            detail: `absent on the base, planned on the candidate (${c.origin})`,
         });
      }
   }
}

function diffSource(
   id: string,
   b: SnapshotSource,
   c: SnapshotSource,
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: DiffRow[],
): void {
   for (const fact of SOURCE_FACTS) {
      if (!same(b[fact], c[fact])) {
         rows.push({
            sourceID: id,
            class: "unexpected",
            detail: `${fact} moved: ${short(b[fact])} -> ${short(c[fact])}`,
         });
      }
   }
   // Edges are compared among the sources both plans hold.
   const held = (s: string) => s in base.sources && s in candidate.sources;
   const before = new Set(b.dependsOn.filter(held));
   const after = new Set(c.dependsOn.filter(held));
   for (const edge of after) {
      if (before.has(edge)) continue;
      const upstream = candidate.sources[edge];
      rows.push(
         upstream?.sqlSelect && upstream.origin === "persist"
            ? {
                 sourceID: id,
                 class: "E8_sql_upstream_stored",
                 detail: `a new edge to the persisted .sql() source ${edge}`,
              }
            : upstream && upstream.origin !== "persist" && storageOf(c)
              ? {
                   sourceID: id,
                   class: "E7_persist_over_materialize_planned",
                   detail: `a new edge to the ${upstream.origin} table ${edge}`,
                }
              : {
                   sourceID: id,
                   class: "unexpected",
                   detail: `a new edge to ${edge}`,
                },
      );
   }
   for (const edge of before) {
      if (!after.has(edge)) {
         rows.push({
            sourceID: id,
            class: "unexpected",
            detail: `lost its edge to ${edge}`,
         });
      }
   }
}

function diffRefusals(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: DiffRow[],
): void {
   for (const [id, b] of Object.entries(base.refused)) {
      const c = candidate.refused[id];
      if (c) {
         if (c.reason !== b.reason) {
            rows.push({
               sourceID: id,
               class: "unexpected",
               detail: `refusal reason changed: ${b.reason} -> ${c.reason}`,
            });
         }
         continue;
      }
      // A base refusal the candidate plans is classed by the source diff.
      if (id in candidate.sources) continue;
      rows.push({
         sourceID: id,
         class: "unexpected",
         detail: `refused ${b.reason} on the base, neither planned nor refused on the candidate`,
      });
   }
   for (const [id, c] of Object.entries(candidate.refused)) {
      if (id in base.refused) continue;
      const wasPlanned = base.sources[id];
      rows.push(
         wasPlanned &&
            (c.reason === "upstream_table_unusable" ||
               c.reason === "generated_build_failed") &&
            wasPlanned.dependsOn.length === 0
            ? {
                 sourceID: id,
                 class: "E8_sql_upstream_stored",
                 detail: `planned on the base, refused ${c.reason} at plan on the candidate (over a persisted .sql() source)`,
              }
            : {
                 sourceID: id,
                 class: "unexpected",
                 detail: `${wasPlanned ? "planned" : "absent"} on the base, refused ${c.reason} on the candidate`,
              },
      );
   }
}

function diffOmissions(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: DiffRow[],
): void {
   const keyed = (s: PlanSnapshot) =>
      new Map<string, string>([
         ...s.omittedSources.map((o) => [o.sourceID, o.reason] as const),
         ...s.omittedFiles.map((o) => [`file:${o.file}`, o.reason] as const),
      ]);
   const b = keyed(base);
   const c = keyed(candidate);
   const label = (k: string) => k.replace(/^file:/, "");
   for (const [k, reason] of b) {
      const now = c.get(k);
      if (now === reason) continue;
      if (
         reason === "v1_build_companion_failed" &&
         now === "persist_companion_failed"
      ) {
         rows.push({
            sourceID: label(k),
            class: "E4_omission_code_renamed",
            detail:
               "v1_build_companion_failed is reported as persist_companion_failed",
         });
         continue;
      }
      rows.push({
         sourceID: label(k),
         class: "unexpected",
         detail: now
            ? `omission reason changed: ${reason} -> ${now}`
            : `omitted (${reason}) on the base only`,
      });
   }
   for (const [k, reason] of c) {
      if (b.has(k)) continue;
      rows.push({
         sourceID: label(k),
         class: "unexpected",
         detail: `omitted (${reason}) on the candidate only`,
      });
   }
}

const findingKey = (f: SnapshotFinding) =>
   [f.code, f.subject ?? "", f.message].join("\u0000");

function diffFindings(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: DiffRow[],
   e1Addresses: ReadonlySet<string>,
): void {
   const b = new Map(base.findings.map((f) => [findingKey(f), f]));
   const c = new Map(candidate.findings.map((f) => [findingKey(f), f]));
   const onlyBase = [...b].filter(([k]) => !c.has(k)).map(([, f]) => f);
   const onlyCandidate = [...c].filter(([k]) => !b.has(k)).map(([, f]) => f);
   const subjectOf = (f: SnapshotFinding) =>
      f.subject ?? /"([^"]+)"/.exec(f.message)?.[1] ?? "";
   const candidateKeepsNotMaterializable = candidate.findings.some(
      (f) => f.code === "persist-not-materializable",
   );
   const rewordedPreaggregate = new Set<SnapshotFinding>();
   for (const f of onlyBase) {
      if (f.code === "deprecated-preaggregate-annotation") {
         const reworded = onlyCandidate.find(
            (g) => g.code === f.code && g.subject === f.subject,
         );
         if (reworded) {
            rewordedPreaggregate.add(reworded);
            rows.push({
               sourceID: subjectOf(f),
               class: "E9_preaggregate_warning_text",
               detail: "the deprecation warning's text changed",
            });
            continue;
         }
      }
      if (
         f.code === "persist-not-materializable" &&
         candidate.loadFailed &&
         candidateKeepsNotMaterializable
      ) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E5_not_materializable_on_declarer_only",
            detail:
               "no longer raised on this source; the load still fails on the declaring source's finding",
         });
         continue;
      }
      if (
         f.code === "persist-incremental-shared-address" &&
         e1Addresses.size > 0
      ) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E3_shared_address_advisory_gone",
            detail:
               "the shared-address advisory is gone with the inherited-only source that shared",
         });
         continue;
      }
      rows.push({
         sourceID: subjectOf(f),
         class: "unexpected",
         detail: `finding on the base only: [${f.code}] ${short(f.message)}`,
      });
   }
   for (const f of onlyCandidate) {
      if (rewordedPreaggregate.has(f)) continue;
      rows.push({
         sourceID: subjectOf(f),
         class: "unexpected",
         detail: `finding on the candidate only: [${f.code}] ${short(f.message)}`,
      });
   }
}

function isOmitted(s: PlanSnapshot, sourceID: string): boolean {
   return s.omittedSources.some((o) => o.sourceID === sourceID);
}

function storageOf(s: SnapshotSource): string | undefined {
   const fields = s.annotationFields as { storage?: string } | undefined;
   return fields?.storage;
}

/** A value for a detail line: short, and never a whole SQL text. */
function short(value: unknown): string {
   const text = typeof value === "string" ? value : JSON.stringify(value);
   if (text === undefined) return "absent";
   return text.length > 120 ? `${text.slice(0, 117)}...` : text;
}
