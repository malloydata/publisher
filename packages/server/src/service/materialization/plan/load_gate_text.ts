// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one text a package's invalid materialization annotations fail with,
 * read off a derived build plan: the load gate, the run's guard over the
 * files on disk, and a connection edit's re-derivation all read it here, so
 * the three never disagree on what is invalid.
 *
 * It carries the `#@ persist name=` values the raw model text refuses, every
 * `malformed` finding, two sources an author's `name=` puts on one table,
 * the invalid incremental declarations, and each model's invalid
 * annotations and misspelled routes, each line with its code.
 */

import type { AnnotationFields } from "../domain/types";
import {
   codedLine,
   MATERIALIZATION_TABLE_COLLISION_CODE,
   MATERIALIZE_INVALID_CODE,
   MATERIALIZE_VIEW_INVALID_CODE,
   PERSIST_INVALID_CODE,
   PERSIST_VIEW_INVALID_CODE,
   type AnnotationFinding,
   type PackageAnnotationFinding,
} from "../../core/annotations/annotation_reader";
import type { components } from "../../../api";
import {
   isPersistedResultSourceID,
   type MaterializePlan,
} from "../domain/table_plans";
import { resultOfBuildName } from "../domain/table_name";
import { refusalCodesOf } from "./refusal";
import {
   authorNameOf,
   describeMembers,
   membersOnOneTable,
   persistTableTarget,
} from "./eligibility_collect";
import type { IncrementalDeclaration } from "../domain/incremental";
import type { FreshnessFacts } from "../domain/freshness_facts";
import {
   freshnessCheckFindings,
   type CheckedMaterialization,
   type FreshnessCheckFinding,
   type IndexFreshnessFact,
   type PolicyBoundExtract,
   type ScheduleGap,
} from "./freshness_checks";
import type {
   ModelGateLines,
   PersistedQueryName,
   PersistedViewName,
   PersistNameProblem,
} from "../domain/package_plan";
import {
   incrementalPolicyRejections,
   writtenDeclarationRejections,
   type IncrementalPolicySource,
} from "./incremental_policy";

type BuildPlan = components["schemas"]["BuildPlan"];

/**
 * What the gate text reads of a derived plan (a `PackagePlan`, or the load's
 * own plan with the models' lines): the same fields on every path.
 */
interface GatedPlan {
   plan: BuildPlan | null;
   annotationFindings: readonly PackageAnnotationFinding[];
   incrementalDeclarations: Readonly<Record<string, IncrementalDeclaration>>;
   materializePlans?: Readonly<Record<string, MaterializePlan>>;
   /** Each persisted view's build source, named as its author wrote it. */
   persistedViews?: Readonly<Record<string, PersistedViewName>>;
   /** Each persisted named query's build source, with its spelling. */
   persistedQueries?: Readonly<Record<string, PersistedQueryName>>;
   /** The models' own lines, as the plan collected them from the files. */
   modelGateLines?: Partial<ModelGateLines>;
   /** What the freshness checks read beside the plan. */
   freshnessFacts?: FreshnessFacts;
}

/** How this deployment judges the plan. */
interface GateJudgement {
   /** A published version of a `scope: "version"` package. */
   versionScoped: boolean;
}

/** Where a finding is: `model.malloy line 3: `, the parts that are known. */
function findingWhere(finding: PackageAnnotationFinding): string {
   const line = finding.at ? `line ${finding.at.range.start.line + 1}` : "";
   const where = [finding.model, line].filter(Boolean).join(" ");
   return where ? `${where}: ` : "";
}

/** Each `malformed` finding as a load failure's line, with its code. */
export function invalidFindingLines(
   findings: readonly PackageAnnotationFinding[],
): string[] {
   return findings
      .filter((finding) => finding.outcome === "malformed")
      .map((finding) =>
         codedLine(
            `${findingWhere(finding)}${finding.message}` +
               (finding.rewrite ? `; ${finding.rewrite}` : ""),
            finding.code,
         ),
      );
}

export interface PersistedResultNames {
   persistedViews?: Readonly<Record<string, { spelling?: "materialize" }>>;
   persistedQueries?: Readonly<Record<string, { spelling?: "materialize" }>>;
}

/**
 * The not-built code of a planned source: a `#(materialize)` source's
 * (`materialize`), a persisted view's or a query's in the spelling its
 * author declared it with ({@link refusalCodesOf}), or a
 * `#@ persist` source's.
 */
export function refusalCodeOf(
   sourceID: string,
   name: string,
   names: PersistedResultNames = {},
   materialize = false,
): string {
   const leg = isPersistedResultSourceID(sourceID)
      ? resultOfBuildName(name)?.leg
      : undefined;
   return refusalCodesOf(
      materialize ? "materialize" : (leg ?? "persist"),
      leg &&
         names[leg === "view" ? "persistedViews" : "persistedQueries"]?.[
            sourceID
         ]?.spelling,
   ).notBuilt;
}

/**
 * Within-package persist-target COLLISIONS: distinct sources (by
 * `sourceEntityId`) an author's `name=` puts on one physical table in one
 * destination (persistTableTarget, tableNamesMeet), where each build would
 * overwrite the other. Imports of the same source are not flagged. Each
 * carries the not-built code its sources are refused under when the
 * deployment opts out.
 */
export function planCollisions(
   plan: BuildPlan | null,
   materializePlans: Readonly<Record<string, MaterializePlan>> | undefined,
   versionScoped: boolean,
   names: PersistedResultNames = {},
): {
   /** The opt-out's warning: each refused alone and answered live. */
   message: string;
   /** The load failure's line, when enforced. */
   enforced: string;
   code: string;
   subject: string;
}[] {
   type Member = {
      address: string;
      name: string;
      model?: string;
      written?: string;
      kind: string;
   };
   const targets = new Map<
      string,
      { name: string; destination: string; members: Member[] }
   >();
   for (const [sourceID, source] of Object.entries(plan?.sources ?? {})) {
      const materialize = materializePlans?.[sourceID];
      const target = persistTableTarget(
         source.annotationFields ?? {},
         source.name,
         source.connectionName,
         {
            ...(materialize ? { defaulted: !!materialize.nameDefaulted } : {}),
            ...(source.dialect ? { dialect: source.dialect } : {}),
            ...(versionScoped ? { versionScoped: true } : {}),
            identity: sourceID,
         },
      );
      const bucket = targets.get(target.key) ?? {
         name: target.name,
         destination: target.destination,
         members: [],
      };
      // One member per content address: identical-content imports are one
      // source.
      if (!bucket.members.some((m) => m.address === source.sourceEntityId)) {
         bucket.members.push({
            address: source.sourceEntityId,
            name: authorNameOf(sourceID, source.name),
            ...(source.modelPath ? { model: source.modelPath } : {}),
            ...(target.written !== undefined
               ? { written: target.written }
               : {}),
            kind: refusalCodeOf(sourceID, source.name, names, !!materialize),
         });
      }
      targets.set(target.key, bucket);
   }
   const out: {
      message: string;
      enforced: string;
      code: string;
      subject: string;
   }[] = [];
   for (const { name, destination, members } of targets.values()) {
      const colliding = membersOnOneTable(members);
      if (colliding.length < 2) continue;
      const kinds = new Set(colliding.map((m) => m.kind));
      const what =
         // Either spelling: `#@ persist` on a source is `#(materialize)`.
         `Stored sources ${describeMembers(colliding)} all resolve ` +
         `to the same materialized table "${name}" on connection ` +
         `"${destination}". Distinct sources must not share a physical ` +
         `target — the second build would overwrite the first, and a ` +
         `serve binding or GC drop for one would affect the other, so `;
      out.push({
         // Refused alone under the opt-out: a view's or a query's own
         // not-built code when every member is one, else a source's.
         code:
            kinds.size === 1
               ? [...kinds][0]
               : refusalCodesOf("persist").notBuilt,
         subject: colliding.map((m) => m.name).sort()[0],
         message:
            `${what}none is built or served from it and queries on them are ` +
            `answered live. Give each a distinct #(materialize) name=.`,
         enforced:
            `${what}the package does not load until each has a distinct ` +
            `#(materialize) name=.`,
      });
   }
   return out;
}

/** The incremental gate's inputs, one per planned source that declares one. */
export function incrementalPolicySourcesOf(
   plan: BuildPlan | null,
   declarations: Readonly<Record<string, IncrementalDeclaration>>,
   materializePlans: Readonly<Record<string, MaterializePlan>> | undefined,
   persistedViews: Readonly<Record<string, PersistedViewName>> = {},
): IncrementalPolicySource[] {
   return policySourcesOf(
      plan?.sources ?? {},
      declarations,
      materializePlans,
      persistedViews,
   );
}

/**
 * The gate's inputs for the sources a plan refuses that declare one: a
 * refused source is not built, so only its declaration's own keys are
 * judged ({@link writtenDeclarationRejections}), and an incoherent one fails
 * the load whatever refused the source.
 */
function refusedPolicySourcesOf(
   plan: BuildPlan | null,
   declarations: Readonly<Record<string, IncrementalDeclaration>>,
   materializePlans: Readonly<Record<string, MaterializePlan>> | undefined,
   persistedViews: Readonly<Record<string, PersistedViewName>> = {},
): IncrementalPolicySource[] {
   return policySourcesOf(
      Object.fromEntries(
         Object.entries(plan?.refusedSources ?? {}).filter(
            ([sourceID]) => !plan?.sources?.[sourceID],
         ),
      ),
      declarations,
      materializePlans,
      persistedViews,
   );
}

function policySourcesOf(
   sources: Readonly<
      Record<
         string,
         {
            name: string;
            modelPath?: string;
            dialect?: string;
            annotationFields?: AnnotationFields;
            sourceEntityId?: string;
         }
      >
   >,
   declarations: Readonly<Record<string, IncrementalDeclaration>>,
   materializePlans: Readonly<Record<string, MaterializePlan>> | undefined,
   persistedViews: Readonly<Record<string, PersistedViewName>>,
): IncrementalPolicySource[] {
   return Object.entries(sources)
      .filter(([sourceID]) => declarations[sourceID])
      .map(([sourceID, source]) => ({
         ...(persistedViews[sourceID] ?? { sourceName: source.name }),
         invalidCode: persistedViews[sourceID]
            ? persistedViews[sourceID].spelling === "materialize"
               ? MATERIALIZE_VIEW_INVALID_CODE
               : PERSIST_VIEW_INVALID_CODE
            : materializePlans?.[sourceID]
              ? MATERIALIZE_INVALID_CODE
              : PERSIST_INVALID_CODE,
         ...(source.modelPath ? { modelPath: source.modelPath } : {}),
         ...(source.dialect ? { dialect: source.dialect } : {}),
         // So the gate can spot two sources resolving to one table.
         ...(source.sourceEntityId !== undefined
            ? { sourceEntityId: source.sourceEntityId }
            : {}),
         declaration: declarations[sourceID],
      }));
}

/**
 * The invalid incremental declarations, one line each with its route's code:
 * every rule for a planned source, and the declaration's own keys for a
 * refused one.
 */
function incrementalGateLines(
   sources: readonly IncrementalPolicySource[],
   refused: readonly IncrementalPolicySource[] = [],
): string[] {
   const coded = (source: IncrementalPolicySource) => (m: string) =>
      codedLine(m, source.invalidCode ?? PERSIST_INVALID_CODE);
   return [
      ...sources.flatMap((source) =>
         incrementalPolicyRejections([source]).map(coded(source)),
      ),
      ...refused.flatMap((source) =>
         writtenDeclarationRejections(source).map(coded(source)),
      ),
   ];
}

export function collisionGateLines(
   collisions: readonly { enforced: string }[],
): string[] {
   return collisions.map((c) =>
      codedLine(c.enforced, MATERIALIZATION_TABLE_COLLISION_CODE),
   );
}

/**
 * The freshness checks over a derived plan (plan/freshness_checks.ts): the
 * `enforceable` ones fail the publish and the load
 * ({@link freshnessGateLines}); a structural chain link stays a warning.
 */
export function freshnessGateFindings(
   gated: Pick<GatedPlan, "plan" | "freshnessFacts">,
   materialization: CheckedMaterialization | null | undefined,
   indexes: readonly IndexFreshnessFact[] = [],
   scheduleGap?: ScheduleGap,
   /** See the checks' `underPolicy`: judge `materialization` as proposed. */
   underPolicy = false,
   /** See the checks' `extracts`. */
   extracts: readonly PolicyBoundExtract[] = [],
): FreshnessCheckFinding[] {
   return freshnessCheckFindings({
      underPolicy,
      extracts,
      ...(scheduleGap ? { scheduleGap } : {}),
      plan: gated.plan,
      ...(gated.freshnessFacts ? { facts: gated.freshnessFacts } : {}),
      indexes,
      materialization: materialization ?? null,
   });
}

/**
 * The freshness findings that fail the publish and the load, one coded line
 * each: every `enforceable` one. A structural chain link is not among them;
 * it stays a package warning.
 */
export function freshnessGateLines(
   findings: readonly FreshnessCheckFinding[],
): string[] {
   return findings
      .filter((f) => f.enforceable)
      .map((f) =>
         codedLine(
            // Located as every other gate line is, by its model, which
            // a package compile reads back off the `<model>.malloy: `
            // prefix.
            f.model && !f.message.startsWith(`${f.model}: `)
               ? `${f.model}: ${f.message}`
               : f.message,
            f.code,
         ),
      );
}

/**
 * The load-failure text of a derived plan, or "" when it is valid. The one
 * text the load, a run's guard, a re-derivation and a package compile read.
 */
export function loadGateText(
   gated: GatedPlan,
   judgement: GateJudgement,
): string {
   return withNameProblems(gated.modelGateLines?.nameProblems ?? [], [
      ...invalidFindingLines(gated.annotationFindings),
      ...collisionGateLines(
         planCollisions(
            gated.plan,
            gated.materializePlans,
            judgement.versionScoped,
            gated,
         ),
      ),
      ...incrementalGateLines(
         incrementalPolicySourcesOf(
            gated.plan,
            gated.incrementalDeclarations,
            gated.materializePlans,
            gated.persistedViews,
         ),
         refusedPolicySourcesOf(
            gated.plan,
            gated.incrementalDeclarations,
            gated.materializePlans,
            gated.persistedViews,
         ),
      ),
      ...(gated.modelGateLines?.nearMiss ?? []),
   ]);
}

/**
 * `lines` with the raw text's `name=` problems first, less the plan's own
 * line for a name the raw text already reports unsafe: one line per mistake.
 * The raw value is as written, escapes included; the plan names the value
 * the tag parser read, so both spellings are matched. Only a plan line the
 * raw text already reports is dropped, so the text still fails closed.
 */
export function withNameProblems(
   problems: readonly PersistNameProblem[],
   lines: readonly string[],
): string {
   const unsafe = problems.flatMap((p) =>
      p.unsafeValue === undefined
         ? []
         : [p.unsafeValue, unescapedTagValue(p.unsafeValue)].map(
              (value) => `its name= "${value}" is not a plain identifier path`,
           ),
   );
   return [
      ...problems.map((p) => p.line),
      ...lines
         .filter(Boolean)
         .join("\n")
         .split("\n")
         .filter((line) => !unsafe.some((u) => line.includes(u))),
   ]
      .filter(Boolean)
      .join("\n");
}

/** A quoted tag value as the tag parser reads it: each backslash escape replaced by the character it escapes. */
function unescapedTagValue(raw: string): string {
   return raw.replace(/\\(.)/g, "$1");
}

/**
 * One model's misspelled materialization routes and directives, one line
 * each with its code (annotation_near_miss); every other near miss only
 * warns.
 */
export function nearMissGateLines(
   modelPath: string,
   findings: readonly AnnotationFinding[],
): string[] {
   return findings
      .filter((f) => f.outcome === "malformed")
      .map((f) =>
         codedLine(
            `${modelPath}${f.at ? ` line ${f.at.range.start.line + 1}` : ""}: ${f.message}; ${f.rewrite}`,
            f.code,
         ),
      );
}
