// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Ratchets for what a scan can see of the binding rule
 * (docs/design/bindings.md): a model depends on contracts, not tables;
 * materialization alone decides whether a stored table or an extract still
 * serves a source; and everything else reads that decision from the binding.
 *
 * Counted, by file:
 * 1. Reads of the build plan: each read of a member of `PlanLifecycle`,
 *    `PackagePlan` or the API's `BuildPlan` that holds what was planned, and
 *    of a member that hands the plan out (`PLAN_ACCESSORS`), outside `plan/`
 *    (which makes the plan), `run/` (which builds it) and
 *    `plan_lifecycle.ts` (which holds it). Its state (stale, failed, what a
 *    connection edit unbound) is not counted.
 * 2. Outside `service/materialization/`, each use of a member that marks a
 *    plan stale or reports a table changed (`UNBINDERS`, by name), and each
 *    use of a known function that judges a match (`JUDGES`). `pin` is not a
 *    judge: it is how a query reads its bindings.
 * 3. Outside `service/materialization/`, each `buildManifest` handed to
 *    anything but the generation or run of one query's SQL (`SQL_CALLS`).
 *
 * A file's count must match exactly: more is a new departure from the rule,
 * and fewer must be lowered here so it cannot grow back. Where part of a
 * count is allowed for good, its `why` says so. `reports` names, uncounted,
 * the warnings, summaries and on-request answers that may read the plan.
 *
 * What this cannot see, and review must:
 * - a new judge, until it is added to `JUDGES`, or one taken from a module
 *   object (`b["addressMoved"]`, `await import(…)`);
 * - a call of a method that answers from the plan, until it is added to
 *   `PLAN_ACCESSORS`: only the read inside the method counts, and none does
 *   in `plan/` or `run/`;
 * - a plan taken whole (`{ ...plan }`, `Object.values(plan)`), or an options
 *   object that already holds a manifest, passed on whole;
 * - a site moved to another method of the same file;
 * - a judgement written by hand: two addresses or column lists compared, or
 *   a `dataAsOf` compared with the clock, with none of the known functions;
 * - a plan's rows, or a manifest under another name, once a caller has taken
 *   them out and passed them on (`serve/bind.ts` is handed the planned
 *   sources by `binding_lifecycle.ts`, where the read is counted);
 * - a member reached by a computed key, or through `any`.
 */

import { describe, expect, it } from "bun:test";
import * as path from "path";
import * as ts from "typescript";
import {
   probeProgram,
   resolved,
   serverProgram,
   SRC,
   srcRel,
} from "../../test_helpers/server_program";

const PAGE = "docs/design/bindings.md";
const HERE = "binding_rule_ratchet.spec.ts";
const MATERIALIZATION = "service/materialization/";

/** Sites by file, each as the method it is in. */
type Sites = Record<string, string[]>;

interface Ratchet {
   /** What a site is, as a failure names it. */
   site: string;
   /** The rule and what to do instead, in a sentence or two. */
   rule: string;
   /** By file, how many sites it has, and why. */
   allowed: Record<string, [count: number, why: string]>;
   /** By file, the methods that only report, uncounted. */
   reports?: Record<string, string>;
}

const words = (text: string): string[] => text.split(/\s+/).filter(Boolean);

/** The named method, function or accessor `node` is in. */
function enclosingMethod(node: ts.Node): string {
   for (let at: ts.Node | undefined = node; at; at = at.parent) {
      if (
         (ts.isMethodDeclaration(at) ||
            ts.isFunctionDeclaration(at) ||
            ts.isAccessor(at)) &&
         at.name
      ) {
         return at.name.getText();
      }
   }
   return "<top level>";
}

/** The files whose count is not the allowed one, one message each. */
function mismatches(
   found: Sites,
   { site, rule, allowed, reports }: Ratchet,
): string[] {
   const files = new Set([...Object.keys(found), ...Object.keys(allowed)]);
   return [...files].flatMap((file) => {
      const reporting = words(reports?.[file] ?? "");
      const methods = (found[file] ?? []).filter((m) => !reporting.includes(m));
      const [count] = allowed[file] ?? [0];
      if (methods.length === count) return [];
      const what = `${file}: ${methods.length} ${site}, and ${count} allowed.`;
      return methods.length > count
         ? [
              `${what} ${rule} It has them in: ${methods.join(", ")}. See ${PAGE}.`,
           ]
         : [
              `${what} Lower its count in ${HERE}, so it cannot grow back, unless a name the scan ` +
                 `looks for was renamed: then rename it there. See ${PAGE}.`,
           ];
   });
}

/** The text of a property's name, quoted or not. */
function nameText(name: ts.Node): string | undefined {
   if (ts.isComputedPropertyName(name)) return nameText(name.expression);
   return ts.isIdentifier(name) || ts.isStringLiteralLike(name)
      ? name.text
      : undefined;
}

/** Whether object literal `literal` is the pattern of `({ … } = x)`. */
function isAssignedTo(literal: ts.Node): boolean {
   let at = literal;
   while (
      ts.isObjectLiteralExpression(at.parent) ||
      (ts.isPropertyAssignment(at.parent) && at.parent.initializer === at)
   ) {
      at = at.parent;
   }
   return (
      ts.isBinaryExpression(at.parent) &&
      at.parent.operatorToken.kind === ts.SyntaxKind.EqualsToken &&
      at.parent.left === at
   );
}

/**
 * The member `node` reads or writes: `x.m`, `x["m"]`, or `m` taken out of
 * `x` by a declaration (`const { m } = x`) or an assignment
 * (`({ m } = x)`).
 */
function memberAt(
   checker: ts.TypeChecker,
   node: ts.Node,
): ts.Symbol | undefined {
   if (ts.isPropertyAccessExpression(node)) {
      return checker.getSymbolAtLocation(node.name);
   }
   if (
      ts.isElementAccessExpression(node) &&
      ts.isStringLiteralLike(node.argumentExpression)
   ) {
      return checker
         .getTypeAtLocation(node.expression)
         .getNonNullableType()
         .getProperty(node.argumentExpression.text);
   }
   if (ts.isBindingElement(node) && ts.isObjectBindingPattern(node.parent)) {
      const name = nameText(node.propertyName ?? node.name);
      return name === undefined
         ? undefined
         : checker.getTypeAtLocation(node.parent).getProperty(name);
   }
   if (
      (ts.isPropertyAssignment(node) ||
         ts.isShorthandPropertyAssignment(node)) &&
      ts.isIdentifier(node.name) &&
      isAssignedTo(node.parent)
   ) {
      return checker.getPropertySymbolOfDestructuringAssignment(node.name);
   }
   return undefined;
}

function visitAll(sf: ts.SourceFile, on: (node: ts.Node) => void): void {
   const visit = (node: ts.Node): void => {
      on(node);
      ts.forEachChild(node, visit);
   };
   visit(sf);
}

// ── 1. Reads of the build plan ──────────────────────────────────────────

const PLAN_HOLDER = "service/materialization/plan_lifecycle.ts";
const PACKAGE_PLAN = "service/materialization/domain/package_plan.ts";

/** `PlanLifecycle` members that move the plan or say how it stands. */
const PLAN_STATE = new Set([
   "load",
   "markStale",
   "refresh",
   "refreshExtractPlan",
   "whenCurrent",
   "isStale",
   "failed",
   "lastDerivationError",
   "lastRefreshFailedTransiently",
   "isExtractPlanPending",
   "unboundAddresses",
   "unboundSince",
]);

/** Methods that hand out the plan, or an answer read from it. */
const PLAN_ACCESSORS = new Set([
   "getBuildPlan",
   "getExtractPlan",
   "tableCatalog",
   "materializedTables",
   "plannedEntityId",
   "indexedDataIdentity",
   "boundDataReachesIndex",
]);

/** Whether `symbol` is a member that holds what was planned. */
function isPlanMember(symbol: ts.Symbol | undefined): boolean {
   return (symbol?.declarations ?? []).some((d) => {
      const file = srcRel(d.getSourceFile().fileName);
      const owner = d.parent;
      if (file === PLAN_HOLDER) {
         return (
            ts.isClassDeclaration(owner) &&
            owner.name?.text === "PlanLifecycle" &&
            !PLAN_STATE.has(symbol!.name)
         );
      }
      if (file === PACKAGE_PLAN) {
         return (
            ts.isInterfaceDeclaration(owner) &&
            owner.name.text === "PackagePlan"
         );
      }
      if (file === "api.ts") {
         return (
            ts.isTypeLiteralNode(owner) &&
            ts.isPropertySignature(owner.parent) &&
            owner.parent.name.getText() === "BuildPlan"
         );
      }
      return (
         !file.startsWith("..") &&
         PLAN_ACCESSORS.has(symbol!.name) &&
         (ts.isMethodDeclaration(d) ||
            ts.isMethodSignature(d) ||
            ts.isPropertySignature(d) ||
            ts.isPropertyAssignment(d))
      );
   });
}

function planReads(checker: ts.TypeChecker, sf: ts.SourceFile): Sites {
   const sites: Sites = {};
   const file = srcRel(sf.fileName);
   if (
      file === PLAN_HOLDER ||
      file.startsWith(`${MATERIALIZATION}plan/`) ||
      file.startsWith(`${MATERIALIZATION}run/`)
   ) {
      return sites;
   }
   visitAll(sf, (node) => {
      if (isPlanMember(memberAt(checker, node))) {
         (sites[file] ??= []).push(enclosingMethod(node));
      }
   });
   return sites;
}

const PLAN_READS: Ratchet = {
   site: "read(s) of the build plan",
   rule:
      "Serving, loading and caching do not read the build plan to learn what a table serves: " +
      "read the pinned resolution or the serve verdict. A method that only reports goes in `reports`.",
   allowed: {
      "retrieval/index/engine_state.ts": [
         1,
         "which stored tables feed an indexed field",
      ],
      "retrieval/index/package_embedding.ts": [
         1,
         "which stored tables feed an indexed field",
      ],
      "service/core/annotations/annotation_facts.ts": [
         3,
         "for good: reports what a model's annotations plan, and feeds the freshness checks' findings",
      ],
      "service/environment/environment.ts": [
         2,
         "which connections a loaded copy's tables are on, to decide what to re-plan; and `connectionsMovedSince` (#3106), whether a connection moved during a run, which decides nothing about serving and is to move into `materialization/run/` after 0.30.0",
      ],
      "service/extracts/extract_stored_upstreams.ts": [
         3,
         "for good: plans the extracts, from the stored plan they are planned beside",
      ],
      "service/materialization/binding_lifecycle.ts": [
         35,
         "the bind matches tables to sources by the plan: compiler keys, connections, columns, freshness, which tables must refuse, and whether anything changed; 2 name the stored views and queries of a version that keeps no model in memory",
      ],
      "service/materialization/bind_version.ts": [
         17,
         "5 name the tables that a manifest has no entry for; the bind of a version from its file hands the plan it makes to the one matching of tables to sources (`plan_snapshot.ts`); the count of `binding_lifecycle.ts` falls when the bind of a loaded model goes",
      ],
      "service/compile/saves/version_file.ts": [
         1,
         "for good: a file whose plan does not say what its sources are written over is not sound, and the version is planned again",
      ],
      "service/materialization/written_models.ts": [
         6,
         "for good: names the models that a version's bound tables are read through, before a query asks; it runs with the bind, and nothing at a query reads the plan through it",
      ],
      "service/materialization/plan_snapshot.ts": [
         5,
         "the matching itself, which both binds share: it was counted in `binding_lifecycle.ts`",
      ],
      "service/start/bind_at_start.ts": [
         1,
         "whether the version's stored tables are its own, to ask for its own runs' tables only",
      ],
      "service/materialization/package_materialization.ts": [
         40,
         "10 are of a version that keeps no model in memory, whose plan its bind made; rollup addresses and the table catalog that queries read, what an index reads, when to re-plan, and the annotation errors that fail a load; 7 for good: hands out the plan it owns, marked where its extracts could not be planned, and checks its freshness declarations at a load",
      ],
      "service/materialization/serve/serve_verdict.ts": [
         2,
         "works out each serve verdict from the plan",
      ],
      "service/materialization/serve_verdicts.ts": [
         30,
         "5 read the entry points and stored results that the file of a version lists; works out the serve verdicts from the plan, and the table catalog that queries read",
      ],
      "service/model/model_policy.ts": [2, "hands queries the table catalog"],
      "service/package/load/package_load_worker.ts": [
         6,
         "for good: makes the plan, in the load worker",
      ],
      "service/package/model.ts": [3, "hands queries the table catalog"],
      "service/package/package.ts": [
         21,
         "a load applies the plan and quotes table names by it, a bind re-plans and decides whether to recompile by it, an extract the plan refuses is not read, and its plan is made again while undecided or once a connection its names were made from leads elsewhere, /status lists the entries it misses, and which connections its tables are on says whether its sandbox can close while idle; 8 for good: forwards the plan to its readers, or says that there is none, sets it for specs, and gives a run and a load's contract what its plan read",
      ],
      "service/query/index_query_guard.ts": [
         1,
         "a source's table by its planned address, per query",
      ],
      "service/query/model_serving.ts": [
         2,
         "a source's table by its planned address, per query",
      ],
      "service/query/query_serving.ts": [
         1,
         "the path report's planned tables, per query",
      ],
   },
   reports: {
      "controller/model.controller.ts": "servedPlanIfAvailable",
      "controller/package.controller.ts": "getPackageBuildPlan dryRunPackage",
      "service/compile/compile_source.ts":
         "plansAnyTable loadVerdictProblems dryRunSummary",
      "service/materialization/binding_lifecycle.ts":
         "databaseTableUnreadWarnings logDecline",
      "service/materialization/domain/one_plan.ts":
         "listsAnyTable plansAnyTable",
      "service/materialization/materialization_summary.ts":
         "materializationSummary",
      "service/materialization/package_materialization.ts": `withFreshnessStatus materializationSummary
         materializationDigest withAsOfBuild annotationFindingWarnings
         extractPlanSoFar findingRefusalWarnings keptTableWarnings
         incrementalCheckWarnings unprovenGenerationWarnings
         lateRowWarnings repeatedJoinOneKeyWarnings
         persistRefusalWarnings asOfBuildWarnings dataInliningWarnings
         gateJoinFreshnessWarnings accessWarnings nativeSchemaWarnings
         incrementalPolicyAdvisories persistencePolicyWarnings`,
      "service/materialization/package_warnings.ts": `loadVerdictOfPlan repeatedJoinOneKeyWarnings
         unprovenGenerationWarnings lateRowWarnings
         incrementalCheckWarnings keptTableWarnings
         dataInliningWarnings persistRefusalWarnings
         persistencePolicyWarnings databaseTableUnreadWarnings`,
      "service/materialization/serve_verdicts.ts":
         "withServePaths previewCopies refusedReadThrough",
      "service/materialization/simulated_build.ts": `plannedInstructions simulateTable refusedBeforeRender
         simulateBuildUnmetered`,
      "service/package/package.ts": `definitionReplanWarnings copiesAsIfBuilt lostWithFiles
         planFailureWarnings isPlanningExtracts`,
   },
};

// ── 2. Unbinding, and judging a match ───────────────────────────────────

/** Members that take tables out of serving, or say one no longer matches. */
const UNBINDERS = new Set([
   "markStale",
   "markBuildPlanStale",
   "reportIncompatible",
   "onIncompatible",
]);

/**
 * The functions that compare an address, a connection, a column contract, a
 * build or an age, and so judge whether a table matches, by module.
 */
const JUDGES: Record<string, string> = {
   "service/materialization/domain/binding.ts":
      "addressMoved readAt refusingAt storeFailureFallbackOfBinding",
   "service/materialization/domain/column_contract.ts": `compatible declaredMoves keyCheckPassed
      pairLeafCheckFailure servableContract`,
   "service/materialization/domain/extract_resolution.ts": `extractFreshnessFactsOf generationOf
      plannedExtractGenerationBound resolveExtracts`,
   "service/materialization/domain/freshness.ts": `expiresAt freshnessBoundSeconds freshnessOf
      refusesPastBound storeFailureFallbackOf withDeclaredFreshness`,
   "service/materialization/domain/generation.ts": "sameBuild",
   "service/materialization/domain/resolver.ts": "resolve",
   "service/materialization/plan/addressing.ts": "withheldKeysOf",
   "service/materialization/serve/bind.ts": `applyObservedColumns bindDatabaseEntries
      connectionMismatch connectionsByAddress deriveDatabaseServeBindings`,
};

function unbindCalls(checker: ts.TypeChecker, sf: ts.SourceFile): Sites {
   const sites: Sites = {};
   const file = srcRel(sf.fileName);
   if (file.startsWith(MATERIALIZATION)) return sites;
   visitAll(sf, (node) => {
      if (UNBINDERS.has(memberAt(checker, node)?.name ?? "")) {
         (sites[file] ??= []).push(enclosingMethod(node));
      }
   });
   return sites;
}

function judgements(checker: ts.TypeChecker, sf: ts.SourceFile): Sites {
   const sites: Sites = {};
   const file = srcRel(sf.fileName);
   if (file.startsWith(MATERIALIZATION)) return sites;
   visitAll(sf, (node) => {
      if (
         !ts.isIdentifier(node) ||
         ts.isImportSpecifier(node.parent) ||
         ts.isExportSpecifier(node.parent)
      ) {
         return;
      }
      // In `{ judge }` the name's own symbol is the property, not the judge.
      const named = ts.isShorthandPropertyAssignment(node.parent)
         ? checker.getShorthandAssignmentValueSymbol(node.parent)
         : checker.getSymbolAtLocation(node);
      const symbol = resolved(checker, named);
      const declared = symbol?.valueDeclaration;
      const judges =
         declared && ts.isFunctionDeclaration(declared)
            ? JUDGES[srcRel(declared.getSourceFile().fileName)]
            : undefined;
      if (judges && words(judges).includes(symbol!.name)) {
         (sites[file] ??= []).push(enclosingMethod(node));
      }
   });
   return sites;
}

const UNBINDS: Ratchet = {
   site: "use(s) of a member that unbinds a table or marks its plan stale",
   rule:
      "Only materialization unbinds a table. When a read finds that a table changed, call " +
      "`reportIncompatible` on the model's host and let materialization decide; that call is counted here too, " +
      "so allow it, with why.",
   allowed: {
      "service/model/model_policy.ts": [
         1,
         "for good: hands a query's report to materialization",
      ],
      "service/package/model.ts": [
         1,
         "for good: hands a query's report to materialization",
      ],
      "service/package/package.ts": [
         1,
         "for good: hands a query's report to materialization",
      ],
      "service/query/model_serving.ts": [
         1,
         "for good: a failed stored read is reported, and materialization decides",
      ],
   },
};

const JUDGED: Ratchet = {
   site: "use(s) of a function that judges whether a table matches",
   rule:
      "Only materialization judges whether a table still matches, by address, connection, columns or age. " +
      "Read the pinned resolution or the serve verdict instead.",
   allowed: {
      "service/extracts/extract_binding.ts": [
         4,
         "for good: `extracts/` holds the extract's binding and its checks",
      ],
      "service/package/package.ts": [
         1,
         "for good: hands materialization the extract binding's own check",
      ],
      "service/query/model_serving.ts": [
         5,
         "a query works out from each table's declared fallback whether it may answer live",
      ],
   },
};

// ── 3. Compiles given bound tables ──────────────────────────────────────

/** Calls that generate or run one query's SQL: a manifest belongs there. */
const SQL_CALLS = new Set([
   "buildPrepared",
   "compileFacts",
   "compileFactsNow",
   "getPreparedResult",
   "preparedSQL",
   "prepareAndRun",
]);

/** The name `call` calls or constructs. */
function calleeOf(call: ts.CallExpression | ts.NewExpression): string {
   const callee = call.expression;
   return ts.isPropertyAccessExpression(callee)
      ? callee.name.text
      : callee.getText();
}

function manifestsHandedToCompiles(
   checker: ts.TypeChecker,
   sf: ts.SourceFile,
): Sites {
   const sites: Sites = {};
   const file = srcRel(sf.fileName);
   if (file.startsWith(MATERIALIZATION)) return sites;
   const holdsTables = (value: ts.Node) =>
      !/^(EMPTY_BUILD_MANIFEST|undefined)$/.test(value.getText());
   visitAll(sf, (node) => {
      // options.buildManifest = …
      if (
         ts.isBinaryExpression(node) &&
         (node.operatorToken.kind === ts.SyntaxKind.EqualsToken ||
            node.operatorToken.kind ===
               ts.SyntaxKind.QuestionQuestionEqualsToken) &&
         holdsTables(node.right) &&
         ((ts.isPropertyAccessExpression(node.left) &&
            node.left.name.text === "buildManifest") ||
            (ts.isElementAccessExpression(node.left) &&
               nameText(node.left.argumentExpression) === "buildManifest"))
      ) {
         (sites[file] ??= []).push(enclosingMethod(node));
      }
      // { buildManifest } and { buildManifest: … }
      if (
         (ts.isPropertyAssignment(node) ||
            ts.isShorthandPropertyAssignment(node)) &&
         ts.isObjectLiteralExpression(node.parent) &&
         nameText(node.name) === "buildManifest" &&
         holdsTables(ts.isPropertyAssignment(node) ? node.initializer : node)
      ) {
         let at: ts.Node | undefined = node.parent;
         while (
            at &&
            !ts.isCallExpression(at) &&
            !ts.isNewExpression(at) &&
            !ts.isFunctionLike(at)
         ) {
            at = at.parent;
         }
         const call =
            at && (ts.isCallExpression(at) || ts.isNewExpression(at))
               ? calleeOf(at)
               : undefined;
         if (call === undefined || !SQL_CALLS.has(call)) {
            (sites[file] ??= []).push(enclosingMethod(node));
         }
      }
      // f(…, manifest) where f's parameter is named buildManifest
      if (
         (ts.isCallExpression(node) || ts.isNewExpression(node)) &&
         !SQL_CALLS.has(calleeOf(node))
      ) {
         const parameters =
            checker.getResolvedSignature(node)?.parameters ?? [];
         (node.arguments ?? []).forEach((argument, i) => {
            if (
               parameters[i]?.name === "buildManifest" &&
               holdsTables(argument)
            ) {
               (sites[file] ??= []).push(enclosingMethod(node));
            }
         });
      }
   });
   return sites;
}

/** Only the one for good is left when a load no longer compiles over bound tables. */
const COMPILES: Ratchet = {
   site: "build manifest(s) handed to a compile or a load",
   rule:
      "A compiled source names handles, not tables, so a compile or a load is not given the bound tables. " +
      "Give them to the query's SQL generation, from its pin.",
   allowed: {
      "service/compile/compile_source.ts": [
         5,
         "a compile check compiles over the tables bound now",
      ],
      "service/model/model_runtime.ts": [
         2,
         "puts the bound tables on a model's runtime",
      ],
      "service/package/load/package_load_pool.ts": [
         1,
         "sends the bound tables to the load worker",
      ],
      "service/package/load/package_load_worker.ts": [
         1,
         "compiles a load over the bound tables",
      ],
      "service/package/model.ts": [1, "hydrates a model over the bound tables"],
      "service/package/package.ts": [
         2,
         "a load compiles every model over the bound tables",
      ],
      "service/query/query_execution.ts": [
         1,
         "for good: the options one query's SQL runs with",
      ],
   },
};

// ── The checks ──────────────────────────────────────────────────────────

type Scan = (checker: ts.TypeChecker, sf: ts.SourceFile) => Sites;

function scanServer(scan: Scan): Sites {
   const { checker, files } = serverProgram();
   return Object.assign({}, ...files.map((sf) => scan(checker, sf))) as Sites;
}

/** How often each method of `lines`, a module under service/query, has a site. */
function planted(scan: Scan, lines: string[]): Record<string, number> {
   const file = path.join(SRC, "service", "query", "binding_rule_probe.ts");
   const { checker, sourceFile } = probeProgram(file, lines.join("\n"));
   const counts: Record<string, number> = {};
   for (const method of scan(checker, sourceFile)[srcRel(file)] ?? []) {
      counts[method] = (counts[method] ?? 0) + 1;
   }
   return counts;
}

function ratchets(scan: Scan, ratchet: Ratchet): void {
   it("has exactly the sites allowed", () => {
      expect(mismatches(scanServer(scan), ratchet)).toEqual([]);
   });
}

describe("binding rule: serving, loading and caching do not read the build plan", () => {
   ratchets(planReads, PLAN_READS);

   it("counts the reads it names", () => {
      expect(
         planted(planReads, [
            'import type { components } from "../../api";',
            'import type { PackagePlan } from "../materialization/domain/package_plan";',
            'import type { PlanLifecycle } from "../materialization/plan_lifecycle";',
            'import type { Package } from "../package/package";',
            'type Plan = components["schemas"]["BuildPlan"];',
            "export function holder(p: PlanLifecycle) { return p.buildPlan; }",
            "export function taken(p: PlanLifecycle) { const { compilerKeys } = p; return compilerKeys; }",
            "export function api(p: Plan) { return [p.sources, p.refusedSources]; }",
            "export function worker(p: PackagePlan) { return p.plan; }",
            "export function accessor(p: Package) { return p.getBuildPlan(); }",
            'export function element(p: Package) { return p["getBuildPlan"]()!["sources"]; }',
            "export function assigned(p: Plan) { let sources; ({ sources } = p); return sources; }",
            "export function renamed(p: Plan) { let x; ({ sources: x } = p); return x; }",
            "export function state(p: PlanLifecycle) { p.markStale(); return [p.isStale(), p.unboundAddresses]; }",
            "export function other(p: { buildPlan: 1; sources: 2 }) { return [p.buildPlan, p.sources]; }",
         ]),
      ).toEqual({
         holder: 1,
         taken: 1,
         api: 2,
         worker: 1,
         accessor: 1,
         element: 2,
         assigned: 1,
         renamed: 1,
      });
   });
});

describe("binding rule: only materialization unbinds a table", () => {
   ratchets(unbindCalls, UNBINDS);

   it("counts the calls it names", () => {
      expect(
         planted(unbindCalls, [
            'import type { PackageMaterialization } from "../materialization/package_materialization";',
            "export function stale(m: PackageMaterialization) { m.plan.markStale(); }",
            "export function report(m: PackageMaterialization) {",
            "   m.binding.onIncompatible([]);",
            "   m.binding.reportIncompatible([]);",
            "}",
            "export function element(m: PackageMaterialization) {",
            '   m.binding["onIncompatible"]([]);',
            "}",
            "export function held(m: PackageMaterialization) { const g = m.binding.onIncompatible; g([]); }",
            "export function taken(m: PackageMaterialization) { const { markStale } = m.plan; markStale(); }",
         ]),
      ).toEqual({ stale: 1, report: 2, element: 1, held: 1, taken: 1 });
   });
});

describe("binding rule: only materialization judges a match", () => {
   ratchets(judgements, JUDGED);

   it("looks for judges that exist, so a rename cannot blind it", () => {
      const { program, checker } = serverProgram();
      const gone = Object.entries(JUDGES).flatMap(([file, judges]) => {
         const sf = program.getSourceFile(path.join(SRC, file));
         const module = sf && checker.getSymbolAtLocation(sf);
         const exported = module ? checker.getExportsOfModule(module) : [];
         return words(judges)
            .filter((name) => !exported.some((s) => s.name === name))
            .map(
               (name) => `${file} exports no ${name}: change JUDGES in ${HERE}`,
            );
      });
      expect(gone).toEqual([]);
   });

   it("counts a use, under another name too, and not an import", () => {
      expect(
         planted(judgements, [
            'import { addressMoved } from "../materialization/domain/binding";',
            'import { freshnessOf as age } from "../materialization/domain/freshness";',
            "export function judge() { return [addressMoved, age]; }",
            "export function handed() { return { addressMoved }; }",
            "function expiresAt() { return 1; }",
            "export function own() { return expiresAt(); }",
         ]),
      ).toEqual({ judge: 2, handed: 1 });
   });
});

describe("binding rule: a compile is not given bound tables", () => {
   ratchets(manifestsHandedToCompiles, COMPILES);

   it("counts a manifest handed to a compile, and not to a query's SQL", () => {
      expect(
         planted(manifestsHandedToCompiles, [
            "declare const buildManifest: object;",
            "declare const EMPTY_BUILD_MANIFEST: object;",
            "declare function preparedSQL(o: object): void;",
            "declare function hydrate(at: string, buildManifest?: object): void;",
            "declare class Runtime { constructor(o: object); }",
            "export function shorthand() { new Runtime({ buildManifest }); }",
            "export function named(m: object) { new Runtime({ buildManifest: m }); }",
            'export function positional(m: object) { hydrate("a", m); }',
            "export function kept(m: object) { return { buildManifest: m }; }",
            "export function assigned(o: { buildManifest?: object }, m: object) { o.buildManifest = m; }",
            "export function defaulted(o: { buildManifest?: object }, m: object) { o.buildManifest ??= m; }",
            "export function quoted(m: object) { return { 'buildManifest': m }; }",
            "export function empty() { new Runtime({ buildManifest: EMPTY_BUILD_MANIFEST }); }",
            "export function sql() { preparedSQL({ buildManifest }); }",
         ]),
      ).toEqual({
         shorthand: 1,
         named: 1,
         positional: 1,
         kept: 1,
         assigned: 1,
         defaulted: 1,
         quoted: 1,
      });
   });
});
