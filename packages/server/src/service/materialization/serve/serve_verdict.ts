// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The serve verdict: for each source the package materializes, whether
 * queries will be answered from its table, and when not, why and what to
 * change: as package state at publish, as the same answer before anything is
 * published (a preview), and as a reason in place of a silent live fallback.
 *
 * A pure function of facts the package already holds (the build plan, the
 * published surface, the entry-point gates, what is bound),
 * so a dry run, a load and every bind compute it the same way. Per query, the
 * path report says which table answered one query; this says, per table,
 * whether any query can be answered from it at all.
 *
 * Reasons are open strings, not an enum, so a new one can be added without
 * breaking a strict client (the control plane rejects unknown enum values).
 */

import { refusesPastBound } from "../domain/freshness";
import { heldRefused } from "../domain/never_live";
import type { components } from "../../../api";
import { SQL_EMBED_FIX } from "../domain/source_decline";
import type { Tier } from "../domain/vocabulary";
import {
   isPersistedQuerySourceID,
   isPersistedResultSourceID,
   isRollupOrigin,
   type TableOrigin,
} from "../domain/table_plans";

type BuildPlan = components["schemas"]["BuildPlan"];
type PersistSourcePlan = components["schemas"]["PersistSourcePlan"];

/** The `code` of the package warning for a materialized source no published query can reach. */
export const MATERIALIZATION_UNREACHABLE_CODE = "materialization-unreachable";

/**
 * The `code` of the package warning for a database source whose connection
 * cannot hold a table: a database build writes into that connection, so
 * the source serves live.
 */
const MATERIALIZATION_CONNECTION_CANNOT_HOLD_TABLE_CODE =
   "materialization-connection-cannot-hold-table";

/**
 * The warning code of a bound table whose entry carries no column contract:
 * it answers live until a build rebuilds it in full.
 */
const MATERIALIZATION_CONTRACT_MISSING_CODE =
   "materialization-contract-missing";

/**
 * The warning code of a bound table that no longer matches its column
 * contract: it answers live until a build rebuilds it.
 */
const MATERIALIZATION_TABLE_INCOMPATIBLE_CODE =
   "materialization-table-incompatible";

/** What a verdict reason means past the verdict itself. */
interface VerdictReasonFacts {
   /**
    * The publish warning code the reason carries of its own. The other live
    * reasons are warned where their cause is found (refusals).
    */
   warningCode?: string;
   /**
    * No build changes it, judged on an item with no table: a run skips the
    * item, so it is `not_buildable`, never `awaiting_build`.
    */
   unbuildable?: true;
   /**
    * The caller-safe sentence the path report warns with. Never the package
    * warning's own text, which can carry a refusal's detail; that stays on
    * the package's warnings and its status.
    */
   callerMessage: string;
}

/** Each verdict reason's {@link VerdictReasonFacts}. */
const VERDICT_REASONS: Readonly<
   Record<ServeVerdictReason, VerdictReasonFacts>
> = {
   unreachable: {
      warningCode: MATERIALIZATION_UNREACHABLE_CODE,
      callerMessage:
         "No source the package publishes reaches this table, so no query is answered from it.",
   },
   row_level_gate: {
      callerMessage:
         "Every published entry point over this table carries a row-level gate it cannot keep yet, so its queries are answered live.",
   },
   refused: {
      callerMessage:
         "The package refuses to serve this table, so its queries are answered live; the package's warnings say why.",
   },
   served_copy: {
      callerMessage:
         "Only the served copy reads this table, and it does not answer from it here, so its queries are answered live.",
   },
   materialization_off: {
      unbuildable: true,
      callerMessage:
         "Only the served copy reads this table, and no model file of the package has a served copy, so its queries are answered live.",
   },
   stale: {
      callerMessage:
         "This table is past its freshness bound, so its queries are answered per its freshness fallback until a build refreshes it.",
   },
   connection_cannot_hold_table: {
      warningCode: MATERIALIZATION_CONNECTION_CANNOT_HOLD_TABLE_CODE,
      unbuildable: true,
      callerMessage:
         "This table's connection cannot hold a table, so its queries are answered live.",
   },
   incompatible: {
      warningCode: MATERIALIZATION_TABLE_INCOMPATIBLE_CODE,
      callerMessage:
         "This table no longer matches the column contract its build recorded, so its queries are answered live until a build rebuilds it.",
   },
   contract_missing: {
      warningCode: MATERIALIZATION_CONTRACT_MISSING_CODE,
      callerMessage:
         "This table carries no column contract, so its queries are answered live until a build rebuilds it in full.",
   },
   manifest_unread: {
      callerMessage:
         "This server could not read the manifest that names this table, so nothing is answered from it until it can.",
   },
};

/** A verdict reason's {@link VerdictReasonFacts}, undefined for one it does not know. */
export function verdictReasonFacts(
   reason: string,
): VerdictReasonFacts | undefined {
   return Object.hasOwn(VERDICT_REASONS, reason)
      ? VERDICT_REASONS[reason as ServeVerdictReason]
      : undefined;
}

/** Why a materialized source's table answers no query. Open: see the module doc. */
type ServeVerdictReason =
   /**
    * The manifest that may name its table could not be read, so whether it is built
    * is not known here (`awaiting_build`, until it is read).
    */
   | "manifest_unread"
   /** The plan refused to build it (the eligibility gate). */
   | "refused"
   /** Nothing on the package's published surface reaches it. */
   | "unreachable"
   /** Every entry point over it carries a row-level gate its table cannot keep. */
   | "row_level_gate"
   /**
    * Its table is past its freshness bound (`freshness.max`, or twice the
    * window), so it has lost its binding. The code keeps its name; within
    * the bound a table serves, marked stale on the path report.
    */
   | "stale"
   /** Database, on a connection whose type creates no tables. */
   | "connection_cannot_hold_table"
   /**
    * A `#(materialize)` source, which only the served copy reads, and no
    * model file of the package has a served copy (every one is a notebook or
    * a report): the same name `RefusedSource.reason` gives the case.
    */
   | "materialization_off"
   /**
    * A table whose manifest entry carries no column contract (built before
    * contracts were recorded, or by a worker that predates them): never
    * served from. Non-terminal: a rebuild fixes it, and its source counts as
    * stale until then, so the next build rebuilds it in full.
    */
   | "contract_missing"
   /**
    * A table that no longer matches the column contract its build recorded
    * (a column gone, retyped, or recollated since, or, for a source a build
    * substitutes, its source now declaring another type): never served from
    * until a rebuild. Non-terminal: a rebuild fixes it.
    */
   | "incompatible"
   /**
    * A source the served copy reads (a `#(materialize)` one, or a `#@ persist`
    * one), bound, but no model's compiled served copy reads its table;
    * `notServedIn` names each model and its `served-copy-not-served`
    * reasons.
    */
   | "served_copy";

/** What a persisted result's build source stores: a view of a source, or a named query. */
export type PersistedResultOf =
   | {
        sourceID: string;
        sourceName: string;
        viewName: string;
        queryName?: never;
     }
   | { queryName: string; sourceID?: string; sourceName?: string };

/** One model whose served copy holds a source but does not read its table, and why. */
export interface NotServedIn {
   /** The model file. */
   model: string;
   /**
    * Every `served-copy-not-served` reason for the source in that model (on
    * the source, or on the model's whole copy), most actionable first, then
    * `inherited_gate` whenever a row-level gate the copy cannot graft
    * declines its queries here (they are answered live). With neither,
    * `through_base` alone (a refinement left as written by design, read through the
    * re-rooted source it refines) or `not_rerooted` alone (no reason at all:
    * a Publisher defect).
    */
   reasons: string[];
}

/**
 * Where, and why, a source the served copy reads is not answered from its
 * table, as each model's compiled served copy left it: the one fact the
 * `served-copy-not-served` warnings and the verdicts both read, the same for
 * a `#(materialize)` source and a `#@ persist` one.
 */
export interface ServedCopyOutcome {
   /**
    * Some model's compiled served copy reads its table: re-roots it, or, an
    * extension sharing a re-rooted base's table, reads it through that base.
    */
   serves: boolean;
   /**
    * Each model that holds the source and does not read its table, sorted by
    * model; the declaring model when none holds it and none serves it.
    */
   notServedIn: NotServedIn[];
}

/** One materialized source's serve verdict. */
export interface ServeVerdict {
   sourceName: string;
   sourceID: string;
   modelPath?: string;
   /**
    * The mechanism that declared it, in the table kinds' words: `persist`
    * (`#@ persist` on a source), `materialize` (`#(materialize)`), `view`
    * (`#@ persist` on a view), `query` (`#@ persist` on a named query), or
    * `preaggregate` (a rollup); `extract` for an `#(extract)`
    * (`PackageMaterialization.withExtractVerdicts`).
    */
   origin: TableOrigin | "extract";
   /**
    * Where its table lives: the source's own connection (`database`), or,
    * for an extract, its managed catalog (`extract`).
    */
   tier: Tier;
   /**
    * `serves`: bound, and queries can be answered from its table.
    * `awaiting_build`: nothing is bound yet; queries will be answered from
    * its table once a build binds it. `live`: no query will be, for `reason`.
    * `extract`: it has no table of its own (refused as
    * `extract_reader_stored`), and its queries are answered from the copy of
    * the extract it reads, never live.
    */
   verdict: "serves" | "awaiting_build" | "live" | "extract";
   reason?: ServeVerdictReason;
   /**
    * Each model that holds the source but does not read its table, with its
    * reasons: every such model on a `served_copy` verdict, and on a `serves`
    * verdict the models that answer it live while another serves it.
    */
   notServedIn?: NotServedIn[];
   /**
    * With `contract_missing` or `incompatible`: the table generation the
    * verdict judged, so a consumer drops a verdict about a table it has
    * since replaced: its `physicalTableName`, the `generation` its entry
    * named (the build judged, counted at its address: what a consumer
    * compares), and the `builtAt` it carried, when that build finished
    * (each absent when the entry carried none).
    */
   table?: { physicalTableName: string; generation?: number; builtAt?: string };
   /** With `incompatible`: what changed, and the columns it changed. */
   incompatibility?: { code: string; columns: string[] };
   /** What the verdict means for this source, in a sentence. */
   message: string;
   /** For a `live` verdict, the changes that would let it serve. */
   fixes?: string[];
   /**
    * With `refused`: the stored source it refines whose table answers its
    * queries through the served copy, although it has no table of its own,
    * and that table's `tableId` (the one a query's `path.servedBy` names).
    * Read off the compiled served copies and the plan, never a query.
    */
   readsThrough?: ReadThroughBase;
   /** Its freshness window, as declared. */
   freshnessWindow?: string;
   /** Where the window came from. */
   freshnessOrigin?: "table" | "package";
   /** Its state now, while a table is bound. */
   freshnessState?: "fresh" | "stale" | "expired";
   /** When its next refresh is due. */
   nextDueAt?: string;
   /** Why its last refresh was skipped. */
   lastSkipReason?: string;
}

/** The stored source a refused refinement is read through, and its table. */
export interface ReadThroughBase {
   sourceName: string;
   /** The stored source's identity, `name@modelURL`: a name alone is ambiguous across models. */
   sourceID: string;
   tableId?: string;
}

/** One bound table the bind held to its contract and left out. */
export interface ContractVerdict {
   reason: "contract_missing" | "incompatible";
   physicalTableName: string;
   generation?: number;
   builtAt?: string;
   incompatibility?: { code: string; columns: string[] };
}

/** What {@link computeServeVerdicts} reads. Every predicate is per source. */
export interface ServeVerdictFacts {
   plan: BuildPlan | null;
   /**
    * Whether some query on the published surface can read this source. A
    * rollup asks about its base, by name: no sourceID of the base is planned.
    */
   reachable(sourceID: string | undefined, sourceName: string): boolean;
   /**
    * Whether every published entry point that reads this source carries a
    * row-level gate, so the router skips the tier for every query that could
    * reach it (route, then govern: a gated entry point is answered live).
    */
   gated(
      sourceID: string | undefined,
      sourceName: string,
      modelPath?: string,
   ): boolean;
   /**
    * Whether a query let past a gated entry point may be answered from this
    * source's table, as the gate policy (`domain/gate_policy.ts`) decides it
    * for the router: the served copy over a table it keeps the gate on, or
    * a rollup whose variant keeps its base's gates.
    */
   keepsGate(sourceID: string): boolean;
   /**
    * Why the bind refuses this source although the plan holds it (the
    * eligibility gate the bind applies, such as a rollup name two models
    * share), or undefined when the bind keeps it.
    */
   refusedAtBind(
      sourceID: string,
      source: PersistSourcePlan,
   ): string | undefined;
   /** Whether the manifest that names the tables could not be read (`Snapshot.manifestUnread`). */
   manifestUnread?: boolean;
   /** Database: the plan's sourceEntityIds the bound manifest has a table for. */
   boundEntityIds: ReadonlySet<string>;
   /**
    * Database: the bound sourceEntityIds still within their freshness window
    * (or whose fallback serves stale). Absent: every bound one is.
    */
   freshEntityIds?: ReadonlySet<string>;
   /**
    * The bound tables the bind left out because their entry
    * carries no contract (`contract_missing`) or because they no longer
    * match it (`incompatible`), by sourceEntityId, with the generation
    * judged. Absent: none.
    */
   contractVerdicts?: ReadonlyMap<string, ContractVerdict>;
   /**
    * The plan's `#(materialize)` sources, by sourceID: `off` when the served
    * copy is off, else `serves` (whether it reads the table is
    * {@link servedCopyOutcome}'s, as for every source it reads). Undefined:
    * not a `#(materialize)` source.
    */
   materialize(sourceID: string): "serves" | "off" | undefined;
   /**
    * How the models' compiled served copies left a source they read; undefined
    * while any served copy is off or has yet to compile, which reports
    * nothing. Absent: never judged.
    */
   servedCopyOutcome?(sourceID: string): ServedCopyOutcome | undefined;
   /**
    * For a source with no table of its own (refused at plan), the stored
    * source it refines (by `extend` or rename) that some model's served copy
    * re-roots and does not decline for a gate: its queries read that
    * source's table through the served copy, by name. Its name, and its
    * table's `tableId` (its plan `sourceEntityId`) when the plan addresses
    * it. Undefined when none does, or the copy has yet to compile. Absent:
    * never judged.
    */
   readThroughBase?(sourceID: string): ReadThroughBase | undefined;
   /**
    * A persisted view's generated build source (`#@ persist` on a view),
    * by its plan sourceID: the source and view it stores. A query reaches it
    * by calling the view on that source, so reach and gates are the source's.
    * A persisted named query's build source carries `queryName`, and its run
    * target's `sourceID` and name when it runs a named source (absent for an
    * inline run target, whose reach is not judged).
    */
   persistedViewOf(sourceID: string): PersistedResultOf | undefined;
   /**
    * Whether the author's source of this sourceID is declared with
    * `#(materialize)`, for a refused source the plan holds no plan for.
    * Absent: none is.
    */
   declaredMaterialize?(sourceID: string): boolean;
   /**
    * Whether this connection can hold a table, read from its capability:
    * `false` only when its configured type creates no tables. Absent, or
    * `undefined` (not an environment connection, or an unknown type), never
    * warns.
    */
   connectionCanHoldTable(connectionName: string): boolean | undefined;
}

/**
 * The mechanism that declared a stored source ({@link ServeVerdict.origin}),
 * read off the plan: never off its name alone.
 */
function originOf(sourceID: string, rollup: boolean): ServeVerdict["origin"] {
   if (rollup) return "rollup";
   if (isPersistedResultSourceID(sourceID)) {
      return isPersistedQuerySourceID(sourceID) ? "query" : "view";
   }
   return "materialize";
}

/**
 * Every materialized source's verdict, in plan order: planned sources first,
 * then refused ones.
 */
export function computeServeVerdicts(facts: ServeVerdictFacts): ServeVerdict[] {
   const out: ServeVerdict[] = [];
   const sources = facts.plan?.sources ?? {};
   for (const [sourceID, source] of Object.entries(sources)) {
      out.push(verdictFor(sourceID, source, facts));
   }
   for (const [sourceID, refused] of Object.entries(
      facts.plan?.refusedSources ?? {},
   )) {
      // A rollup's refusal may sit beside its own plan entry, which already
      // has a verdict.
      if (sourceID in sources) continue;
      const origin = originOf(sourceID, isRollupOrigin(refused.origin));
      if (refused.reason === "extract_reader_stored") {
         out.push({
            sourceName: refused.name,
            sourceID,
            ...(refused.modelPath ? { modelPath: refused.modelPath } : {}),
            origin,
            tier: "database",
            verdict: "extract",
            message:
               `Not built, so it has no table of its own: ${refused.message} ` +
               `Its queries are answered from the extract's copy, never live.`,
         });
         continue;
      }
      // A held refusal refuses its queries before any served copy reads
      // them, so it names no read-through base (the binding lifecycle holds
      // it whether or not one exists).
      const held = heldRefused(refused);
      const base = held ? undefined : facts.readThroughBase?.(sourceID);
      out.push({
         sourceName: refused.name,
         sourceID,
         ...(refused.modelPath ? { modelPath: refused.modelPath } : {}),
         origin,
         tier: "database",
         verdict: "live",
         reason: "refused",
         message: held
            ? `Refused (409 SOURCE_REFUSED, load-table-unbuilt): ${refused.message}`
            : refusedMessage(refused.message, base?.sourceName),
         fixes: [
            held
               ? "Reload the package, or refresh its plan, once what the refusal names is cleared; or drop the annotation if the source is not meant to be materialized."
               : "Remove what the refusal names, or drop the annotation if the source is not meant to be materialized.",
         ],
         ...(base ? { readsThrough: base } : {}),
      });
   }
   return out;
}

/**
 * A refused source's verdict message: answered live, unless the served copy
 * reads it through the stored source it refines, whose table then answers
 * its queries although its own is never built.
 */
export function refusedMessage(why: string, base: string | undefined): string {
   return base === undefined
      ? `Not built, so queries on it are answered live: ${why}`
      : `Not built, so it has no table of its own: ${why} Its queries ` +
           `read the table of \`${base}\`, the stored source it refines, ` +
           `through the served copy.`;
}

function verdictFor(
   sourceID: string,
   source: PersistSourcePlan,
   facts: ServeVerdictFacts,
): ServeVerdict {
   const s = verdictSubjectOf(sourceID, source, facts);
   const { origin, rollupBase, view, subject, live } = s;

   // Deployment facts. A table already bound is never called unbuildable:
   // what serves is reported as it is, and the fact is read only to explain
   // a table nothing has bound.
   const deployment = deploymentVerdict(s);
   if (deployment) return deployment;

   const readName = rollupBase ?? view?.sourceName ?? source.name;
   const readID = rollupBase ? undefined : view ? view.sourceID : sourceID;
   // A named query over an inline run target has no source to reach it by.
   const inlineQuery = view?.queryName !== undefined && !view.sourceID;
   if (!inlineQuery && !facts.reachable(readID, readName)) {
      return live(
         "unreachable",
         `${subject} is materialized, but no source on the package's published ` +
            `surface reaches it, so no query can be answered from its table.`,
         [
            `Publish \`${readName}\`, or a source built on it, in index.malloy.`,
            "Or drop the annotation if nothing is meant to query it.",
         ],
      );
   }

   // `#(materialize)` is served by the served copy alone (never through the database build manifest, which Malloy never
   // substitutes for it), so the served copy decides its verdict.
   const materialized = facts.materialize(sourceID);

   // A gated entry point is answered from the table only when the gate
   // policy keeps the gate on it, as the router asks it.
   if (
      !facts.keepsGate(sourceID) &&
      facts.gated(readID, readName, source.modelPath)
   ) {
      return live(
         "row_level_gate",
         `Every published entry point that reads ${subject} carries a ` +
            `row-level gate (#(authorize) or #(access_filter)), which ` +
            `${origin === "rollup" ? "a rollup" : "this table"} cannot keep ` +
            `yet, so every query that reaches it is answered live.`,
         [
            "Make the gate the entry point's own row-level gate, which a table in the source's database keeps.",
            "Or publish an ungated entry point over it, for the queries that need no gate.",
         ],
      );
   }

   const refusedAtBind = facts.refusedAtBind(sourceID, source);
   if (refusedAtBind !== undefined) {
      return live(
         "refused",
         `${subject} is planned, but the bind refuses to serve it, so queries ` +
            `on it are answered live: ${refusedAtBind}`,
         [
            "Remove what the refusal names, or drop the annotation if the source is not meant to be materialized.",
         ],
      );
   }

   if (materialized === "off") {
      return live(
         "materialization_off",
         `${subject} is materialized with #(materialize), which only the ` +
            `served copy reads, and no model file of the package has a ` +
            `served copy, so its queries are answered live.`,
         ["Query it from a model file, not a notebook or a report."],
      );
   }
   return boundVerdict(s, materialized);
}

/** One planned source, as every phase of its verdict names and reads it. */
interface VerdictSubject {
   sourceID: string;
   source: PersistSourcePlan;
   facts: ServeVerdictFacts;
   origin: ServeVerdict["origin"];
   /** Whether its table is read through the served copy (not a rollup's or persisted result's leg). */
   servedCopy: boolean;
   base: Omit<ServeVerdict, "verdict" | "message">;
   rollupBase: string | undefined;
   view: ReturnType<NonNullable<ServeVerdictFacts["persistedViewOf"]>>;
   /** How a message names the source: a rollup, a persisted view, or itself. */
   subject: string;
   live(
      reason: ServeVerdictReason,
      message: string,
      fixes: string[],
   ): ServeVerdict;
}

/** What a source's verdict says it about: its names and its `live` verdict. */
function verdictSubjectOf(
   sourceID: string,
   source: PersistSourcePlan,
   facts: ServeVerdictFacts,
): VerdictSubject {
   const origin = originOf(sourceID, isRollupOrigin(source.origin));
   // A rollup, persisted view or persisted query is read through its own
   // leg; everything else through the served copy.
   const servedCopy =
      !isRollupOrigin(source.origin) &&
      facts.persistedViewOf(sourceID) === undefined;
   const base: Omit<ServeVerdict, "verdict" | "message"> = {
      sourceName: source.name,
      sourceID,
      ...(source.modelPath ? { modelPath: source.modelPath } : {}),
      origin,
      tier: "database",
   };
   // A rollup is never queried by name: its base is what a query names.
   const rollupBase = source.preaggregate?.baseSourceName;
   // Nor is a persisted view's build source: a call of the view on its source.
   const view = facts.persistedViewOf(sourceID);
   // malloy-text: markdown code formatting in a verdict message, not Malloy
   const named = rollupBase
      ? `The rollup of \`${rollupBase}\` at (${source.preaggregate?.grainDimensions.join(", ")})`
      : `\`${source.name}\``;
   const subject = view
      ? view.queryName !== undefined
         ? `The persisted query \`${view.queryName}\``
         : `The persisted view \`${view.viewName}\` of \`${view.sourceName}\``
      : named;
   const live = (
      reason: ServeVerdictReason,
      message: string,
      fixes: string[],
   ): ServeVerdict => ({
      ...base,
      verdict: "live",
      reason,
      message,
      fixes,
   });
   return {
      sourceID,
      source,
      facts,
      origin,
      servedCopy,
      base,
      rollupBase,
      view,
      subject,
      live,
   };
}

/**
 * A deployment fact that sends the source live: a connection that cannot hold
 * a table. Undefined when it does not.
 */
function deploymentVerdict(s: VerdictSubject): ServeVerdict | undefined {
   const { source, facts, subject, live } = s;
   if (
      !facts.boundEntityIds.has(source.sourceEntityId) &&
      facts.connectionCanHoldTable(source.connectionName) === false
   ) {
      return live(
         "connection_cannot_hold_table",
         `${subject} is materialized in its own warehouse, but its connection ` +
            `'${source.connectionName}' cannot create tables, so no build can ` +
            `write its table and queries on it are answered live.`,
         [
            "Materialize it on a connection that can create tables, or extract it into a managed DuckLake connection with #(extract).",
            "Or drop the annotation if the source is not meant to be materialized.",
         ],
      );
   }
   return undefined;
}

/**
 * The `live` verdict of a bound table the bind held to its contract and left
 * out; undefined when it did not.
 */
function contractLiveVerdict(s: VerdictSubject): ServeVerdict | undefined {
   const { source, facts, subject, live } = s;
   const judged = facts.contractVerdicts?.get(source.sourceEntityId ?? "");
   if (!judged) return undefined;
   const table = {
      physicalTableName: judged.physicalTableName,
      ...(judged.generation !== undefined
         ? { generation: judged.generation }
         : {}),
      ...(judged.builtAt ? { builtAt: judged.builtAt } : {}),
   };
   return judged.reason === "contract_missing"
      ? {
           ...live(
              "contract_missing",
              `${subject}'s table carries no column contract (it was built ` +
                 `before contracts were recorded), so no query is answered ` +
                 `from it until a build rebuilds it in full.`,
              ["Run a build: the table is rebuilt in full, with its contract."],
           ),
           table,
        }
      : {
           ...live(
              "incompatible",
              `${subject}'s table no longer matches the column contract its ` +
                 `build recorded (${judged.incompatibility?.code ?? "changed"}: ` +
                 `${(judged.incompatibility?.columns ?? []).join(", ")}), so no ` +
                 `query is answered from it until a build rebuilds it.`,
              ["Run a build: the table is rebuilt from its source."],
           ),
           table,
           ...(judged.incompatibility
              ? { incompatibility: judged.incompatibility }
              : {}),
        };
}

/**
 * What a `served_copy` verdict says when no model's served copy reads the
 * source's table, by what the models leaving it say: reasons a warning
 * names; `through_base`, a refinement left as written by design that reads
 * its re-rooted base by name; `inherited_gate`, a row-level gate the copy
 * cannot graft, so its queries are answered live; or `not_rerooted`, no
 * reason at all (a Publisher defect). Only the first has a warning to point
 * at.
 */
function notServedWording(
   subject: string,
   copy: ServedCopyOutcome | undefined,
   origin: string,
): { message: string; fixes: string[] } {
   const given = (copy?.notServedIn ?? []).flatMap((n) => n.reasons);
   const byDesign = given.includes("through_base");
   const ungrafted = given.includes("inherited_gate");
   const unexplained = given.includes("not_rerooted");
   const unwarned = ["through_base", "inherited_gate", "not_rerooted"];
   const warned =
      given.length === 0 || given.some((r) => !unwarned.includes(r));
   const message =
      `${subject}'s table is bound, but no model's served copy reads ` +
      `it, so no query is answered from it` +
      (copy && copy.notServedIn.length > 0
         ? ` (${copy.notServedIn
              .map((n) => `${n.model}: ${n.reasons.join(", ")}`)
              .join("; ")})`
         : "") +
      "." +
      (warned
         ? " The served-copy-not-served warning on each model says why."
         : "") +
      (byDesign
         ? " Where it is `through_base`, it is declared by refinement " +
           "and left as written by design: it reads the source it " +
           "refines by name, whose own table answers its queries."
         : "") +
      (ungrafted
         ? " Where it is `inherited_gate`, the served copy replaces a " +
           "source that declares a row-level gate (`#(access_filter)`) " +
           "and cannot graft that gate on the copy, so its queries are " +
           "answered live, under that gate, and no stored table answers " +
           "them."
         : "") +
      (unexplained
         ? " Where it is `not_rerooted`, no model names a reason and " +
           "no warning says why: a Publisher defect, which the server " +
           "log reports. A query on it may still be answered from the " +
           "table of a source it is built on."
         : "");
   const fixes = [
      ...(warned
         ? [
              "Fix what the served-copy-not-served warning names, if there is one.",
           ]
         : []),
      ...(byDesign
         ? [
              "To serve it from its own table, declare it as a query (`<base> -> { select: * } extend { … }`); or drop its persist, since the table of the source it refines already answers its queries.",
           ]
         : []),
      ...(ungrafted
         ? [
              "Declare the gate on the source itself, so the served copy keeps it where it serves the source from its table.",
           ]
         : []),
      ...(unexplained
         ? [
              "Report it: the served copy left this source as written for no named reason.",
           ]
         : []),
      ...(warned && origin === "materialize"
         ? [
              "Or drop #(materialize) from it if a source it is built on already answers its queries.",
           ]
         : []),
   ];
   return { message, fixes };
}

/** What the verdict says of `subject`, which an unread manifest may name a table for. */
export function manifestUnreadWhy(
   subject: string,
   neverLive: boolean,
): Pick<ServeVerdict, "reason" | "message" | "fixes"> {
   return {
      reason: "manifest_unread",
      message:
         `${subject} may be built, but this server could not read the manifest ` +
         `that names the version's tables. It reads it again every minute; until ` +
         `then its queries are ` +
         (neverLive
            ? "refused (503 PACKAGE_MANIFEST_UNAVAILABLE), never answered live."
            : "answered live."),
      fixes: [
         "Check that the manifest is where the version says, and that this server may read it.",
      ],
   };
}

/**
 * The verdict of a source no deployment fact, reach, gate or
 * refusal sends live: served from its bound table, not built yet, or live
 * for what its binding says (stale, not read by the served copy).
 */
function boundVerdict(
   s: VerdictSubject,
   materialized: ReturnType<NonNullable<ServeVerdictFacts["materialize"]>>,
): ServeVerdict {
   const { sourceID, source, facts, origin, subject, live } = s;
   // Every source the served copy reads, `#(materialize)` or `#@ persist`,
   // is judged by what its compile did, the same fact its
   // `served-copy-not-served` warnings are read from; a copy yet to
   // compile for the first time judges nothing.
   const copy = s.servedCopy ? facts.servedCopyOutcome?.(sourceID) : undefined;
   const where = {
      ...(copy && copy.notServedIn.length > 0
         ? { notServedIn: copy.notServedIn }
         : {}),
   };
   const base = { ...s.base, ...where };
   // Left out of every copy only because a `.sql()` source embeds it bare:
   // said as that, with its fix.
   const onlySqlEmbed =
      copy !== undefined &&
      copy.notServedIn.length > 0 &&
      copy.notServedIn.every((n) =>
         n.reasons.every((r) => r === "sql_embed_bare"),
      );
   const notServed = (): ServeVerdict =>
      onlySqlEmbed
         ? {
              ...live(
                 "served_copy",
                 `${subject}'s table is bound, but a \`.sql()\` source's ` +
                    "`%{}` reads it whole (`%{ <source> }`), which its " +
                    "stored table cannot be embedded as, so no query is " +
                    "answered from it (" +
                    copy.notServedIn.map((n) => n.model).join(", ") +
                    "). The served-copy-not-served warning names the " +
                    "`.sql()` source.",
                 [SQL_EMBED_FIX],
              ),
              ...where,
           }
         : notServedAny();
   const notServedAny = (): ServeVerdict => {
      const said = notServedWording(subject, copy, origin);
      return { ...live("served_copy", said.message, said.fixes), ...where };
   };
   const copyLeavesIt = copy !== undefined && !copy.serves;

   const stale = (): ServeVerdict =>
      live(
         "stale",
         `${subject}'s table is past its freshness bound, so no query is ` +
            `answered from it until a build refreshes it; the source answers ` +
            `per its freshness.fallback.`,
         ["Run a build, or widen the freshness window or freshness.max."],
      );

   const contractVerdict = () => contractLiveVerdict(s);

   if (!facts.boundEntityIds.has(source.sourceEntityId)) {
      if (facts.manifestUnread) {
         return {
            ...s.base,
            verdict: "awaiting_build",
            ...manifestUnreadWhy(
               subject,
               refusesPastBound(source.freshness?.fallback),
            ),
         };
      }
      return {
         ...s.base,
         verdict: "awaiting_build",
         message: refusesPastBound(source.freshness?.fallback)
            ? `${subject} will serve from its table once a build binds it; until then its ` +
              `freshness.fallback is refuse, so its queries are refused ` +
              `(409 SOURCE_REFUSED, load-table-unbuilt), never answered live.`
            : `${subject} will serve from its table once a build binds it.`,
      };
   }
   const held = contractVerdict();
   if (held) return held;
   if (
      facts.freshEntityIds &&
      !facts.freshEntityIds.has(source.sourceEntityId)
   ) {
      return stale();
   }
   if (copyLeavesIt) return notServed();
   return {
      ...base,
      verdict: "serves",
      message:
         materialized === "serves"
            ? `${subject} serves from its table, through its served copy.`
            : `${subject} serves from its table.`,
   };
}
