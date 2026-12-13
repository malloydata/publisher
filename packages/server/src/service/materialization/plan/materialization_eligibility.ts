// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The eligibility gates: whether a planned persist source may be built on its
 * tier, and what an eligible source carries into the build. Decided after
 * compilation and before any build, so a refusal costs no warehouse work.
 * Each gate throws a
 * `MaterializationEligibilityError` (HTTP 422) naming the source and the
 * reason, and counts nothing: a plan counts each refused source once, at its
 * verdict (`planVerdicts`).
 *
 * Surface: `assertTierEligible`, the gate a source's table is held to (the
 * database gate `assertDatabasePersistNotAuthorizeGated` among it), and
 * `assertPlacementNamed` beside it, read by the build plan, eligibility collection, the run's
 * instructions and the instructed build; `gateEnforcedAtRead`, the one
 * question the build, the serve bind and the host-instructed build ask of a
 * gated source; `isAuthorizeAttributedToEntryPoint`, for the build plan's
 * gate classification; and `READ_ONLY_DIALECTS`, shared with the connection
 * attributes and the dialect table.
 *
 * Fails closed throughout: IR it cannot read is a refusal, since the failure
 * it guards against is a stored table served past a gate or to the wrong
 * caller.
 */

import { queryNameOfBuildName } from "../domain/table_name";
import { isUnkeyable } from "./addressing";
import { sourceDefOf } from "../../governance/ir/compiled_model";
import type { PersistSource } from "@malloydata/malloy";
import { tableKeepsGates } from "../domain/gate_policy";
import {
   gateKindsName,
   gateRefusalReason,
   type GateRefusalReason,
} from "../domain/gate_refusal";
import { capabilitiesOf } from "../domain/dialect";
import { MaterializationEligibilityError } from "../../../errors";
import type { AnnotationNote } from "../../annotations";
import { parseAuthorizeAnnotation } from "../../authorize";
import {
   declaresEmptyStorage,
   deriveAnnotationFields,
   deriveColumns,
   boundInvocationReason,
   readsBoundArgument,
   unboundParameterNamesOf,
   unboundParameterReason,
} from "./persist_source_fields";
import {
   isPersistedQuerySourceID,
   isPersistedResultSourceID,
   type PersistSourceGateOutcome,
   type TablePlan,
} from "../domain/table_plans";
import {
   buildReadsCurrentTime,
   buildSubstitutesAGiven,
   admitGivenPositions,
   inheritedGivenWhereRefusal,
   readTimeDynamicTerms,
} from "./persist_dynamic_terms";
import { routeReadsEnv } from "../../motly";
import { EVERY_SOURCE } from "../domain/compiled_build_plan";
import { EMPTY_STORAGE_REASON } from "./declaration";
import { mergeKeyColumns, type AnnotationFields } from "../domain/types";
import { rollupGateEnforcedAtRead } from "./rollup_plan";
import { catalogAuthorSqlMessage } from "../domain/source_connection_type";
import { authorSqlCause } from "../domain/same_catalog_build";

/**
 * Refuse a source on a connection configured `managed` that carries author
 * SQL. A managed catalog's tables are built inside the catalog, on a
 * read-write session that runs only SQL Malloy generated (the build session's
 * same-catalog rule), whatever the source declares: a host places a database
 * table there as a build into the catalog itself. So such a source can never
 * build, and is refused here rather than failing its build.
 */
function assertManagedBuildRunsMalloySql(
   source: PersistSource,
   plan: TierGateInputs | undefined,
): void {
   if (!plan?.managedConnections?.includes(source.connectionName)) return;
   const cause = authorSqlCause(sourceDefOf(source));
   if (cause === undefined) return;
   throw new MaterializationEligibilityError({
      reason: "managed_author_sql",
      message: catalogAuthorSqlMessage(source, cause),
   });
}

/**
 * Refuse a `merge_key=` whose match cannot be scoped to the caller's rows.
 *
 * The key was chosen against the source filtered to one caller, but the
 * artifact holds every caller's rows, so an unscoped MERGE overwrites others'
 * rows. The apply folds the stripped terms' columns into the match, which only
 * works when every term names stored columns of this source; scoping by the
 * remaining terms would look scoped and not be. Refused at publish, where the
 * author can still act.
 */
function assertMergeKeyScopeResolvable(
   persistSource: PersistSource,
   terms: readonly { code: string; columns: string[] }[],
   annotationFields: AnnotationFields,
   what: string,
): void {
   if (!mergeKeyColumns(annotationFields.merge_key)) return;
   // Resolved against the STORED columns: an extend-block `dimension:` is
   // read-time, so a term over it names a column the table lacks and every
   // refresh's MERGE `ON` would fail.
   const stored = new Set(
      deriveColumns(persistSource)
         .map((column) => column.name)
         .filter((name): name is string => typeof name === "string"),
   );
   const unscopable = terms.filter(
      (term) =>
         term.columns.length === 0 ||
         term.columns.some((name) => !stored.has(name)),
   );
   if (unscopable.length === 0) return;
   throw new MaterializationEligibilityError({
      reason: "merge_key_scope_unresolved",
      message:
         `${what} cannot be materialized: it declares 'merge_key=' and is ` +
         `scoped by a term this pass cannot express as a predicate over the ` +
         `stored table's own columns (${unscopable
            .map((term) => `'${term.code}'`)
            .join(", ")}). An incremental refresh matches rows by the merge ` +
         `key, and the stored table holds every caller's rows, so the match ` +
         `must also carry the scoping columns or it would update rows ` +
         `belonging to other callers. Scope this source with a term over its ` +
         `own columns, or drop 'merge_key=' to refresh by watermark range.`,
   });
}

/**
 * Dialects whose connection cannot create a table, so a database CTAS has
 * nowhere to write. Must agree with `canPersist: false` in
 * `getStaticConnectionAttributes` (connection_config.ts), which clients read
 * to decide whether to offer persistence. Refused at load so the author sees a
 * package warning rather than a failed first DDL.
 */
export const READ_ONLY_DIALECTS: ReadonlySet<string> = new Set(["sqlserver"]);

/**
 * A database `#@ persist` whose given-reading `where:` is inherited from a
 * base is refused: only the declaration carrying its `#@ persist` is
 * re-applied over its table at read, so the source answers live, under the
 * term.
 */
function assertNoInheritedGivenWhere(
   persistSource: PersistSource,
   sourceName: string,
): void {
   const inherited = inheritedGivenWhereRefusal(persistSource);
   if (inherited === undefined) return;
   throw new MaterializationEligibilityError({
      reason: "inherited_where_with_given",
      message:
         `Source '${sourceName}' cannot be materialized (database): ` +
         `${inherited}.`,
   });
}

/**
 * Compile-time eligibility gate for the database persist path (a CTAS into
 * the source's own warehouse).
 *
 * A database artifact is not served frozen with respect to the gate: the
 * entry point's `#(authorize)` is grafted onto every query
 * (`Model.buildGraftedMaterializer` / `resolveGraftTarget`) whether it reads
 * live or the materialized table. So a `gateOutcome` of
 * `{classification: "row_level", attributed: true}` (proven to be a row filter
 * and the only gate beneath the source; see
 * {@link isAuthorizeAttributedToEntryPoint}) is admitted, losing only
 * freshness: a changed access decision applies from the next rebuild. Anything
 * else with a gate fails closed, since this pass cannot prove the artifact
 * matches what a live query enforces.
 *
 * A rollup groups across the gated column, so the
 * relaxation never applies to `origin === "rollup"` (pinned by the
 * rollup-shaped test in this module's spec). Do not narrow this gate without
 * accounting for that.
 *
 * `origin` names the annotation the author wrote: a rollup's name is
 * synthesized, so the refusal must point at `#(rollup)`, not
 * `#@ persist`. Callers pass `"rollup"` when
 * the source's planned table is a `rollup`.
 *
 * @throws {MaterializationEligibilityError} (HTTP 422) naming the source, the
 *   annotation to remove, and the alternative of moving the gate to a source
 *   that is not materialized.
 */
export function assertDatabasePersistNotAuthorizeGated(
   persistSource: PersistSource,
   sourceName: string = persistSource.name,
   origin: "persist" | "rollup" = "persist",
   gateOutcome?: PersistSourceGateOutcome,
   annotationFields: AnnotationFields = {},
   options: {
      /**
       * From {@link gateEnforcedAtRead}, for a `#(rollup)` rollup whose
       * base gate is grafted and proven on its variant at read: skip
       * only the gate refusal.
       */
      gateEnforcedAtRead?: boolean;
      /**
       * A persisted view or named query, named as its author wrote it, in
       * place of its generated build source ({@link persistedResultSubject}).
       */
      subject?: PersistedResultSubject;
   } = {},
): void {
   const subject = options.subject;
   const source = subject?.label ?? `Source '${sourceName}'`;
   if (READ_ONLY_DIALECTS.has(persistSource.dialectName)) {
      const what =
         origin === "rollup"
            ? `Pre-aggregation rollup '${sourceName}'`
            : source;
      throw new MaterializationEligibilityError({
         reason: "connection_cannot_hold_table",
         message:
            `${what} cannot be materialized (database): its ` +
            `connection '${persistSource.connectionName}' is on the ` +
            `'${persistSource.dialectName}' dialect, whose connection is ` +
            `read-only and creates no tables, so there is nowhere in the ` +
            `source warehouse to write the result. ` +
            (subject
               ? `${subject.answered} Remove its ${subject.line}, or ` +
                 `store the result on a connection that can write.`
               : `The source serves live. Remove the annotation, or persist ` +
                 `a source on a connection that can write.`),
      });
   }

   assertDatabaseTablePlaceable(
      persistSource,
      sourceName,
      origin,
      annotationFields,
      subject,
   );

   // A given INSIDE the persisted query is frozen at its default and served to
   // every caller; one in the source's `filterList` is applied per caller at
   // read and is the documented form (docs/row-level-access.md). Only the first
   // is refused. No parameter equivalent exists: the compiler rejects a
   // parameter in a persisted source's own query.
   if (buildSubstitutesAGiven(persistSource)) {
      // A rollup gets its own message, under the one reason every mechanism
      // gives a build that reads a given (`reads_given`): the
      // generic advice (move the given to the extend block) is where a
      // rollup's given already is, since the rollup READING the source bakes
      // it. And nothing else guards rollups: their
      // bindings bypass `serveBindingsWithRefinements`, so there is no filter
      // re-emission and no fail-closed shape compile. If the rollup build ever
      // stripped its base's read-time terms, it would aggregate across every
      // caller and serve that to all of them.
      if (origin === "rollup") {
         throw new MaterializationEligibilityError({
            reason: "reads_given",
            message:
               `Pre-aggregation rollup '${sourceName}' cannot be materialized: ` +
               `the source it rolls up is scoped by a given. Building the rollup ` +
               `reads that source, which applies its extend-block \`where:\` and ` +
               `substitutes the given's default — so the rollup would hold one ` +
               `caller's aggregate and serve it to everyone. Unlike a persisted ` +
               `source, a rollup has no read-time re-application to put the term ` +
               `back. Drop the \`#(rollup)\` from this measure, or roll up a ` +
               `source that is not caller-scoped.`,
         });
      }
      const what = source;
      throw new MaterializationEligibilityError({
         reason: "reads_given",
         message:
            `${what} cannot be materialized (database): its ` +
            `persisted query references a given. A given the persisted query ` +
            `is built with is substituted at BUILD time, so the table would ` +
            `hold the default's rows and serve them to every caller, ignoring ` +
            `the value each one supplies. Keep the given OUT of the persisted ` +
            `query and apply it when the source is read — a \`where:\` in the ` +
            `source's extend block, or a dimension, measure or join declared ` +
            `there — where it binds per caller over the materialized rows. ` +
            `Otherwise stop persisting this source.`,
      });
   }

   if (origin === "persist") {
      assertNoInheritedGivenWhere(persistSource, sourceName);
   }

   // The database artifact also omits extend-block `where:` terms, so the
   // same merge hazard applies (some warehouses, e.g. Postgres, refuse the
   // ambiguous MERGE themselves; DuckDB does not). Terms come from
   // `readTimeDynamicTerms`, not the classification, which returns none for
   // positional cases this gate admits.
   assertMergeKeyScopeResolvable(
      persistSource,
      readTimeDynamicTerms(persistSource),
      annotationFields,
      origin === "rollup" ? `Pre-aggregation rollup '${sourceName}'` : source,
   );

   if (!referencesAuthorize(persistSource)) return;
   if (origin === "rollup" && options.gateEnforcedAtRead) return;

   if (origin === "persist" && gateOutcome?.inheritedRowFilter) {
      throw new MaterializationEligibilityError({
         // An inherited row filter is a row filter.
         reason: "access_filter",
         message: inheritedRowFilterRefusal(sourceName),
      });
   }
   // Own-gate keeping, the gate policy's: the entry point's own gate compiles
   // to a row filter and nothing else is reachable beneath it, so database
   // serving grafts exactly what a live query would.
   if (
      origin === "persist" &&
      tableKeepsGates({
         kind: "persist",
         tier: "database",
         declaredByPersist: true,
         gate: {
            rowLevel: gateOutcome?.classification === "row_level",
            attributed: gateOutcome?.attributed === true,
            // Refused above, with its own message.
            inheritedRowFilter: false,
         },
      })
   ) {
      return;
   }

   // Named by the gates' kind, the one the reason carries: this pass cannot
   // prove the gate is the entry point's own row filter.
   const reason = gateReasonOf(persistSource);
   const kind = gateKindsOf(persistSource);
   const gated =
      origin === "rollup"
         ? `the source it rolls up is protected by an ` +
           `${kind} gate (its own, a joined source's, or inherited ` +
           `from a source it derives from)`
         : `it is protected by an ${kind} gate (its own, a joined ` +
           `source's, or inherited from a source it derives from)`;
   // For a joined or inherited gate, "move the gate to a source that is not
   // materialized" is already true; the fix there is making the gate the entry
   // point's OWN row filter (see `isAuthorizeAttributedToEntryPoint`).
   const remedy =
      origin === "rollup"
         ? `If the gate is on the rolled-up source itself, remove the ` +
           `\`#(rollup)\` annotation or move the gate to a source that ` +
           `is not pre-aggregated. If it is reached through a join or a ` +
           `derivation instead, that source is already unaggregated -- the ` +
           `fix is to stop pre-aggregating this entry point, not to move ` +
           `the gate again.`
         : `If the gate is on this source itself, stop materializing it or ` +
           `move the gate to a source that is not materialized. If it is ` +
           `reached through a join or a derivation instead, that source is ` +
           `already not materialized -- express the condition as this ` +
           `entry point's own row-level gate, or stop persisting it.`;
   const what =
      origin === "rollup"
         ? `Pre-aggregation rollup '${sourceName}' cannot be built`
         : `${source} cannot be materialized (database)`;
   // Only true of a rollup: it GROUPS, so the gated column is not even
   // present to filter on afterwards.
   const alsoRollup =
      origin === "rollup"
         ? ` A rollup also groups ACROSS the gated column, so it could not ` +
           `be row-filtered afterwards even in principle.`
         : "";
   // Generic message: this function cannot see WHY `gateOutcome` did not
   // clear the bar (missing, rejected, or a join-only gate).
   throw new MaterializationEligibilityError({
      reason,
      message:
         `${what}: ${gated}. A gate expression is evaluated per ` +
         `request; without a proven row-level, fully-attributed ` +
         `classification this pass cannot show the served artifact matches ` +
         `what a live query would enforce.` +
         `${alsoRollup} This is refused for safety. ${remedy}`,
   });
}

/**
 * A BigQuery table needs a dataset, and only a dotted `name=` gives a
 * database one its container (a rollup's own, or its base's): without one the
 * build fails on BigQuery's own error, so it is refused here, before any
 * warehouse work, as a `#(materialize)` source is at its plan
 * (`needs_qualified_name`), on every mechanism.
 */
function assertDatabaseTablePlaceable(
   persistSource: PersistSource,
   sourceName: string,
   origin: "persist" | "rollup",
   annotationFields: AnnotationFields,
   subject?: PersistedResultSubject,
): void {
   if (
      !capabilitiesOf(persistSource.dialectName).needsQualifiedTable ||
      annotationFields.name?.includes(".")
   ) {
      return;
   }
   throw new MaterializationEligibilityError({
      reason: "needs_qualified_name",
      message:
         origin === "rollup"
            ? `Pre-aggregation rollup '${sourceName}' cannot be built in ` +
              `its base's warehouse: its connection ` +
              `'${persistSource.connectionName}' is BigQuery, where a ` +
              `table needs a dataset, and neither the rollup nor its base ` +
              `names one. The measure serves live. Give the rollup a ` +
              `name= whose container is a dataset ` +
              `(name="analytics.orders_rollup").`
            : subject
              ? `${subject.label} cannot be materialized (database): ` +
                `its connection '${persistSource.connectionName}' is ` +
                `BigQuery, where a table needs a dataset, and its name= ` +
                `names none. ${subject.answered} ` +
                (subject.spelling === "materialize"
                   ? `Name a dataset on its \`#(materialize)\`: ` +
                     `\`#(materialize) name="dataset.table"\`.`
                   : `Name a dataset on \`#(materialize)\`: ` +
                     `\`#(materialize) name="dataset.table"\`, in place of ` +
                     `its \`#@ persist\` line.`)
              : `Source '${sourceName}' cannot be materialized (database): ` +
                `its connection '${persistSource.connectionName}' is ` +
                `BigQuery, where a table needs a dataset, and its name= ` +
                `names none. The source serves live. Name a dataset on ` +
                `\`#(materialize)\`: \`#(materialize) name="dataset.table"\`, ` +
                `in place of a \`#@ persist\` line.`,
   });
}

/** Max IR depth to walk; deep enough for real sources, a hang backstop. */
const MAX_AUTHORIZE_WALK_DEPTH = 200;

/**
 * Whether the compiled source carries an `#(authorize)` gate anywhere beneath
 * it, including through plain joins and `annotations.inherits` (not annotated
 * joins). Any failure counts as a
 * gate (fail closed).
 *
 * Deliberately separate from `Model.collectEntryPointGates`, which collects the
 * gates to EVALUATE per request along identity edges only. This asks whether
 * ANY gate exists beneath the source, because the output is a frozen table.
 * They are different rules and should not be merged.
 */
function referencesAuthorize(persistSource: PersistSource): boolean {
   return irCarriesAGate(sourceDefOf(persistSource));
}

/**
 * {@link referencesAuthorize} over a slice of compiled IR: a source or query
 * definition of a model's contents. Fails closed: a walk that cannot finish
 * reads as gated.
 */
export function irCarriesAGate(def: unknown): boolean {
   let found = false;
   try {
      walkGateNotes(def, true, () => (found = true));
   } catch {
      return true;
   }
   return found;
}

/**
 * The refusal reason for a source refused for the gates beneath it (crossing
 * joins and inherits, as {@link referencesAuthorize} reads them), named by
 * their kind ({@link gateRefusalReason}). A walk that fails reads as a lock.
 */
function gateReasonOf(persistSource: PersistSource): GateRefusalReason {
   return gateRefusalReason(gateRoutesOf(persistSource));
}

/** The kinds of the gates beneath a source, as a message names them. */
function gateKindsOf(persistSource: PersistSource): string {
   return gateKindsName(gateRoutesOf(persistSource));
}

/**
 * Each gate note's route beneath a source, crossing joins; a walk that
 * fails adds a lock to the routes it read before failing.
 */
export function gateRoutesOf(persistSource: {
   _sourceDef: unknown;
}): Set<string> {
   const routes = new Set<string>();
   try {
      walkGateNotes(sourceDefOf(persistSource), true, (gate) => {
         routes.add(gate.route);
      });
   } catch {
      routes.add("authorize");
   }
   return routes;
}

/**
 * Whether every gate note beneath the compiled source (crossing joins) is
 * also reachable WITHOUT crossing a join. `false` means some gate is
 * reachable only through a join, which a row-level classification of the entry
 * point's gate says nothing about, so relaxing the database refusal requires
 * `true` as well as `row_level`.
 *
 * The no-joins walk is believed to cover what `collectEntryPointGates`
 * (`./gate_classification`) reaches along identity edges, but the two are not
 * proven equivalent. Notes are compared by object identity, not text (two
 * gates can share text), so a gate written as a bare string is never counted.
 * Fails closed: any failure is unattributed.
 */
export function isAuthorizeAttributedToEntryPoint(def: unknown): boolean {
   const notesOf = (crossJoins: boolean): Set<AnnotationNote> => {
      const notes = new Set<AnnotationNote>();
      walkGateNotes(def, crossJoins, (gate) => {
         if (gate.note !== undefined) notes.add(gate.note);
      });
      return notes;
   };
   try {
      const noJoins = notesOf(false);
      for (const note of notesOf(true)) {
         if (!noJoins.has(note)) return false;
      }
      return true;
   } catch {
      return false;
   }
}

/** One gate note met by {@link walkGateNotes}. */
interface GateNote {
   /**
    * The gate's annotation route (`access_filter` or `authorize`), parsed
    * with the enforcement path's parser ({@link parseAuthorizeAnnotation}),
    * so no spelling enforcement gates on is missed here. A malformed gate
    * still means the author intended one, so it reads as a lock.
    */
   route: string;
   /** The note object, when the entry is one rather than a bare string. */
   note?: AnnotationNote;
}

/**
 * Visit every gate note beneath a slice of compiled IR, in its `blockNotes`
 * and `notes` (both per-item slots, keyed by the author's syntax rather than
 * scope; entries are strings or `{ text }`). `crossJoins=false` stops at a
 * join field, detected like Malloy's `isJoined` (`'join' in sd`). `visit`
 * returns true to stop the walk early.
 *
 * @throws past {@link MAX_AUTHORIZE_WALK_DEPTH}; every caller fails closed.
 */
function walkGateNotes(
   def: unknown,
   crossJoins: boolean,
   visit: (gate: GateNote) => boolean | void,
): void {
   const seen = new WeakSet<object>();
   const walk = (node: unknown, depth: number): boolean => {
      if (depth > MAX_AUTHORIZE_WALK_DEPTH) {
         throw new Error("authorize-usage walk exceeded max depth");
      }
      if (node === null || typeof node !== "object") return false;
      if (seen.has(node)) return false;
      seen.add(node);
      if (Array.isArray(node)) {
         return node.some((item) => walk(item, depth + 1));
      }
      const record = node as Record<string, unknown>;
      if (!crossJoins && "join" in record) return false;
      for (const key of ["blockNotes", "notes"]) {
         const arr = record[key];
         if (!Array.isArray(arr)) continue;
         for (const n of arr) {
            const text = noteText(n);
            if (text === undefined) continue;
            const route = gateRouteOf(text);
            if (route === undefined) continue;
            const note =
               typeof n === "object" ? (n as AnnotationNote) : undefined;
            if (visit({ route, ...(note ? { note } : {}) })) return true;
         }
      }
      return Object.values(record).some((value) => walk(value, depth + 1));
   };
   walk(def, 0);
}

/** A note's gate route, `authorize` when it is a malformed gate, or undefined. */
function gateRouteOf(text: string): string | undefined {
   try {
      return parseAuthorizeAnnotation(text)?.route;
   } catch {
      return "authorize";
   }
}

/** A note entry's text: entries are strings or `{ text }`; anything else has none. */
function noteText(note: unknown): string | undefined {
   if (typeof note === "string") return note;
   if (note === null || typeof note !== "object") return undefined;
   const text = (note as { text?: unknown }).text;
   return typeof text === "string" ? text : undefined;
}

/**
 * Whether a gated source may be built because its gate is enforced when the
 * table is read (contracts at read; own-gate keeping). True only
 * when all hold:
 *
 * - the source is a `#(materialize)` source (a `materialize` table); a
 *   `#@ persist` one is decided by
 *   {@link assertDatabasePersistNotAuthorizeGated}. Its table is read past
 *   a gate only through the served copy, which keeps the author's gates;
 *   the router keeps every other stored shape away from a gated entry point;
 * - its gate is the entry point's own and classifies `row_level` against the
 *   author's model (the table's `gate`), an attributed row filter or lock
 *   with no row filter inherited from a source it extends: the bar the
 *   database tier sets.
 *
 * A rollup is asked {@link rollupGateEnforcedAtRead} instead (rows 1 and 21).
 *
 * The build, the serve bind and the host-instructed build all ask this one
 * question, so a table is never built that cannot be served, nor served
 * because it was built.
 */
export function gateEnforcedAtRead(
   sourceID: string,
   plan: Pick<TierGateInputs, "tables"> | undefined,
): boolean {
   const table = plan?.tables?.[sourceID];
   // A rollup asks its own question: its base gates are grafted and proven on
   // its variant.
   if (table?.rollup !== undefined) {
      return rollupGateEnforcedAtRead(table.rollup);
   }
   // A `#(materialize)` source's gate is admitted only with `#(materialize)`'s
   // own switch on, and only for the entry point's own row-level gate (the
   // gate policy).
   const materialized = table?.materialize;
   const outcome = table?.gate;
   const gate = {
      rowLevel: outcome?.classification === "row_level",
      attributed: outcome?.attributed === true,
      // The served copy cannot graft a row filter the entry point inherits.
      inheritedRowFilter: outcome?.inheritedRowFilter === true,
   };
   if (!materialized) return false;
   return tableKeepsGates({
      kind: "materialize",
      tier: "database",
      declaredByPersist: false,
      gate,
   });
}

/**
 * The refusal of a source whose row-level gate it inherits (see
 * PersistSourceGateOutcome.inheritedRowFilter): built, the table would hold
 * every caller's rows and answer none of them.
 */
function inheritedRowFilterRefusal(sourceName: string): string {
   return (
      `Source '${sourceName}' cannot be materialized (database): it reads an ` +
      `#(access_filter) row-level gate from a source it derives from or ` +
      `extends, not one it declares itself. A table of it would hold every ` +
      `caller's rows, and the served copy, which reads the table in place of ` +
      `the source that declares the gate, cannot apply that gate to it, so ` +
      `no query would be answered from that table. It is not built: no ` +
      `answer changes. To serve it from a table, declare the row-level gate ` +
      `on this source itself.`
   );
}

/** What {@link assertTierEligible} reads from a compiled plan. */
export interface TierGateInputs {
   /** The planned tables, by sourceID: each one's kind, plans and gate. */
   tables?: Readonly<
      Record<
         string,
         Pick<TablePlan, "kind" | "materialize" | "rollup" | "gate"> & {
            /** The planned source, which the access-input rule reads. */
            source?: PersistSource;
            /** A persisted view's or query's declared spelling. */
            spelling?: "materialize";
         }
      >
   >;
   /**
    * The connections configured `managed`, by name
    * (`CompiledBuildPlan.managedConnections`): every table built on one is
    * built inside its catalog by SQL Malloy generates.
    */
   managedConnections?: readonly string[];
   /**
    * Every sourceID an access decision of the package reads
    * (`CompiledBuildPlan.accessReads`); unknown refuses every relation that
    * reads the current time.
    */
   accessReads?: readonly string[];
   /** Each persisted view's author names, by its build source's sourceID. */
   persistedViews?: Readonly<
      Record<string, { sourceName: string; viewName: string }>
   >;
   /** Each persisted named query's name, by its build source's sourceID. */
   persistedQueries?: Readonly<Record<string, { queryName: string }>>;
}

/**
 * A persisted view or named query as a refusal names it: as its author
 * wrote it, in the spelling it was declared with.
 */
export interface PersistedResultSubject {
   /** `#(materialize) view 'v' of source 's'`, `#@ persist query 'q'`. */
   label: string;
   spelling?: "materialize";
   /** The author's line: `` `#(materialize)` line `` or `` `#@ persist` line ``. */
   line: string;
   /** What answers it instead. */
   answered: string;
}

/**
 * {@link PersistedResultSubject} of `source` when it is a persisted view's
 * or named query's generated build source; undefined for any other source.
 * A view the plan holds no names for is named by its build source.
 */
export function persistedResultSubject(
   source: Pick<PersistSource, "sourceID" | "name">,
   plan: TierGateInputs | undefined,
): PersistedResultSubject | undefined {
   if (!isPersistedResultSourceID(source.sourceID)) return undefined;
   const spelling = plan?.tables?.[source.sourceID]?.spelling;
   const sigil = spelling === "materialize" ? "#(materialize)" : "#@ persist";
   const line = `\`${sigil}\` line`;
   if (isPersistedQuerySourceID(source.sourceID)) {
      const name =
         plan?.persistedQueries?.[source.sourceID]?.queryName ??
         queryNameOfBuildName(source.name);
      return {
         label: `${sigil} query '${name}'`,
         ...(spelling ? { spelling } : {}),
         line,
         answered: "The query is answered live.",
      };
   }
   const view = plan?.persistedViews?.[source.sourceID];
   return {
      label: view
         ? `${sigil} view '${view.viewName}' of source '${view.sourceName}'`
         : `The persisted view built as '${source.name}'`,
      ...(spelling ? { spelling } : {}),
      line,
      answered: "The view is served live.",
   };
}

/**
 * The refusal of `source` alone when Malloy could not key its build
 * (`isUnkeyable`) and computing its address threw `err`, so one source that
 * cannot be keyed never fails a whole run, whatever shape made it so: named
 * `bound_invocation_unkeyable` for an extension of a bound invocation
 * (readsBoundArgument), else `address_unresolved`. Undefined for any other failure,
 * which the caller rethrows.
 */
export function unkeyableRefusal(
   source: PersistSource,
   err: unknown,
): MaterializationEligibilityError | undefined {
   if (!isUnkeyable(source)) return undefined;
   let bound = false;
   try {
      bound = readsBoundArgument(sourceDefOf(source));
   } catch {
      bound = false;
   }
   return new MaterializationEligibilityError({
      reason: bound ? "bound_invocation_unkeyable" : "address_unresolved",
      message:
         `'${source.name}' cannot be materialized: ` +
         (bound
            ? boundInvocationReason(source.name)
            : `its build cannot be keyed as a stored relation (${err instanceof Error ? err.message : String(err)})`) +
         ". It is not built and serves live; the package's other sources are built.",
   });
}

/**
 * Refuse a source Malloy could not key (`isUnkeyable`) alone, by name
 * ({@link unkeyableRefusal}): a host's instruction for it is refused as a
 * self-instructed run's is, so neither run fails for it.
 *
 * @throws {MaterializationEligibilityError} when the source is refused.
 */
export function assertKeyable(source: PersistSource): void {
   const refusal = unkeyableRefusal(
      source,
      new Error("Malloy could not key its build"),
   );
   if (refusal) throw refusal;
}

/**
 * Refuse a source with an unbound parameter (`free_parameter`), on every
 * tier, whether or not its rows read it: such a source is never stored. A
 * source whose parameters are all bound is unaffected. Fail closed: a
 * parameter surface that cannot be read is a refusal.
 *
 * Not part of {@link assertTierEligible}, on purpose, as
 * {@link assertPlacementNamed} is not: that gate is also read for every
 * other source on a database table's address (the sibling rule), and an
 * unbound parameter is one source's own: it refuses that source alone, and a
 * bound sibling with the same SQL still builds and serves. Called beside
 * assertPlacementNamed wherever a source is judged for its own build.
 *
 * @throws {MaterializationEligibilityError} when the source is refused.
 */
export function assertNoUnboundParameter(source: PersistSource): void {
   let unbound: string[];
   try {
      unbound = unboundParameterNamesOf(sourceDefOf(source));
   } catch (err) {
      throw new MaterializationEligibilityError({
         reason: "free_parameter",
         message:
            `'${source.name}' cannot be materialized: its parameter surface ` +
            `could not be determined (${err instanceof Error ? err.message : String(err)}), ` +
            `so it cannot be proven to have no unbound parameter. It serves live.`,
      });
   }
   if (unbound.length > 0) {
      throw new MaterializationEligibilityError({
         reason: "free_parameter",
         message: `'${source.name}' cannot be materialized: ${unboundParameterReason(source.name, unbound)}. It serves live.`,
      });
   }
}

/**
 * Refuse a `#@ persist` source whose `storage=` names no destination
 * (declaration.ts): a destination left blank names no place to build, so it is
 * refused, never built in the source's own warehouse instead.
 *
 * Not part of {@link assertTierEligible}, on purpose. That gate is also read
 * for every OTHER source on a database table's address (the plan's, the
 * build's and the bind's sibling rule), so that a gated source's rows are
 * never served past its gate through a table it shares. A blank `storage=` is
 * one source's own mistake, not a gate: it refuses that source alone, and a
 * sibling with the same SQL still builds and serves. Called beside
 * assertTierEligible wherever a source is gated for its own build.
 *
 * @throws {MaterializationEligibilityError} when the source is refused.
 */
export function assertPlacementNamed(source: PersistSource): void {
   if (!declaresEmptyStorage(source)) return;
   throw new MaterializationEligibilityError({
      reason: "empty_storage",
      message: `'${source.name}' cannot be materialized: ${EMPTY_STORAGE_REASON}.`,
   });
}

/**
 * The eligibility gate for a source's table: the database authorize gate
 * ({@link assertDatabasePersistNotAuthorizeGated}), naming `#(rollup)` for
 * a rollup, and the current-time and managed-catalog refusals.
 *
 * @throws {MaterializationEligibilityError} when the source is refused.
 */
export function assertTierEligible(
   source: PersistSource,
   plan: TierGateInputs | undefined,
   annotationFields: AnnotationFields = deriveAnnotationFields(source),
): void {
   // Its `#@` route was dropped whole (parseRouteTag), so Publisher reads no
   // `name=` for it while Malloy still plans it. Building would
   // write a table into the source warehouse its author never named, so it is
   // refused and serves live.
   const subject = persistedResultSubject(source, plan);
   if (routeReadsEnv(source.annotations, "@")) {
      throw new MaterializationEligibilityError({
         reason: "env_reference",
         message: subject
            ? `${subject.label} cannot be materialized: its ${subject.line} ` +
              `reads the server's environment (@env.), so Publisher ignores ` +
              `all of its directives (name=, query_metadata) rather than ` +
              `build a table where its author did not say. ` +
              `${subject.answered} Move the value out of the model.`
            : `'${source.name}' cannot be materialized: one of its '#@' lines ` +
              `reads the server's environment (@env.), so Publisher ignores all ` +
              `of its '#@' directives (name=, queryMetadata) and serves ` +
              `it live rather than build a table where its author did not say. ` +
              `Move the value out of the model.`,
      });
   }
   assertManagedBuildRunsMalloySql(source, plan);
   const table = plan?.tables?.[source.sourceID];
   const rollup = table?.rollup;
   assertDatabasePersistNotAuthorizeGated(
      source,
      source.name,
      rollup ? "rollup" : "persist",
      table?.gate,
      annotationFields,
      {
         gateEnforcedAtRead: !!rollup && rollupGateEnforcedAtRead(rollup),
         ...(subject ? { subject } : {}),
      },
   );
   // A database `#(materialize)` table is read only through the served copy
   // (never Malloy's compiler manifest), which keeps the entry point's own
   // row-level gate under own-gate keeping as v1 database does: the gate policy
   // admits it, and the gated-sources switch is not needed. Every other gate is refused above (a joined, inherited or not
   // row-level one), so this refuses a gated one only when the policy does not
   // keep it, and a table is never built that cannot be served.
   if (
      table?.materialize &&
      referencesAuthorize(source) &&
      !gateEnforcedAtRead(source.sourceID, plan)
   ) {
      const reason = gateReasonOf(source);
      throw new MaterializationEligibilityError({
         reason,
         message:
            `Source '${source.name}' cannot be materialized (database ` +
            `'#(materialize)'): it is protected by an ` +
            `${gateKindsOf(source)} gate, and its table is read only through the ` +
            `served copy, which keeps only the entry point's own row-level ` +
            `gate. The source serves live.`,
      });
   }
   // A persisted view's or query's table over a gated source is read past
   // the gate only by its own leg, which never passes a gate (the view leg,
   // `legMayPassGate`; the query leg has no row). The table would be built
   // and never read past the gate, so it is refused.
   if (
      isPersistedResultSourceID(source.sourceID) &&
      referencesAuthorize(source)
   ) {
      const reason = gateReasonOf(source);
      throw new MaterializationEligibilityError({
         reason,
         message:
            `${subject?.label ?? `'${source.name}'`} cannot be materialized ` +
            `(database): the source it reads is protected by an ` +
            `${gateKindsOf(source)} gate, and a persisted view's or query's ` +
            `table is not read past a gate, so it would be built and never ` +
            `read. It is not built, and its queries are answered live.`,
      });
   }
   assertBuildReadsNoCurrentTime(source, plan);
}

/**
 * Refuse a v1 `#@ persist` source, a `#(materialize)` source, a persisted
 * view or a persisted query whose build reads the current time
 * ({@link buildReadsCurrentTime}: `now`, or a relative time filter string)
 * where a table as of its build is unsafe:
 *
 * - it is gated (`#(authorize)` or `#(access_filter)` beneath it): the rows a
 *   caller may see would be decided by a clock frozen at the build;
 * - it is an access input ({@link currentTimeAccessInput}): the rows it
 *   holds decide what a caller may see, so a frozen clock is a stale grant;
 * - it refreshes incrementally: a delta reads only rows past its watermark,
 *   so a window over the clock would never drop the rows it has passed.
 *
 * Every other such source builds, and is served as of its build and rebuilt
 * on every run (see {@link storedAsOfBuild}). A rollup is judged by its own
 * planner (rollup_plan.ts). A `#(materialize)` source's own `where:` is
 * judged by its planner (materialize_plan.ts), which re-applies a rolling
 * window at read; the build this checks is the rest of its relation, the
 * query of a query-shaped source above all, which nothing re-applies.
 */
function assertBuildReadsNoCurrentTime(
   source: PersistSource,
   plan: TierGateInputs | undefined,
): void {
   const table = plan?.tables?.[source.sourceID];
   if (table?.rollup) return;
   const reads = table?.materialize
      ? table.materialize.buildReadsCurrentTime === true
      : buildReadsCurrentTime(source);
   if (!reads) return;
   const why = currentTimeRefusalCause(source, plan);
   if (why === undefined) return;
   throw new MaterializationEligibilityError({
      reason: "current_time",
      message:
         `Source '${source.name}' cannot be materialized: the relation it ` +
         `persists reads the current time (\`now\`, or a relative time ` +
         `filter such as \`f'last 7 days'\`), so its table would hold the ` +
         `rows as of its build, and ${why}. It is not built and is answered ` +
         `live. To serve it from a table, ${
            table?.materialize
               ? "move the window out of its query into the source's own " +
                 "extend block as a rolling window (`where: ts >= now - 7 " +
                 "days`), which is applied again at every read."
               : "move the `now` or the filter into the persisted source's " +
                 "own extend block (a `where:`, dimension or measure there " +
                 "is applied at every read)."
         }`,
   });
}

/**
 * Why a source whose build reads the current time must not be stored as of
 * its build, or undefined when it may be ({@link assertBuildReadsNoCurrentTime}).
 */
function currentTimeRefusalCause(
   source: PersistSource,
   plan: TierGateInputs | undefined,
): string | undefined {
   if (referencesAuthorize(source)) {
      return (
         `it is protected by an ${gateKindsOf(source)} gate, ` +
         "whose decision a table as of its build would freeze"
      );
   }
   if (deriveAnnotationFields(source).refresh === "incremental") {
      return (
         "it refreshes incrementally, and a delta never re-reads the rows " +
         "its window has passed"
      );
   }
   if (currentTimeAccessInput(source, plan)) {
      return (
         "its rows feed an access decision (it is scoped by a given, joins " +
         "a source scoped by one, or a source that carries a gate or reads " +
         "a given extends, derives from, joins or composes it), so a table " +
         "as of its build would keep a grant past its time"
      );
   }
   return undefined;
}

/**
 * Whether a source's rows feed an access decision: its own read-time terms
 * or joins read a given (a caller-scoped source, or one that joins a grant
 * table, {@link admitGivenPositions}), or a definition of the package that
 * carries a gate or reads a given depends on it, at any depth: extends it,
 * derives from it with `->`, joins it, composes it, or builds a stored
 * relation over it (`accessReads`). Fails closed: an unknown closure, or a
 * classification that cannot be read, counts.
 */
function currentTimeAccessInput(
   source: PersistSource,
   plan: TierGateInputs | undefined,
): boolean {
   const admitted = admitGivenPositions(source);
   if (!admitted.ok) return true;
   if (admitted.terms.length > 0) return true;
   const reads = plan?.accessReads;
   if (reads === undefined) return true;
   return reads.includes(source.sourceID) || reads.includes(EVERY_SOURCE);
}
