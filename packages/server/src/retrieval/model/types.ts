// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { JoinTree } from "../../service/model/hidden_joins";
import type { Relationship } from "@malloydata/malloy-interfaces";
import type { GivenValue } from "@malloydata/malloy";
import type { Package } from "../../service/package/package";
import type { ClassifiedInput } from "../../service/governance/classification";

/**
 * The most sources one call may return. Shared by the parameter schema, the
 * truncation warnings and the scan, which must agree.
 */
export const MAX_LIMIT = 150;

/**
 * The request shape, matching the hosted retrieval API's `GetContextRequest`
 * field for field so one caller and eval harness serve both.
 *
 * Divergences: a search needs exactly one package in `scopes` (or a server
 * serving one), because indexes are built per package and lazily, so an
 * unscoped search could not tell "not modelled" from "not indexed yet"; with
 * no `search_targets` a call lists instead (get_context_levels.ts); there are
 * no organizations or workspaces; and `target_type` adds `join` and `query`. `dimensional_value` is answered from the value index built at load
 * (../index/values_index.ts), and for a gated source by a lookup through the
 * query path with the caller's givens (../search/values.ts); with
 * `retrieval.dimensionValues.enabled: false` it is accepted and answered with
 * a warning.
 */
export const SEARCH_TARGET_TYPES = [
   "source",
   "dimension",
   "measure",
   "view",
   "query",
   "dimensional_value",
   "join",
] as const;

export type SearchTargetType = (typeof SEARCH_TARGET_TYPES)[number];

/** What `package_info` carries for a call scoped to one whole package. */
export interface PackageInfo {
   environment: string;
   package: string;
   description?: string;
   one_line_summary?: string;
}

/**
 * Why a search answered `retrieval: "error"` or a `lexical` result had no
 * embedding. Errors: `no-credential` (the credential file is missing,
 * unreadable or empty), `provider-error` (the embedding call failed),
 * `unavailable` (the index could not be built), `invalid-givens` (the givens
 * failed validation). Lexical: `credential-withheld` (the credential file
 * holds no key for now), `vectors-rebuilding` (a key arrived and the vectors
 * are being built), `vectors-rebuild-failed` (building them with the key
 * failed). docs/configuration.md lists the same set.
 */
export type RetrievalReason =
   | "no-credential"
   | "provider-error"
   | "unavailable"
   | "invalid-givens"
   | "credential-withheld"
   | "vectors-rebuilding"
   | "vectors-rebuild-failed";

/** The agent-facing account of a failure: what went wrong and what to try. */
export interface SearchErrorDetails {
   message: string;
   suggestions: string[];
}

/**
 * What a ranked search answers, before any wire envelope: the payload, or a
 * failure with the payload fields that ride beside the error (an empty
 * `sources`, `retrieval_reason`, ...). Only the get_context tool turns it into
 * an MCP result.
 */
export type SearchResult =
   | { ok: true; payload: Record<string, unknown> }
   | { ok: false; error: SearchErrorDetails; payload: Record<string, unknown> };

/** A successful search's payload. */
export function searchAnswer(payload: Record<string, unknown>): SearchResult {
   return { ok: true, payload };
}

/** A failed search: the error, and the payload fields that ride beside it. */
export function searchFailure(
   error: SearchErrorDetails,
   payload: Record<string, unknown>,
): SearchResult {
   return { ok: false, error, payload };
}

/**
 * A retrievable model entity: a source, one of its views, a field (dimension or
 * measure) defined on a source, a join it declares, or a named query. Sources,
 * views, fields, and joins come from the compiled SourceInfo
 * (Model.getSourceInfos()); named queries from Model.getQueries().
 */
export interface Entity {
   id: string;
   kind: "source" | "view" | "query" | "dimension" | "measure" | "join";
   name: string;
   source: string | undefined;
   modelPath: string;
   // Human-facing doc for the response (may fall back to raw annotations).
   doc: string;
   // Doc text only (`#(doc)`, `#"` or the `#(dbmeta)` description), used as
   // embedding and LLM input; never carries predicate annotations
   // (#(access_filter) etc.) that must not leave the machine.
   embedDoc: string;
   // "dbmeta" when the doc text is the database's description, not the
   // model's.
   docSource?: "dbmeta";
   /**
    * The one-hop join path (`account.region`) whose doc `doc` reports: the
    * field is a dimension defined as exactly that path, with no doc of its
    * own. Absent when the doc is the field's own, or there is none.
    */
   docInheritedFrom?: string;
   // Whether aggregating through this entity fans out. On a `kind: "join"`
   // entity, the join's cardinality; on a field reached through a join, the
   // widest relationship on its path; on a member of a repeated record
   // (`lines.sku`, `tags.each`), `many`, with or without a join.
   relationship?: Relationship;
   // On `kind: "join"` entities: the source the join leads to, when the
   // compiled model names one. Read by the source summary; never serialized.
   joinTarget?: string;
   // The file defining `joinTarget`; with it, identifies the source when two
   // files define a source of the same name.
   joinTargetModelPath?: string;
   // Other spellings of this same field collapsed into it (see
   // collapseAliases). Present only when non-empty.
   aliases?: string[];
   // The authored expression text. Absent on a physical column, so absence
   // means the field is raw. Serialized only with `include_code`.
   code?: string;
   // When this field's whole definition references another field (`dimension:
   // site is SITE`, or a record member, `delivery_city is delivery.city`),
   // that field's name, dotted for a path; it makes alias collapsing exact. A
   // path through a join is recorded too, but never folds: collapseAliases
   // folds only a source's own fields, and a joined field is a different
   // column, not another spelling.
   aliasOf?: string;
   // Malloy type of a dimension or measure ("string", "number", "date", ...).
   dataType?: string;
   // The data classes of a dimension or measure, sorted, as the package's
   // policy names them: its own `#(classification)` lines, or the union of
   // the classes of the fields it reads when it declares none. Absent when
   // neither gives one.
   classifications?: string[];
   // True when `classifications` was inferred from the fields the expression
   // reads rather than declared on the field.
   classificationInferred?: true;
   // The classified fields the expression reads, by path from the source,
   // nearest first. Present on a derived field; absent on a raw column.
   classificationInputs?: ClassifiedInput[];
   // For a field reached THROUGH a join, the traversal that reaches it
   // ("orders", or "order_items.inventory_items"), which is also the dotted
   // prefix of `name`. Absent on a source's own fields. See collectJoinedFields.
   joinPath?: string;
   // For a member of a record column (a BigQuery RECORD, a DuckDB STRUCT):
   // the record's path, after `joinPath` when the record is on a joined
   // source (`delivery`, `delivery.address`). A member of a source's own
   // record is that source's own field, not one reached through a join, so
   // it has no `joinPath`. See collectRecordMembers.
   recordPath?: string;
   // For a member reached through a join whose relationship the member
   // widens (a repeated record's `items.sku` behind a join_one): the join
   // path's own relationship, which `relationship` no longer shows.
   joinRelationship?: Relationship;
}

/**
 * One ranked entity, INTERNAL to ranking. `score` (cosine) rides only on
 * semantic results. This never reaches the wire: toSourceResults converts a
 * list of these into the response shape, which is where identity is assigned.
 */
export interface ResultEntity {
   kind: string;
   name: string;
   source: string | undefined;
   environmentName: string;
   packageName: string;
   modelPath: string;
   doc: string;
   /**
    * The doc text alone, with no annotation fallback (see Entity.embedDoc).
    * The LLM stages read this, never `doc`, which can carry raw annotation
    * lines. Never serialized.
    */
   embedDoc?: string;
   docSource?: "dbmeta";
   /**
    * The one-hop join path (`account.region`) whose doc `doc` reports: the
    * field is a dimension defined as exactly that path, with no doc of its
    * own. Absent when the doc is the field's own, or there is none.
    */
   docInheritedFrom?: string;
   /** A sentence of Publisher's own, which ends the description. */
   docNote?: string;
   relationship?: Relationship;
   /** Other spellings of this field in its own source, collapsed into it. */
   aliases?: string[];
   /**
    * The entity's definition: a dimension's or measure's Malloy expression, or
    * a view's definition sliced from the model file. Serialized only when the
    * request asks for code.
    */
   code?: string;
   /** Malloy type of a dimension or measure. */
   dataType?: string;
   /** The field's classes, declared or inferred; absent when neither gives one. */
   classifications?: string[];
   /** True when the class came from the fields the expression reads. */
   classificationInferred?: true;
   /** The classified fields the expression reads, nearest first. */
   classificationInputs?: ClassifiedInput[];
   /** The join traversal reaching this field; absent on a source's own. */
   joinPath?: string;
   /**
    * The search targets (by index) whose pick this row is, for
    * `matched_targets`. A ranked answer carries no score: its order is the
    * ranking.
    */
   matchedTargets?: number[];
   /**
    * The targets of `matchedTargets` this row was served for unjudged (its
    * source's pick call failed, or was never sent): each one's
    * `matched_targets` entry says the ranking step did not check it.
    */
   uncheckedTargets?: number[];
   /**
    * The dimension's stored strings that matched a value target, best first.
    * A field reached through a join carries them only when its own source
    * has no access gate and no caller key (search/group.ts).
    */
   values?: Array<{ value: string; searchText: string }>;
   /**
    * The row is not a judge pick but a field returned beside them (a date
    * field for a period the question names), and this is why. Serialized as
    * `also_likely: true` and `also_likely_reason`.
    */
   alsoLikely?: string;
}

/** A join as reported in source context: enough to write the traversal. */
export interface SourceContextJoin {
   name: string;
   relationship: Relationship;
   /**
    * The source the join points at, and the model file it is listed under:
    * its `source_info.resource_id`. Both absent when the package does not
    * list the target, when it is hidden from the caller (response.ts), and
    * when it has no name (a table, SQL, or a source extended in the join).
    */
   target_source?: string;
   target_model_path?: string;
   doc?: string;
}

/**
 * The parent-source context for one source represented in `results`, reported
 * once per response for every source behind a result, so a field hit always
 * arrives with its source's grain and join guidance regardless of phrasing.
 */
export interface SourceContextEntry {
   /** The source's compiled identity (`name@file`), which a rename keeps. Never serialized. */
   id?: string;
   /**
    * Its joins as the compiler read them: what a response cuts by when one
    * points at a source hidden from the caller. Never serialized.
    */
   joinTree?: JoinTree;
   name: string;
   modelPath: string;
   /** Truncated to SOURCE_DOC_MAX_CHARS; the model file has the full text. */
   doc: string;
   docSource?: "dbmeta";
   /**
    * Every join the source declares, not just retrieved ones, so an empty
    * array authoritatively means "declares no joins".
    */
   joins: SourceContextJoin[];
   /** The source's doc reduced to its first line, capped. Absent when undocumented. */
   oneLineSummary?: string;
   /** Model-level `given:` parameters in scope for this source. */
   givens?: SourceContextGiven[];
   /**
    * The `#(access_filter)` gates in force on this source, and the givens each
    * one reads.
    *
    * Report-only, never a predicate to evaluate caller-side: the list flattens
    * gates carried in from elsewhere, they are AND-ed, and an unattributable
    * gate reports the fail-closed placeholder "false". Read it as "this source
    * is gated, and these are the givens to supply". See docs/authorize.md.
    */
   accessFilter?: SourceContextAuthorize[];
   /**
    * The `#(authorize)` locks in force on this source: they decide whether the
    * caller may reach the source at all (403, not an empty result). Same
    * report-only caveats. A source gated only by an unconditional deny never
    * reaches a card.
    */
   authorize?: SourceContextAuthorize[];
   /** Filters the source declares via `#(filter)`. */
   filters?: SourceContextFilter[];
}

/** A `given:` a caller may supply, as the model declares it. */
export interface SourceContextGiven {
   name: string;
   type?: string;
   annotations?: string[];
   default?: string;
}

/**
 * A filter a source exposes via `#(filter)`. On the card because a caller that
 * cannot see a required filter cannot supply it, and the query fails.
 */
export interface SourceContextFilter {
   name: string;
   type: string;
   dimension?: string;
   required?: boolean;
}

/** One gate, on either route, with the givens its expression reads. */
export interface SourceContextAuthorize {
   expression: string;
   given_names: string[];
}

/** One search target that carries text, kept with the index it came in at. */
export interface ResolvedSearch {
   /** Position in the caller's search_targets, reported as matched_targets. */
   targetIndex: number;
   targetType: SearchTargetType;
   text: string;
   /** Entity kinds this target may match. */
   kinds: string[];
   /**
    * A `dimension` target's `example_values`: values the user named that the
    * field should hold, searched against stored values. Absent when none.
    */
   exampleValues?: string[];
}

/** A `dimensional_value` target that carries text, kept with its index. */
export interface ResolvedValueSearch {
   targetIndex: number;
   text: string;
}

/**
 * The request reduced to what retrieval works in: one scope, the kinds in
 * play, and the searches to rank. Resolved once so the listing and ranked
 * paths cannot disagree about what was asked.
 */
export interface ResolvedRequest {
   /**
    * The caller's givens as the trusted tier set them. Sources whose lock
    * cannot admit the caller on the secure ones are omitted, and dimension
    * value lookups read them through the query path, where they unlock
    * `#(authorize)` and `#(access_filter)` exactly as for `execute_query`.
    * Entity ranking never reads them. Absent: none.
    */
   givens?: Record<string, GivenValue>;
   /**
    * Only `source` targets, none with text: the catalog browse. It pages by
    * `offset` (sources), and its cards go thin. A source-scoped field
    * listing also resumes, by `entityOffset`.
    */
   pureSourceListing: boolean;
   environmentName: string;
   packageName: string;
   modelPath?: string;
   sourceName?: string;
   entityName?: string;
   /** Every kind any target selects. Empty only if every target was unsupported. */
   kinds: Set<string>;
   searches: ResolvedSearch[];
   /**
    * `dimensional_value` targets with text, answered by the values stage rather
    * than by entity retrieval. Empty when value search is turned off.
    */
   valueSearches: ResolvedValueSearch[];
   /** `dimensional_value` targets sent with no `search_text`, for a warning. Absent when none. */
   textlessValueTargets?: number;
   /** Filter parameter values; read by value lookups for sources with required filters. */
   filterParams?: Record<string, string | string[]>;
   /** True when no target carried search text: enumerate, do not rank. */
   listingOnly: boolean;
   /** Serialize each entity's Malloy expression as `code`. */
   includeCode: boolean;
   /** The caller's `user_prompt`: the question, read by the ranking step (box 5). */
   userPrompt?: string;
   /** Targets naming a type this server cannot search, for a warning. */
   unsupported: SearchTargetType[];
   limit: number;
   /** Sources to skip: pages a source browse or a held ranked result. */
   offset: number;
   /**
    * Fields to skip in one source's field listing (entity targets, none with
    * text, scoped to a source): its paging control, separate from `offset`,
    * which counts sources. A field listing across a package does not page.
    */
   entityOffset: number;
}

/** What a listing needs: the request, the package's entity index, and the warnings to lead with. */
export interface ListingContext {
   request: ResolvedRequest;
   pkgIndex: PackageIndex;
   warnings: string[];
   /**
    * The package's own description, on a listing of one whole package that
    * the caller sent no targets for (get_context_levels.ts).
    */
   packageInfo?: PackageInfo;
}

/** One source reachable from a root source by joins. */
export interface JoinReach {
   /** Name of the source the fields live on. */
   targetSource: string;
   /**
    * The file defining that source; with `targetSource`, the source's identity,
    * since two files can define a source of the same name.
    */
   targetModelPath: string;
   /** Join names from the root, root not included. Aliases, not source names. */
   path: string[];
   /** Widest relationship on the path; "many" anywhere means fan-out. */
   fanout: Relationship;
}

/** For each root source (sourceContextKey), every source reachable by joins. */
export type JoinTopology = ReadonlyMap<string, readonly JoinReach[]>;

export interface PackageIndex {
   pkg: Package;
   byId: Map<string, Entity>;
   /** `byId`'s values as one frozen array, the same on every call. */
   retrievalEntities: readonly Entity[];
   /**
    * `retrievalEntities` without the joined copies (those with a joinPath),
    * frozen once.
    */
   directEntities: readonly Entity[];
   /**
    * Which sources each source reaches by joins, up to
    * JOIN_TOPOLOGY_MAX_DEPTH deep, read from the compiled model. A source
    * whose model has no compiled IR reaches nothing here.
    */
   topology: JoinTopology;
   entityCount: number;
   /** Per-source context, keyed by source name. Built once with the index. */
   sourceContext: Map<string, SourceContextEntry>;
   /**
    * Sources dropped for an unconditional deny-all gate; cardFor refuses
    * these. A request's copy also holds the sources the caller's lock hides
    * (get_context_tool.ts), which it lists again in `lockedSources`.
    */
   droppedSources: Set<string>;
   /**
    * On a request's copy only: the sources in `droppedSources` that are there
    * because the caller's `#(authorize)` lock hides them, not for a deny-all
    * gate. Their givens are still declared (declared_inputs.ts).
    */
   lockedSources?: ReadonlySet<string>;
   /**
    * True when some model could not say which givens it declares (it exposes
    * no compiled sources), so `sourceContext` may leave givens out.
    */
   givensUnknown?: true;
}
