// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Relationship } from "@malloydata/malloy-interfaces";
import {
   type Entity,
   type ListingContext,
   type ResolvedRequest,
   type ResultEntity,
   type SourceContextAuthorize,
   type SourceContextEntry,
   type SourceContextFilter,
   type SourceContextGiven,
   type SourceContextJoin,
} from "../model/types";
import {
   docsLeft,
   entityDocs,
   joinDoc,
   sourceContextKey,
} from "../model/package_entities";
import {
   hiddenJoinOn,
   joinsReach,
   type JoinTree,
} from "../../service/model/hidden_joins";
import type { StoredSourceSummary } from "../index/source_summaries";
import { SkillSetsUnavailableError } from "../../errors";
import {
   BUNDLED_CATALOG,
   resolveSkills,
   type ResolvedSkill,
} from "../../service/skills/package_skills";

/**
 * A stable, package-scoped identity for one entity: `kind:source:name`, so
 * every consumer comparing entities across responses (e.g. a retrieval
 * scorer) agrees on identity. `Entity.id` is a per-build sequence number and
 * is not stable across reloads.
 *
 * Always exactly three segments, so a caller splitting on ":" can read [1] as
 * the source: a source is its own container (`source:orders:orders`), and
 * segments are percent-encoded because a backtick-quoted identifier may
 * contain ":".
 */
export function entityId(
   kind: string,
   source: string | undefined,
   name: string,
): string {
   return [kind, source ?? name, name].map(encodeIdSegment).join(":");
}

/**
 * Percent-encode the two characters that would break `split(":")`: the
 * separator itself, and the escape character, so the encoding is reversible.
 */
function encodeIdSegment(segment: string): string {
   return segment.replace(/%/g, "%25").replace(/:/g, "%3A");
}

/**
 * The response shape: source-centric, snake_case, matching a hosted Malloy
 * retrieval API's `get_context` so one parser serves both. Only serialization
 * happens here; ranking runs upstream over the flat `ResultEntity[]`.
 *
 * Deliberate divergences: `entity_type` adds `join` and `query`;
 * Publisher-only fields (`source_info.joins`, `entity_id`, `relationship`,
 * `aliases`, `code`, the response-level retrieval fields) ride along; fields
 * Publisher cannot honestly fill (`prominence`, `values`, `values_indexed`)
 * are omitted rather than sent empty.
 */
interface ResourceId {
   environment: string;
   package: string;
   model_path: string;
   source: string;
}

interface SourceCardInfo {
   resource_id: ResourceId;
   /**
    * The LLM's one-line summary of the source when one is stored; otherwise the
    * first line of its doc (absent when undocumented).
    */
   one_line_summary?: string;
   /**
    * The LLM's full summary of the source. Only when one is stored AND the
    * request pins the source or a source search matched at most one source.
    */
   summary?: string;
   docs?: string;
   /** "dbmeta" when `docs` is the database's table description. */
   docs_source?: "dbmeta";
   givens?: SourceContextGiven[];
   accessFilter?: SourceContextAuthorize[];
   /** The `#(authorize)` locks — see `SourceContextEntry.authorize`. */
   authorize?: SourceContextAuthorize[];
   filter_params?: SourceContextFilter[];
   /** Publisher extension. Complete, so `[]` means "declares none". */
   joins: SourceContextJoin[];
}

/**
 * One search target an entity was picked for. There is no score: the order
 * of the sources and of their entities is the ranking. `match_reason` is
 * sent only as {@link uncheckedReason}, on a field served without the
 * ranking step's check.
 */
interface MatchedTarget {
   search_text: string;
   match_reason?: string;
}

interface SourceCardEntity {
   name: string;
   /** The published view/measure/dimension, plus Publisher's join and query. */
   entity_type: string;
   description?: string;
   /** "dbmeta" when `description` is the database's column description. */
   description_source?: "dbmeta";
   /**
    * Publisher extension. The one-hop join path (`account.region`) whose doc
    * `description` is: the field is a dimension defined as exactly that path,
    * with no doc of its own.
    */
   description_inherited_from?: string;
   data_type?: string;
   /**
    * Publisher extension. The data classes the field carries, sorted, as the
    * package's policy names them (for example `phi.direct_identifier`);
    * Publisher reads the shape, the policy owns the vocabulary. Declared on
    * the field with `#(classification)` lines, or inferred as the union of the
    * classes of the fields its expression reads when it declares none. Absent
    * when neither gives one. See docs/classification.md.
    */
   classifications?: string[];
   /** True when `classifications` was inferred from the fields the expression reads. */
   classification_inferred?: true;
   /**
    * The classified fields the expression reads, by path from the source,
    * nearest first, each with its classes. Present on a derived field, so a
    * declared set can be read against what it was derived from.
    */
   classification_inputs?: Array<{ field: string; classifications: string[] }>;
   /** Publisher extension. Stable `kind:source:name`; see {@link entityId}. */
   entity_id: string;
   /**
    * The entity's definition, present when the caller passed `include_code` or
    * pinned `scopes[].entity_name`. A dimension or measure carries its Malloy
    * expression; a view carries its definition as written in the model file. A
    * physical column has neither, so absence under that flag means the field
    * is raw rather than derived.
    */
   code?: string;
   relationship?: Relationship;
   /** The join traversal reaching this field, when it is not the source's own. */
   join_path?: string;
   /** Which search targets this entity was picked for. */
   matched_targets?: MatchedTarget[];
   aliases?: string[];
   /**
    * The stored strings of this dimension that a `dimensional_value` target
    * matched, best first. Publisher extension of the published shape: the
    * hosted service's `values[]` carries `prominence` too, which a server with
    * no value index has no counts to fill, so it is omitted.
    */
   values?: Array<{ value: string; search_text: string }>;
   /**
    * True when the entity is not one of the judge's picks but a field
    * returned beside them: a date field of the card's source, returned
    * because the question names a period; the reason says so. Absent on a
    * pick.
    */
   also_likely?: true;
   also_likely_reason?: string;
}

export interface SourceCard {
   source_info: SourceCardInfo;
   /**
    * The `source` targets whose search found this source, as the hosted
    * shape names them. Absent on a listing and when no source target found it.
    */
   matched_targets?: MatchedTarget[];
   entities?: SourceCardEntity[];
}

/**
 * Which compiled identities a caller does not see: a source no card of the
 * package is for (not exported, or deny-all), or one this request drops. Also
 * `withheld`, those it drops of the ones the package lists.
 */
function hiddenTargetsOf(
   sourceContext: ReadonlyMap<string, SourceContextEntry>,
   droppedSources: ReadonlySet<string>,
): { hidden: (id: string) => boolean; withheld: (id: string) => boolean } {
   const shown = new Map<string, boolean>();
   for (const [key, { id }] of sourceContext) {
      if (id === undefined) continue;
      shown.set(id, !droppedSources.has(key) && shown.get(id) !== false);
   }
   return {
      hidden: (id) => shown.get(id) !== true,
      withheld: (id) => shown.get(id) === false,
   };
}

/**
 * The join as this caller may see it. The cached context names every listed
 * target and holds its doc for a join that has none of its own.
 */
function shownJoin(
   join: SourceContextJoin,
   joins: JoinTree | undefined,
   hidden: (id: string) => boolean,
): SourceContextJoin {
   const at = hiddenJoinOn(joins, join.name, hidden);
   if (!at) return join;
   const { doc } = entityDocs([...at.join.notes]);
   return {
      name: join.name,
      relationship: join.relationship,
      ...(doc ? { doc: joinDoc(doc) } : {}),
   };
}

/** The row as this caller may see it: of a field reached through a hidden target, its name and type. */
function shownRow(
   row: ResultEntity,
   joins: JoinTree | undefined,
   hidden: (id: string) => boolean,
): ResultEntity {
   const shown = { ...row };
   const docs = docsLeft(row, joins, hidden);
   if (docs) {
      shown.doc = docs.doc;
      shown.docInheritedFrom = docs.docInheritedFrom;
      delete shown.docSource;
      delete shown.classificationInputs;
   }
   const path = row.kind === "join" ? row.name : row.joinPath;
   if (path !== undefined && hiddenJoinOn(joins, path, hidden)) {
      delete shown.code;
      delete shown.classifications;
      delete shown.classificationInferred;
      delete shown.classificationInputs;
      return shown;
   }
   const inputs = shown.classificationInputs?.filter(
      ({ field }) => !hiddenJoinOn(joins, field, hidden),
   );
   if (inputs?.length) shown.classificationInputs = inputs;
   else delete shown.classificationInputs;
   return shown;
}

/** A description, ended as a sentence when `note` follows it. */
export function describedWith(
   doc: string | undefined,
   note: string | undefined,
): string {
   const own = doc?.trim();
   if (!note || !own) return note ?? doc ?? "";
   return `${/[.!?:…]["')\]]*$/.test(own) ? own : `${own}.`} ${note}`;
}

/**
 * Group a ranked entity list into the source-centric response shape.
 *
 * Sources and entities keep their first-appearance (rank) order rather than
 * being re-sorted, so this cannot disagree with the ranking. A `kind: "source"`
 * row becomes the card itself, not a row in its `entities`.
 */
export function toSourceResults(
   results: ResultEntity[],
   sourceContext: Map<string, SourceContextEntry>,
   environmentName: string,
   packageName: string,
   /** Search texts by target index, for matched_targets. Empty on a listing. */
   searchTexts: Map<number, string> = new Map(),
   /** Serialize each entity's Malloy expression; off unless asked for. */
   includeCode = false,
   /** Sources hidden from this caller, deny-all ones included: no card is minted for one, and no join names one. */
   droppedSources: Set<string> = new Set(),
   /** Stored LLM source summaries, when the package has any. */
   summaries?: SummaryView,
): SourceCard[] {
   const bySource = new Map<string, SourceCard>();
   const { hidden, withheld } = hiddenTargetsOf(sourceContext, droppedSources);

   const cardFor = (
      name: string | undefined,
      modelPathFallback: string,
   ): SourceCard | undefined => {
      // Type narrowing only: no ranked row reaches here without a source.
      if (!name) return undefined;
      // Defense in depth: collectEntities already drops these, but this is the
      // one place that can mint a card from a bare name, so a future path that
      // forgets the drop cannot leak a deny-all source's name and shape.
      const key = sourceContextKey(modelPathFallback, name);
      if (droppedSources.has(key)) {
         return undefined;
      }
      let entry = bySource.get(key);
      if (!entry) {
         const ctx = sourceContext.get(key);
         // A stored summary is written from the docs of what the source joins.
         const stored = joinsReach(ctx?.joinTree, withheld)
            ? undefined
            : summaries?.stored.get(key);
         const oneLine = stored?.oneLineSummary ?? ctx?.oneLineSummary;
         entry = {
            source_info: {
               resource_id: {
                  environment: environmentName,
                  package: packageName,
                  model_path: modelPathFallback,
                  source: name,
               },
               ...(oneLine ? { one_line_summary: oneLine } : {}),
               ...(stored && summaries?.full.has(key)
                  ? { summary: stored.summary }
                  : {}),
               ...(ctx?.doc ? { docs: ctx.doc } : {}),
               ...(ctx?.doc && ctx.docSource
                  ? { docs_source: ctx.docSource }
                  : {}),
               ...(ctx?.givens ? { givens: ctx.givens } : {}),
               ...(ctx?.accessFilter ? { accessFilter: ctx.accessFilter } : {}),
               ...(ctx?.authorize ? { authorize: ctx.authorize } : {}),
               ...(ctx?.filters ? { filter_params: ctx.filters } : {}),
               joins: (ctx?.joins ?? []).map((join) =>
                  shownJoin(join, ctx?.joinTree, hidden),
               ),
            },
         };
         bySource.set(key, entry);
      }
      return entry;
   };

   for (const row of results) {
      const entry = cardFor(row.source, row.modelPath);
      if (!entry) continue;
      const key = sourceContextKey(row.modelPath, row.source ?? "");
      const r = shownRow(row, sourceContext.get(key)?.joinTree, hidden);
      const description = describedWith(r.doc, r.docNote);
      if (r.kind === "source") {
         // The source itself matched: the source targets it answers name it,
         // and its full (untruncated) doc supersedes the truncated context
         // copy.
         const matched = matchedTargetsFor(r, searchTexts).matched_targets;
         if (matched) entry.matched_targets = matched;
         if (r.doc) {
            entry.source_info.docs = r.doc;
            if (r.docSource) entry.source_info.docs_source = r.docSource;
            else delete entry.source_info.docs_source;
         }
         continue;
      }
      const entity: SourceCardEntity = {
         name: r.name,
         entity_type: r.kind,
         entity_id: entityId(r.kind, r.source, r.name),
         ...(description ? { description } : {}),
         ...(r.doc && r.docSource ? { description_source: r.docSource } : {}),
         ...(r.doc && r.docInheritedFrom
            ? { description_inherited_from: r.docInheritedFrom }
            : {}),
         ...(r.dataType ? { data_type: r.dataType } : {}),
         ...(r.classifications ? { classifications: r.classifications } : {}),
         ...(r.classificationInferred ? { classification_inferred: true } : {}),
         ...(r.classificationInputs
            ? { classification_inputs: r.classificationInputs }
            : {}),
         ...(r.relationship ? { relationship: r.relationship } : {}),
         ...(r.joinPath ? { join_path: r.joinPath } : {}),
         ...(includeCode && r.code ? { code: r.code } : {}),
         ...matchedTargetsFor(r, searchTexts),
         ...(r.aliases ? { aliases: r.aliases } : {}),
         ...(r.values && r.values.length > 0
            ? {
                 values: r.values.map((v) => ({
                    value: v.value,
                    search_text: v.searchText,
                 })),
              }
            : {}),
         ...(r.alsoLikely
            ? { also_likely: true as const, also_likely_reason: r.alsoLikely }
            : {}),
      };
      (entry.entities ??= []).push(entity);
   }
   return Array.from(bySource.values());
}

/**
 * The stored LLM summaries a response may use, and for which sources it may
 * carry the full text. Built by {@link summaryViewFor}.
 */
interface SummaryView {
   /** Every current stored summary of the package, by sourceContextKey. */
   stored: ReadonlyMap<string, StoredSourceSummary>;
   /** Keys of the cards that carry `summary`, not just `one_line_summary`. */
   full: ReadonlySet<string>;
}

/**
 * The full summary rides only on a card the caller has narrowed to: the scope
 * pins the source, or a source search matched at most one source. A broader
 * answer carries the one-liner alone, so the response stays a list of sources
 * to choose from instead of a page of prose.
 */
export function summaryViewFor(
   stored: ReadonlyMap<string, StoredSourceSummary> | undefined,
   request: Pick<ResolvedRequest, "sourceName">,
   cards: ReadonlyArray<{
      key: string;
      source: string;
      rows: readonly ResultEntity[];
   }>,
): SummaryView | undefined {
   if (!stored || stored.size === 0) return undefined;
   const full = new Set<string>();
   if (request.sourceName) {
      for (const card of cards) {
         if (card.source === request.sourceName) full.add(card.key);
      }
   }
   // A source row is there only because a source target matched it. Counted by
   // source name: the same source resolved from two files is one answer.
   const matched = new Set(
      cards
         .filter((card) => card.rows.some((r) => r.kind === "source"))
         .map((card) => card.source),
   );
   if (matched.size <= 1) {
      for (const card of cards) {
         if (matched.has(card.source)) full.add(card.key);
      }
   }
   return { stored, full };
}

/**
 * The fixed reason on a field served for a target without the ranking
 * step's check (its source's pick call failed or was never sent).
 */
function uncheckedReason(searchText: string): string {
   return `A top search match for ${JSON.stringify(searchText)}, served without the final ranking step's check.`;
}

/**
 * Which of the caller's search targets this row was picked for. Omitted when
 * none was (a listing). Ordered by target index, the order the caller wrote
 * them, so the response reads in request order.
 */
function matchedTargetsFor(
   r: ResultEntity,
   searchTexts: Map<number, string>,
): { matched_targets?: MatchedTarget[] } {
   const matched = [...new Set(r.matchedTargets ?? [])]
      .sort((a, b) => a - b)
      .flatMap((index) => {
         const search_text = searchTexts.get(index);
         if (search_text === undefined) return [];
         return r.uncheckedTargets?.includes(index)
            ? [{ search_text, match_reason: uncheckedReason(search_text) }]
            : [{ search_text }];
      });
   return matched.length > 0 ? { matched_targets: matched } : {};
}

/**
 * The fields every retrieval path (browse, semantic, lexical) carries from an
 * indexed entity onto a ranked one, shared so a new field reaches every path.
 *
 * `matchedTargets` and `values` stay at the call site: only a ranked answer
 * has them.
 */
export function projectEntity(
   e: Entity,
   environmentName: string,
   packageName: string,
): ResultEntity {
   return {
      kind: e.kind,
      name: e.name,
      source: e.source,
      environmentName,
      packageName,
      modelPath: e.modelPath,
      doc: e.doc,
      ...(e.embedDoc ? { embedDoc: e.embedDoc } : {}),
      ...(e.docSource ? { docSource: e.docSource } : {}),
      ...(e.docInheritedFrom ? { docInheritedFrom: e.docInheritedFrom } : {}),
      ...(e.relationship ? { relationship: e.relationship } : {}),
      ...(e.aliases ? { aliases: e.aliases } : {}),
      ...(e.joinPath ? { joinPath: e.joinPath } : {}),
      ...(e.dataType ? { dataType: e.dataType } : {}),
      ...(e.classifications ? { classifications: e.classifications } : {}),
      ...(e.classificationInferred ? { classificationInferred: true } : {}),
      ...(e.classificationInputs
         ? { classificationInputs: e.classificationInputs }
         : {}),
      ...(e.code ? { code: e.code } : {}),
   };
}

/**
 * The warnings that open every payload, in order: staleness, then the caller's
 * extras, then whatever the path itself adds.
 */
export function makeWarningsFor(ctx: Pick<ListingContext, "warnings">) {
   /**
    * Spread into a payload to attach `warnings`; {} when there is nothing to
    * say. A list, not one joined string, because each warning has its own
    * remedy.
    */
   return (...extra: (string | undefined)[]) => {
      const warnings = [...ctx.warnings, ...extra].filter(
         (warning): warning is string => Boolean(warning),
      );
      return warnings.length > 0 ? { warnings } : {};
   };
}

/** Most description characters `skillsFor` attaches to one response, across every skill. */
const SKILLS_DESCRIPTION_BUDGET = 4000;

/**
 * Spread into a payload to attach `skills`: the package's own guides, name and
 * description only ({} when it ships none). Every description rather than a
 * ranked subset, because ranking could hide the guide that says the question
 * is being asked wrong. Bodies stay behind get_skill.
 */
export function skillsFor(ctx: Pick<ListingContext, "pkgIndex">) {
   // Descriptions are author-written and ride every response, so their total is bounded.
   let budget = SKILLS_DESCRIPTION_BUDGET;
   let listed: ResolvedSkill[];
   try {
      listed = resolveSkills(
         BUNDLED_CATALOG,
         ctx.pkgIndex.pkg.defaultSkills(),
      ).filter((skill) => skill.origin === "package");
   } catch (error) {
      if (!(error instanceof SkillSetsUnavailableError)) throw error;
      // The models still answer; the note says the package's guidance is missing, not absent.
      return {
         skills_note: `This package's own guidance could not be read, so none is listed. ${error.message}`,
      };
   }
   const skills = listed.map((skill) => {
      const description = skill.description.slice(0, budget);
      budget -= description.length;
      return { name: skill.name, description };
   });
   return skills.length > 0
      ? {
           skills,
           skills_note:
              "This package ships its own guidance, listed above. Read the relevant one before relying on names or conventions from this package. If it is already loaded as a skill, use that; otherwise fetch it with get_skill(skill_name, scopes), and if that tool is not available to you, proceed and say which guidance you could not read. A guide whose name matches a built-in one replaces it here only where the package lists it in its `default` set's `overrides`.",
        }
      : {};
}

/**
 * What a listing page leaves out, or undefined on a last page. Its remedy is
 * paging, not raising the limit, which is capped, so a source with more
 * fields than the cap would never be listed in full. A field listing across a
 * package does not page; its remedy is listing one source. A page past the end
 * says so, rather than coming back empty and silent, which reads as "no
 * fields".
 */
export function listingPageWarning(page: {
   /** The control that pages this listing, or "none" when it is capped. */
   pager: "offset" | "entity_offset" | "none";
   unit: "sources" | "entities";
   skipped: number;
   returned: number;
   total: number;
}): string | undefined {
   const { pager, unit, skipped, returned, total } = page;
   if (pager !== "none" && returned === 0 && skipped > 0 && total > 0) {
      return `${pager} ${skipped} is past the end: there are ${total} ${unit} in scope. Start again without ${pager}.`;
   }
   if (skipped + returned >= total) return undefined;
   if (pager === "none") {
      return `Returned ${returned} of ${total} ${unit} in scope. To see the rest, list one source's fields by setting scopes[].source (that listing pages with entity_offset), or narrow with search_text.`;
   }
   const after = skipped > 0 ? `, after skipping the first ${skipped}` : "";
   return `Returned ${returned} of ${total} ${unit} in scope${after}. Pass next_${pager} back as ${pager}, with every other argument unchanged, for the next page, or narrow with search_text or more targeted scopes.`;
}
/**
 * A target type this server cannot search, said plainly with the remedy that
 * works. Reached only when value search is turned off
 * (`retrieval.dimensionValues.enabled: false`): then a `dimensional_value`
 * target has nothing to match, and the answer is the one the analysis skill
 * gives: target the dimension, then read its distinct values with a query.
 */
export function unsupportedTargetWarnings(request: ResolvedRequest): string[] {
   const warnings: string[] = [];
   if (request.unsupported.length > 0) {
      const named = [...new Set(request.unsupported)].join(", ");
      warnings.push(
         `No index for target_type ${named}: this server indexes the semantic model, not the values stored in it. Target the dimension instead, then read its distinct values with execute_query (e.g. run: source -> { group_by: the_dimension }).`,
      );
   }
   if (request.textlessValueTargets) {
      warnings.push(
         "A dimensional_value target needs search_text: it looks up the value you give it and does not list values. To list a dimension's values, run it with execute_query (e.g. run: source -> { group_by: the_dimension }).",
      );
   }
   return warnings;
}
