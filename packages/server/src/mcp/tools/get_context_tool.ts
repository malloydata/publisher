// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   checkDeclaredInputs,
   undeclaredGivensRefusal,
} from "../../retrieval/search/declared_inputs";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { registerTool } from "../register_tool";
import type { EnvironmentCatalog } from "../../service/environment_ports";
import { InvalidArgumentError, PackageVersionError } from "../../errors";
import { compareNamesIgnoringCase, compareText } from "../../compare_text";
import { buildMalloyUri, classifyToolError } from "../handler_utils";
import {
   type AccessIdentity,
   accessIdentityOf,
} from "../../service/access_record";
import type { RequestExtra } from "../request_extra";
import { jsonResource, jsonToolError } from "../tool_response";
import { logger } from "../../logger";
import type { TraceMode } from "../../retrieval/search/engine";
import type { RetrievalService } from "../../retrieval/service";
import {
   convergedContextShape,
   exampleValuesError,
   matchesScope,
   resolveRequest,
   type GetContextParams,
} from "./get_context_request";
import {
   listingPageWarning,
   makeWarningsFor,
   projectEntity,
   skillsFor,
   toSourceResults,
   unsupportedTargetWarnings,
} from "../../retrieval/search/response";
import type {
   Entity,
   ListingContext,
   PackageIndex,
   ResolvedRequest,
   SearchResult,
} from "../../retrieval/model/types";
import { sourceContextKey } from "../../retrieval/model/package_entities";
import { lockedForCaller } from "../../service/discovery_lock";
import {
   packageInfoOf,
   resolveLevel,
   type LevelOutcome,
} from "./get_context_levels";
import type { GivenValue } from "@malloydata/malloy";
import { parseEnvironmentName, parsePackageName } from "../../service/identity";

/**
 * Contract rules first, reference last, because a tail-truncating client drops
 * whatever is last. The length budget is pinned in server.protocol.spec.ts.
 */
const GET_CONTEXT_DESCRIPTION = `Find the Malloy entities that answer a plain-English question.

## Contract rules
- Use returned names verbatim; never invent one.
- One field or concept per target: a list in one search_text is searched as one phrase and finds few.
- A value the user named goes in example_values on its field's dimension target; a dimensional_value target only when the field is unknown.
- At most one source target per call.
- No search_targets lists environments, packages, sources or fields, alphabetically. A search needs one package in scopes; with none, it searches the only one, or lists them and searches nothing.
- Read warnings and any error/stale field before trusting a number or calling data absent.
- Joins are all listed: empty means none. Never write a join in an answer: tell the user.
- Read a source's doc first: it has grain and population rules.
- accessFilter/authorize mean gated; a deny-all source never appears.
- Empty sources: nothing answered; see unresolved_targets.

## Parameters
search_targets: {target_type, search_text, example_values}; target_type: source|dimension|measure|view|join|dimensional_value; no search_text enumerates it. dimensional_value: one value as typed; stored strings return in entities[].values (gated: needs givens). scopes: {environment, package} + optional version, model_path, source, entity_name. user_prompt: the question (ranking). offset pages sources, entity_offset a scoped source's fields. include_code/entity_name returns code.

## Response
sources[], best first; a source repeats per model_path. source_info: resource_id -> execute_query's environmentName/packageName/version/modelPath/sourceName; docs (… = cut), one_line_summary, complete joins, givens, accessFilter/authorize, filter_params. entities[], matched only: name, entity_type, description, data_type, classifications, relationship (fan-out), join_path, aliases, entity_id, values[], matched_targets[]. No score: the order is the ranking.
ranking, returned of total_available, next_offset/next_entity_offset (35,000-char pages), warnings[], clusters, unresolved_targets. retrieval "indexing": retry soon. Errors carry retrieval_reason.`;

/**
 * An error payload keeps the success shape's empty `sources: []`, so a caller
 * can read it unconditionally. Routed through classifyToolError so each error
 * class carries real remediation (e.g. an unknown package says so).
 */
function contextError(uri: string, identifier: string, error: unknown) {
   return jsonToolError(
      uri,
      classifyToolError("getContext", identifier, error),
      { sources: [] },
   );
}

/** The MCP result for a ranked search: the one place it gets its envelope. */
function searchResource(
   uri: string,
   result: SearchResult,
): ReturnType<typeof jsonResource> {
   return result.ok
      ? jsonResource(uri, result.payload)
      : jsonToolError(uri, result.error, result.payload);
}

/**
 * Whether the package's most recent reload failed, as a warning to attach.
 */
async function staleNoteFor(
   environmentStore: EnvironmentCatalog,
   environmentName: string,
   packageName: string,
): Promise<string | undefined> {
   // A stale package answers exactly like a current one, from the model
   // compiled before the last save; nothing else in the payload can say so.
   // Best effort: a failed lookup must not take discovery down with it.
   let staleNote: string | undefined;
   try {
      const environment = await environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const stale = environment.getStaleCompileErrors().get(packageName);
      if (stale) {
         staleNote = `This package is STALE: its most recent reload failed to compile at ${stale.failedAt}, so these names, and any query you run against them, come from the model compiled BEFORE that save, not from the files on disk. Fix the model and call reload_package; get_status has the compile error.`;
      }
   } catch (error) {
      logger.debug("[MCP Tool getContext] staleness lookup failed", {
         environmentName,
         packageName,
         error: error instanceof Error ? error.message : String(error),
      });
   }
   return staleNote;
}

/**
 * Why a ranked search of the named version is refused, or undefined when it
 * may run: nothing was named, or the named version is the package's `latest`.
 */
async function nonLatestSearchRefusal(
   environmentStore: EnvironmentCatalog,
   resolved: ResolvedRequest,
   pkg: PackageIndex["pkg"],
): Promise<string | undefined> {
   const named = resolved.version?.requested();
   if (named === undefined) return undefined;
   const environment = await environmentStore.getEnvironment(
      parseEnvironmentName(resolved.environmentName),
      false,
   );
   let latestId: string | undefined;
   try {
      const latest = await environment.getPackage(
         parsePackageName(resolved.packageName),
         false,
      );
      latestId = latest.getVersionId();
   } catch (error) {
      // Versions with none made latest: the named one is not latest, so the
      // search is refused like any other. Every other failure is the
      // caller's to classify.
      if (!(error instanceof PackageVersionError && error.noLatest)) {
         throw error;
      }
      return `A search reads only the package's latest version, and this package has none yet. Nothing was searched. Fix: list ${named}'s sources and fields by sending the same scopes with no search_text; or make a version latest (PUT .../packages/${resolved.packageName}/latest) and search again.`;
   }
   if (latestId === pkg.getVersionId()) return undefined;
   return `A search reads only the package's latest version, and ${named} is not it (latest is ${latestId ?? "unversioned"}). Nothing was searched. Fix: drop scopes[].version to search latest; or list this version's sources and fields by sending the same scopes with no search_text; or make ${named} latest (PUT .../packages/${resolved.packageName}/latest) and search again.`;
}

/**
 * The (model path, source) keys of every published source whose lock cannot
 * admit a caller holding `givens`, over every listed model of the package.
 */
async function lockedSourceKeys(
   pkg: PackageIndex["pkg"],
   givens: Record<string, GivenValue>,
): Promise<Set<string>> {
   const keys = new Set<string>();
   const models = await pkg.listModels();
   for (const apiModel of models) {
      const modelPath = apiModel.path;
      if (!modelPath) continue;
      const model = pkg.getModel(modelPath);
      let sources;
      try {
         sources = model?.getSources?.();
      } catch {
         continue;
      }
      for (const name of lockedForCaller(sources, givens)) {
         keys.add(sourceContextKey(modelPath, name));
      }
   }
   return keys;
}

/**
 * Which control pages a listing: `offset` (sources) for a source browse,
 * `entity_offset` (fields) for one source's fields, and none for a field
 * listing across a package, which is capped. Undefined for a search.
 */
function listingPager(
   request: ResolvedRequest,
): "offset" | "entity_offset" | "none" | undefined {
   if (!request.listingOnly) return undefined;
   if (request.pureSourceListing) return "offset";
   return request.sourceName ? "entity_offset" : "none";
}

/**
 * Why the request's paging control is the wrong one for it, or undefined when
 * it is right. Each is refused rather than ignored: ignoring it would hand
 * back page 1 as if it were page 2.
 */
function misusedOffset(request: ResolvedRequest): string | undefined {
   const pager = listingPager(request);
   const fieldListing = pager === "entity_offset" || pager === "none";
   if (fieldListing && request.offset > 0) {
      return pager === "entity_offset"
         ? "Invalid offset: offset counts sources, and this is a field listing (entity targets with no search_text). Fix: send the previous response's next_entity_offset as entity_offset instead."
         : "Invalid offset: offset counts sources, and this is a field listing (entity targets with no search_text). Fix: set scopes[].source to list one source's fields, which page with entity_offset.";
   }
   if (pager !== "entity_offset" && request.entityOffset > 0) {
      return pager === "none"
         ? "Invalid entity_offset: entity_offset pages one source's fields, and this listing spans the package. Fix: set scopes[].source to the source whose fields you want."
         : "Invalid entity_offset: entity_offset pages one source's fields (dimension, measure, view or join targets with no search_text, scoped to a source). Fix: drop entity_offset; a search or a source listing pages with offset.";
   }
   return undefined;
}

/**
 * Where an entity falls within its source's listing: the source's own row,
 * then its own fields, then the members of its record columns
 * (`delivery.city`), then the fields reached through its joins (record
 * members of a joined source included).
 */
function listingGroup(e: Entity): number {
   if (e.kind === "source") return 0;
   if (e.joinPath) return 3;
   return e.recordPath ? 2 : 1;
}

/**
 * The order of every listing: sources alphabetically, ignoring case, and
 * within each source the groups of listingGroup, each alphabetically,
 * ignoring case. Ties fall to the case-sensitive name, then the model path,
 * the kind and the entity id, so the order never depends on the model's
 * declaration order. A ranked search keeps its own order.
 */
function listingOrder(a: Entity, b: Entity): number {
   return (
      compareNamesIgnoringCase(a.source ?? "", b.source ?? "") ||
      compareText(a.modelPath, b.modelPath) ||
      listingGroup(a) - listingGroup(b) ||
      compareNamesIgnoringCase(a.name, b.name) ||
      compareText(a.kind, b.kind) ||
      compareText(a.id, b.id)
   );
}

/**
 * The order the limit keeps rows in: group by group across every source
 * (every source's own fields, then every record member, then every joined
 * field), each group in listing order. A cut therefore always drops a
 * source's last groups, so each source shows a prefix of its full listing,
 * and a wide record or join cannot spend the limit before another source's
 * own fields.
 */
function keepOrder(a: Entity, b: Entity): number {
   return listingGroup(a) - listingGroup(b) || listingOrder(a, b);
}

/** Tier 3: nothing to rank, so enumerate what the targets name. */
function runListing(
   ctx: ListingContext,
   uri: string,
): ReturnType<typeof jsonResource> {
   const { request, pkgIndex } = ctx;
   const { environmentName, packageName, sourceName } = request;
   const { byId, sourceContext, droppedSources } = pkgIndex;
   const warningsFor = makeWarningsFor(ctx);
   // A drill-down (sourceName set) lists every entity the named source
   // offers, not just the source row the caller already has.
   const cardKey = (e: Entity) => sourceContextKey(e.modelPath, e.source ?? "");
   const scoped = Array.from(byId.values()).filter(
      (e) =>
         // A scoped source's own row always survives: it becomes the
         // card rather than competing for an entity slot.
         ((sourceName && e.kind === "source" && e.source === sourceName) ||
            request.kinds.has(e.kind)) &&
         matchesScope(e, request),
   );
   // A source the caller cannot enter spends no slot and is not counted.
   const matching = scoped.filter((e) => !droppedSources.has(cardKey(e)));
   // Which rows a page keeps (keepOrder): every source's own fields, then
   // its record members, then its joined fields, so a wide record or join
   // cannot spend the limit before another source's own fields. The rows a
   // page keeps are then sent in listing order (listingOrder), below.
   const inScope = matching.sort(keepOrder);
   // A listing is alphabetical, so it pages: a source browse by `offset`
   // (sources), one source's fields by `entity_offset` (fields). A field
   // listing across a package is capped at `limit`, not paged. The order
   // holds for a loaded package; a reload between pages can shift it. A field
   // drill-down's source row becomes the card on every page, so it is not a
   // row to page. In a source browse the source rows are what `offset`
   // pages, scoped to one source or not.
   const pager = listingPager(request) ?? "none";
   const isCard = (e: (typeof inScope)[number]) =>
      pager !== "offset" && Boolean(sourceName) && e.kind === "source";
   const pageable = inScope.filter((e) => !isCard(e));
   const skip =
      pager === "offset"
         ? request.offset
         : pager === "entity_offset"
           ? request.entityOffset
           : 0;
   const page = new Set(pageable.slice(skip, skip + request.limit));
   const capped = inScope
      .filter((e) => isCard(e) || page.has(e))
      .sort(listingOrder);
   const next = skip + page.size;
   const sources = toSourceResults(
      capped.map((e) => projectEntity(e, environmentName, packageName)),
      sourceContext,
      environmentName,
      packageName,
      new Map(),
      request.includeCode,
      droppedSources,
      undefined,
      pkgIndex.pkg.getVersionId(),
   );
   // A listing is alphabetical (listingOrder), not a ranking: it names the
   // ordering and omits a score rather than inventing one. Both counts are in
   // cards (one per model path resolving a source), the unit the payload is
   // made of. Distinct (model path, source) pairings, so the count stays
   // right for a field listing, whose rows are fields, and for an entity
   // whose own source row was filtered out.
   const cardsInScope = new Set(
      inScope.map((e) => sourceContextKey(e.modelPath, e.source ?? "")),
   ).size;
   const listingEnvelope = {
      ranking: "prominence" as const,
      total_available: cardsInScope,
      returned: sources.length,
      ...(next < pageable.length && pager === "offset"
         ? { next_offset: next }
         : {}),
      ...(next < pageable.length && pager === "entity_offset"
         ? { next_entity_offset: next }
         : {}),
   };
   // The package loaded (a failed load throws from packageIndex), so an
   // empty listing is a curation gap, not an empty database; say so. Not when
   // `kinds` is empty: then every target named an unindexed type and
   // unsupportedTargetWarnings has already explained it. Counted before
   // paging, so an offset past the end is not mistaken for one.
   if (inScope.length === 0 && !sourceName && request.kinds.size > 0) {
      return jsonResource(uri, {
         sources,
         ...listingEnvelope,
         ...(ctx.packageInfo ? { package_info: ctx.packageInfo } : {}),
         ...skillsFor(ctx),
         ...warningsFor(
            // When the caller's locks hid every source this listing would
            // have shown, the answer is about access, not a curation gap.
            // (A deny-all source has no entities here, so it is not counted.)
            scoped.length > 0 &&
               scoped.every((e) => pkgIndex.lockedSources?.has(cardKey(e)))
               ? "No source in this package admits the givens sent: each one's #(authorize) lock refuses them, or reads a #(secure) given that was not sent. Nothing is wrong with the package; send the givens this caller holds."
               : "This package loaded but exposes no sources. That is a curation gap, not an empty database: check what the package's index.malloy exports (its export { ... }), and call get_status for load errors and stale packages.",
         ),
      });
   }
   return jsonResource(uri, {
      sources,
      ...listingEnvelope,
      ...(ctx.packageInfo ? { package_info: ctx.packageInfo } : {}),
      ...skillsFor(ctx),
      ...warningsFor(
         listingPageWarning({
            pager,
            unit: pager === "offset" ? "sources" : "entities",
            skipped: skip,
            returned: page.size,
            total: pageable.length,
         }),
      ),
   });
}

/**
 * One call, resolved: a request with no search text enumerates what its
 * targets name (a listing, answered here from the package's entity index);
 * anything else is ranked by the find, list, judge engine (retrieval/search/engine.ts).
 */
async function runContextQuery(
   resolved: ResolvedRequest,
   environmentStore: EnvironmentCatalog,
   retrieval: RetrievalService,
   extraWarnings: string[] = [],
   traceMode: TraceMode = "none",
   withPackageInfo = false,
   identity?: AccessIdentity,
   clientSignal?: AbortSignal,
): Promise<ReturnType<typeof jsonResource>> {
   const { environmentName, packageName, sourceName } = resolved;
   logger.debug("[MCP Tool getContext] Retrieving context", {
      environmentName,
      packageName,
      sourceName,
      searches: resolved.searches.length,
      listingOnly: resolved.listingOnly,
   });

   let pkgIndex: PackageIndex;
   try {
      pkgIndex = await retrieval.packageIndex(
         environmentName,
         packageName,
         resolved.version,
      );
   } catch (error) {
      logger.warn("[MCP Tool getContext] index build failed", {
         environmentName,
         packageName,
         sourceName,
         error: error instanceof Error ? error.message : String(error),
      });
      return contextError(
         buildMalloyUri(
            { environment: environmentName, package: packageName },
            "get-context",
         ),
         `${environmentName}/${packageName}`,
         error,
      );
   }

   const uri = buildMalloyUri(
      { environment: environmentName, package: packageName },
      "get-context",
   );

   // Each listing pages by one control, in one unit: a source browse and a
   // held ranked result by `offset` (sources), a field listing by
   // `entity_offset` (rows). The other is refused rather than ignored:
   // ignoring it would hand back page 1 as if it were page 2.
   const pagingError = misusedOffset(resolved);
   if (pagingError) {
      return contextError(
         uri,
         `${environmentName}/${packageName}`,
         // InvalidArgumentError, not a bare Error: an unclassified throw is
         // reported by classifyToolError as an internal fault.
         new InvalidArgumentError(pagingError),
      );
   }

   // A ranked search reads the stored search index, which is kept for the
   // package's `latest` only. A version that is not `latest` is refused here
   // rather than answered from `latest`'s index. Its listings read its own
   // loaded model, so they answer for it.
   if (!resolved.listingOnly) {
      let refusal: string | undefined;
      try {
         refusal = await nonLatestSearchRefusal(
            environmentStore,
            resolved,
            pkgIndex.pkg,
         );
      } catch (error) {
         return contextError(uri, `${environmentName}/${packageName}`, error);
      }
      if (refusal) {
         return contextError(
            uri,
            `${environmentName}/${packageName}`,
            new InvalidArgumentError(refusal),
         );
      }
   }

   const staleNote = await staleNoteFor(
      environmentStore,
      environmentName,
      packageName,
   );
   // Discovery under a lock: with the caller's givens in hand, a source whose
   // lock cannot admit them on the secure givens is omitted like a deny-all
   // source. The cached index is not touched; the request sees a copy whose
   // dropped set is wider. See service/discovery_lock.ts.
   if (resolved.givens) {
      const locked = await lockedSourceKeys(pkgIndex.pkg, resolved.givens);
      // A deny-all source is already dropped, and is not the lock's doing.
      const byLock = new Set(
         [...locked].filter((key) => !pkgIndex.droppedSources.has(key)),
      );
      if (byLock.size > 0) {
         pkgIndex = {
            ...pkgIndex,
            droppedSources: new Set([...pkgIndex.droppedSources, ...byLock]),
            lockedSources: byLock,
         };
      }
   }
   const ctx: ListingContext = {
      request: resolved,
      pkgIndex,
      warnings: [staleNote, ...extraWarnings].filter(
         (warning): warning is string => Boolean(warning),
      ),
   };
   // From the package already in hand: naming one package never reads the
   // rest of the server.
   if (withPackageInfo) {
      const built = packageInfoOf(
         environmentName,
         packageName,
         (
            pkgIndex.pkg as {
               getPackageMetadata?: () => { description?: string };
            }
         ).getPackageMetadata?.()?.description,
      );
      ctx.packageInfo = built.info;
      if (built.warning) ctx.warnings.push(built.warning);
   }

   // Nothing to rank -> enumerate what the targets name. A given no source
   // in scope declares is refused here as a search refuses it (box 1).
   if (resolved.listingOnly) {
      const refusal = undeclaredGivensRefusal(
         checkDeclaredInputs(resolved, pkgIndex),
      );
      if (refusal) return searchResource(uri, refusal);
      return runListing(ctx, uri);
   }

   return searchResource(
      uri,
      await retrieval.search({
         request: resolved,
         pkgIndex,
         warnings: ctx.warnings,
         traceMode,
         ...(identity ? { identity } : {}),
         ...(clientSignal ? { clientSignal } : {}),
      }),
   );
}

/**
 * Diagnostic only: `X-Publisher-Retrieval-Trace: summary` adds a
 * `retrieval_trace` block to a ranked response and changes no result. It is a
 * header and not a tool argument so an agent never sees it and a tuning run
 * can set it from the client.
 */
const TRACE_HEADER = "x-publisher-retrieval-trace";

/**
 * The trace the request asked for. `summary` is the block of stage rows;
 * `full` adds what each stage kept.
 */
function traceModeOf(extra: RequestExtra | undefined): TraceMode {
   const raw = extra?.requestInfo?.headers?.[TRACE_HEADER];
   const value = (Array.isArray(raw) ? raw[0] : raw)?.trim().toLowerCase();
   return value === "summary" || value === "full" ? value : "none";
}

export function registerGetContextTool(
   mcpServer: McpServer,
   environmentStore: EnvironmentCatalog,
   retrieval: RetrievalService,
): void {
   registerTool(
      mcpServer,
      "get_context",
      GET_CONTEXT_DESCRIPTION,
      convergedContextShape,
      async (params: GetContextParams, extra?: RequestExtra) => {
         const invalidExamples = exampleValuesError(params.search_targets);
         if (invalidExamples) {
            return contextError(
               buildMalloyUri({}, "get-context"),
               "search_targets",
               new InvalidArgumentError(invalidExamples),
            );
         }
         let level: LevelOutcome;
         try {
            level = await resolveLevel(params, environmentStore);
         } catch (error) {
            return contextError(
               buildMalloyUri({}, "get-context"),
               "environments",
               error,
            );
         }
         if (level.kind !== "scoped") {
            const uri = buildMalloyUri(
               level.environment ? { environment: level.environment } : {},
               "get-context",
            );
            return level.kind === "listing"
               ? jsonResource(uri, level.payload)
               : contextError(
                    uri,
                    level.environment ?? "environments",
                    level.error,
                 );
         }
         const request = resolveRequest(level.params);
         return runContextQuery(
            request,
            environmentStore,
            retrieval,
            [...level.warnings, ...unsupportedTargetWarnings(request)],
            traceModeOf(extra),
            level.withPackageInfo === true,
            accessIdentityOf(extra?.requestInfo?.headers),
            extra?.signal,
         );
      },
   );
}
