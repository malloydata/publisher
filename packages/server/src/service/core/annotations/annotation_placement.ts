// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two checks every route Publisher owns gets from the registry
 * (`PUBLISHER_ROUTES`), whether or not its own reader makes them:
 *
 *  - **Placement.** A note on a route outside the placements the route
 *    attaches to (`attachesTo`) is read by nothing, so it fails the load as
 *    `<route>-invalid`: `#(secure)` on a source, `#(materialize)` on a view.
 *  - **Parse.** A `tag` payload the tag parser cannot read fails the load as
 *    `<route>-unparseable`, where a reader would otherwise drop it.
 *  - **Statement.** A note written before a statement that declares two or
 *    more fields (`#(index)` over `dimension: c is d, e is f`) applies to
 *    each of them, so it fails the load as `<route>-invalid`: written before
 *    each field, it says which.
 *
 * A route with a check of its own keeps it, and this one skips what that
 * check reports, so a note gets one finding: see {@link OWN_PLACEMENT_CHECKS}
 * and {@link OWN_PARSE_CHECKS}. A reserved route is read by nothing yet, and
 * is never checked.
 *
 * A route deprecated as a whole (`replacedBy`) also gets one finding per note
 * where it attaches, with its rewrite ({@link deprecatedRouteFinding}),
 * warning or failing by its `deprecation`. A route whose `enforcement` is
 * `"warn"` has every other malformed finding on it warn instead of failing
 * the load ({@link enforced}).
 */

import type { DocumentLocation } from "@malloydata/malloy";
import {
   AGENT_HIDDEN_ROUTE,
   deprecatedRouteCode,
   EVERY_PLACEMENT,
   GIVEN_CONTROL_UNKNOWN_KEY_CODE,
   marksAgentHidden,
   nearestKey,
   NEW_PUBLISH_REFUSED,
   newPublishRefused,
   ownedTagsAt,
   ownedTagUnknownKeyCode,
   PUBLISHER_ROUTES,
   payloadsOnRoute,
   publisherRouteOf,
   routeCodeWord,
   routeSpelling,
   attachesToOf,
   type AnnotationFinding,
   type Placement,
   type RouteSpec,
   routeGroup,
} from "./annotation_reader";
import { RETIRED_GIVEN_TAG_KEY } from "./description_note";
import { hasEnvReference, parseBounded, writesPath } from "./motly";

/** A note and the place it was written. */
export interface PlacedNote {
   text: string;
   at?: DocumentLocation;
   subject?: string;
   /** Where the note was written; unknown, it is not checked. */
   placement?: Placement;
   /**
    * Written on a field inside a join or an inline query source, which a
    * route's own reader of a source's fields does not read.
    */
   nested?: true;
   /**
    * Written before the statement that declares the field, not on the
    * field: Malloy applies it to every field the statement declares.
    */
   statement?: NoteStatement;
}

/** The statement a statement-level note was written before. */
export interface NoteStatement {
   /** As written: `dimension:`, `group_by:`, `join_one:`. */
   keyword: string;
   /** The fields it declares, by name. */
   fields: readonly string[];
}

/** A check a route's own reader makes, which this module leaves to it. */
interface OwnCheck<T> {
   /** What it refuses. */
   covers: T;
   /** It reads a source's own fields only, never those inside a join. */
   topLevel?: true;
   /** What it reports, as the reference page names it. */
   reports: string;
}

/**
 * The placements a route's own reader already refuses, with its own message
 * and code, so this check leaves them to it.
 */
export const OWN_PLACEMENT_CHECKS: Readonly<
   Record<string, OwnCheck<readonly Placement[]>>
> = {
   authorize: {
      covers: ["model", "query", "dimension", "measure", "view", "join"],
      reports:
         "the gate check's refusal (`assertNoMisplacedAuthorizeAnnotations`)",
      topLevel: true,
   },
   access_filter: {
      covers: ["model", "query", "dimension", "measure", "view", "join"],
      reports:
         "the gate check's refusal (`assertNoMisplacedAuthorizeAnnotations`)",
      topLevel: true,
   },
   rollup: {
      covers: ["source", "dimension", "view", "join"],
      reports: "`rollup-not-a-measure`",
      topLevel: true,
   },
   extract: {
      covers: ["model", "given", "dimension", "measure", "join"],
      reports: "`extract-invalid`",
   },
   filter: {
      covers: [
         "model",
         "query",
         "given",
         "dimension",
         "measure",
         "view",
         "join",
      ],
      reports:
         "`filter-invalid`, which fails the load, except the JSON form on a field, the notebook filter-bar setting, which warns until `#(filter)` is removed",
   },
};

/**
 * The routes whose own reader reports a payload that does not parse:
 * Malloy's build log for `#@` (`persist-unparseable` and its view and query
 * forms), the materialize and rollup planners, the extract scan, and the
 * `#(column)` reader, and the index rule (index_note.ts).
 */
export const OWN_PARSE_CHECKS: Readonly<Record<string, OwnCheck<true>>> = {
   "@": { covers: true, reports: "`persist-unparseable`" },
   materialize: { covers: true, reports: "`materialize-unparseable`" },
   rollup: { covers: true, reports: "`rollup-unparseable`" },
   extract: { covers: true, reports: "`extract-unparseable`" },
   column: { covers: true, reports: "`column-unparseable`" },
   index: {
      covers: true,
      reports: "`index-unparseable`, or `index-invalid` for a value list",
   },
   index_values: { covers: true, reports: "`index-values-retired`" },
   filter: {
      covers: true,
      reports:
         "`filter-unparseable` for a note read as written that is not tag properties, which warns, since it still applies; a key it does not read is `filter-unknown-key`, and a missing or bad value `filter-invalid`",
   },
};

/** A misplaced note's code: `secure-invalid`. */
export function invalidCode(route: string): string {
   return `${routeCodeWord(route)}-invalid`;
}

/**
 * The code of a note at a placement its route does not attach to:
 * `markdown-misplaced` where the route attached until 0.30.0
 * (`detachedFrom`), else `<route>-invalid`.
 */
function misplacedCode(route: string, placement: Placement): string {
   return isDetached(route, placement)
      ? `${routeCodeWord(route)}-misplaced`
      : invalidCode(route);
}

/** Whether `route` attached at `placement` until 0.30.0. */
function isDetached(route: string, placement: Placement): boolean {
   return !!PUBLISHER_ROUTES[route]?.detachedFrom?.includes(placement);
}

/**
 * The route a note meant for `route` belongs on where it sits:
 * `#(markdown)` on a source is `#(doc)` (`misplacedAs`), and any other is
 * itself.
 */
export function routeAt(
   route: string,
   placement: Placement | undefined,
): string {
   const spec = PUBLISHER_ROUTES[route];
   const as = spec?.misplacedAs;
   return as !== undefined &&
      placement !== undefined &&
      !spec?.attachesTo.includes(placement) &&
      PUBLISHER_ROUTES[as]?.attachesTo.includes(placement)
      ? as
      : route;
}

/** An unparseable note's code: `dbmeta-unparseable`. */
export function unparseableCode(route: string): string {
   return `${routeCodeWord(route)}-unparseable`;
}

/** How a placement is named in a message. */
const PLACEMENT_WORDS: Readonly<Record<Placement, string>> = {
   model: "the model file (`##`)",
   source: "a source",
   query: "a named query",
   given: "a given",
   dimension: "a dimension",
   measure: "a measure",
   view: "a view",
   join: "a join",
};

/** `a source, a view or a named query`. */
export function listed(placements: readonly Placement[]): string {
   const words = placements.map((p) => PLACEMENT_WORDS[p]);
   return words.length <= 1
      ? (words[0] ?? "nothing")
      : `${words.slice(0, -1).join(", ")} or ${words.at(-1)}`;
}

/** The owned route a note is on, and its spec, when the route is read. */
function ownedRoute(text: string) {
   const route = publisherRouteOf(text.trimStart());
   if (route === undefined || route === "" || route === "!") return undefined;
   const spec = PUBLISHER_ROUTES[route];
   // A retired route has one finding, its own.
   if (!spec || spec.reserved || spec.deprecation === "fail") return undefined;
   return { route, spec };
}

/**
 * The deprecated route (`replacedBy`) a note is on: `#(agent-hidden)` in
 * every spelling {@link marksAgentHidden} names, any other on its route.
 */
function deprecatedRouteOf(text: string): string | undefined {
   const route = publisherRouteOf(text.trimStart());
   if (route !== undefined && PUBLISHER_ROUTES[route]?.replacedBy !== undefined)
      return route;
   return marksAgentHidden(text) &&
      PUBLISHER_ROUTES[AGENT_HIDDEN_ROUTE]?.replacedBy !== undefined
      ? AGENT_HIDDEN_ROUTE
      : undefined;
}

/**
 * The `agent-hidden-invalid` finding for an agent-hidden mark written where
 * it does not attach (a field, a query's output), in a spelling the
 * placement check does not see: a legacy one (`# agent-hidden`), or any
 * spelling on an output field. A `#(agent-hidden)` on a declared field is the
 * placement check's. Warns: the route's enforcement is `"warn"`.
 */
export function agentHiddenPlacementFinding(
   note: PlacedNote & { output?: true },
   placement: Placement | undefined,
): AnnotationFinding | undefined {
   const spec = PUBLISHER_ROUTES[AGENT_HIDDEN_ROUTE];
   if (!spec || placement === undefined) return undefined;
   if (spec.attachesTo.includes(placement)) return undefined;
   const canonical =
      publisherRouteOf(note.text.trimStart()) === AGENT_HIDDEN_ROUTE;
   if (canonical && !note.output) return undefined;
   const shownLine = note.text.trim().split(/\r?\n/, 1)[0] ?? "";
   return {
      route: AGENT_HIDDEN_ROUTE,
      outcome: "malformed",
      code: invalidCode(AGENT_HIDDEN_ROUTE),
      message:
         `\`${shownLine}\` is misplaced: it is on ` +
         `${PLACEMENT_WORDS[placement]}, and it has no effect anywhere` +
         laterRelease(spec),
      rewrite: "remove it",
      ...whereOf(note),
   };
}

/**
 * The code decision D3 names a deprecated mark by, second in `codes` until
 * the release that refuses it. deprecation:agent-hidden-annotation
 */
const AGENT_HIDDEN_DEPRECATED_CODE = "agent-hidden-deprecated";

/** What the release a deprecated route is refused in does with a note on it, or nothing. */
function laterRelease(spec: RouteSpec | undefined): string {
   return spec?.failsIn === undefined
      ? ""
      : `; ${newPublishRefused(spec.failsIn)}`;
}

/**
 * The finding for a note on a route deprecated as a whole, with its
 * rewrite, or undefined for a note on no such route. Malformed, so it fails
 * the load unless the route's `deprecation` is `"warn"`.
 */
export function deprecatedRouteFinding(
   note: PlacedNote & { output?: true },
): AnnotationFinding | undefined {
   const route = deprecatedRouteOf(note.text);
   if (route === undefined) return undefined;
   // A retired route's note fails wherever it is written. A deprecated one
   // is reported where it attaches, where it is read; anywhere else, nothing
   // reads it, and that is the placement check's finding.
   const retired = PUBLISHER_ROUTES[route]?.deprecation === "fail";
   if (
      !retired &&
      note.placement !== undefined &&
      !PUBLISHER_ROUTES[route]?.attachesTo.includes(note.placement)
   ) {
      return undefined;
   }
   const shownLine = note.text.trim().split(/\r?\n/, 1)[0] ?? "";
   const spec = PUBLISHER_ROUTES[route];
   const warns = spec?.deprecation === "warn";
   return {
      route,
      outcome: warns ? "deprecated" : "malformed",
      code: deprecatedRouteCode(route),
      ...(route === AGENT_HIDDEN_ROUTE && warns
         ? { codes: [deprecatedRouteCode(route), AGENT_HIDDEN_DEPRECATED_CODE] }
         : {}),
      message: !warns
         ? spec?.neverReadCode !== undefined
            ? `\`${shownLine}\` is not read: Publisher has no \`${spellingOf(note, route)}\` annotation`
            : `\`${shownLine}\` is no longer read: \`${spellingOf(note, route)}\` is retired`
         : spec?.failsIn !== undefined
           ? `\`${shownLine}\` is deprecated and has no effect: \`${spellingOf(note, route)}\` is ignored${laterRelease(spec)}`
           : spec?.ignored
             ? `\`${shownLine}\` is deprecated and has no effect: \`${spellingOf(note, route)}\` is ignored, and a later release fails the load on it`
             : `\`${shownLine}\` is deprecated: a later release fails the load on \`${spellingOf(note, route)}\``,
      rewrite: aliasRewrite(note, route) ?? spec?.replacedBy ?? "remove it",
      ...whereOf(note),
   };
}

/**
 * The exact rewrite of a note on a deprecated alias: where the route it
 * aliases attaches, its first line with that route spelled in place (`##(text)
 * "…"` to `##(markdown) "…"`); anywhere else, where that route is not read
 * either, removing it.
 */
function aliasRewrite(
   note: PlacedNote & { output?: true },
   route: string,
): string | undefined {
   const target = PUBLISHER_ROUTES[route]?.aliasOf;
   if (target === undefined) return undefined;
   const attaches = PUBLISHER_ROUTES[target]?.attachesTo ?? [];
   if (note.placement !== undefined && !attaches.includes(note.placement)) {
      // Where the aliased route is rewritten to another (`#(markdown)` on a
      // source is `#(doc)`), that one.
      const as = PUBLISHER_ROUTES[target]?.misplacedAs;
      const respelled =
         as !== undefined &&
         !note.output &&
         PUBLISHER_ROUTES[as]?.attachesTo.includes(note.placement)
            ? respell(note, route, as)
            : undefined;
      if (respelled !== undefined) {
         return `write \`${respelled}\`${beforeEach(note)}`;
      }
      return `remove it (${target === "markdown" ? "prose" : "it"} belongs on ${listed(attaches)}, as \`${routeSpelling(target)}\`)`;
   }
   const line = note.text.trim().split(/\r?\n/, 1)[0] ?? "";
   const at = line.indexOf(route);
   if (at < 0) return undefined;
   return `write \`${line.slice(0, at)}${target}${line.slice(at + route.length)}\``;
}

/**
 * `findings` with each malformed one on a route whose `enforcement` is
 * `"warn"` made a warning: still reported, with its code and rewrite, and the
 * package loads.
 */
export function enforced(
   findings: readonly AnnotationFinding[],
): AnnotationFinding[] {
   return findings.map((finding) =>
      finding.outcome === "malformed" &&
      PUBLISHER_ROUTES[finding.route]?.enforcement === "warn" &&
      // A retired route fails by its own switch, `deprecation`.
      finding.code !== deprecatedRouteCode(finding.route)
         ? { ...finding, outcome: "deprecated" }
         : finding,
   );
}

/** Every code {@link deprecatedRouteFinding} can write. */
export function deprecatedRouteCodes(): string[] {
   return Object.entries(PUBLISHER_ROUTES)
      .filter(([, spec]) => spec.replacedBy !== undefined)
      .map(([route]) => deprecatedRouteCode(route))
      .sort();
}

/** How the note spells its route: `##(secure)` on the model, `#(secure)` elsewhere. */
function spellingOf(note: PlacedNote, route: string): string {
   const spelled = routeSpelling(route);
   return note.text.trimStart().startsWith("##") ? `#${spelled}` : spelled;
}

/**
 * A note's first line with its route spelled as `to` (`#(markdown) Revenue`
 * to `#(doc) Revenue`, `#|(markdown)` to `#|(doc)`), or undefined when the
 * route is not found on it.
 */
function respell(
   note: PlacedNote,
   route: string,
   to: string,
): string | undefined {
   const line = note.text.trim().split(/\r?\n/, 1)[0] ?? "";
   const at = line.indexOf(`(${route})`);
   if (at < 0) return undefined;
   return `${line.slice(0, at)}(${to})${line.slice(at + route.length + 2)}`;
}

/**
 * Where to write a route's note in place of `note`: before a statement that
 * declares several fields it fails the load ({@link statementRouteFindings}),
 * so it goes before each.
 */
export function beforeEach(note: PlacedNote): string {
   return (note.statement?.fields.length ?? 0) > 1 ? " before each field" : "";
}

/** A block note's opener as written: `#|(markdown)`. */
function spelledBlock(note: PlacedNote, route: string): string {
   const line = note.text.trim().split(/\s/, 1)[0] ?? "";
   return line.includes(`(${route})`) ? line : `#|(${route})`;
}

/** Where a finding points: the note's subject and position. */
function whereOf(note: PlacedNote) {
   return {
      ...(note.subject ? { subject: note.subject } : {}),
      ...(note.at ? { at: note.at } : {}),
   };
}

/**
 * Whether `route`'s own reader refuses `note` where it was written, so this
 * check leaves it alone.
 */
export function ownCheckCovers(route: string, note: PlacedNote): boolean {
   const own = OWN_PLACEMENT_CHECKS[route];
   return (
      own !== undefined &&
      note.placement !== undefined &&
      own.covers.includes(note.placement) &&
      !(own.topLevel && note.nested)
   );
}

/**
 * A `<route>-invalid` finding for each note on an owned route written where
 * the route, or the directive the note names, does not attach.
 */
export function misplacedRouteFindings(
   notes: Iterable<PlacedNote>,
): AnnotationFinding[] {
   const findings: AnnotationFinding[] = [];
   for (const note of notes) {
      const owned = ownedRoute(note.text);
      if (!owned || note.placement === undefined) continue;
      const { route } = owned;
      const attaches = attachesToOf(route, note.text);
      if (attaches.placements.includes(note.placement)) continue;
      if (ownCheckCovers(route, note)) continue;
      const opener = note.text.trimStart().split(/\s/, 1)[0] ?? "";
      const block = opener.includes("|(");
      const spelled = attaches.directive
         ? `#${route} ${attaches.directive}`
         : block
           ? spelledBlock(note, route)
           : spellingOf(note, route);
      const as = owned.spec.misplacedAs;
      const respelled = as === undefined ? undefined : respell(note, route, as);
      const warns =
         isDetached(route, note.placement) &&
         owned.spec.detachedEnforcement === "warn";
      const each = beforeEach(note);
      findings.push({
         route,
         outcome: warns ? "deprecated" : "malformed",
         code: misplacedCode(route, note.placement),
         message:
            `\`${spelled}\` is misplaced: it is on ` +
            `${PLACEMENT_WORDS[note.placement]}, where nothing reads it, and ` +
            `it attaches to ${listed(attaches.placements)}` +
            (warns
               ? `; ${NEW_PUBLISH_REFUSED}`
               : laterRelease(PUBLISHER_ROUTES[route])),
         rewrite:
            respelled !== undefined
               ? block
                  ? `write \`${respelled.split(/\s/, 1)[0]}\`${each} in place of \`${spelledBlock(note, route)}\`, its body kept: \`${routeSpelling(as ?? route)}\` is the one description of what it sits on`
                  : `write \`${respelled}\`${each}: \`${routeSpelling(as ?? route)}\` is the one description of what it sits on`
               : `move it onto ${listed(attaches.placements)}, or remove it`,
         ...whereOf(note),
      });
   }
   return findings;
}

/** An include's access lists, which name fields rather than declare them. */
const ACCESS_LISTS: ReadonlySet<string> = new Set([
   "public:",
   "private:",
   "internal:",
]);

/**
 * A `<route>-invalid` finding for each note on an owned route written before
 * a statement that declares two or more fields (`#(classification) "pii"`
 * over `dimension: x is …, y is …`), which applies it to each of them. A
 * note before a statement that declares one field is that field's. A note whose route does not attach there at all is
 * left to {@link misplacedRouteFindings}, so it gets one finding.
 */
export function statementRouteFindings(
   notes: Iterable<PlacedNote>,
): AnnotationFinding[] {
   const findings: AnnotationFinding[] = [];
   for (const note of notes) {
      const { statement } = note;
      if (!statement || statement.fields.length < 2) continue;
      const owned = ownedRoute(note.text);
      if (!owned) continue;
      if (
         note.placement !== undefined &&
         !attachesToOf(owned.route, note.text).placements.includes(
            note.placement,
         )
      ) {
         continue;
      }
      const line = note.text.trim().split(/\r?\n/, 1)[0] ?? "";
      const shown = line.length > 80 ? `${line.slice(0, 77)}...` : line;
      const names = statement.fields;
      const listedNames =
         names.length > 4
            ? `${names.slice(0, 3).join(", ")}, …`
            : names.join(", ");
      findings.push({
         route: owned.route,
         outcome: "malformed",
         code: invalidCode(owned.route),
         message:
            `\`${shown}\` before \`${statement.keyword}\` applies to all ` +
            `${names.length} fields it ${ACCESS_LISTS.has(statement.keyword) ? "names" : "declares"} (${listedNames})`,
         rewrite: "write it before each field",
         ...whereOf(note),
      });
   }
   return findings;
}

/**
 * A `<route>-unparseable` finding for each note on an owned `tag` route
 * whose payload the tag parser cannot read. A note that reads the
 * environment (`@env.`) is left to the warning that drops it.
 */
export function unparseableRouteFindings(
   notes: Iterable<PlacedNote>,
): AnnotationFinding[] {
   const findings: AnnotationFinding[] = [];
   for (const note of notes) {
      const owned = ownedRoute(note.text);
      if (!owned || owned.spec.payload !== "tag") continue;
      if (Object.hasOwn(OWN_PARSE_CHECKS, owned.route)) continue;
      if (hasEnvReference(note.text)) continue;
      const [payload = ""] = payloadsOnRoute(
         [note.text.trimStart()],
         owned.route,
      );
      const { messages } = parseBounded([`# ${payload}`]);
      if (messages.length === 0) continue;
      const spelled = spellingOf(note, owned.route);
      findings.push({
         route: owned.route,
         outcome: "malformed",
         code: unparseableCode(owned.route),
         message:
            `\`${spelled}\` does not parse (${messages[0]}), so what it ` +
            `declares cannot be read`,
         rewrite: "fix the annotation's syntax",
         ...whereOf(note),
      });
   }
   return findings;
}

/** Every code {@link misplacedRouteFindings} can write. */
export function placementCodes(): string[] {
   const codes = Object.entries(PUBLISHER_ROUTES).flatMap(([route, spec]) => {
      if (
         spec.reserved ||
         spec.deprecation === "fail" ||
         route === "" ||
         route === "!"
      )
         return [];
      const own = OWN_PLACEMENT_CHECKS[route];
      const ownCheck = own?.covers ?? [];
      const reported = EVERY_PLACEMENT.filter(
         (p) => !spec.attachesTo.includes(p) && !ownCheck.includes(p),
      );
      return reported.map((p) => misplacedCode(route, p));
   });
   return [...new Set(codes)].sort();
}

/** Whether {@link statementRouteFindings} checks notes on `route`. */
export function checksStatementNotes(route: string): boolean {
   const spec = PUBLISHER_ROUTES[route];
   return (
      spec !== undefined &&
      !spec.reserved &&
      spec.deprecation !== "fail" &&
      route !== "" &&
      route !== "!"
   );
}

/**
 * Every code of a note its route does not read where it is written:
 * {@link placementCodes}, and those {@link statementRouteFindings} can write.
 */
export function invalidCodes(): string[] {
   const statement = Object.keys(PUBLISHER_ROUTES)
      .filter(checksStatementNotes)
      .map(invalidCode);
   return [...new Set([...placementCodes(), ...statement])].sort();
}

/** Every `<route>-unparseable` code {@link unparseableRouteFindings} can write. */
export function parseCodes(): string[] {
   const codes = Object.entries(PUBLISHER_ROUTES).flatMap(([route, spec]) =>
      // A retired route's note has one finding, its own (`ownedRoute`).
      spec.reserved ||
      spec.deprecation === "fail" ||
      spec.payload !== "tag" ||
      route === "" ||
      route === "!" ||
      Object.hasOwn(OWN_PARSE_CHECKS, route)
         ? []
         : [unparseableCode(route)],
   );
   return [...new Set(codes)].sort();
}

/**
 * An unknown-key finding for each key a note on the `#` route sets on a tag
 * Publisher owns where the note sits (`OwnedTag`): a key of `# drill { … }`
 * on a field other than `to` and `given`, and on a given, any top-level key
 * that is not a control's. A deletion (`-key`) of a key the tag reads is
 * fine; of any other, it is reported as that key is. Malloy's own render
 * tags are never checked. A note
 * that does not parse is Malloy's compile warning, and one that reads the
 * environment is dropped with its own warning; neither is checked here.
 */
export function ownedTagFindings(
   notes: Iterable<PlacedNote & { output?: true }>,
): AnnotationFinding[] {
   const findings: AnnotationFinding[] = [];
   for (const note of notes) {
      // An output field's tag is a field's to its renderer.
      const placement =
         note.placement ?? (note.output ? "dimension" : undefined);
      if (placement === undefined) continue;
      const text = note.text.trimStart();
      if (publisherRouteOf(text) !== "" || hasEnvReference(text)) continue;
      const [payload = ""] = payloadsOnRoute([text], "");
      const { tag, messages } = parseBounded([`# ${payload}`]);
      if (!tag || messages.length > 0) continue;
      const owned = ownedTagsAt(placement);
      const finding = (
         code: string,
         enforcement: "warn" | "fail",
         message: string,
         rewrite: string,
      ): AnnotationFinding => ({
         route: "",
         outcome: enforcement === "warn" ? "deprecated" : "malformed",
         code,
         message,
         rewrite,
         ...whereOf(note),
      });
      findings.push(
         ...misplacedOwnedTagFindings(tag, placement, note.output === true).map(
            (f) => ({ ...f, ...whereOf(note) }),
         ),
      );
      if (placement === "given") {
         findings.push(
            ...givenControlValueFindings(tag).map((f) => ({
               ...f,
               ...whereOf(note),
            })),
         );
         const controls = new Set(owned.map(([name]) => name));
         for (const [key] of tag.entries()) {
            // Retired, with its own finding (description_note.ts).
            if (controls.has(key) || key === RETIRED_GIVEN_TAG_KEY) continue;
            const near = nearestKey(key, controls);
            findings.push(
               finding(
                  GIVEN_CONTROL_UNKNOWN_KEY_CODE,
                  "warn",
                  `\`${key}=\` is not a key a given's \`#\` tag reads, so it does nothing${near ? ` (did you mean \`${near}=\`?)` : ""}`,
                  `remove it: a given reads ${[...controls]
                     .sort()
                     // malloy-text: key names shown in a finding's message, never compiled
                     .map((c) => `\`${c}\``)
                     .join(", ")}`,
               ),
            );
         }
      }
      for (const [name, spec] of owned) {
         const keys = spec.keys;
         const properties = routeGroup(tag, name);
         if (!keys || spec.ownKeyCheck || !properties) continue;
         for (const [key] of properties.entries()) {
            if (keys.has(key)) continue;
            if (
               spec.reportedElsewhere &&
               Object.hasOwn(spec.reportedElsewhere, key)
            )
               continue;
            const near = nearestKey(key, keys);
            const hint =
               spec.hints && Object.hasOwn(spec.hints, key)
                  ? spec.hints[key]
                  : undefined;
            findings.push(
               finding(
                  ownedTagUnknownKeyCode(name),
                  spec.enforcement,
                  `\`${name}.${key}=\` is not a key \`# ${name}\` reads, so it does nothing${near ? ` (did you mean \`${name}.${near}=\`?)` : ""}`,
                  hint ??
                     `remove it: \`# ${name}\` reads ${[...keys]
                        .sort()
                        // malloy-text: key names shown in a finding's message, never compiled
                        .map((k) => `\`${k}\``)
                        .join(", ")}`,
               ),
            );
         }
      }
   }
   return findings;
}

/** A given's control value that no control reads (annotation decision D1). */
export const GIVEN_CONTROL_BAD_VALUE_CODE = "given-control-bad-value";

/** The controls a given's `control=` names (`GivenControlKind`). */
const GIVEN_CONTROLS: readonly string[] = ["select", "multiselect"];

/**
 * A `given-control-bad-value` finding for each control value on a given's
 * `#` tag that its reader drops: a `control=` that names no control, and a
 * `range_min=` or `range_max=` that is not a number. The given still loads
 * today with the control dropped, so what the author wrote is not what a
 * reader sees.
 */
function givenControlValueFindings(
   tag: NonNullable<ReturnType<typeof parseBounded>["tag"]>,
): AnnotationFinding[] {
   const findings: AnnotationFinding[] = [];
   const bad = (message: string, rewrite: string): AnnotationFinding => ({
      route: "",
      outcome: "malformed",
      code: GIVEN_CONTROL_BAD_VALUE_CODE,
      message,
      rewrite,
   });
   if (tag.has("control")) {
      const control = tag.text("control");
      if (
         tag.scalarType("control") !== "string" ||
         control === undefined ||
         !GIVEN_CONTROLS.includes(control)
      ) {
         findings.push(
            bad(
               `\`control=${control ?? ""}\` names no control a given renders, so it is not read`,
               'write `control="select"` or `control="multiselect"`, or leave `control=` out for the control the given\'s type implies',
            ),
         );
      }
   }
   for (const key of ["range_min", "range_max"]) {
      // A quoted number (`range_min="0"`) is an old key form, reported
      // with its rewrite (old_key_forms.ts).
      const quotedNumber =
         tag.scalarType(key) === "string" &&
         /^\s*-?\d+(\.\d+)?\s*$/.test(tag.text(key) ?? "");
      if (tag.has(key) && tag.scalarType(key) !== "number" && !quotedNumber) {
         findings.push(
            bad(
               `\`${key}=${tag.text(key) ?? "…"}\` is not a number, so the slider's bound is not read`,
               `write \`${key}=\` with a number, as \`${key}=${key === "range_min" ? "0" : "100"}\``,
            ),
         );
      }
   }
   return findings;
}

/**
 * The owned `#` tags only Publisher reads, so one written where it does not
 * attach is read by nothing (`# drill { … }` on a source). A tag Malloy's
 * renderer also reads by that name (`label`, `description`, `dashboard`)
 * is the renderer's there, and is never checked.
 */
const PUBLISHER_ONLY_TAGS: ReadonlySet<string> = new Set([
   "drill",
   "artifact",
   "givens",
   "control",
   "range_min",
   "range_max",
   "suggest",
]);

/**
 * The code of an owned `#` tag written where it does not attach:
 * `given-control-misplaced` for a given's control tags, as their unknown
 * keys are coded, and `<tag>-misplaced` elsewhere (`drill-misplaced`).
 */
function ownedTagMisplacedCode(tag: string): string {
   return PUBLISHER_ROUTES[""]?.ownedTags?.[tag]?.attachesTo.every(
      (p) => p === "given",
   )
      ? GIVEN_CONTROL_MISPLACED_CODE
      : `${tag.replaceAll("_", "-")}-misplaced`;
}

/** A given's control tag written off a given. */
export const GIVEN_CONTROL_MISPLACED_CODE = "given-control-misplaced";

/**
 * A `<tag>-misplaced` finding for each owned `#` tag only Publisher reads,
 * written where it does not attach (annotation decision D1). An output
 * field's tags are its renderer's, and are not checked.
 */
function misplacedOwnedTagFindings(
   tag: NonNullable<ReturnType<typeof parseBounded>["tag"]>,
   placement: Placement,
   output: boolean,
): AnnotationFinding[] {
   if (output) return [];
   const owned = PUBLISHER_ROUTES[""]?.ownedTags ?? {};
   const findings: AnnotationFinding[] = [];
   for (const [key] of tag.entries()) {
      if (!PUBLISHER_ONLY_TAGS.has(key) || !writesPath(tag, key)) continue;
      const spec = owned[key];
      if (!spec || spec.attachesTo.includes(placement)) continue;
      findings.push({
         route: "",
         outcome: "malformed",
         code: ownedTagMisplacedCode(key),
         message:
            `\`# ${key}\` is misplaced: it is on ${PLACEMENT_WORDS[placement]}, ` +
            `where nothing reads it, and it attaches to ${listed(spec.attachesTo)}`,
         rewrite: `move it onto ${listed(spec.attachesTo)}, or remove it`,
      });
   }
   return findings;
}

/** Every code {@link ownedTagFindings} can write. */
export function ownedTagCodes(): string[] {
   const codes = Object.entries(PUBLISHER_ROUTES[""]?.ownedTags ?? {})
      .filter(([, tag]) => tag.keys !== undefined && !tag.ownKeyCheck)
      .map(([name]) => ownedTagUnknownKeyCode(name));
   const misplaced = [...PUBLISHER_ONLY_TAGS]
      .filter((name) =>
         EVERY_PLACEMENT.some(
            (p) =>
               !(
                  PUBLISHER_ROUTES[""]?.ownedTags?.[name]?.attachesTo ?? []
               ).includes(p),
         ),
      )
      .map(ownedTagMisplacedCode);
   return [
      ...new Set([
         ...codes,
         ...misplaced,
         GIVEN_CONTROL_UNKNOWN_KEY_CODE,
         GIVEN_CONTROL_BAD_VALUE_CODE,
      ]),
   ].sort();
}

export { deprecatedRouteCode };
