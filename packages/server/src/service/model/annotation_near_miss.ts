// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The near-miss scan: annotations that read as an
 * attempt at a route Publisher owns, but that Malloy routes somewhere nothing
 * reads, so they silently do nothing. `#(clasification) "phi"`, `# (doc) …`,
 * `#@persist`, `# persist`, `#(persist)`, `#@ persits`.
 *
 * Most findings are a coded publish warning (`annotation-near-miss`), not a
 * refusal: a route that merely looks like one of ours may be another app's,
 * and the outcome rule warns on what it cannot be sure of. A near miss of a
 * route that governs classification carries a second code
 * (`annotation-access-near-miss`), and so does a word that only says what
 * class a field is (`#(pii)`, `accessWordAdvice`). Two kinds fail the load:
 * a near miss of a route that governs access, or a word that sounds like one
 * (`#(secures)`, `#(private)`: `annotation-access-near-miss`), and a near
 * miss of a materialization route or directive (`#(materialise)`,
 * `#(extrct)`, `#@ persits`: `materialization-near-miss`), as a
 * misspelled gate does. The gate spellings
 * the load refuses (`collectAuthorizeNearMisses`), including a misspelled
 * gate such as `#(authorise)` (`misspelledGateRoute`), are left to that
 * refusal, and the matching itself is shared with it (`isRouteAttempt`).
 *
 * A note on the `#(column)` route is checked here too, on every field
 * (service/core/annotations/column_note.ts): one that does not parse, sets a key other than
 * `compare=`, or sets another value fails the load. On a query's or view's
 * output field only `#(column)` and its near misses are checked, with retired
 * routes and a bare tag named for a route (`# dbt …` in a view's stage).
 *
 * A note that reaches for the dimension index is held to the index rule
 * (service/core/annotations/index_note.ts): only `#(index)`, with its own keys, is read, and
 * anything else fails the load.
 *
 * A note on the `#(dbmeta)` route is held to its one key, `description=`
 * (service/core/annotations/dbmeta_note.ts): any other key fails the load.
 *
 * A note whose prefix Malloy cannot route at all (`#percent`) is reported too
 * (`annotation-malformed-route`): Malloy warns at compile, but nothing carried
 * that warning to the package until now.
 *
 * Glued prefixes Publisher reads (`#(carries)["x"]`, `#"Orders`) are on their
 * route, so they are never reported as doing nothing.
 *
 * The same scan carries the registry's placement and parse checks
 * (`annotation_placement.ts`): a note on an owned route where the route does
 * not attach, or whose tag does not parse, fails the load.
 */

import type {
   DocumentLocation,
   FieldDef,
   ModelDef,
   PipeSegment,
   QueryFieldDef,
   StructDef,
} from "@malloydata/malloy";
import {
   Annotations,
   expressionIsAggregate,
   expressionIsAnalytic,
   isSourceDef,
} from "@malloydata/malloy";
import {
   accessWordAdvice,
   deprecatedRouteCode,
   editDistance,
   everyLoadRefused,
   foldRouteName,
   governanceRouteOf,
   isAccessRoute,
   isGovernanceRoute,
   isIndexFamilyNote,
   marksAgentHidden,
   MATERIALIZATION_NEAR_MISS_CODE,
   MATERIALIZE_V2_ROUTES,
   NEAR_MISS_ENFORCED_IN,
   newPublishRefused,
   payloadOfNote,
   PUBLISHER_ROUTES,
   publisherRouteOf,
   ROUTES_READ_BY_MALLOY,
   deletedKeyResets,
   routeOfNote,
   sigilLineOpens,
   type AnnotationFinding,
   type Placement,
} from "../core/annotations/annotation_reader";
import {
   coveredGivens,
   deprecatedDescriptionFinding,
   type GivenNotes,
} from "../core/annotations/description_note";
import {
   agentHiddenPlacementFinding,
   beforeEach,
   deprecatedRouteFinding,
   enforced,
   invalidCode,
   listed,
   misplacedRouteFindings,
   ownCheckCovers,
   ownedTagFindings,
   routeAt,
   statementRouteFindings,
   unparseableRouteFindings,
   type NoteStatement,
   type PlacedNote,
} from "../core/annotations/annotation_placement";
import {
   isReservedRoute,
   notePositionKey,
   ownLevelNotes,
   ownModelNoteObjects,
   type AnnotationNote,
   type AnnotationsDef,
} from "../core/annotations/annotations";
import {
   authorizeAnnotationRoute,
   gateNearMissRoute,
} from "../governance/authorize";
import {
   invalidQueryMetadataProperties,
   QUERY_METADATA_INVALID_CODE,
   queryMetadataValueProblem,
} from "../materialization/domain/query_metadata_group";
import { parseRouteTag, routeGroup } from "../core/annotations/motly";
import { readColumnNote } from "../core/annotations/column_note";
import {
   DBMETA_CONNECTION_NOTE_URL,
   dbmetaNoteFindings,
} from "../core/annotations/dbmeta_note";
import {
   ANNOTATION_OLD_KEY_FORM_CODE,
   lastQueryMetadataWrite,
   oldKeyFormMessage,
   oldKeyForms,
} from "../core/annotations/old_key_forms";
import { indexNoteFindings } from "../core/annotations/index_note";
import { rollupNoteFindings } from "../core/annotations/rollup_note";
import {
   isRetiredPreaggregate,
   retiredPreaggregateFinding,
} from "../core/annotations/retired_preaggregate";
import {
   AT_ROUTE_WORDS,
   atRouteKeyFindings,
   classificationNoteFindings,
   duplicateDeclarationFindings,
   oneRoutePerLineFindings,
   securePayloadFindings,
} from "../core/annotations/note_shape_findings";
import { filterNoteFindings } from "../governance/filter";
import { ruleInTextFindings } from "./rule_in_text";

/** The code of a finding for an annotation that was reaching for one of Publisher's routes. */
export const ANNOTATION_NEAR_MISS_CODE = "annotation-near-miss";

/**
 * The code of a near miss an author may take for protection. A near miss of a
 * route that governs access, such a route where nothing reads it, or a word
 * that sounds like one fails the load, with this its `code`. The same of a
 * route that governs classification warns, with this second in `codes`,
 * after {@link ANNOTATION_NEAR_MISS_CODE}.
 */
export const ANNOTATION_ACCESS_NEAR_MISS_CODE = "annotation-access-near-miss";

/** How an access near miss is reported: it fails the load. */
const ACCESS_REFUSED = {
   outcome: "malformed",
   code: ANNOTATION_ACCESS_NEAR_MISS_CODE,
} as const;

/** How a classification near miss is reported: it warns, with both codes. */
const CLASSIFICATION_WARNED = {
   outcome: "unservable" as const,
   code: ANNOTATION_NEAR_MISS_CODE,
   codes: [ANNOTATION_NEAR_MISS_CODE, ANNOTATION_ACCESS_NEAR_MISS_CODE],
};

/**
 * The code of the load failure for a model whose annotation walk ran out of
 * budget, so some of its notes were never checked.
 */
export const ANNOTATION_WALK_INCOMPLETE_CODE = "annotation-walk-incomplete";

/** The code of a finding for an annotation whose prefix Malloy cannot route. */
export const ANNOTATION_MALFORMED_ROUTE_CODE = "annotation-malformed-route";

/**
 * The `code` of a `compile_model` error for a misspelled gate, which the load
 * refuses ("never enforced"): the editor sees the refusal before the save.
 */
export const ANNOTATION_GATE_NEAR_MISS_CODE = "annotation-gate-near-miss";

/**
 * The bracketed app routes Publisher owns, as `#(name)`, v2's and the
 * reserved ones included. An alias is never suggested: `#(text)` is read as
 * itself, and must not be what a near miss of `#(test)` is pointed at. A
 * retired spelling is matched, and its near miss pointed at the route it was
 * retired for ({@link currentRoute}).
 */
const OWNED_ROUTES: readonly string[] = Object.entries(PUBLISHER_ROUTES)
   .filter(
      ([route, spec]) =>
         !isReservedRoute(route) &&
         ((!spec.aliasOf && !spec.replacedBy) ||
            spec.retired === true ||
            spec.retiredFor !== undefined),
   )
   .map(([route]) => route)
   .sort();

/** The route to write for `route`: the one a retired spelling was retired for. */
function currentRoute(route: string): string {
   const spec = PUBLISHER_ROUTES[route];
   if (spec?.retiredFor !== undefined) return spec.retiredFor;
   return spec?.aliasOf !== undefined &&
      (spec.retired === true || spec.deprecation === "fail")
      ? spec.aliasOf
      : route;
}

/** The routes no release read: another case is caught, a near miss is not. */
const NEVER_READ_ROUTES: readonly string[] = Object.keys(
   PUBLISHER_ROUTES,
).filter((route) => PUBLISHER_ROUTES[route]?.neverReadCode !== undefined);

/** Whether Publisher reads `route`. */
function routeIsRead(route: string): boolean {
   return route in PUBLISHER_ROUTES;
}

/**
 * The routes a materialization declaration is written on, `#(column)`
 * included: an extract's output column declares its comparison there.
 */
const MATERIALIZATION_ROUTES: ReadonlySet<string> = new Set([
   "@",
   ...MATERIALIZE_V2_ROUTES,
   "extract",
   "column",
]);

/**
 * Routes a near miss must come within one edit of, because each sits two
 * edits from ordinary words another app may route on (`#(exact)`,
 * `#(extra)`, `#(retract)`, `#(volume)`; `#(score)`, `#(secret)`,
 * `#(sure)`), and its near miss fails the load.
 */
const ONE_EDIT_ROUTES: ReadonlySet<string> = new Set([
   "extract",
   "column",
   "secure",
]);

/** Whether `a` is `b` with two neighbouring letters swapped: `secrue`. */
function isSwapOf(a: string, b: string): boolean {
   if (a.length !== b.length) return false;
   const i = [...a].findIndex((letter, at) => letter !== b[at]);
   return (
      i >= 0 && a === b.slice(0, i) + (b[i + 1] ?? "") + b[i] + b.slice(i + 2)
   );
}

/**
 * Routes whose near miss must be bracketed: `#column` is far likelier the
 * renderer's `# column { width=… }` tag with its space dropped than an
 * attempt at `#(column)`, so it stays a malformed-prefix warning. So does
 * `#freshness`, since a bare `# freshness` is not judged.
 */
const BRACKETED_ROUTES: ReadonlySet<string> = new Set(["column", "freshness"]);

/**
 * The bare tag words the Malloy renderer reads as its own, which a bare `#`
 * tag may open with although Publisher owns a route of the same name:
 * `# column { width=… }`.
 */
const RENDERER_TAG_WORDS: ReadonlySet<string> = new Set(["column"]);

/**
 * The words a bare `#` or `##` tag may not open with: each route Publisher
 * owns (reserved routes and aliases included), the renderer's own tag words
 * excepted, and a route that no release read (`## freshness.window=` has its own
 * warning). `# doc …` is a render tag nothing reads; `#(doc) …` is meant.
 */
const BARE_ROUTE_WORDS: ReadonlySet<string> = new Set(
   Object.keys(PUBLISHER_ROUTES).filter(
      (route) =>
         /^[A-Za-z_]\w*$/.test(route) &&
         !RENDERER_TAG_WORDS.has(route) &&
         PUBLISHER_ROUTES[route]?.neverReadCode === undefined,
   ),
);

/** The `#@` directives that make a source persist. */
const PERSIST_DIRECTIVES: readonly string[] = ["persist"];

/** One annotation as the scan reads it. */
interface ScannedNote extends PlacedNote {
   text: string;
   at?: DocumentLocation;
   /** The source, or `source.field`, the note is on, when known. */
   subject?: string;
   /**
    * On a query's or view's output field, where only the `#(column)` route,
    * a gate (`gateInStageFindings`), retired routes and bare route-word tags
    * are checked, and a near miss of a route that governs access or
    * classification: the scan of every other route stops at a source's
    * fields.
    */
   output?: true;
   /**
    * On an output field of a query-shaped source (`source: s is t -> { … }`)
    * or a named query, whose outputs are a source's fields once it is one:
    * `#(index)` and `#(classification)` are read there.
    */
   sourceShaped?: true;
   /**
    * Where only a note an author may take for protection is checked
    * (`accessNearMiss`): on a field a query stage's own `extend: { … }`
    * declares, and in the parts of a query source the walk of declarations
    * does not reach.
    */
   accessOnly?: true;
   /**
    * On a `type:` or on a field it declares, where nothing is read off the
    * type itself: a source written over it copies the fields' notes, and
    * those are read on the source.
    */
   onType?: "type" | "field";
   /**
    * Not a note: the walk ran out of budget at `subject`, so its fields and
    * every field after them are unread (`annotation-walk-incomplete`).
    */
   unread?: true;
}

/** What a near miss was reaching for. */
interface Intended {
   /** The spelling to write: `#(classification)`, `#@ persist`. */
   spelling: string;
   /** Its route, for the finding. */
   route: string;
   /** Spelled right, with its payload glued to it: `#(extract)into="…"`. */
   glued?: true;
   /** Written as a bare tag opening with the route's name: `# doc …`. */
   bare?: true;
   /**
    * A retired route (`retiredFor` in the registry) in another case or
    * separator (`#(DBT)`): its retired finding, not a near miss.
    */
   retiredSpelling?: true;
}

/**
 * The owned route `name` is a misspelling of, or `undefined`. A folded match
 * (`#(Doc)`, `#(access-filter)`), or an edit within 1 for a short name or one
 * of {@link ONE_EDIT_ROUTES} and 2 for a longer one (`#(clasification)`, `#(docs)`). A name with a `/` or `.`
 * reads as a URL or version, another app's route, and never matches.
 */
function misspelledOwnedRoute(name: string): Intended | undefined {
   if (/[/.:]/.test(name)) return undefined;
   const folded = foldRouteName(name);
   if (folded === "") return undefined;
   const neverRead = NEVER_READ_ROUTES.find((r) => foldRouteName(r) === folded);
   if (neverRead !== undefined) {
      return {
         spelling: `#(${neverRead})`,
         route: neverRead,
         retiredSpelling: true,
      };
   }
   let best: { route: string; distance: number } | undefined;
   for (const route of OWNED_ROUTES) {
      const target = foldRouteName(route);
      // Another inflection of the route word (`#(carry)` for
      // `#(carries)`) is a near miss however many letters it changes, and a
      // swap in an access route's (`#(secrue)`) is one slip, not two edits.
      const distance =
         inflectionStem(folded) === inflectionStem(target) ||
         (isAccessRoute(route) && isSwapOf(folded, target))
            ? Math.min(1, editDistance(folded, target))
            : editDistance(folded, target);
      const limit = target.length <= 5 || ONE_EDIT_ROUTES.has(route) ? 1 : 2;
      if (distance <= limit && (!best || distance < best.distance)) {
         best = { route, distance };
      }
   }
   if (best) {
      if (
         PUBLISHER_ROUTES[best.route]?.retiredFor !== undefined &&
         foldRouteName(best.route) === folded
      ) {
         return {
            spelling: `#(${best.route})`,
            route: best.route,
            retiredSpelling: true,
         };
      }
      const route = currentRoute(best.route);
      return { spelling: `#(${route})`, route };
   }
   const directive = PERSIST_DIRECTIVES.find(
      (d) => foldRouteName(d) === folded,
   );
   return directive ? { spelling: `#@ ${directive}`, route: "@" } : undefined;
}

/**
 * A folded route word without its inflection: `carries` and `carry` both
 * `carry`, `secured` `secur`. A word of fewer than four letters is kept.
 */
function inflectionStem(folded: string): string {
   if (folded.length < 4) return folded;
   if (folded.endsWith("ies")) return `${folded.slice(0, -3)}y`;
   if (folded.endsWith("ed")) return folded.slice(0, -2);
   if (folded.endsWith("es")) return folded.slice(0, -2);
   if (folded.endsWith("s")) return folded.slice(0, -1);
   if (folded.endsWith("e")) return folded.slice(0, -1);
   return folded;
}

/**
 * The `#@` directive `word` is a misspelling of (an edit within 2, or a
 * different case: Malloy reads only `persist`, never `Persist`), or
 * `undefined`.
 */
function misspelledDirective(word: string): string | undefined {
   const lowered = word.toLowerCase();
   return PERSIST_DIRECTIVES.find(
      (d) => d !== word && editDistance(lowered, d) <= 2,
   );
}

/** The first word of a payload, or `undefined`. */
function firstWord(payload: string): string | undefined {
   return /^\s*([A-Za-z_][\w-]*)/.exec(payload)?.[1];
}

/** The keys the `#@` route reads, any of which may open a `#@` line. */
const AT_ROUTE_KEYS: ReadonlySet<string> = new Set([
   ...(PUBLISHER_ROUTES["@"]?.keys ?? []),
   ...Object.keys(PUBLISHER_ROUTES["@"]?.retiredKeys ?? {}),
]);

/**
 * What one note was reaching for, or `"malformed"` when Malloy cannot route
 * it and it reads as no route of ours, or `undefined` when it is fine (on a
 * route Publisher reads, or plainly another app's or a render tag).
 */
function intendedRoute(text: string): Intended | "malformed" | undefined {
   const trimmed = text.trimStart();
   const read = publisherRouteOf(trimmed);
   if (read === "@") {
      // `#@ persits name="t"`: a #@ line whose opening word is no key the
      // route reads but is one edit or two from a directive.
      const word = firstWord(payloadOfNote(trimmed));
      if (word === undefined || AT_ROUTE_KEYS.has(word)) return undefined;
      // `#@ materialize`: a materialization route written on the `#@`
      // prefix, which reads only Malloy's directives.
      if (AT_ROUTE_WORDS.has(word)) {
         return { spelling: `#(${word})`, route: word };
      }
      const directive = misspelledDirective(word);
      return directive
         ? { spelling: `#@ ${directive}`, route: "@" }
         : undefined;
   }
   if (read === "") {
      const payload = payloadOfNote(trimmed);
      // `# persist name="t"`: a render tag named for a directive.
      const word = firstWord(payload)?.toLowerCase();
      if (word !== undefined && PERSIST_DIRECTIVES.includes(word)) {
         return { spelling: `#@ ${word}`, route: "@" };
      }
      // `# doc …`, `## materialize name="t"`: a line tag named for an owned
      // route. A block tag (`##| markdown`) is a mistyped block opener the
      // report lint already names, so it is left to that lint.
      const opening = firstWord(payload);
      if (
         opening !== undefined &&
         BARE_ROUTE_WORDS.has(opening) &&
         !/^##?\|/.test(trimmed)
      ) {
         // A route retired for another (`# dbt …`) has its own finding.
         const route =
            PUBLISHER_ROUTES[opening]?.retiredFor !== undefined
               ? opening
               : currentRoute(opening);
         return { spelling: `#(${route})`, route, bare: true };
      }
      // `# (doc) …`: a bracketed route word after a space.
      const bracketed = /^\s*[([{<]\s*([^)\]}>\s]+)\s*[)\]}>]/.exec(payload);
      if (bracketed?.[1] !== undefined) {
         const intended = misspelledOwnedRoute(bracketed[1]);
         if (intended) return intended;
      }
      return undefined;
   }
   // On a route Publisher reads, or a sigil route such as a glued `#"…`
   // doc string, which Publisher reads too.
   if (read !== undefined && (routeIsRead(read) || isReservedRoute(read))) {
      return undefined;
   }

   const route = routeOfNote(trimmed);
   if (route === undefined) {
      // `#(extract)into="…"`: an owned route Malloy reads, its payload glued
      // on, which declares nothing (`ROUTES_READ_BY_MALLOY`).
      const gluedRoute = /^##?\(([A-Za-z_]\w*)\)(?=\S)/.exec(trimmed)?.[1];
      if (gluedRoute !== undefined && ROUTES_READ_BY_MALLOY.has(gluedRoute)) {
         return {
            spelling: `#(${gluedRoute})`,
            route: gluedRoute,
            glued: true,
         };
      }
      // `#@persist`: the sigil glued to the directive.
      const glued = /^##?@([A-Za-z_]\w*)/.exec(trimmed);
      if (glued?.[1] !== undefined) {
         const word = glued[1].toLowerCase();
         const directive = PERSIST_DIRECTIVES.includes(word)
            ? word
            : misspelledDirective(word);
         if (directive) return { spelling: `#@ ${directive}`, route: "@" };
      }
      // `#( doc )`, `#(doc)X`, `#doc`: the first word after the prefix.
      const attempt = /^##?\|?\s*([([{<]?)\s*([A-Za-z_][\w-]*)/.exec(trimmed);
      // A reserved route spelled exactly but glued (`#(test)x`) is a
      // malformed prefix, as it was before the name was reserved.
      if (
         attempt?.[2] !== undefined &&
         !PUBLISHER_ROUTES[attempt[2]]?.reserved
      ) {
         const intended = misspelledOwnedRoute(attempt[2]);
         // With no bracket, only the word itself is an attempt at
         // `#(secure)`: `#secure`, not `#secured`.
         if (
            intended &&
            (attempt[1] !== "" ||
               (!BRACKETED_ROUTES.has(intended.route) &&
                  (intended.route !== "secure" ||
                     foldRouteName(attempt[2]) === "secure")))
         ) {
            return intended;
         }
      }
      return "malformed";
   }
   // A reserved sigil (`#:`) is Malloy's to warn about; a MOTLY tag was
   // handled above.
   if (isReservedRoute(route)) return undefined;
   return misspelledOwnedRoute(route);
}

/**
 * What to write for a bare tag named for a route: the route, then what
 * followed the word. A value given to the word itself (`# doc="x"`,
 * `# index=false`) is the payload of a prose route (`#(doc) "x"`); a tag
 * route has no value of its own, so the route goes on a line by itself. A
 * group (`# materialize { name="t" }`) or a path (`# index.n=1`) gives the
 * route its keys.
 */
function bareRouteRewrite(
   spelled: string,
   route: string,
   rest: string,
): string {
   const valued = /^\s*=\s*(.*)$/s.exec(rest);
   if (valued) {
      return PUBLISHER_ROUTES[route]?.payload === "prose"
         ? `write \`${spelled} ${valued[1].trim()}\``
         : `write the route as \`${spelled}\` on its own line`;
   }
   const group = /^\s*\{(.*)\}\s*$/s.exec(rest);
   if (group) return `write \`${spelled} ${group[1].trim()}\``;
   const path = /^\.(.*)$/s.exec(rest);
   if (path) return `write \`${spelled} ${path[1].trim()}\``;
   return `write \`${spelled}${rest ? ` ${rest.trim()}` : ""}\``;
}

/** Where a note on `route`, which governs access or classification, goes. */
function governanceHome(route: string): string {
   return route === "classification"
      ? "the field it classifies, in the source"
      : listed(PUBLISHER_ROUTES[route]?.attachesTo ?? []);
}

/**
 * The exact line to write for a near miss of an owned `#(route)`: the note's
 * level and block bar, the route spelled right, then all the note said, taken
 * out of the brackets when it was written inside them (`#(doc "Revenue")`,
 * `#(docs) Revenue` and `# (doc) Revenue` are all `#(doc) Revenue`). Any
 * other route, a `#@` directive, or a note whose text cannot be read out
 * whole, gets the spelling.
 */
function nearMissRewrite(text: string, intended: Intended): string {
   const plain = `write \`${intended.spelling}\``;
   // Only a prose route's text carries over as written: another route's
   // payload may not be the intended route's (`#(dbtt) x` is `#(pipeline)`).
   if (
      !intended.spelling.startsWith("#(") ||
      PUBLISHER_ROUTES[intended.route]?.payload !== "prose"
   ) {
      return plain;
   }
   const line = text.trimStart().split(/[\r\n]/, 1)[0] ?? "";
   const opener = /^[#|]+/.exec(line)?.[0] ?? "#";
   const said = nearMissProse(line.slice(opener.length));
   if (said === undefined) return plain;
   return `write \`${opener}(${intended.route})${said ? ` ${said}` : ""}\``;
}

/** What a misspelled prose note says, after its `#`s, or undefined when its shape is not one read here. */
function nearMissProse(rest: string): string | undefined {
   // `(docs) Revenue`, `[doc] Revenue`, `doc Revenue`.
   const after =
      /^\s*[([{<]\s*[A-Za-z_][\w-]*\s*[)\]}>](.*)$/.exec(rest) ??
      /^\s*[A-Za-z_][\w-]*(?:\s+(.*))?$/.exec(rest);
   if (after) return unquotedProse(after[1] ?? "");
   // `(doc "Revenue")`, `(doc="Revenue")`, `(doc: "Revenue")`.
   const quoted =
      /^\s*\(\s*[A-Za-z_][\w-]*\s*[=:]?\s*("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')\s*\)\s*$/.exec(
         rest,
      );
   if (quoted) return unquotedProse(quoted[1]);
   // `(doc Revenue)`.
   return /^\s*\(\s*[A-Za-z_][\w-]*\s+([^()"'=:\s][^()]*?)\s*\)\s*$/.exec(
      rest,
   )?.[1];
}

/** A `"…"` or `'…'` prose payload without its quotes; anything else as written. */
function unquotedProse(text: string): string {
   const quoted = /^(["'])((?:\\.|(?!\1)[^\\\r\n])*)\1$/.exec(text.trim());
   return quoted ? quoted[2].replace(/\\(.)/g, "$1") : text.trim();
}

/**
 * Whether `route`, which governs access or classification, is read where
 * `note` is written. On a query's output, only `#(classification)` is, on
 * the outputs of a query-shaped source or a named query. On a field declared
 * inside a query (`accessOnly`), `#(classification)` is read off a dimension
 * or a measure, and `#(carries)` off a join, when a query is held to a
 * `#(carries)`; nothing is read off a view there. A `type:` field's
 * `#(classification)` is read on the sources written over the type.
 */
function readsGovernance(route: string, note: ScannedNote): boolean {
   if (note.output) {
      return route === "classification" && note.sourceShaped === true;
   }
   if (note.onType)
      return route === "classification" && note.onType === "field";
   if (note.placement === undefined) return true;
   if (note.accessOnly && note.placement === "view") return false;
   if (note.accessOnly && note.placement === "join") return route === "carries";
   return (PUBLISHER_ROUTES[route]?.attachesTo ?? []).includes(note.placement);
}

/**
 * Whether another check fails the load on `route` spelled right where
 * `note` is written: every misplaced one on a declaration, and a gate or a
 * `#(classification)` on a query's output.
 */
function refusedWhereMisplaced(route: string, note: ScannedNote): boolean {
   if (note.accessOnly) return false;
   return !note.output || (route !== "secure" && route !== "carries");
}

/** The first line of a note, shortened for a message. */
function shown(text: string): string {
   const line = text.trimStart().split(/[\r\n]/, 1)[0] ?? "";
   return line.length > 80 ? `${line.slice(0, 77)}...` : line;
}

/**
 * Whether the gate check refuses a misspelled gate where `note` is written:
 * on what a model declares, but not on a query's output, a given, or a field
 * inside a join.
 */
function gateCheckReads(note: ScannedNote): boolean {
   if (note.output) return false;
   return (
      note.placement === undefined ||
      note.placement === "source" ||
      ownCheckCovers("authorize", note)
   );
}

/** Why `written`, a near miss of `spelling`, does nothing. */
function notReadAs(written: string, spelling: string): string {
   return (
      `\`${written}\` is not read as \`${spelling}\`, so it does ` +
      `nothing (did you mean \`${spelling}\`?)`
   );
}

/**
 * The governance route `text` is a near miss of by case, spacing or a glued
 * payload (`#( classification )`, `#(Secure)`, `#(secure)x`), which is read
 * as the route, failing closed (`governanceRouteOf`).
 */
function looseGovernanceRoute(text: string): string | undefined {
   const governance = governanceRouteOf(text);
   return publisherRouteOf(text.trimStart()) !== governance ||
      (governance === "secure" && routeOfNote(text) !== "secure")
      ? governance
      : undefined;
}

/** The route `text` misspells that governs access or classification. */
function misspelledGovernanceRoute(text: string): string | undefined {
   const intended = intendedRoute(text);
   return intended !== undefined &&
      intended !== "malformed" &&
      !intended.bare &&
      isGovernanceRoute(intended.route)
      ? intended.route
      : undefined;
}

/**
 * The finding for a note an author may take for protection and Publisher
 * does not read, which fails the load when it is about access and warns when
 * it is about classification: a word that sounds like an access rule (`#(private)`), a
 * near miss of a route that governs access or classification, or such a
 * route spelled right where it is not read and no other check refuses it.
 * `unreadIn` says where a note on a `run:` is written, when nothing reads
 * any route there (`before a \`run:\` statement`).
 */
function accessNearMiss(
   note: ScannedNote,
   unreadIn?: string,
): AnnotationFinding | undefined {
   const written = shown(note.text);
   const finding = (
      route: string,
      message: string,
      rewrite: string,
      refused = isAccessRoute(route),
   ): AnnotationFinding => ({
      route,
      ...(refused ? ACCESS_REFUSED : CLASSIFICATION_WARNED),
      message: refused
         ? message
         : `${message}; ${everyLoadRefused(NEAR_MISS_ENFORCED_IN)}`,
      rewrite,
      ...(note.subject ? { subject: note.subject } : {}),
      ...(note.at ? { at: note.at } : {}),
   });
   const where =
      unreadIn ??
      (note.output
         ? "on a query's output"
         : note.onType
           ? note.onType === "type"
              ? "on a `type:`"
              : "on a field of a `type:`"
           : `on ${listed(note.placement ? [note.placement] : [])}${note.accessOnly ? " inside a query" : ""}`);
   const gate = gateNearMissRoute(note.text);
   const loose = gate ?? looseGovernanceRoute(note.text);
   if (loose === undefined) {
      const word = accessWordAdvice(note.text);
      if (word !== undefined) {
         return finding(
            "",
            `\`${written}\` is not an annotation Publisher reads, so it protects nothing`,
            word.advice,
            word.refused,
         );
      }
   }
   const route = loose ?? misspelledGovernanceRoute(note.text);
   if (route === undefined) {
      const exact = publisherRouteOf(note.text.trimStart());
      if (
         exact === undefined ||
         !isGovernanceRoute(exact) ||
         readsGovernance(exact, note) ||
         refusedWhereMisplaced(exact, note)
      ) {
         return undefined;
      }
      return finding(
         exact,
         `\`#(${exact})\` is written ${where}, where it is not read, so it does nothing`,
         `write it on ${governanceHome(exact)}, or remove it`,
      );
   }
   const spelled = `write \`#(${route})\``;
   if (!readsGovernance(route, note)) {
      return finding(
         route,
         `\`${written}\` is not read as \`#(${route})\`, and is written ` +
            `${where}, where \`#(${route})\` is not read, so it does nothing`,
         `${spelled} on ${governanceHome(route)}, or remove it`,
      );
   }
   if (gate !== undefined || loose === undefined) {
      return finding(route, notReadAs(written, `#(${route})`), spelled);
   }
   // Read as the route, failing closed (`governanceRouteOf`): the warning
   // asks for the spelling every reader agrees on.
   const glued = publisherRouteOf(note.text.trimStart()) === route;
   return finding(
      route,
      `\`${written}\` is read as \`#(${route})\`, which fails closed, but ` +
         (glued
            ? "nothing may be glued to the route"
            : "it is not spelled that way"),
      glued ? `put a space after \`#(${route})\`` : spelled,
   );
}

/**
 * The near-miss and malformed-route findings among `notes`, one per note,
 * then the registry's placement and parse findings. The gate spellings the
 * load refuses are skipped: that refusal names them.
 */
export function annotationNearMisses(
   scanned: Iterable<ScannedNote>,
   options: {
      /**
       * Check each `#(rollup)` note's keys here (rollup_note.ts): a notebook
       * plans no rollup, so its planner never reads them.
       */
      rollupKeys?: boolean;
      /**
       * The model's givens ({@link givenNotes}), so the advice for an old
       * description keeps the text of each given it is on. Without them it is
       * read as its given's only description.
       */
      givens?: readonly GivenNotes[];
   } = {},
): AnnotationFinding[] {
   const notes = [...scanned];
   const covers = coveredGivens(options.givens ?? []);
   const findings: AnnotationFinding[] = [];
   for (const note of notes) {
      const where = {
         ...(note.subject ? { subject: note.subject } : {}),
         ...(note.at ? { at: note.at } : {}),
      };
      if (note.unread) {
         findings.push({
            route: "",
            outcome: "malformed",
            code: ANNOTATION_WALK_INCOMPLETE_CODE,
            message:
               `the annotations on the fields of "${note.subject}", and on ` +
               `every field read after them, were not checked: the model ` +
               `has more fields than one load reads`,
            rewrite:
               "split the model into smaller files, or report it: no real model should reach this",
            ...where,
         });
         continue;
      }
      if (note.accessOnly) {
         const access = accessNearMiss(note);
         if (access) findings.push(access);
         continue;
      }
      if (routeOfNote(note.text.trimStart()) === "column") {
         findings.push(
            ...readColumnNote(note.text, note.at).findings.map((f) => ({
               ...f,
               ...where,
            })),
         );
         continue;
      }
      if (note.placement === "given") {
         const description = deprecatedDescriptionFinding({
            ...note,
            covers: note.at && covers.get(notePositionKey(note.at)),
         });
         if (description) findings.push(description);
         // A `#` tag is still read for its other words: a bare `# secure`
         // beside `description=` fails the load as it does without it.
         if (description && publisherRouteOf(note.text.trimStart()) !== "") {
            continue;
         }
      }
      const retired = note.output
         ? undefined
         : retiredPreaggregateFinding(note.text, note.at);
      if (retired) {
         findings.push({ ...retired, ...where });
         continue;
      }
      if (!note.output && isIndexFamilyNote(note.text)) {
         findings.push(
            ...indexNoteFindings(note.text, note.at).map((f) => ({
               ...f,
               ...where,
            })),
         );
         continue;
      }
      // An output field's note sits on a field, as a declared one does.
      const placement =
         note.placement ?? (note.output ? ("dimension" as const) : undefined);
      if (publisherRouteOf(note.text.trimStart()) === "filter") {
         findings.push(
            ...filterNoteFindings(note.text, placement, note.at).map((f) => ({
               ...f,
               ...where,
            })),
         );
         continue;
      }
      const deprecated = deprecatedRouteFinding({ ...note, placement });
      // On an output field only a retired route's finding is made: a
      // deprecated one there is read by nothing either way.
      if (deprecated && (!note.output || deprecated.outcome === "malformed")) {
         findings.push(deprecated);
         continue;
      }
      if (marksAgentHidden(note.text)) {
         const misplaced = agentHiddenPlacementFinding(note, placement);
         if (misplaced) findings.push({ ...misplaced, ...where });
         continue;
      }
      if (gateCheckReads(note) && gateNearMissRoute(note.text) !== undefined) {
         continue;
      }
      const access = accessNearMiss(note);
      if (access) {
         findings.push(access);
         continue;
      }
      const meant = intendedRoute(note.text);
      if (meant === undefined) continue;
      // The route to write, which where the note sits may be another:
      // `#(markdwon)` on a source is `#(doc)`.
      const at = meant === "malformed" ? "" : routeAt(meant.route, placement);
      const intended =
         meant === "malformed" || meant.bare || at === meant.route
            ? meant
            : { ...meant, route: at, spelling: `#(${at})` };
      // On an output field, `#(column)`'s near misses and a bare tag named
      // for a route (`# dbt …`, `# doc …` in a view's stage) are checked:
      // the bare tag does nothing there as anywhere else.
      if (
         note.output &&
         (intended === "malformed" ||
            (intended.route !== "column" && !intended.bare))
      ) {
         continue;
      }
      const written = shown(note.text);
      if (intended !== "malformed" && intended.bare) {
         const level = note.text.trimStart().startsWith("##") ? "##" : "#";
         const spelled = `${level}(${at})`;
         // A retired route with no route to spell in its place (`# dbt …`,
         // retired for `#(pipeline) dbt=…`): its own code and rewrite.
         const spec = PUBLISHER_ROUTES[intended.route];
         if (spec?.deprecation === "fail" && spec.replacedBy !== undefined) {
            findings.push({
               route: intended.route,
               outcome: "malformed",
               code: deprecatedRouteCode(intended.route),
               message: `\`${written}\` uses the retired route word \`${intended.route}\``,
               rewrite: `${spec.replacedBy}; or rename your tag`,
               ...where,
            });
            continue;
         }
         // A reserved route is read by nothing yet: the message says so, and
         // offers renaming the tag beside the route.
         if (spec?.reserved) {
            findings.push({
               route: intended.route,
               outcome: "malformed",
               code: invalidCode(intended.route),
               message: `\`${written}\` uses the reserved route word \`${intended.route}\``,
               rewrite: `write \`${spelled}\` (reserved: Publisher does not read it yet) or rename your tag`,
               ...where,
            });
            continue;
         }
         findings.push({
            route: intended.route,
            outcome: "malformed",
            code: invalidCode(intended.route),
            message:
               `\`${written}\` is a render tag named for \`${spelled}\`, ` +
               `which nothing reads, so it does nothing`,
            rewrite:
               bareRouteRewrite(
                  spelled,
                  at,
                  payloadOfNote(note.text.trimStart())
                     .replace(/^\s*[A-Za-z_]\w*/, "")
                     .trimEnd(),
               ) + beforeEach(note),
            ...where,
         });
         continue;
      }
      if (intended === "malformed") {
         findings.push({
            route: "",
            outcome: "unservable",
            code: ANNOTATION_MALFORMED_ROUTE_CODE,
            message:
               `\`${written}\` does nothing: Malloy cannot route its prefix, ` +
               `so no reader sees it`,
            rewrite:
               "write `# …` (with the space) for a tag, or `#(name)` for an app route",
            ...where,
         });
         continue;
      }
      if (intended.retiredSpelling) {
         findings.push({
            route: intended.route,
            outcome: "malformed",
            code: deprecatedRouteCode(intended.route),
            message:
               PUBLISHER_ROUTES[intended.route]?.neverReadCode !== undefined
                  ? `\`${written}\` is not read: Publisher has no \`${intended.spelling}\` annotation`
                  : `\`${written}\` is \`${intended.spelling}\` in another case, which is retired`,
            rewrite:
               PUBLISHER_ROUTES[intended.route]?.replacedBy ?? "remove it",
            ...where,
         });
         continue;
      }
      // A near miss of a materialization route or directive fails the load,
      // as a misspelled gate does: a declaration that silently does nothing
      // is an invalid annotation. A v2 route spelled exactly is read, so it
      // is never a near miss.
      const materialization =
         MATERIALIZATION_ROUTES.has(intended.route) &&
         !MATERIALIZE_V2_ROUTES.has(routeOfNote(note.text.trimStart()) ?? "");
      const later = materialization
         ? ""
         : `; ${newPublishRefused(NEAR_MISS_ENFORCED_IN)}`;
      findings.push({
         route: intended.route,
         outcome: materialization ? "malformed" : "unservable",
         code: materialization
            ? MATERIALIZATION_NEAR_MISS_CODE
            : ANNOTATION_NEAR_MISS_CODE,
         message:
            (intended.glued
               ? `\`${written}\` is not read: nothing glued to ` +
                 `\`${intended.spelling}\` is, so it does nothing`
               : notReadAs(written, intended.spelling)) + later,
         rewrite: intended.glued
            ? `put a space after \`${intended.spelling}\``
            : nearMissRewrite(note.text, intended) + beforeEach(note),
         ...where,
      });
   }
   // An output field's notes are checked for `#(column)` above, and only
   // that: placement and parse are for what a model declares. A note in a
   // retired spelling has its one finding above.
   const read = notes.filter(
      (note) =>
         !note.unread && !note.accessOnly && !isRetiredPreaggregate(note.text),
   );
   const declared = read.filter((note) => !note.output);
   const judged = enforced([
      ...findings,
      ...misplacedRouteFindings(declared),
      ...unparseableRouteFindings(declared),
      ...dbmetaKeyFindings(declared),
      ...(options.rollupKeys
         ? declared
              .filter((note) => routeOfNote(note.text.trimStart()) === "rollup")
              .flatMap((note) =>
                 rollupNoteFindings(note.text, note.at).map((f) => ({
                    ...f,
                    ...(note.subject ? { subject: note.subject } : {}),
                 })),
              )
         : []),
      ...ownedTagFindings(read),
      ...gateInStageFindings(read),
      ...stageNoteFindings(read),
      ...classificationNoteFindings(read),
      ...securePayloadFindings(read),
      ...duplicateDeclarationFindings(read),
      ...oneRoutePerLineFindings(declared),
      // A `#@` note the near-miss scan already named (`#@ persits`) has
      // that one finding, not a second for the misspelled word as a key.
      ...atRouteKeyFindings(
         declared.filter(
            (note) =>
               !findings.some(
                  (f) =>
                     f.at?.url === note.at?.url &&
                     f.at?.range.start.line === note.at?.range.start.line,
               ),
         ),
      ),
      ...statementRouteFindings(read),
      ...oldKeyFormFindings(read),
      ...deletedKeyResetFindings(read),
   ]);
   // A note the load refuses has that finding, not a warning beside it.
   const refused = noteKeys(judged.filter((f) => f.outcome === "malformed"));
   return [
      ...judged,
      ...ruleInTextFindings(
         notes.filter(
            (note) =>
               !note.unread &&
               !(note.at && refused.has(notePositionKey(note.at))),
         ),
      ),
   ];
}

/**
 * A `<route>-invalid` finding for each gate (`#(authorize)`,
 * `#(access_filter)`) written in a view's or query's stages, before
 * `group_by:`, `nest:` or another statement there. A gate is read only on a
 * source (and refused by the gate check on a field, a view, a join or a
 * named query), never on a query's output, so one written there is never
 * enforced: it fails the load, naming where it was written.
 */
function gateInStageFindings(
   notes: readonly ScannedNote[],
): AnnotationFinding[] {
   return notes.flatMap((note) => {
      if (!note.output) return [];
      const route = authorizeAnnotationRoute(note.text.trimStart());
      if (route === undefined) return [];
      const before = note.statement
         ? ` (before \`${note.statement.keyword}\`)`
         : "";
      return [
         {
            route,
            outcome: "malformed" as const,
            code: invalidCode(route),
            message:
               `\`#(${route})\` is written in a query stage${before}, ` +
               `where a gate is never read`,
            rewrite: `write it on the \`source:\` statement it is for, or remove it`,
            ...(note.subject ? { subject: note.subject } : {}),
            ...(note.at ? { at: note.at } : {}),
         },
      ];
   });
}

/**
 * The routes nothing reads on a query's output field (in a view's or
 * query's stage, before `group_by:`, `nest:`, `aggregate:` or another
 * statement there), with what to write instead. `#(index)` and
 * `#(classification)` are read on the outputs of a query-shaped source and
 * a named query ({@link SOURCE_FIELD_ROUTES}), so they are refused only in
 * a view's stages and a `run:`. `#(doc)` describes an output field, so it
 * is never refused there.
 */
const STAGE_REWRITES: Readonly<Record<string, string>> = {
   materialize:
      "write it on the `source:`, `view:` or `query:` statement it stores, or remove it",
   rollup:
      "write it on the `measure:` it rolls up, in the source, or remove it",
   classification:
      "write it on the field it classifies, in the source, or remove it",
   index: "write it on the dimension it indexes, in the source, or remove it",
};

/**
 * The stage routes read on the outputs of a query-shaped source or a named
 * query, whose outputs are a source's fields once it is one.
 */
const SOURCE_FIELD_ROUTES: ReadonlySet<string> = new Set([
   "index",
   "classification",
]);

/**
 * What to write for a note before a `run:` statement, which nothing reads:
 * the stage routes, and `#(doc)`, which describes a declaration.
 */
const BEFORE_RUN_REWRITES: Readonly<Record<string, string>> = {
   ...STAGE_REWRITES,
   doc: "write it on the source, view or named query it describes, or remove it",
};

/**
 * A `<route>-invalid` finding for each note on {@link STAGE_REWRITES}'
 * routes written in a view's or query's stage, where nothing reads it
 * (annotation decision D1). `#(index)` and `#(classification)` on the
 * outputs of a query-shaped source or a named query are read, and left
 * alone.
 */
function stageNoteFindings(notes: readonly ScannedNote[]): AnnotationFinding[] {
   return notes.flatMap((note) => {
      if (!note.output) return [];
      const route = publisherRouteOf(note.text.trimStart());
      if (route === undefined || !Object.hasOwn(STAGE_REWRITES, route)) {
         return [];
      }
      if (SOURCE_FIELD_ROUTES.has(route) && note.sourceShaped) return [];
      const before = note.statement
         ? ` (before \`${note.statement.keyword}\`)`
         : "";
      return [
         {
            route,
            outcome: "malformed" as const,
            code: invalidCode(route),
            message:
               `\`#(${route})\` is written in a query stage${before}, ` +
               `where it is never read`,
            rewrite: STAGE_REWRITES[route],
            ...(note.subject ? { subject: note.subject } : {}),
            ...(note.at ? { at: note.at } : {}),
         },
      ];
   });
}

/**
 * A `<route>-invalid` finding for each gate written before a `run:`
 * statement, or in the stages of the query a `run:` writes (its own
 * `-> { … }` and the views nested in it), which nothing reads: a gate is
 * read only on a source. Notes a file wrote itself only, once each; a
 * notebook's cells included. A stage note the declaration walk
 * ({@link authoredNotes}) already places (a view or named query a `run:`
 * reuses) is that walk's to report, so it is not reported again.
 *
 * A note an author may take for protection ({@link accessNearMiss}) is
 * judged there, and on what the `run:` itself extends, as it is on what a
 * model declares.
 */
function gateBeforeRunFindings(modelDef: ModelDef): AnnotationFinding[] {
   const queries = Array.isArray(modelDef.queryList) ? modelDef.queryList : [];
   if (queries.length === 0) return [];
   const findings: AnnotationFinding[] = [];
   const seen = new Set<string>();
   let declared: Set<string> | undefined;
   const placedByDeclarations = (key: string): boolean => {
      // Not the notes that walk checks for access only: a misplaced route
      // among them is refused here.
      declared ??= noteKeys(
         authoredNotes(modelDef).filter((n) => !n.accessOnly),
      );
      return declared.has(key);
   };
   const report = (
      note: AnnotationNote,
      where: string,
      stage: boolean,
   ): void => {
      const url = note.at?.url;
      if (
         url !== undefined &&
         url !== modelDef.modelID &&
         !url.startsWith("internal://")
      ) {
         return;
      }
      const gate = authorizeAnnotationRoute(note.text.trimStart());
      const read = publisherRouteOf(note.text.trimStart());
      const rewrites = stage ? STAGE_REWRITES : BEFORE_RUN_REWRITES;
      const route =
         gate ??
         (read !== undefined && Object.hasOwn(rewrites, read)
            ? read
            : undefined);
      if (route === undefined) return;
      const key = note.at ? notePositionKey(note.at) : note.text;
      if (seen.has(key)) return;
      seen.add(key);
      if (stage && note.at && placedByDeclarations(key)) return;
      findings.push({
         route,
         outcome: "malformed",
         code: invalidCode(route),
         message: gate
            ? `\`#(${route})\` is written ${where}, where a gate is never read`
            : `\`#(${route})\` is written ${where}, where it is never read`,
         rewrite: gate
            ? `write it on the \`source:\` statement it is for, or remove it`
            : rewrites[route],
         ...(note.at ? { at: note.at } : {}),
      });
   };
   const walkStages = (pipeline: readonly PipeSegment[] | undefined): void => {
      for (const segment of pipeline ?? []) {
         if (!("queryFields" in segment)) continue;
         for (const field of segment.queryFields) {
            const keyword = outputStatement(segment, field, undefined);
            for (const note of field.annotations?.blockNotes ?? []) {
               report(note, `in a query stage (before \`${keyword}\`)`, true);
            }
            for (const note of field.annotations?.notes ?? []) {
               report(note, "in a query stage", true);
            }
            if (field.type === "turtle") walkStages(field.pipeline);
         }
      }
   };
   for (const query of queries) {
      const q = query as {
         annotations?: AnnotationsDef;
         pipeline?: readonly PipeSegment[];
      };
      for (const note of ownLevelNotes(q.annotations)) {
         report(note, "before a `run:` statement", false);
      }
      walkStages(q.pipeline);
   }
   const refused = noteKeys(findings);
   findings.push(
      ...runAccessFindings(modelDef).filter(
         (f) => !f.at || !refused.has(notePositionKey(f.at)),
      ),
   );
   return findings;
}

/**
 * `findings`, of what a model declares, and those of its `run:` statements
 * ({@link gateBeforeRunFindings}). A note a `run:` is refused for has that
 * one finding, not a near miss beside it.
 */
export function withRunFindings(
   findings: readonly AnnotationFinding[],
   modelDef: ModelDef,
): readonly AnnotationFinding[] {
   const run = gateBeforeRunFindings(modelDef);
   if (run.length === 0) return findings;
   const refused = noteKeys(run.filter((f) => f.outcome === "malformed"));
   return [
      ...findings.filter(
         (f) =>
            (f.outcome === "malformed" &&
               f.code !== ANNOTATION_ACCESS_NEAR_MISS_CODE) ||
            !f.at ||
            !refused.has(notePositionKey(f.at)),
      ),
      ...run,
   ];
}

/**
 * The notes on `modelDef`'s `run:` statements an author may take for
 * protection ({@link accessNearMiss}, {@link ruleInTextFindings}). A note on what a
 * `run:` reuses is its declaration's to report. `unrefused` is for a
 * `run:` {@link gateBeforeRunFindings} does not read, an earlier notebook
 * cell's: a route it would refuse is reported here.
 */
export function runAccessFindings(
   modelDef: ModelDef,
   { unrefused = false }: { unrefused?: boolean } = {},
): AnnotationFinding[] {
   const queries = Array.isArray(modelDef.queryList) ? modelDef.queryList : [];
   if (queries.length === 0) return [];
   const notes = runNotes(modelDef, queries);
   const found = notes.flatMap((note) => {
      const beforeRun = note.placement === "query";
      const unreadIn = beforeRun
         ? "before a `run:` statement"
         : note.output
           ? `in a query stage${note.statement ? ` (before \`${note.statement.keyword}\`)` : ""}`
           : undefined;
      const access = accessNearMiss(
         {
            text: note.text,
            ...(note.at ? { at: note.at } : {}),
            ...(unreadIn
               ? { output: true as const }
               : { placement: note.placement }),
            ...(note.accessOnly && note.sourceShaped
               ? { sourceShaped: true as const }
               : {}),
            ...(note.accessOnly || unrefused
               ? { accessOnly: true as const }
               : {}),
         },
         unreadIn,
      );
      return access ? [access] : [];
   });
   const holding = notes.filter(
      (note) => ruleInTextFindings([note]).length > 0,
   );
   if (found.length === 0 && holding.length === 0) return [];
   const declared = noteKeys(authoredNotes(modelDef));
   const isRuns = ({ at }: { at?: DocumentLocation }) =>
      !at || !declared.has(notePositionKey(at));
   return [
      ...found.filter(isRuns),
      ...ruleInTextFindings(
         holding.filter(isRuns).map(({ text, at }) => ({ text, at })),
      ),
   ];
}

/** Where each of `notes` was written. */
function noteKeys(notes: readonly { at?: DocumentLocation }[]): Set<string> {
   return new Set(notes.flatMap((n) => (n.at ? [notePositionKey(n.at)] : [])));
}

/**
 * The notes `run:` statements carry: before each, in its stages, and on what
 * the query it writes extends. Read as if each were a named query, so
 * {@link authoredNotes} walks them; a note it copies from a declaration is
 * among them.
 */
function runNotes(
   modelDef: ModelDef,
   queries: ModelDef["queryList"],
): ScannedNote[] {
   const contents = Object.fromEntries(
      queries.map((query, i) => [
         `run ${i}`,
         { ...query, type: "query" as const, name: `run ${i}` },
      ]),
   );
   return authoredNotes({
      ...modelDef,
      contents,
      givens: undefined,
      sourceRegistry: {},
   } as ModelDef).filter((note) => !note.unread && note.placement !== "model");
}

/**
 * Each key written with `key=` after a `-key` deleted it on the same route
 * of the same object (annotation_reader.ts `deletedKeyResets`): a warning,
 * since the compiler keeps the deletion.
 */
function deletedKeyResetFindings(
   notes: readonly ScannedNote[],
): AnnotationFinding[] {
   const objects = new Map<
      string,
      { route: string; subject?: string; notes: ScannedNote[] }
   >();
   for (const note of notes) {
      const route = routeOfNote(note.text.trimStart());
      if (route === undefined) continue;
      const key = JSON.stringify([
         note.subject ?? "",
         note.placement ?? "",
         note.output === true,
         route,
      ]);
      const object = objects.get(key);
      if (object) object.notes.push(note);
      else objects.set(key, { route, subject: note.subject, notes: [note] });
   }
   return [...objects.values()].flatMap(({ route, subject, notes }) =>
      deletedKeyResets(notes, route).map((f) => ({
         ...f,
         ...(subject ? { subject } : {}),
      })),
   );
}

/**
 * The `#(dbmeta)` key check (dbmeta_note.ts) on each authored note on that
 * route. A note the connection wrote is Malloy's, not the author's, so a key
 * a newer Malloy adds never fails a package's load.
 */
function dbmetaKeyFindings(notes: readonly ScannedNote[]): AnnotationFinding[] {
   return notes
      .filter((note) => note.at?.url !== DBMETA_CONNECTION_NOTE_URL)
      .flatMap((note) =>
         dbmetaNoteFindings(note.text, note.at).map((f) => ({
            ...f,
            ...(note.subject ? { subject: note.subject } : {}),
         })),
      );
}

/**
 * Each old key form among `notes` (old_key_forms.ts), which fails the load
 * with its rewrite. An output field's notes are checked as a field's: a
 * renderer `# break` or a `# drill` is read there too.
 */
function oldKeyFormFindings(
   notes: readonly ScannedNote[],
): AnnotationFinding[] {
   return [
      ...oldKeyFormFindingsByNote(notes),
      ...typedQueryMetadataFindings(notes),
   ];
}

/**
 * Whether `note` is checked for old key forms: a `#@ persist` key on a view
 * or a named query fails the load as `persist-retired-key` instead, whose
 * rewrite already moves every key to `#(materialize)`
 * (plan/persisted_view.ts, persisted_query.ts): one finding per note,
 * never an old-key form beside it.
 */
function checksOldForms(note: ScannedNote, route: string): boolean {
   return !(
      route === "@" &&
      (note.placement === "view" || note.placement === "query") &&
      sigilLineOpens(note.text.trimStart(), "@", "persist")
   );
}

/** Each note's old key forms but a typed `query_metadata` value's. */
function oldKeyFormFindingsByNote(
   notes: readonly ScannedNote[],
): AnnotationFinding[] {
   return notes.flatMap((note) => {
      const route = routeOfNote(note.text.trimStart());
      if (route === undefined) return [];
      if (!checksOldForms(note, route)) return [];
      const placement =
         note.placement === "model" || note.placement === "given"
            ? note.placement
            : "field";
      const payload = payloadOfNote(note.text);
      return (
         oldKeyForms({
            route,
            payload,
            placement,
         })
            // Judged on the value in effect, below.
            .filter((form) => form.code !== QUERY_METADATA_INVALID_CODE)
            .map((form) => ({
               route,
               outcome: "malformed" as const,
               code: form.code ?? ANNOTATION_OLD_KEY_FORM_CODE,
               message: form.message ?? oldKeyFormMessage(form),
               rewrite: form.rewrite,
               ...(note.subject ? { subject: note.subject } : {}),
               ...(note.at ? { at: atLine(note.at, form.line) } : {}),
            }))
      );
   });
}

/** Where a note scanned without a location is read: nowhere. */
const NO_LOCATION: DocumentLocation = {
   url: "",
   range: { start: { line: 0, character: 0 }, end: { line: 0, character: 0 } },
};

/** The routes whose notes write a `query_metadata` group a reader reads. */
const QUERY_METADATA_ROUTES: ReadonlySet<string> = new Set([
   "@",
   "materialize",
   "extract",
]);

/**
 * Each `query_metadata` property that is not a plain name with a string
 * value, judged on the value in effect: each object's notes on one route
 * merged in order by MOTLY (last write wins, `-` deletes, the dotted,
 * spaced and block forms alike), as its reader reads them. Placed at the
 * note that last writes the property, with the value to write; unplaced
 * when no note's own parse can say which writes it.
 */
function typedQueryMetadataFindings(
   notes: readonly ScannedNote[],
): AnnotationFinding[] {
   const objects = new Map<
      string,
      { route: string; subject?: string; notes: ScannedNote[] }
   >();
   for (const note of notes) {
      const route = routeOfNote(note.text.trimStart());
      if (route === undefined || !checksOldForms(note, route)) continue;
      const reads =
         QUERY_METADATA_ROUTES.has(route) ||
         (route === "" && note.placement === "model");
      if (!reads) continue;
      const key = JSON.stringify([
         note.subject ?? "",
         note.placement ?? "",
         note.output === true,
         route,
      ]);
      const object = objects.get(key);
      if (object) object.notes.push(note);
      else objects.set(key, { route, subject: note.subject, notes: [note] });
   }
   const out: AnnotationFinding[] = [];
   for (const { route, subject, notes: own } of objects.values()) {
      const payloads = own.map((n) =>
         payloadOfNote(n.text).replace(/\|##?\s*$/, ""),
      );
      if (!payloads.some((p) => p.includes("query_metadata"))) continue;
      // Merged as the route's reader merges them (`parseRouteTag`), which
      // reads each note's location: a note scanned without one is read at
      // none.
      let tag;
      try {
         tag = parseRouteTag(
            new Annotations({
               notes: own.map((n) => ({
                  text: n.text,
                  at: n.at ?? NO_LOCATION,
               })),
            } as unknown as ConstructorParameters<typeof Annotations>[0]),
            route,
         ).tag;
      } catch {
         continue;
      }
      for (const property of invalidQueryMetadataProperties(
         routeGroup(tag, "query_metadata"),
      )) {
         const written = lastQueryMetadataWrite(payloads, property);
         const at =
            written?.form && own[written.index].at
               ? atLine(own[written.index].at!, written.form.line)
               : undefined;
         out.push({
            route,
            outcome: "malformed",
            code: QUERY_METADATA_INVALID_CODE,
            message:
               written?.form?.message ?? queryMetadataValueProblem(property),
            rewrite:
               written?.form?.rewrite ??
               "write it as a plain name with one string value",
            ...(subject ? { subject } : {}),
            ...(at ? { at } : {}),
         });
      }
   }
   return out;
}

/** `at` moved down `lines` lines, to the line an old form is on within its note. */
function atLine(at: DocumentLocation, lines: number): DocumentLocation {
   if (lines === 0) return at;
   const line = at.range.start.line + lines;
   return {
      ...at,
      range: {
         start: { line, character: 0 },
         end: { line, character: 0 },
      },
   };
}

/**
 * The index rule's findings on `notes` alone: the check of each note that
 * reaches for the index, and the placement of each on its route. For text
 * appended to a saved model (`compile_model` at "append"), whose own notes
 * the model reports.
 */
export function indexRuleFindings(
   scanned: Iterable<ScannedNote>,
): AnnotationFinding[] {
   const declared = [...scanned].filter((note) => !note.output && !note.unread);
   const onRoute = declared.filter((note) => {
      const route = publisherRouteOf(note.text.trimStart());
      return route === "index" || route === "index_values";
   });
   return [
      ...declared
         .filter((note) => isIndexFamilyNote(note.text))
         .flatMap((note) =>
            indexNoteFindings(note.text, note.at).map((f) => ({
               ...f,
               ...(note.subject ? { subject: note.subject } : {}),
            })),
         ),
      ...misplacedRouteFindings(onRoute),
   ];
}

/**
 * How many fields one model's walk reads at most, far past any real model's:
 * a guard against a pathological one, which fails its load rather than
 * leave notes unread.
 */
const MAX_WALKED_FIELDS = 2_000_000;

/** Where a field of a source sits: a view, a join, a measure or a dimension. */
function fieldPlacement(field: FieldDef): Placement {
   if (field.type === "turtle") return "view";
   // A record or array column is a join in the IR, and a dimension to its author.
   if ("join" in field && field.type !== "record" && field.type !== "array") {
      return "join";
   }
   return "expressionType" in field &&
      expressionIsAggregate(field.expressionType)
      ? "measure"
      : "dimension";
}

/**
 * The keyword of the statement `note` was written before, on a source's
 * field: the statement that declares the field, or an `include`'s access
 * list (`public: a, b`), which names a field declared before it, or
 * elsewhere.
 */
function fieldStatement(field: FieldDef, note: AnnotationNote): string {
   const declared = field.location;
   const written = note.at;
   if (
      written &&
      (!declared ||
         written.url !== declared.url ||
         written.range.start.line > declared.range.start.line)
   ) {
      return `${field.accessModifier ?? "public"}:`;
   }
   const placement = fieldPlacement(field);
   if (placement === "join" && "join" in field) return `join_${field.join}:`;
   if (placement === "dimension" && field.as !== undefined) return "rename:";
   return `${placement}:`;
}

/** Whether `struct` is a source written as a query. */
function isQuerySource(
   struct: unknown,
): struct is Extract<StructDef, { type: "query_source" }> {
   return (struct as { type?: unknown } | undefined)?.type === "query_source";
}

/** The keyword of the statement a query's output field is declared in. */
function outputStatement(
   segment: PipeSegment,
   field: QueryFieldDef,
   input: readonly FieldDef[] | undefined,
): string {
   if (segment.type === "project") return "select:";
   if (field.type === "turtle") return "nest:";
   const def =
      field.type === "fieldref"
         ? fieldAt(input, field.path)
         : (field as FieldDef);
   if (def && "expressionType" in def) {
      if (expressionIsAnalytic(def.expressionType)) return "calculate:";
      if (expressionIsAggregate(def.expressionType)) return "aggregate:";
   }
   return "group_by:";
}

/** The field `path` names among `fields`, through joins, or `undefined`. */
function fieldAt(
   fields: readonly FieldDef[] | undefined,
   path: readonly string[],
): FieldDef | undefined {
   let found: FieldDef | undefined;
   let scope = fields;
   for (const name of path) {
      found = scope?.find((f) => (f.as ?? f.name) === name);
      scope = found && "fields" in found ? found.fields : undefined;
   }
   return found;
}

/**
 * For a source defined by a query (`raw -> { group_by: a }`), the statement
 * each of its fields is declared in: its query's last stage's outputs.
 */
function queryStatements(
   struct: StructDef,
): ReadonlyMap<string, string> | undefined {
   if (struct.type !== "query_source") return undefined;
   const last = struct.query.pipeline.at(-1);
   if (!last || !("queryFields" in last)) return undefined;
   const input = struct.query.structRef;
   const fields =
      input && typeof input === "object" && isSourceDef(input as StructDef)
         ? (input as StructDef).fields
         : undefined;
   // A stage after the first runs on the one before it, whose fields this
   // does not read: its outputs that name a field are `group_by:`.
   const inputOf = struct.query.pipeline.length === 1 ? fields : undefined;
   return new Map(
      last.queryFields.map((field) => [
         field.type === "fieldref"
            ? (field.path.at(-1) ?? "")
            : (field.as ?? field.name),
         outputStatement(last, field, inputOf),
      ]),
   );
}

/**
 * The names of `fields` that carry each statement-level note, by where it
 * was written: the fields the statement after it declares.
 */
function statementFields(
   fields: readonly {
      annotations?: AnnotationsDef;
      name?: string;
      as?: string;
      path?: readonly string[];
   }[],
): Map<string, string[]> {
   const declared = new Map<string, string[]>();
   for (const field of fields) {
      const name = field.as ?? field.name ?? field.path?.join(".") ?? "";
      for (const note of field.annotations?.blockNotes ?? []) {
         if (!note.at) continue;
         const key = notePositionKey(note.at);
         declared.set(key, [...(declared.get(key) ?? []), name]);
      }
   }
   return declared;
}

/**
 * An object's notes as the lists Malloy keeps, in the order it reads them:
 * inherited, then written before its statement, then on it.
 */
function noteLists(annote: AnnotationsDef | undefined): AnnotationNote[][] {
   if (annote === undefined) return [];
   return [
      ...noteLists(annote.inherits),
      ...(annote.blockNotes ? [annote.blockNotes] : []),
      ...(annote.notes ? [annote.notes] : []),
   ];
}

/** Each given of a model with its notes, for {@link annotationNearMisses}. */
export function givenNotes(modelDef: ModelDef): GivenNotes[] {
   return Object.values(modelDef.givens ?? {}).map((given) => ({
      name: given.name,
      lists: noteLists(given.annotations),
   }));
}

/**
 * Every annotation a model file wrote itself, once each, with the place it
 * was written: its `##` notes, and the notes on each source, field, view,
 * join, named query and given it declares, and on the fields a join's
 * `extend {}` or an inline query source (`t extend { … } -> …`) declares. A
 * note from an imported file is that file's to report (every `.malloy` file
 * in a package is a model), so it is left out; a notebook's cells compile as
 * `internal://` documents and are kept.
 *
 * Malloy copies a note by reference onto what derives from its object (an
 * unannotated join of a source, an extension, a query's output), so the walk
 * reads every declaration before what can copy it, and a note is placed
 * where it is first found: the model, givens, named queries and sources,
 * then their own fields, then the fields inside joins and inline query
 * sources, which are `nested`.
 */
export function authoredNotes(
   modelDef: ModelDef,
   fieldBudget = MAX_WALKED_FIELDS,
): ScannedNote[] {
   const own = (note: AnnotationNote): boolean => {
      const url = note.at?.url;
      return (
         url === undefined ||
         url === modelDef.modelID ||
         url.startsWith("internal://")
      );
   };
   const seen = new Set<string>();
   const out: ScannedNote[] = [];
   const add = (
      notes: readonly AnnotationNote[],
      where: {
         placement?: Placement;
         subject?: string;
         nested?: true;
         output?: true;
         sourceShaped?: true;
         accessOnly?: true;
         onType?: "type" | "field";
         statement?: NoteStatement;
      },
   ) => {
      for (const note of notes) {
         if (!own(note)) continue;
         const key = note.at
            ? notePositionKey(note.at)
            : `${where.subject ?? ""}#${note.text}`;
         if (seen.has(key)) continue;
         seen.add(key);
         out.push({
            text: note.text,
            ...(note.at ? { at: note.at } : {}),
            ...where,
         });
      }
   };
   // A field's notes: those written before its statement (`blockNotes`),
   // which carry the statement, then its own.
   const addField = (
      annotations: AnnotationsDef | undefined,
      where: Parameters<typeof add>[1],
      keyword: (note: AnnotationNote) => string,
      declared: ReadonlyMap<string, readonly string[]>,
   ) => {
      for (const note of annotations?.blockNotes ?? []) {
         const statement: NoteStatement = {
            keyword: keyword(note),
            fields: (note.at && declared.get(notePositionKey(note.at))) || [
               where.subject ?? "",
            ],
         };
         add([note], { ...where, statement });
      }
      add(annotations?.notes ?? [], where);
   };
   // What is read last, and only for a note an author may take for
   // protection (`accessOnly`): the fields a stage's own `extend: { … }`
   // declares, and what a query source below a source declares inside itself.
   // Last, so a note is judged as a declaration's wherever it is one.
   const accessOnly: {
      owner: string;
      fields?: readonly FieldDef[];
      pipeline?: readonly PipeSegment[];
      sourceShaped?: true;
   }[] = [];
   const addInsideQuerySource = (struct: unknown, owner: string) => {
      if (!isQuerySource(struct)) return;
      const base = baseOf(struct.query.structRef);
      accessOnly.push({
         owner,
         pipeline: struct.query.pipeline,
         sourceShaped: true,
      });
      if (base) {
         accessOnly.push({ owner, fields: base.fields });
         addInsideQuerySource(base, owner);
      }
   };
   // A query's or view's output fields, nested views included. `input` is
   // the source the pipeline runs on, when known, to tell `aggregate:` from
   // `group_by:` for a field it names.
   const addOutputs = (
      pipeline: readonly PipeSegment[],
      subject: string,
      input: readonly FieldDef[] | undefined,
      sourceShaped: boolean,
      only?: { accessOnly: true },
   ) => {
      for (const segment of pipeline) {
         if (!("queryFields" in segment)) continue;
         if (segment.extendSource) {
            accessOnly.push({ owner: subject, fields: segment.extendSource });
         }
         const declared = statementFields(segment.queryFields);
         for (const field of segment.queryFields) {
            const name =
               field.type === "fieldref"
                  ? field.path.join(".")
                  : (field.as ?? field.name);
            addField(
               field.annotations,
               {
                  subject: `${subject}.${name}`,
                  output: true,
                  ...(sourceShaped ? { sourceShaped: true as const } : {}),
                  ...only,
               },
               () => outputStatement(segment, field, input),
               declared,
            );
            if (field.type === "turtle") {
               addOutputs(
                  field.pipeline,
                  `${subject}.${name}`,
                  input,
                  sourceShaped,
                  only,
               );
            }
         }
      }
   };
   add(ownModelNoteObjects(modelDef), { placement: "model" });
   for (const given of Object.values(modelDef.givens ?? {})) {
      add(ownLevelNotes(given.annotations), {
         placement: "given",
         subject: given.name,
      });
   }
   const structs: { name: string; struct: StructDef }[] = [];
   // The source an inline `t extend { … } -> …` query runs on, whose fields
   // a query source or a named query declares in that extension.
   const queryBases: { name: string; struct: StructDef }[] = [];
   // The pipelines whose outputs are read last, after every declaration,
   // with the fields of the source each runs on, when known.
   const outputs: {
      name: string;
      pipeline: readonly PipeSegment[];
      input?: readonly FieldDef[];
      sourceShaped?: true;
   }[] = [];
   const baseOf = (structRef: unknown): StructDef | undefined =>
      structRef &&
      typeof structRef === "object" &&
      isSourceDef(structRef as StructDef)
         ? (structRef as StructDef)
         : undefined;
   for (const [name, obj] of Object.entries(modelDef.contents)) {
      if (isSourceDef(obj)) {
         structs.push({ name, struct: obj as StructDef });
      } else if (obj.type === "query") {
         add(ownLevelNotes(obj.annotations), {
            placement: "query",
            subject: name,
         });
         const base = baseOf(obj.structRef);
         if (base) queryBases.push({ name, struct: base });
         outputs.push({
            name,
            pipeline: obj.pipeline,
            input: base?.fields,
            sourceShaped: true,
         });
      }
   }
   for (const value of Object.values(modelDef.sourceRegistry ?? {})) {
      const entry = value.entry;
      if (entry.type === "source_registry_reference") continue;
      if (!isSourceDef(entry)) continue;
      const struct = entry as StructDef;
      structs.push({ name: struct.as ?? struct.name, struct });
   }
   for (const { name, struct } of structs) {
      add(ownLevelNotes(struct.annotations), {
         placement: "source",
         subject: name,
      });
      if (struct.type === "query_source") {
         const base = baseOf(struct.query.structRef);
         if (base) queryBases.push({ name, struct: base });
         outputs.push({
            name,
            pipeline: struct.query.pipeline,
            input: base?.fields,
            sourceShaped: true,
         });
      }
   }
   // Breadth first: every source's own fields before any join's, so a join's
   // copy of a field is never where that field's note is placed. Every join
   // is read, at any depth; a struct's fields are read once, which also
   // ends a cycle. A walk past its budget stops reading fields and says so
   // with an error finding (`unread`), so no note goes unchecked unseen; a
   // list it skips for carrying none of this file's notes takes none of it.
   let level: {
      owner: string;
      fields: readonly FieldDef[];
      /** The statement each field is declared in, by name, when not its own. */
      statements?: ReadonlyMap<string, string>;
   }[] = structs.map(({ name, struct }) => ({
      owner: name,
      fields: struct.fields,
      statements: queryStatements(struct),
   }));
   // A struct's fields, keyed by what declares them and the notes each
   // carries, so a join to a named source is read once even when its copy
   // is not the same object (a model that crossed a JSON boundary), and two
   // sets that differ only in a note (`include { #(secure) public: a }`)
   // are both read.
   const walked = new Set<string>();
   const walkedLists = new Set<readonly FieldDef[]>();
   // Whether anything the walk reads below a field list (its fields' notes,
   // its joins' fields, its views' outputs) carries a note this file wrote.
   // Most such lists come from imported files; but a note written here can
   // sit inside one (`extend`, `include`), so the test is the notes, not
   // where the list was declared.
   const ownIn = (annotations: AnnotationsDef | undefined) =>
      (annotations?.blockNotes?.some(own) ?? false) ||
      (annotations?.notes?.some(own) ?? false);
   const outputsCarryOwn = (pipeline: readonly PipeSegment[]): boolean =>
      pipeline.some(
         (segment) =>
            "queryFields" in segment &&
            (segment.queryFields.some(
               (field) =>
                  ownIn(field.annotations) ||
                  (field.type === "turtle" && outputsCarryOwn(field.pipeline)),
            ) ||
               carriesOwn(segment.extendSource ?? [])),
      );
   // The same for what a query source declares inside itself.
   const insideCarriesOwn = (struct: unknown): boolean => {
      if (!isQuerySource(struct)) return false;
      const base = baseOf(struct.query.structRef);
      return (
         outputsCarryOwn(struct.query.pipeline) ||
         (base !== undefined &&
            (carriesOwn(base.fields) || insideCarriesOwn(base)))
      );
   };
   const carries = new Map<readonly FieldDef[], boolean>();
   const carriesOwn = (fields: readonly FieldDef[]): boolean => {
      let found = carries.get(fields);
      if (found === undefined) {
         carries.set(fields, false); // a cycle back to this list adds nothing
         found = fields.some(
            (field) =>
               ownIn(field.annotations) ||
               (field.type === "turtle" && outputsCarryOwn(field.pipeline)) ||
               ("join" in field &&
                  "fields" in field &&
                  (carriesOwn(field.fields) || insideCarriesOwn(field))),
         );
         carries.set(fields, found);
      }
      return found;
   };
   const position = (at: DocumentLocation | undefined) =>
      at ? `${at.url}#${at.range.start.line}:${at.range.start.character}` : "";
   const keyOf = (fields: readonly FieldDef[]) =>
      fields
         .map((f) =>
            [
               f.as ?? f.name,
               position(f.location),
               ...ownLevelNotes(f.annotations).map(
                  (n) => `${position(n.at)}${n.text}`,
               ),
            ].join("\u0001"),
         )
         .join("\u0000");
   let budget = fieldBudget;
   walk: for (let depth = 0; level.length > 0; depth++) {
      const next: typeof level = [];
      for (const { owner, fields, statements } of level) {
         // The same list again is skipped before its key is built.
         if (walkedLists.has(fields)) continue;
         walkedLists.add(fields);
         // A list with none of this file's notes below it adds nothing.
         if (!carriesOwn(fields)) continue;
         const key = keyOf(fields);
         if (walked.has(key)) continue;
         walked.add(key);
         if (budget < fields.length) {
            out.push({ text: "", subject: owner, unread: true });
            break walk;
         }
         budget -= fields.length;
         const declared = statementFields(fields);
         for (const field of fields) {
            const subject = `${owner}.${field.as ?? field.name}`;
            addField(
               field.annotations,
               {
                  placement: fieldPlacement(field),
                  subject,
                  ...(depth > 0 ? { nested: true as const } : {}),
               },
               (note) =>
                  statements?.get(field.as ?? field.name) ??
                  fieldStatement(field, note),
               declared,
            );
            if (field.type === "turtle") {
               outputs.push({
                  name: subject,
                  pipeline: field.pipeline,
                  input: fields,
               });
            }
            if ("join" in field && "fields" in field) {
               next.push({
                  owner: subject,
                  fields: field.fields,
                  statements: queryStatements(field as StructDef),
               });
               addInsideQuerySource(field, subject);
            }
         }
      }
      // The sources inline queries run on are read with the joins of every
      // source, whether or not any source has a join.
      if (depth === 0) {
         next.push(
            ...queryBases.map(({ name, struct }) => ({
               owner: name,
               fields: struct.fields,
               statements: queryStatements(struct),
            })),
         );
      }
      level = next;
   }
   for (const { name, pipeline, input, sourceShaped } of outputs) {
      if (outputsCarryOwn(pipeline)) {
         addOutputs(pipeline, name, input, sourceShaped === true);
      }
   }
   for (const { name, struct } of queryBases) {
      // The walk above starts at a source, so a file with none reads these
      // here.
      if (structs.length === 0) {
         accessOnly.push({ owner: name, fields: struct.fields });
      }
      addInsideQuerySource(struct, name);
   }
   const only = { accessOnly: true } as const;
   // Grows as it is read.
   for (const { owner, fields, pipeline, sourceShaped } of accessOnly) {
      if (pipeline && outputsCarryOwn(pipeline)) {
         addOutputs(pipeline, owner, undefined, sourceShaped === true, only);
      }
      if (!fields || walkedLists.has(fields) || !carriesOwn(fields)) continue;
      walkedLists.add(fields);
      for (const field of fields) {
         const subject = `${owner}.${field.as ?? field.name}`;
         add(ownLevelNotes(field.annotations), {
            subject,
            placement: fieldPlacement(field),
            ...only,
         });
         if (field.type === "turtle") {
            accessOnly.push({ owner: subject, pipeline: field.pipeline });
         }
         if ("join" in field && "fields" in field) {
            accessOnly.push({ owner: subject, fields: field.fields });
            addInsideQuerySource(field, subject);
         }
      }
   }
   // Last too: a field's note is judged on a source this file writes over
   // the type, when there is one.
   for (const [name, obj] of Object.entries(modelDef.contents)) {
      if (obj.type !== "userType") continue;
      add(ownLevelNotes(obj.annotations), {
         subject: name,
         onType: "type",
         ...only,
      });
      for (const field of obj.fields) {
         add(ownLevelNotes(field.annotations), {
            subject: `${name}.${field.name}`,
            onType: "field",
            ...only,
         });
      }
   }
   return out;
}
