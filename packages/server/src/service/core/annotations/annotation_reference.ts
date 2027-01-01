// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The annotation reference, generated from the route registry
 * (`PUBLISHER_ROUTES`): each route, where it attaches, its keys, what its
 * payload holds, and the codes the registry's checks write. It is the part
 * of docs/annotation-reference.md between its markers;
 * `annotation_reference.spec.ts` fails while that part is stale, and
 * `bun run generate-annotation-reference` rewrites it.
 */

import {
   everyLoadRefused,
   EVERY_PLACEMENT,
   type KeySpec,
   type KeyValue,
   NEAR_MISS_ENFORCED_IN,
   ownedTagUnknownKeyCode,
   PUBLISHER_ROUTES,
   ROLLUP_MULTI_DECLARATION_CODE,
   routeCodeWord,
   routeSpelling,
   type RouteSpec,
} from "./annotation_reader";
import {
   badValueCode,
   CLASSIFICATION_MULTI_DECLARATION_CODE,
   CLASSIFICATION_UNPARSEABLE_CODE,
   MATERIALIZE_MULTI_DECLARATION_CODE,
   oneRoutePerLineCodes,
   SECURE_BAD_VALUE_CODE,
} from "./note_shape_findings";
import { DBMETA_BAD_VALUE_CODE } from "./dbmeta_note";
import {
   checksStatementNotes,
   GIVEN_CONTROL_BAD_VALUE_CODE,
   deprecatedRouteCode,
   invalidCode,
   listed,
   OWN_PARSE_CHECKS,
   OWN_PLACEMENT_CHECKS,
   parseCodes,
   placementCodes,
   unparseableCode,
} from "./annotation_placement";

export const ANNOTATION_REFERENCE_START =
   "<!-- annotation-reference:start (generated from PUBLISHER_ROUTES in packages/server/src/service/core/annotations/annotation_reader.ts; run `bun run generate-annotation-reference`) -->";
export const ANNOTATION_REFERENCE_END = "<!-- annotation-reference:end -->";

/** The order routes are listed in: app routes by name, then Malloy's sigil routes. */
function orderedRoutes(): [string, RouteSpec][] {
   const sigil = (route: string) => /^[^A-Za-z]*$/.test(route);
   return Object.entries(PUBLISHER_ROUTES).sort(([a], [b]) =>
      sigil(a) !== sigil(b) ? (sigil(a) ? 1 : -1) : a < b ? -1 : a > b ? 1 : 0,
   );
}

/** How a route is named in the reference: `#@`, `#` for MOTLY tags. */
function heading(route: string): string {
   return route === "" ? "`#` (a MOTLY tag)" : code(routeSpelling(route));
}

/** A Markdown code span. */
function code(text: string): string {
   // malloy-text: a Markdown code span in the reference page, not Malloy.
   return `\`${text}\``;
}

/** Where the route attaches, and what a note anywhere else gets. */
function attachesLine(route: string, spec: RouteSpec): string {
   if (spec.reserved) return "Nothing yet: the route is reserved, not read.";
   if (EVERY_PLACEMENT.every((p) => spec.attachesTo.includes(p))) {
      return "Anywhere.";
   }
   const directives = Object.entries(spec.directives ?? {}).map(
      ([directive, placements]) =>
         `${code(`${routeSpelling(route)} ${directive}`)} attaches to ${listed(placements)}`,
   );
   const where =
      directives.length > 0
         ? `${capitalize(directives.join("; "))}.`
         : `${capitalize(listed(spec.attachesTo))}.`;
   const own = OWN_PLACEMENT_CHECKS[route];
   const generic = placementCodes().includes(invalidCode(route));
   const ownWhere = own
      ? `${capitalize(listed(own.covers))}${own.topLevel ? ", among a source's own fields" : ""}`
      : "";
   const detached = spec.detachedFrom ?? [];
   const elsewhere = [
      ...(detached.length > 0
         ? [
              `On ${listed(detached)}: ${code(`${routeCodeWord(route)}-misplaced`)}, ${spec.detachedEnforcement === "warn" ? "which warns until 0.33.0 refuses a new publish with it (a version already published keeps loading)" : outcome(spec)}`,
           ]
         : []),
      ...(own
         ? [
              `${ownWhere}: ${own.reports}${spec.enforcement === "warn" ? ", which warns" : ""}`,
           ]
         : []),
      ...(generic
         ? [
              `Anywhere else: ${code(invalidCode(route))}, ${outcome(spec)}` +
                 (spec.governs === "none"
                    ? ""
                    : spec.governs === "access"
                      ? `; inside a query, on its output or on a \`type:\`, where annotations of its kind do not go, ${code("annotation-access-near-miss")}, which fails the load too`
                      : `; inside a query, on its output or on a \`type:\`, where annotations of its kind do not go, if the load is not refused, the \`annotation-near-miss\` warning above, and ${everyLoadRefused(NEAR_MISS_ENFORCED_IN)}`),
           ]
         : []),
   ];
   return elsewhere.length > 0 ? `${where} ${elsewhere.join(". ")}.` : where;
}

/** What a registry finding on the route does: fail the load, or warn while the route's `enforcement` is `warn`. */
function outcome(spec: RouteSpec): string {
   return spec.enforcement === "warn"
      ? "which warns (the route's enforcement is `warn`)"
      : "which fails the load";
}

function capitalize(text: string): string {
   return text.charAt(0).toUpperCase() + text.slice(1);
}

/** The keys line: closed, open, or none. */
function keysLine(route: string, spec: RouteSpec): string {
   if (spec.payload !== "tag") return "None: the payload is not a tag.";
   if (spec.reserved) return "None yet.";
   if (!spec.keys) return "Open: any key is read as written.";
   const keys = [...spec.keys].sort().map(code).join(", ");
   return `${keys}. Closed: any other key is ${code(`${routeCodeWord(route)}-unknown-key`)}, ${outcome(spec)}.`;
}

/** A key's value, in words. */
function valueWords(value: KeyValue): string {
   if (typeof value !== "string") {
      const words = value.map((v) => code(`"${v}"`));
      return words.length === 1
         ? words[0]
         : `${words.slice(0, -1).join(", ")} or ${words[words.length - 1]}`;
   }
   switch (value) {
      case "string":
         return "a quoted string";
      case "table":
         return "a quoted table name";
      case "column":
         return "a column name";
      case "columns":
         return "a column name, or a list of them";
      case "fields":
         return "a list of field names";
      case "duration":
         return `a duration: a whole number and ${code("s")}, ${code("m")}, ${code("h")}, ${code("d")} or ${code("w")} (${code('"2d"')})`;
      case "duration-or-number":
         return "a duration, or an unquoted number";
      case "flag":
         return "a bare flag, with no value";
      case "properties":
         return `a property the author names (${code('query_metadata.team="growth"')}), each a quoted string`;
   }
}

/**
 * A code the page names, spelled from its parts: the page documents a code
 * its reader writes (`materialize_result.ts`), and writes none itself.
 */
function documentedCode(...parts: string[]): string {
   return parts.join("-");
}

/** One typed key's line. */
function keyTypeLine(route: string, path: string, key: KeySpec): string {
   const word = routeCodeWord(route);
   const parts = [
      key.value === undefined
         ? `refused: ${code(key.refusedAs ?? "")}, ${outcome(PUBLISHER_ROUTES[route])}`
         : `${valueWords(key.value)}${key.unchecked ? " (not checked)" : ""}`,
   ];
   if (key.required) parts.push("required");
   if (key.needs) {
      parts.push(
         `refused without ${Object.entries(key.needs)
            .map(([k, v]) => code(`${k}=${v}`))
            .join(", ")}`,
      );
   }
   if (key.note) parts.push(key.note);
   if (key.value !== undefined && key.refusedAs) {
      parts.push(
         `it passes the key check, then any note writing it fails the load as ${code(key.refusedAs)}`,
      );
   }
   if (key.onResult) {
      parts.push(
         `on a view or a named query: ${
            key.onResult === "invalid"
               ? (["view", "query"] as const)
                    .map((on) => code(documentedCode(word, on, "invalid")))
                    .join(" or ")
               : code(`${word}-retired-key`)
         }`,
      );
   }
   const written =
      key.value === "properties"
         ? `${path}.<property>=`
         : key.value === "flag"
           ? path
           : `${path}=`;
   return `  - ${code(written)}: ${parts.join("; ")}.`;
}

/** The typed keys, one line each, or none. */
function keyTypeLines(route: string, spec: RouteSpec): string[] {
   if (!spec.keyTypes) return [];
   return Object.entries(spec.keyTypes).map(([path, key]) =>
      keyTypeLine(route, path, key),
   );
}

/** The retired keys, each with its rewrite, or undefined. */
function retiredLines(route: string, spec: RouteSpec): string[] {
   const retired = Object.entries(spec.retiredKeys ?? {});
   if (retired.length === 0) return [];
   return [
      `- **Retired keys** (${code(`${routeCodeWord(route)}-retired-key`)}, ${outcome(spec)}):`,
      ...retired.map(([key, rewrite]) => `  - ${code(`${key}=`)}: ${rewrite}.`),
   ];
}

/** What a payload that does not parse gets, or undefined. */
function parseLine(route: string, spec: RouteSpec): string | undefined {
   if (spec.payload !== "tag" || spec.reserved) return undefined;
   if (route === "" || route === "!") return "Malloy's own compile warning.";
   const own = OWN_PARSE_CHECKS[route];
   if (own) return `${own.reports}, ${outcome(spec)}.`;
   const generic = unparseableCode(route);
   return parseCodes().includes(generic)
      ? `${code(generic)}, ${outcome(spec)}.`
      : undefined;
}

/** The tags Publisher owns on the `#` route, each with where it attaches and its keys. */
function ownedTagLines(spec: RouteSpec): string[] {
   const owned = Object.entries(spec.ownedTags ?? {}).sort(([a], [b]) =>
      a < b ? -1 : a > b ? 1 : 0,
   );
   if (owned.length === 0) return [];
   const lines = [
      `- **Tags Publisher owns** (on a given, every key: any other is ${code("given-control-unknown-key")}):`,
   ];
   for (const [name, tag] of owned) {
      const outcomeWords =
         tag.enforcement === "warn" ? "which warns" : "which fails the load";
      const keys = !tag.keys
         ? tag.attachesTo.includes("given")
            ? "it takes a value"
            : "its keys are the author's own names"
         : tag.ownKeyCheck
           ? `keys ${[...tag.keys].sort().map(code).join(", ")}; any other is ${tag.ownKeyCheck}`
           : `keys ${[...tag.keys].sort().map(code).join(", ")}; any other is ${code(ownedTagUnknownKeyCode(name))}, ${outcomeWords}`;
      lines.push(
         `  - ${code(name)}, on ${listed(tag.attachesTo)}: ${tag.grammar} ${capitalize(keys)}.`,
      );
   }
   return lines;
}

/**
 * The note shapes a route's readers refuse beyond placement, keys and
 * parse (annotation decision D1), each with its code.
 */
function noteShapeLines(route: string): string[] {
   const lines: string[] = [];
   const fails = "which fails the load";
   switch (route) {
      case "classification":
         lines.push(
            `- **Cannot be read:** a payload that is not a quoted class or a quoted list is ${code(CLASSIFICATION_UNPARSEABLE_CODE)}, and a second note on one field ${code(CLASSIFICATION_MULTI_DECLARATION_CODE)}, ${fails}. A field with no class only warns (${code("classification-coverage")}).`,
         );
         break;
      case "secure":
         lines.push(
            `- **A payload** (\`#(secure) false\`): ${code(SECURE_BAD_VALUE_CODE)}, ${fails}: the route takes none.`,
         );
         break;
      case "dbmeta":
         lines.push(
            `- **No description:** a note with no \`description=\`, one that is not quoted text, or one that reads the environment is ${code(DBMETA_BAD_VALUE_CODE)}, ${fails}.`,
         );
         break;
      case "column":
         lines.push(
            `- **Reads the environment** (\`compare=@env.X\`): ${code("column-invalid")}, ${fails}.`,
         );
         break;
      case "materialize":
         lines.push(
            `- **One declaration:** a second \`#(materialize)\` note on one source, view or named query, or a key written twice in one note, is ${code(MATERIALIZE_MULTI_DECLARATION_CODE)}, ${fails}. A \`name=\` that is not quoted text, is empty, or has more than three dot-separated segments is ${code("materialize-invalid")}.`,
         );
         break;
      case "rollup":
         lines.push(
            `- **Each grain once:** a second line at a grain the measure already declares, with the same \`name=\`, is ${code(ROLLUP_MULTI_DECLARATION_CODE)}, and a dimension listed twice in one \`grain=\` is ${code("rollup-invalid")}, ${fails}.`,
         );
         break;
      case "@":
         lines.push(
            `- **Every note:** the closed key set holds on every \`#@\` note, \`#@ -persist\` included; a materialization route written after \`#@\` (\`#@ materialize\`, \`#@ rollup\`, \`#@ extract\`) is ${code("materialization-near-miss")}, ${fails}.`,
         );
         break;
      case "":
         lines.push(
            `- **Owned tags where they do not attach:** ${["drill", "artifact", "givens"].map((t) => code(`${t}-misplaced`)).join(", ")}, and ${code("given-control-misplaced")} for a given's control tags, ${fails}. A tag Malloy's renderer also reads (\`label\`, \`description\`, \`dashboard\`) is never checked.`,
            `- **A given's control values:** a \`control=\` other than \`"select"\` or \`"multiselect"\`, or a \`range_min=\` or \`range_max=\` that is not a number, is ${code(GIVEN_CONTROL_BAD_VALUE_CODE)}, ${fails}.`,
         );
         break;
   }
   if (route === "doc") {
      lines.push(
         `- **Before \`run:\`:** ${code(invalidCode(route))}, ${fails}: nothing reads it there. On a query's output field it describes the field.`,
      );
   } else if (route in STAGE_ROUTE_WORDS) {
      lines.push(
         `- **In a query stage or before \`run:\`:** ${code(invalidCode(route))}, ${fails}: nothing reads it there.${STAGE_ROUTE_WORDS[route]}`,
      );
   }
   if (oneRoutePerLineCodes().includes(badValueCode(route))) {
      lines.push(
         `- **A second route on the line** (\`${routeSpelling(route)} … #(doc) "x"\`): ${code(badValueCode(route))}, ${fails}: MOTLY reads it as a comment.`,
      );
   }
   return lines;
}

/** The routes refused in a query stage, with what stays valid. */
const STAGE_ROUTE_WORDS: Readonly<Record<string, string>> = {
   materialize: "",
   rollup: "",
   classification:
      " On the outputs of a query-shaped source or a named query, where it is a source's field, it is read.",
   index: " On the outputs of a query-shaped source or a named query, where it is a source's field, it is read.",
};

/** One route's section. */
function routeSection(route: string, spec: RouteSpec): string {
   const lines = [`### ${heading(route)}`, ""];
   if (spec.aliasOf && spec.retired) {
      lines.push(
         `A retired spelling of \`#(${spec.aliasOf})\`, no longer read: any note on it fails the load as ${code(deprecatedRouteCode(route))}, with the rewrite to \`#(${spec.aliasOf})\`.`,
      );
      return lines.join("\n");
   }
   if (spec.neverReadCode !== undefined) {
      lines.push(
         `Not an annotation that Publisher reads. A note on it, in any case, on a model file, a source, a field, a join, a given, a view or a named query is ${code(deprecatedRouteCode(route))}, which fails the load, with the rewrite: ${spec.replacedBy}.`,
      );
      return lines.join("\n");
   }
   if (spec.replacedBy) {
      const deprecated =
         spec.deprecation === "warn"
            ? spec.failsIn !== undefined
               ? `which warns until ${spec.failsIn} refuses a new publish with it, while a version already published keeps loading; nothing reads the route`
               : spec.ignored
                 ? "which warns; nothing reads the route"
                 : "which warns while the route is still read"
            : "which fails the load";
      lines.push(
         `${spec.deprecation === "fail" ? "Retired" : "Deprecated"}${spec.aliasOf ? `, an older spelling of \`#(${spec.aliasOf})\`` : ""}: any note on it${spec.deprecation === "warn" ? " where it attaches" : ", wherever it is written,"} is ${code(deprecatedRouteCode(route))}, ${deprecated}, with the rewrite: ${spec.replacedBy}.`,
         "",
      );
   }
   // A deprecated route still read with its keys is checked as any other.
   if (spec.replacedBy && (spec.deprecation === "fail" || !spec.keys)) {
      lines.push(
         `- **Attaches to:** ${spec.deprecation === "fail" ? `Nowhere: it is retired, and fails the load wherever it is written. The rewrite spells ${spec.aliasOf ? `\`#(${spec.aliasOf})\` where it attaches (${listed(PUBLISHER_ROUTES[spec.aliasOf]?.attachesTo ?? [])})${PUBLISHER_ROUTES[spec.aliasOf]?.misplacedAs ? `, and \`#(${PUBLISHER_ROUTES[spec.aliasOf]?.misplacedAs})\` on any other declaration (removing it on a query's output field)` : ", and removes the note anywhere else"}` : "what to write instead"}.` : attachesLine(route, spec)}`,
         `- **Payload:** ${spec.summary ?? spec.grammar}`,
      );
      return lines.join("\n");
   }
   if (spec.aliasOf) {
      lines.push(
         `An older spelling of \`#(${spec.aliasOf})\`, read as it is. Its codes are spelled \`${routeCodeWord(route)}-\`, and the near-miss scan never suggests it.`,
         "",
      );
   }
   if (spec.governs !== "none") {
      lines.push(
         spec.governs === "access"
            ? `- **Governs:** access. A near miss of it fails the load: ${code("annotation-access-near-miss")}, unless a check of its own names it first.`
            : `- **Governs:** ${spec.governs}. A near miss of it that is not refused warns as ${code("annotation-near-miss")}, with ${code("annotation-access-near-miss")} after it in ${code("codes")}.`,
      );
   }
   lines.push(
      `- **Attaches to:** ${attachesLine(route, spec)}`,
      `- **Payload:** ${spec.summary ?? spec.grammar}`,
      `- **Keys:** ${keysLine(route, spec)}`,
      ...keyTypeLines(route, spec),
      ...retiredLines(route, spec),
   );
   const parse = parseLine(route, spec);
   if (parse) lines.push(`- **Does not parse:** ${parse}`);
   lines.push(...ownedTagLines(spec));
   lines.push(...noteShapeLines(route));
   if (checksStatementNotes(route)) {
      lines.push(
         `- **Before a statement that declares two or more fields:** ${code(invalidCode(route))}, ${outcome(spec)}.`,
      );
   }
   return lines.join("\n");
}

/** The generated part of the reference. */
export function annotationReference(): string {
   const routes = orderedRoutes();
   const summary = [
      "| Route | Attaches to | Payload | Keys |",
      "| --- | --- | --- | --- |",
      ...routes.map(([route, spec]) => {
         const where = spec.reserved
            ? "reserved"
            : spec.neverReadCode !== undefined
              ? "not read"
              : spec.retired || spec.deprecation === "fail"
                ? "retired"
                : spec.replacedBy
                  ? "deprecated"
                  : EVERY_PLACEMENT.every((p) => spec.attachesTo.includes(p))
                    ? "anywhere"
                    : spec.attachesTo.join(", ");
         const keys =
            spec.payload !== "tag" ||
            spec.reserved ||
            spec.retired ||
            (spec.replacedBy && !spec.keys)
               ? "none"
               : spec.keys
                 ? "closed"
                 : "open";
         return `| ${heading(route)} | ${where} | ${spec.payload} | ${keys} |`;
      }),
   ].join("\n");
   return [
      summary,
      ...routes.map(([route, spec]) => routeSection(route, spec)),
   ].join("\n\n");
}

/** `doc` with its generated part rewritten from the registry. */
export function withAnnotationReference(doc: string): string {
   const start = doc.indexOf(ANNOTATION_REFERENCE_START);
   const end = doc.indexOf(ANNOTATION_REFERENCE_END);
   if (start < 0 || end < start) return doc;
   return (
      doc.slice(0, start + ANNOTATION_REFERENCE_START.length) +
      "\n\n" +
      annotationReference() +
      "\n\n" +
      doc.slice(end)
   );
}
