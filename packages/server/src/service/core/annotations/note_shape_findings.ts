// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Note shapes that fail the load under annotation decision D1 (0.29.0): a
 * note on a route Publisher reads that is written so its reader cannot read
 * it, or reads it as something other than what was written. Each once
 * loaded with a warning, or with no word at all.
 *
 *  - **`#(classification)`** that is not a quoted class or a quoted list
 *    (`classification-unparseable`), or a second one on one field
 *    (`classification-multi-declaration`). A field that is classified
 *    nowhere still only warns (`classification-coverage`).
 *  - **`#(secure)` with a payload** (`#(secure) false`): the route takes
 *    none, and the given is secure whatever follows it (`secure-bad-value`).
 *  - **One declaration per object**: a second `#(materialize)` note on one
 *    source, view or query, or a key written twice in one note
 *    (`materialize-multi-declaration`). `#(rollup)` reads one grain per
 *    line, so a second line is a second rollup; the same grain twice is
 *    refused by the rollup planner (`rollup-multi-declaration`).
 *  - **One route per line**: a second route after a tag route's payload
 *    (`#(materialize) name="t" #(doc) "x"`) is a MOTLY comment, so nothing
 *    reads it (`<route>-bad-value`). A plain `# comment` stays a comment.
 *  - **The `#@` route's closed key set**, on every note, not only on a
 *    source that persists: any other key is `persist-unknown-key`
 *    (`#@ -persist bogus=1`).
 *
 * Every finding names the note's line (its `at`) and what to write instead.
 */

import type { DocumentLocation } from "@malloydata/malloy";
// A deep import: the statement parser, which keeps each statement's path
// (see annotation_reader.ts).
import { parse as parseStatements } from "@malloydata/motly-ts-parser/build/parser/src/parser";
import type { Statement } from "@malloydata/motly-ts-parser/build/parser/src/ast";
import {
   governancePayloads,
   governanceRouteOf,
   payloadOfNote,
   PUBLISHER_ROUTES,
   publisherRouteOf,
   readRouteList,
   RECOGNIZED_PERSIST_KEYS,
   routeCodeWord,
   routeOfNote,
   type AnnotationFinding,
   type Placement,
} from "./annotation_reader";
import { hasEnvReference, parseBounded } from "./motly";

export const CLASSIFICATION_UNPARSEABLE_CODE = "classification-unparseable";
export const CLASSIFICATION_MULTI_DECLARATION_CODE =
   "classification-multi-declaration";
export const SECURE_BAD_VALUE_CODE = "secure-bad-value";
export const MATERIALIZE_MULTI_DECLARATION_CODE =
   "materialize-multi-declaration";
export const PERSIST_UNKNOWN_KEY_CODE = "persist-unknown-key";

/** The `<route>-bad-value` code of a second route on a tag route's line. */
export function badValueCode(route: string): string {
   return `${routeCodeWord(route)}-bad-value`;
}

/**
 * The routes a word after `#@` reaches for instead of a key the route reads:
 * `#@ materialize` is `#(materialize)` written on the wrong prefix. The
 * near-miss scan reports these (`materialization-near-miss`).
 */
export const AT_ROUTE_WORDS: ReadonlySet<string> = new Set([
   "materialize",
   "rollup",
   "extract",
   "index",
]);

/** One note as these checks read it. */
export interface ShapeNote {
   text: string;
   at?: DocumentLocation;
   subject?: string;
   placement?: Placement;
   output?: true;
}

/** The first line of a note, shortened for a message. */
function shown(text: string): string {
   const line = text.trimStart().split(/[\r\n]/, 1)[0] ?? "";
   return line.length > 80 ? `${line.slice(0, 77)}...` : line;
}

function whereOf(note: ShapeNote) {
   return {
      ...(note.subject ? { subject: note.subject } : {}),
      ...(note.at ? { at: note.at } : {}),
   };
}

/** `line N` of a note's position, 1-based, or `undefined`. */
function lineOf(at: DocumentLocation | undefined): number | undefined {
   return at ? at.range.start.line + 1 : undefined;
}

/** The notes on one object, keyed as the scan places them. */
function byObject<T extends ShapeNote>(
   notes: readonly T[],
   route: (note: T) => string | undefined,
): Map<string, { route: string; notes: T[] }> {
   const objects = new Map<string, { route: string; notes: T[] }>();
   for (const note of notes) {
      const r = route(note);
      if (r === undefined) continue;
      const key = JSON.stringify([
         note.subject ?? "",
         note.placement ?? "",
         note.output === true,
         r,
      ]);
      const object = objects.get(key);
      if (object) object.notes.push(note);
      else objects.set(key, { route: r, notes: [note] });
   }
   return objects;
}

/**
 * What to write for a `#(classification)` payload that is not quoted: the
 * words it holds, quoted (`phi.clinical` → `"phi.clinical"`, `a, b` →
 * `["a", "b"]`), or the general form when it is something else.
 */
function classificationRewrite(payload: string): string {
   const words = payload
      .trim()
      .replace(/^\[|\]$/g, "")
      .split(/[\s,]+/)
      .map((w) => w.replace(/^["'`]|["'`]$/g, ""))
      .filter((w) => /^[\w.-]+$/.test(w));
   if (words.length === 1) return `write \`#(classification) "${words[0]}"\``;
   if (words.length > 1) {
      return `write \`#(classification) [${words.map((w) => `"${w}"`).join(", ")}]\``;
   }
   return 'write a quoted class or a quoted, comma-separated list, as `#(classification) "phi.direct_identifier"` or `#(classification) ["phi.direct_identifier", "gdpr.personal"]`';
}

/**
 * The `#(classification)` notes no reader can read: one whose payload is
 * not a quoted class or list, and the second (and later) note on one field.
 * Read wide (`governanceRouteOf`), as the classification reader reads them,
 * so a near-miss spelling is judged on its payload too. An output field's
 * note is the stage check's ({@link stageRouteOf}).
 */
export function classificationNoteFindings(
   notes: readonly ShapeNote[],
): AnnotationFinding[] {
   const findings: AnnotationFinding[] = [];
   const declared = notes.filter((n) => !n.output);
   for (const { notes: own } of byObject(declared, (n) =>
      governanceRouteOf(n.text) === "classification"
         ? "classification"
         : undefined,
   ).values()) {
      own.forEach((note, i) => {
         if (i > 0) {
            const first = lineOf(own[0].at);
            findings.push({
               route: "classification",
               outcome: "malformed",
               code: CLASSIFICATION_MULTI_DECLARATION_CODE,
               message:
                  `\`${shown(note.text)}\` is a second \`#(classification)\` on ` +
                  `this field${first ? ` (the first is on line ${first})` : ""}, ` +
                  `and a field has one`,
               rewrite:
                  'write one `#(classification) ["…", "…"]` listing every class the field carries, and remove the other',
               ...whereOf(note),
            });
            return;
         }
         const [payload = ""] = governancePayloads(
            [note.text],
            "classification",
         );
         const read = readRouteList("classification", payload, {
            list: "optional",
         });
         if (read.malformed === undefined) return;
         findings.push({
            route: "classification",
            outcome: "malformed",
            code: CLASSIFICATION_UNPARSEABLE_CODE,
            message: `\`${shown(note.text)}\` cannot be read: it ${read.malformed.replace(/^has a #\(classification\) annotation that /, "").replace(/; write .*$/s, "")}, so the field reads as unclassified`,
            rewrite: classificationRewrite(payload),
            ...whereOf(note),
         });
      });
   }
   return findings;
}

/**
 * A `#(secure)` note with anything after the route (`#(secure) false`,
 * `#(secure) enabled=false`): the route takes no payload, and the given is
 * marked secure whatever follows it, so what was written is not what is
 * read.
 */
export function securePayloadFindings(
   notes: readonly ShapeNote[],
): AnnotationFinding[] {
   return notes.flatMap((note) => {
      if (note.output) return [];
      if (governanceRouteOf(note.text) !== "secure") return [];
      // A glued `#(secure)x` is the near-miss scan's ("put a space after").
      const text = note.text.trimStart();
      if (
         publisherRouteOf(text) === "secure" &&
         routeOfNote(text) !== "secure"
      ) {
         return [];
      }
      const [payload = ""] = governancePayloads([note.text], "secure");
      // A `#` outside quotes starts a comment MOTLY drops, so
      // `#(secure) # set by the gateway` declares nothing more.
      const body = payload.replace(/\|##?\s*$/, "");
      const written = body.slice(0, commentAt(body)).trim();
      if (written === "") return [];
      return [
         {
            route: "secure",
            outcome: "malformed" as const,
            code: SECURE_BAD_VALUE_CODE,
            message:
               `\`${shown(note.text)}\` takes no payload: the route alone marks ` +
               `the given secure, so \`${written.length > 40 ? `${written.slice(0, 37)}...` : written}\` ` +
               `is not read and the given is secure`,
            rewrite:
               "write `#(secure)` alone on its line to keep the given secure, or remove the note",
            ...whereOf(note),
         },
      ];
   });
}

/** The top-level key paths a payload writes, in order; none when it does not parse. */
function writtenKeys(payload: string): string[] {
   let statements: Statement[];
   try {
      statements = parseStatements(payload);
   } catch {
      return [];
   }
   const out: string[] = [];
   const walk = (list: readonly Statement[], prefix: string[]) => {
      for (const statement of list) {
         if (statement.kind === "clearAll") continue;
         const path = [...prefix, ...statement.path];
         if (
            statement.kind !== "updateProperties" &&
            statement.kind !== "replaceProperties" &&
            !(statement.kind === "define" && statement.deleted)
         ) {
            out.push(path.join("."));
         }
         if ("properties" in statement && statement.properties) {
            walk(statement.properties, path);
         }
      }
   };
   walk(statements, []);
   return out;
}

/**
 * One `#(materialize)` declaration per source, view or named query, each
 * key written once: a second note, or a key written twice, merges with the
 * last value winning, so the table the author meant may not be the one
 * built.
 */
export function duplicateDeclarationFindings(
   notes: readonly ShapeNote[],
): AnnotationFinding[] {
   const findings: AnnotationFinding[] = [];
   const declared = notes.filter((n) => !n.output);
   for (const { notes: own } of byObject(declared, (n) =>
      routeOfNote(n.text.trimStart()) === "materialize"
         ? "materialize"
         : undefined,
   ).values()) {
      own.forEach((note, i) => {
         if (i > 0) {
            const first = lineOf(own[0].at);
            findings.push({
               route: "materialize",
               outcome: "malformed",
               code: MATERIALIZE_MULTI_DECLARATION_CODE,
               message:
                  `\`${shown(note.text)}\` is a second \`#(materialize)\` here` +
                  `${first ? ` (the first is on line ${first})` : ""}; the two ` +
                  `merge, and a key written in both takes the last value`,
               rewrite:
                  "write one `#(materialize)` line carrying every key, and remove the other",
               ...whereOf(note),
            });
            return;
         }
         const keys = writtenKeys(
            payloadOfNote(note.text.trimStart()).replace(/\|##?\s*$/, ""),
         );
         const twice = keys.find((k, j) => keys.indexOf(k) !== j);
         if (twice === undefined) return;
         findings.push({
            route: "materialize",
            outcome: "malformed",
            code: MATERIALIZE_MULTI_DECLARATION_CODE,
            message: `\`${shown(note.text)}\` writes \`${twice}=\` twice, and only the last one is read`,
            rewrite: `write \`${twice}=\` once, with the value you mean`,
            ...whereOf(note),
         });
      });
   }
   return findings;
}

/**
 * The tag routes whose line is read as MOTLY, so a second route after the
 * payload is a comment. `#(index)` has its own rule (index_note.ts), and
 * `#(filter)` its own tokenizer.
 */
function checksOneRoutePerLine(route: string): boolean {
   const spec = PUBLISHER_ROUTES[route];
   return (
      spec?.payload === "tag" &&
      !spec.reserved &&
      spec.deprecation !== "fail" &&
      route !== "" &&
      route !== "!" &&
      route !== "index" &&
      route !== "index_values" &&
      route !== "filter"
   );
}

/** Every code {@link oneRoutePerLineFindings} can write. */
export function oneRoutePerLineCodes(): string[] {
   return [
      ...new Set(
         Object.keys(PUBLISHER_ROUTES)
            .filter(checksOneRoutePerLine)
            .map(badValueCode),
      ),
   ].sort();
}

/**
 * Where a second route opens in `payload`, outside quotes: a `#(`, `##(`,
 * `#@` or `#"` that MOTLY reads as the start of a comment. A plain `#`
 * comment does not count. -1 when there is none.
 */
/** Where a `#` comment starts in a payload, outside quotes, or its length. */
function commentAt(payload: string): number {
   let quote: string | undefined;
   for (let i = 0; i < payload.length; i++) {
      const c = payload[i];
      if (quote) {
         if (c === "\\") i++;
         else if (c === quote) quote = undefined;
      } else if (c === '"' || c === "'" || c === "`") {
         quote = c;
      } else if (c === "#") {
         return i;
      }
   }
   return payload.length;
}

function secondRouteAt(payload: string): number {
   let quote: string | undefined;
   for (let i = 0; i < payload.length; i++) {
      const c = payload[i];
      if (quote) {
         if (c === "\\") i++;
         else if (c === quote) quote = undefined;
      } else if (c === '"' || c === "'" || c === "`") {
         quote = c;
      } else if (c === "\n" || c === "\r") {
         return -1;
      } else if (c === "#" && /^##?[(@"]/.test(payload.slice(i))) {
         // Only a glued route opener (`#(`, `##(`, `#@`, `#"`): a spaced
         // `# (note)` or `# @owner` is a plain comment.
         return i;
      }
   }
   return -1;
}

/**
 * A second route written after a tag route's payload on the same line
 * (`#(materialize) name="t" #(doc) "x"`): MOTLY reads it as a comment, so
 * nothing reads the second note.
 */
export function oneRoutePerLineFindings(
   notes: readonly ShapeNote[],
): AnnotationFinding[] {
   return notes.flatMap((note) => {
      const text = note.text.trimStart();
      // A block note's payload spans lines; only a line note is checked.
      if (/^##?\|/.test(text)) return [];
      const route = routeOfNote(text);
      if (route === undefined || !checksOneRoutePerLine(route)) return [];
      const payload = payloadOfNote(text);
      const at = secondRouteAt(payload);
      if (at < 0) return [];
      const rest = payload.slice(at).trim();
      return [
         {
            route,
            outcome: "malformed" as const,
            code: badValueCode(route),
            message: `\`${rest.length > 60 ? `${rest.slice(0, 57)}...` : rest}\` shares the line with \`${route === "@" ? "#@" : `#(${route})`}\`, where it is a comment and is not read`,
            rewrite: `move \`${rest.split(/\s/, 1)[0]}\` to its own line`,
            ...whereOf(note),
         },
      ];
   });
}

/**
 * Each key a `#@` note writes that the route does not read, on any note,
 * whether or not it persists the source (`#@ -persist bogus=1`, `#@
 * whatever`). A note that writes a positive `persist` is the persist
 * reader's to check, and a word naming a materialization route (`#@
 * materialize`) is the near-miss scan's.
 */
export function atRouteKeyFindings(
   notes: readonly ShapeNote[],
): AnnotationFinding[] {
   return notes.flatMap((note) => {
      const text = note.text.trimStart();
      if (publisherRouteOf(text) !== "@" || hasEnvReference(text)) return [];
      const payload = payloadOfNote(text).replace(/\|##?\s*$/, "");
      const { tag, messages } = parseBounded([`# ${payload}`]);
      if (!tag || messages.length > 0 || tag.has("persist")) return [];
      const unknown = [...tag.entries()]
         .map(([key]) => key)
         .filter(
            (key) =>
               !RECOGNIZED_PERSIST_KEYS.has(key) &&
               key !== "preaggregate" &&
               !AT_ROUTE_WORDS.has(key),
         );
      return unknown.map((key) => ({
         route: "@",
         outcome: "malformed" as const,
         code: PERSIST_UNKNOWN_KEY_CODE,
         message: `\`${shown(note.text)}\`: \`${key}\` is not a key the \`#@\` route reads, so it does nothing`,
         rewrite:
            "remove it: `#@` reads `-persist` (and Malloy's other directives); a table is declared with `#(materialize)`",
         ...whereOf(note),
      }));
   });
}
