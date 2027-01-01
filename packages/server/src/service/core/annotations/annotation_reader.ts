// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How Publisher reads the annotation routes it owns: which route a note is on,
 * its payload, each route's closed key set, and one diagnostic shape.
 *
 * Route detection is Malloy's own (`routeOf` / `payloadOf`), never a regex, so
 * a block note (`#|(doc) … |#`) is read like a line note and a malformed
 * prefix declares nothing, as the compiler decides. `annotations.ts` keeps the
 * helpers for annotation bundles (own notes, model notes, positions); this
 * module is about routes.
 *
 * Materialization v2's routes (`#(materialize)`, `#(rollup)`) are in the
 * registry with their closed key sets: see {@link MATERIALIZE_V2_ROUTES}.
 */

import {
   FRESHNESS_KEYS,
   freshnessValueProblem,
} from "../../materialization/domain/freshness";
import { RENAMED_TABLE_RECLAIM } from "../../materialization/domain/table_name";
import {
   payloadOf,
   routeOf,
   type Annotations,
   type DocumentLocation,
   type LogMessage,
} from "@malloydata/malloy";
import { parseAnnotation, quoteString, Tag } from "@malloydata/malloy-tag";
import "./tag_copies";
import { parseBounded, parseRouteTag, routeGroup, writesPath } from "./motly";

export { routeGroup, writesPath };
import { oldKeyForms } from "./old_key_forms";
// A deep import: the statement parser, which keeps the order and line of each
// statement, is not on the package's public index (see old_key_forms.ts).
import { parse as parseStatements } from "@malloydata/motly-ts-parser/build/parser/src/parser";
import type { Statement } from "@malloydata/motly-ts-parser/build/parser/src/ast";
import type { components } from "../../../api";

type RefusedSource = components["schemas"]["RefusedSource"];

/** Malloy's routing for one note: its route, `""` for a MOTLY tag, `undefined` when the prefix is malformed. */
export function routeOfNote(text: string): string | undefined {
   return routeOf({ value: text.trimStart() } as Parameters<typeof routeOf>[0]);
}

/** A note's payload: everything after its prefix, dedented for a block note. */
export function payloadOfNote(text: string): string {
   return (
      payloadOf({ value: text.trimStart() } as Parameters<
         typeof payloadOf
      >[0]) ?? ""
   );
}

/**
 * Whether one of `notes` is on `route`, as Malloy routes it: a line or a
 * block note, a malformed prefix on none. Every reader that asks "is this a
 * `#(materialize)` (or `#(rollup)`, `#(extract)`) note" asks it here, never
 * with a regex of its own (the annotation ratchet, `layer_rules.spec.ts`).
 */
export function declaresRoute(
   notes: Iterable<string | { text?: unknown }>,
   route: string,
): boolean {
   for (const note of notes) {
      const text = typeof note === "string" ? note : note?.text;
      if (typeof text === "string" && routeOfNote(text) === route) return true;
   }
   return false;
}

/**
 * Whether `text` is a note Malloy routes to the sigil route `sigil` (`"@"`
 * for `#@`) and, given `key`, whose payload opens with that key:
 * `sigilLineOpens(text, "@", "persist")` holds for `#@ persist name="t"`
 * and for the block `#|@ persist … |#`. Routed as the compiler routes it, so
 * a key glued to the sigil (`#@persist`, `#@-persist`) declares nothing, as
 * it declares nothing to Malloy; the near-miss scan reports it. A model
 * note (`##@`) is never a source's. A key written `-name` is the clearing
 * line (`#@ -persist`); written `- name`, a space may follow its `-`. A key
 * written after another (`#@ name="t" persist`) does not open the note:
 * whether a route deletes a key wherever it is written is
 * {@link routeDeletesKey}'s question. Every reader that asks "is this a
 * `#@ persist` (or `#@ -persist`) note" asks it here (the annotation
 * ratchet, `layer_rules.spec.ts`).
 */
export function sigilLineOpens(
   text: string,
   sigil: string,
   key?: string,
): boolean {
   const note = text.trimStart();
   if (note.startsWith("##") || routeOfNote(note) !== sigil) return false;
   return key === undefined || opensWith(payloadOfNote(note), key);
}

/**
 * Whether `text` is a note Malloy routes to the sigil route `sigil` that
 * names `word` as a word among its keys, anywhere in its payload
 * (`#@ name="t" persist`, `#@ {persist}`), not only first ({@link
 * sigilLineOpens}). Read from the payload's text, so it holds for a payload
 * the tag parser refuses.
 */
export function sigilLineNames(
   text: string,
   sigil: string,
   word: string,
): boolean {
   if (!sigilLineOpens(text, sigil)) return false;
   const payload = payloadOfNote(text.trimStart());
   return new RegExp(`(?:^|[\\s{])${word}\\b`).test(payload);
}

/**
 * Whether the notes on `route` among `texts`, read together as one tag the
 * way Malloy merges a route, delete `key`: `#@ -persist`, `#@ name="t"
 * -persist` and the block `#|@ -persist |#` all do; the glued `#@-persist`,
 * which Malloy routes nowhere, does not. Notes that do not parse delete
 * nothing (the parse finding is reported elsewhere).
 */
export function routeDeletesKey(
   texts: Iterable<string>,
   route: string,
   key: string,
): boolean {
   const payloads: string[] = [];
   for (const text of texts) {
      if (routeOfNote(text) === route) {
         payloads.push(withoutBlockCloser(payloadOfNote(text)));
      }
   }
   if (payloads.length === 0) return false;
   const { tag, messages } = parseBounded([
      `# ${key}`,
      ...payloads.map((payload) => `# ${payload}`),
   ]);
   return tag !== undefined && messages.length === 0 && !tag.has(key);
}

/** Whether a note only deletes keys (`#(rollup) -storage`), declaring nothing of its own. */
export function noteOnlyDeletes(text: string): boolean {
   const payload = withoutBlockCloser(payloadOfNote(text.trimStart()));
   const { tag, messages } = parseBounded([`# ${payload}`]);
   return (
      tag !== undefined &&
      messages.length === 0 &&
      [...tag.entries()].length > 0 &&
      [...tag.entries()].every(([key]) => !tag.has(key))
   );
}

/**
 * `notes` on one route of one object, split into the declarations the route
 * reads: one, the route merged as the compiler merges it, except on a route
 * read one declaration per note ({@link RouteSpec.declarationPerNote}). There,
 * a note that only deletes keys (`#(rollup) -storage`) declares nothing of its
 * own: it is read with the declaration before it, or, before any, the first
 * after it.
 */
export function routeDeclarations<T extends { text: string }>(
   notes: readonly T[],
   route: string,
): T[][] {
   if (!PUBLISHER_ROUTES[route]?.declarationPerNote) {
      return notes.length > 0 ? [[...notes]] : [];
   }
   const out: T[][] = [];
   let leading: T[] = [];
   for (const note of notes) {
      const deletesOnly = noteOnlyDeletes(note.text);
      if (deletesOnly && out.length > 0) out[out.length - 1].push(note);
      else if (deletesOnly) leading.push(note);
      else {
         out.push([...leading, note]);
         leading = [];
      }
   }
   if (leading.length > 0) out.push(leading);
   return out;
}

/** The code of {@link deletedKeyResets}' warning. */
const ANNOTATION_DELETED_KEY_RESET_CODE = "annotation-deleted-key-reset";

/** One write or deletion of a key path, in the order the route reads it. */
interface KeyStatement {
   path: string[];
   deletes: boolean;
   /** Which note, by index, and its 0-based line within that note. */
   note: number;
   line: number;
}

function keyStatements(
   statements: readonly Statement[],
   prefix: string[],
   note: number,
   out: KeyStatement[],
): void {
   for (const statement of statements) {
      if (statement.kind === "clearAll") continue;
      const path = [...prefix, ...statement.path];
      // A block (`key { … }`, `key: { … }`) writes the keys inside it, each
      // its own statement; the block itself sets nothing.
      if (
         statement.kind !== "updateProperties" &&
         statement.kind !== "replaceProperties"
      ) {
         out.push({
            path,
            deletes: statement.kind === "define" && statement.deleted,
            note,
            line: statement.span.begin.line,
         });
      }
      if ("properties" in statement && statement.properties) {
         keyStatements(statement.properties, path, note, out);
      }
   }
}

/**
 * Each key a note sets with `key=` (or a bare `key`, or `key { … }`) after
 * an earlier `-key` on the same route deleted it. The compiler keeps the
 * deletion: only `key:=` sets a deleted key again, so the author almost
 * certainly expected a key that is not set. `notes` are one object's notes on
 * one route, in order; a route the registry does not read as MOTLY tag
 * properties, or notes that do not parse, give none. Each names the line of
 * the deletion and of the write (1-based, from the note's `at`), and is a
 * warning: the notes still load as the compiler reads them.
 */
export function deletedKeyResets(
   notes: readonly { text: string; at?: DocumentLocation }[],
   route: string,
): AnnotationFinding[] {
   const spec = PUBLISHER_ROUTES[route];
   // `#(filter)` is read by its own frozen tokenizer, not merged as MOTLY.
   // A reserved route is never checked, and a retired one has one finding,
   // its own.
   if (
      spec?.payload !== "tag" ||
      spec.reserved ||
      spec.deprecation === "fail" ||
      route === "filter"
   )
      return [];
   const owned = spec.ownedTags
      ? new Set(Object.keys(spec.ownedTags))
      : undefined;
   const findings: AnnotationFinding[] = [];
   for (const declaration of routeDeclarations(notes, route)) {
      const payloads = declaration.map((note) =>
         withoutBlockCloser(payloadOfNote(note.text.trimStart())),
      );
      const { tag, messages } = parseBounded(payloads.map((p) => `# ${p}`));
      if (!tag || messages.length > 0) continue;
      const all: KeyStatement[] = [];
      try {
         payloads.forEach((payload, i) =>
            keyStatements(parseStatements(payload), [], i, all),
         );
      } catch {
         continue;
      }
      // On the `#` route only the tags Publisher owns (`# drill`, a given's
      // controls) are Publisher's: Malloy's render tags are never checked.
      const ops = owned ? all.filter((op) => owned.has(op.path[0])) : all;
      const lineOf = (op: KeyStatement) => {
         const at = declaration[op.note].at;
         return at ? at.range.start.line + op.line + 1 : undefined;
      };
      const reported = new Set<string>();
      ops.forEach((write, i) => {
         // A write the compiler applies (`key:=`, or a key below a deleted
         // group) reads as set: no warning.
         if (write.deletes || tag.has(...write.path)) return;
         const deletion = ops
            .slice(0, i)
            .find(
               (op) =>
                  op.deletes &&
                  op.path.length <= write.path.length &&
                  op.path.every((k, j) => k === write.path[j]),
            );
         if (!deletion) return;
         const key = deletion.path.join(".");
         if (reported.has(key)) return;
         reported.add(key);
         const spelled = routeSpelling(route);
         const deletedAt = lineOf(deletion);
         const writtenAt = lineOf(write);
         const at = declaration[write.note].at;
         findings.push({
            route,
            outcome: "unservable",
            code: ANNOTATION_DELETED_KEY_RESET_CODE,
            message:
               `\`${write.path.join(".")}=\`${writtenAt ? ` on line ${writtenAt}` : ""} does not set it again: ` +
               `\`-${key}\`${deletedAt ? ` on line ${deletedAt}` : ""} deleted it from \`${spelled}\`, and a later ` +
               "`key=` does not restore a deleted key, so it stays deleted",
            rewrite: `write \`${key}:=…\` to set it again, or remove \`-${key}\``,
            ...(at ? { at } : {}),
         });
      });
   }
   return findings;
}

/**
 * A payload without a block note's closing `|#` (or `|##`), which a note read
 * from source text keeps and a compiled note does not.
 */
function withoutBlockCloser(payload: string): string {
   return payload.replace(/\|##?\s*$/, "");
}

/**
 * A bracketed route word after the sigil, with any spacing or case:
 * `#( secure )`, `#(Secure)`, `# (classification)`, `#| [carries]`.
 */
const SPACED_BRACKET_ROUTE =
   /^##?\|?[ \t]*[([{<][ \t]*([A-Za-z_][\w-]*)[ \t]*[)\]}>]/;

/**
 * The governance route a note is on, read wide so that it fails closed: the
 * route Publisher reads (glued included), or a near-miss spelling of one by
 * spacing or case (`#( classification )`, `# (classification)`,
 * `#(Secure)`), which the near-miss scan reports. Undefined for any
 * other note. A reader of a governance route never reads one narrower than
 * this.
 */
export function governanceRouteOf(text: string): string | undefined {
   const note = text.trimStart();
   const read = publisherRouteOf(note);
   if (read !== undefined && GOVERNANCE_ROUTES.has(read)) return read;
   const word = SPACED_BRACKET_ROUTE.exec(note)?.[1];
   if (word === undefined) return undefined;
   const folded = foldRouteName(word);
   for (const route of GOVERNANCE_ROUTES) {
      if (foldRouteName(route) === folded) return route;
   }
   return undefined;
}

/**
 * The payloads of every note in `texts` on the governance route `route`, as
 * {@link governanceRouteOf} reads it, in order: a near-miss spelling's
 * payload is what follows its bracketed route word.
 */
export function governancePayloads(
   texts: ReadonlyArray<string>,
   route: string,
): string[] {
   const out: string[] = [];
   for (const text of texts) {
      if (governanceRouteOf(text) !== route) continue;
      const note = text.trimStart();
      const read = readNote(note);
      if (read && foldRouteName(read.route) === foldRouteName(route)) {
         out.push(read.payload);
         continue;
      }
      const spaced = SPACED_BRACKET_ROUTE.exec(note);
      out.push(spaced ? note.slice(spaced[0].length).trimStart() : "");
   }
   return out;
}

/**
 * Whether a given's notes mark it secure: any note on the `secure` route as
 * {@link governanceRouteOf} reads it, the glued `#(secure)x` and a spacing
 * or case variant included. The one reader of the route, so the given's
 * `secure` flag, the package's secure givens, the discovery lock, the access
 * record, the report manifest and retrieval's keying cannot disagree, and a
 * misspelt note fails closed (the near-miss scan refuses the load for it).
 */
export function marksSecure(texts: Iterable<string>): boolean {
   for (const text of texts) {
      if (governanceRouteOf(text) === "secure") return true;
   }
   return false;
}

/**
 * Whether `payload` opens with `key`, after any whitespace: a word that ends
 * where a name does. `-name` asks for `-` then the name, `- name` lets
 * whitespace come between them.
 */
function opensWith(payload: string, key: string): boolean {
   let head = payload.trimStart();
   let name = key;
   if (key.startsWith("-")) {
      if (!head.startsWith("-")) return false;
      head = head.slice(1);
      name = key.slice(1);
      if (name.startsWith(" ")) {
         head = head.trimStart();
         name = name.trimStart();
      }
   }
   return head.startsWith(name) && !/^\w/.test(head.slice(name.length));
}

/**
 * A prefix glued to its payload on a route Publisher reads: `#(carries)["x"]`,
 * `#"Orders`. Malloy calls these malformed and declares nothing, but
 * Publisher's readers have always read them, and a `#(carries)` that silently
 * stopped counting would fail its leak check open. So they keep their route,
 * and the rest of the line is the payload; reporting them is a finding's job.
 */
const GLUED_PREFIX = /^\s*##?\((\w+)\)(?=\S)([\s\S]*)$/;
const GLUED_DOC_STRING = /^\s*#"(?=[^\s"])([\s\S]*)$/;

/** A note's route and payload as Publisher reads it, or `undefined` when it is on no route. */
function readNote(
   text: string,
): { route: string; payload: string } | undefined {
   const route = routeOfNote(text);
   if (route !== undefined) return { route, payload: payloadOfNote(text) };
   const glued = GLUED_PREFIX.exec(text);
   // Only the routes that were always read glued: a route Malloy's `routeOf`
   // reads declares nothing glued, so it must stay visible to the near-miss
   // scan, which fails the load on it.
   // A reserved route is read by nothing, so a glued one stays the
   // malformed prefix it always was.
   if (
      glued &&
      glued[1] !== undefined &&
      glued[1] in PUBLISHER_ROUTES &&
      !ROUTES_READ_BY_MALLOY.has(glued[1]) &&
      !PUBLISHER_ROUTES[glued[1]]?.reserved
   ) {
      return { route: glued[1], payload: glued[2] ?? "" };
   }
   const docString = GLUED_DOC_STRING.exec(text);
   if (docString) return { route: '"', payload: docString[1] ?? "" };
   return undefined;
}

/**
 * The route a note is on as Publisher reads it (glued prefixes included), or
 * `undefined` when it is on no route.
 */
export function publisherRouteOf(text: string): string | undefined {
   return readNote(text)?.route;
}

/** Whether a note is on `route`, as Publisher reads it (glued prefixes included). */
export function isOnRoute(text: string, route: string): boolean {
   return readNote(text)?.route === route;
}

/** The payloads of every note in `texts` that is on `route`, in order. */
export function payloadsOnRoute(
   texts: ReadonlyArray<string>,
   route: string,
): string[] {
   const out: string[] = [];
   for (const text of texts) {
      const note = readNote(text);
      if (note?.route === route) out.push(note.payload);
   }
   return out;
}

/**
 * The top-level keys a `tag` payload declares, folded to lower case, in the
 * order written. Read by Malloy's tag parser, so quoting, nesting and
 * deletion (`-key`) mean what they mean to every MOTLY reader. Only key names
 * leave, so an `@env.` value is never hydrated into a result. A payload that
 * does not parse is read word by word, so one broken property cannot hide a
 * sibling's key, and a word that does not parse on its own still names the
 * key before its `=` (`sharing=`, `sharing="a`, `sharing=x)`), as the
 * whitespace split this replaced did: a malformed value must not hide the
 * knob it sets.
 */
export function tagPayloadKeys(payload: string): string[] {
   const declared = (text: string): string[] | undefined => {
      const { tag, messages } = parseBounded([`# ${text}`]);
      if (!tag || messages.length > 0) return undefined;
      return [...tag.entries()]
         .filter(([key]) => tag.has(key))
         .map(([key]) => key.toLowerCase());
   };
   const assigned = (word: string): string[] => {
      const key = /^(['"]?)([A-Za-z_]\w*)\1=/.exec(word)?.[2];
      return key === undefined ? [] : [key.toLowerCase()];
   };
   const keys =
      declared(payload) ??
      payload
         .split(/[ \t\r\n]+/)
         .filter(Boolean)
         .flatMap((word) => declared(word) ?? assigned(word));
   return [...new Set(keys)];
}

/** `#(index)`'s top-level keys: `freshness` is a group ({@link INDEX_GROUPS}). */
const INDEX_KEYS: ReadonlySet<string> = new Set(["refresh", "freshness"]);

/**
 * `#(index)`'s groups and their keys, as on `#(materialize)` but for
 * `freshness.max`, which bounds a stored table and an index stores none.
 */
const INDEX_GROUPS: Readonly<Record<string, ReadonlySet<string>>> = {
   freshness: new Set([...FRESHNESS_KEYS].filter((k) => k !== "max")),
};

/**
 * `#(index)`'s keys, as dotted paths: the ones the hosted indexer reads,
 * from its key set and groups. A closed set: any other key is
 * `index-unknown-key`, which fails the load (service/core/annotations/index_note.ts).
 */
export const INDEX_KEY_PATHS: readonly string[] = [...INDEX_KEYS].flatMap(
   (key) => {
      const group = INDEX_GROUPS[key];
      return group ? [...group].map((k) => `${key}.${k}`) : [key];
   },
);

/** The one spelling the index reads: `#(index)`, then a space or the end. */
const INDEX_NOTE = /^#\(index\)(?=\s|$)/;

/**
 * Every spelling an index tag was ever read in: `#(index)` and
 * `#(index_values)`, spaced inside or before the parens, or glued to a
 * payload. Each one that is not {@link INDEX_NOTE} fails the load
 * (service/core/annotations/index_note.ts), so no note that was read goes quietly unread.
 */
const INDEX_FAMILY_NOTE = /^#\s*\(\s*index(?:_values)?\b/;

/** Whether a tagline opts its field into the dimension index: `#(index)`, exactly. */
export function isIndexNote(text: string): boolean {
   return INDEX_NOTE.test(text.trimStart());
}

/** The route word a bracketed note is written with: `index` in `#( index )`. */
export const INDEX_ROUTE_WORD = /^##?\|?\s*[([{<]?\s*([A-Za-z_][\w-]*)/;

/** A bracketed note: `#` (or `#|`), then a bracket, spaces allowed. */
const BRACKETED_NOTE = /^#\|?\s*[([{<]/;

/** Inflections of the route word, read as reaching for it. */
const INDEX_INFLECTIONS: ReadonlySet<string> = new Set([
   "indexes",
   "indices",
   "indexed",
   "indexvalue",
]);

/**
 * Whether `word` reaches for `index` or `index_values`: either one in any
 * case or with `-`/`_` dropped, an inflection, a single edit or swap of
 * `index` (`idnex`, `indx`), or within two of `index_values`. Narrower than
 * two edits of `index`, which takes in words such as `indent` and `inbox`.
 */
function reachesForIndex(word: string): boolean {
   const folded = foldRouteName(word);
   return (
      folded === "index" ||
      folded === "indexvalues" ||
      INDEX_INFLECTIONS.has(folded) ||
      swapDistance(folded, "index") <= 1 ||
      swapDistance(folded, "indexvalues") <= 2
   );
}

/** Edit distance counting a swap of neighbours as one edit. */
function swapDistance(a: string, b: string): number {
   const d = Array.from({ length: a.length + 1 }, (_, i) =>
      Array.from({ length: b.length + 1 }, (_, j) =>
         i === 0 ? j : j === 0 ? i : 0,
      ),
   );
   for (let i = 1; i <= a.length; i++) {
      for (let j = 1; j <= b.length; j++) {
         const row = d[i]!;
         const prev = d[i - 1]!;
         row[j] = Math.min(
            prev[j]! + 1,
            row[j - 1]! + 1,
            prev[j - 1]! + (a[i - 1] === b[j - 1] ? 0 : 1),
         );
         if (i > 1 && j > 1 && a[i - 1] === b[j - 2] && a[i - 2] === b[j - 1]) {
            row[j] = Math.min(row[j]!, d[i - 2]![j - 2]! + 1);
         }
      }
   }
   return d[a.length]![b.length]!;
}

/**
 * Whether a field note reaches for the index in any spelling: an
 * {@link INDEX_FAMILY_NOTE}, a note on the `index` or `index_values` route
 * (`#[index]`, `#|(index) … |#`), or a bracketed note whose route word
 * reaches for one of them (`#(indexed)`, `#(idnex)`, `#(Index)`). A
 * model-level `##` note is not one: the placement check refuses it.
 */
export function isIndexFamilyNote(text: string): boolean {
   const trimmed = text.trimStart();
   if (trimmed.startsWith("##")) return false;
   const route = publisherRouteOf(trimmed);
   if (
      INDEX_FAMILY_NOTE.test(trimmed) ||
      route === "index" ||
      route === "index_values"
   ) {
      return true;
   }
   const word = INDEX_ROUTE_WORD.exec(trimmed)?.[1];
   return (
      BRACKETED_NOTE.test(trimmed) &&
      word !== undefined &&
      reachesForIndex(word)
   );
}

/** A deprecated mark nothing reads: every note on it warns, in every spelling. */
export const AGENT_HIDDEN_ROUTE = "agent-hidden";

/**
 * Every spelling of the mark past Malloy's own route: a malformed prefix
 * (`#( agent-hidden )`, `#agent-hidden`, `#(agent-hidden)x`) and a MOTLY tag
 * naming it (`# agent-hidden`, `# (agent-hidden)`). Each one warns, so an
 * author who meant to hide a source learns that nothing does.
 */
const AGENT_HIDDEN_MARK = /^#\|?\s*[([{<]?\s*agent-hidden\b/;

/**
 * Whether a note is an agent-hidden mark, `#(agent-hidden)` or
 * `##(agent-hidden)`, so it warns as one: every bracket pair Malloy routes, a
 * block note (`#|(agent-hidden) … |#`) and the near-miss spellings
 * {@link AGENT_HIDDEN_MARK} lists count, so `#( agent-hidden )` is no near
 * miss.
 */
export function marksAgentHidden(text: string): boolean {
   const trimmed = text.trimStart();
   if (!trimmed.startsWith("#")) return false;
   const note = trimmed.startsWith("##") ? trimmed.slice(1) : trimmed;
   return (
      routeOfNote(note) === AGENT_HIDDEN_ROUTE || AGENT_HIDDEN_MARK.test(note)
   );
}

/** A sorted set, in codepoint order, so two servers on identical bytes agree. */
export function tokenSet(tokens: Iterable<string>): string[] {
   return Array.from(new Set(tokens)).sort(byCodepoint);
}

/** Codepoint order, so two servers on identical bytes agree. */
export function byCodepoint(a: string, b: string): number {
   return a < b ? -1 : a > b ? 1 : 0;
}

/** How a route's payload reads. */
type RoutePayload =
   /** A Malloy expression: `#(authorize) org_id = $ORG`. */
   | "expression"
   /** A quoted string or quoted list: `#(classification) ["phi.x"]`. */
   | "list"
   /** MOTLY tag properties, checked against `keys`. */
   | "tag"
   /** Free text for a person: `#(doc) …`. */
   | "prose"
   /** No payload: the route alone says it, `#(secure)`. */
   | "none";

/** Where in a model a note sits: the object it annotates. */
export type Placement =
   /** The model file itself, a `##` note. */
   | "model"
   | "source"
   /** A top-level `query:`. */
   | "query"
   | "given"
   | "dimension"
   | "measure"
   | "view"
   | "join";

/** Every field placement. */
const FIELD_PLACEMENTS: readonly Placement[] = [
   "dimension",
   "measure",
   "view",
   "join",
];

/** Every placement, for a route that may be written anywhere. */
export const EVERY_PLACEMENT: readonly Placement[] = [
   "model",
   "source",
   "query",
   "given",
   ...FIELD_PLACEMENTS,
];

export interface RouteSpec {
   payload: RoutePayload;
   /**
    * What a note on the route protects. `access`: who may read what
    * (`#(authorize)`, `#(access_filter)`, `#(secure)`). `classification`: what
    * a field is and what a source may expose (`#(classification)`,
    * `#(carries)`). Both are read wide, so they fail closed
    * ({@link governanceRouteOf}). A near miss of `access` fails the load and
    * one of `classification` warns (`annotation-access-near-miss`). Required, so a new route says
    * which it is.
    */
   governs: "access" | "classification" | "none";
   /**
    * Where the route may be written: the placements its reader reads it on.
    * A note on the route anywhere else does nothing, and fails the load as
    * `<route>-invalid` (`annotation_placement.ts`).
    */
   attachesTo: readonly Placement[];
   /**
    * Where each directive on the route attaches, when they differ: a note
    * naming one attaches where it does (`#@ persist`).
    */
   directives?: Readonly<Record<string, readonly Placement[]>>;
   /**
    * What the payload holds, in a sentence: the reference page shows it,
    * unless the route types its keys ({@link keyTypes}), when it shows
    * {@link summary}.
    *
    * @deprecated on a route with {@link keyTypes}: kept verbatim through
    * 0.28.x only because the patch gate reads it as a message text; removed in
    * the next minor.
    */
   grammar: string;
   /**
    * With {@link keyTypes}: what the payload holds beyond its keys, in a
    * sentence. The reference page shows it in place of {@link grammar}.
    */
   summary?: string;
   /**
    * For a `tag` payload: each key's value as the route's readers take it,
    * by dotted path (`freshness.window`). The reference page's key list is
    * generated from it, and `annotation_key_types.spec.ts` checks that its
    * paths are exactly {@link keys} and {@link groups}, and that the readers
    * accept and refuse what it says.
    */
   keyTypes?: Readonly<Record<string, KeySpec>>;
   /** For a `tag` payload: every top-level key the route accepts. */
   keys?: ReadonlySet<string>;
   /**
    * A key of {@link keys} that is a group of keys (`freshness.window=`):
    * the group's closed key set. Any other key in it does nothing.
    */
   groups?: Readonly<Record<string, ReadonlySet<string>>>;
   /**
    * The keys, a group's spelled `group.key`, the route reads as one value:
    * a key written under one (`refresh.extra=`) is not read.
    */
   valueKeys?: ReadonlySet<string>;
   /**
    * The route a misplaced note on this one is rewritten to, when the fix is
    * not moving it: `#(markdown)` on a source is a description, `#(doc)`. The
    * finding spells the note's own line with the route replaced
    * (`misplacedRouteFindings`).
    */
   misplacedAs?: string;
   /**
    * Where the route attached until 0.30.0. A note there is
    * `<route>-misplaced`; one anywhere else it does not attach keeps the
    * `<route>-invalid` it already had (`misplacedCode`).
    */
   detachedFrom?: readonly Placement[];
   /**
    * Whether a `<route>-misplaced` note fails the load (the default) or
    * warns, for a placement the docs of an earlier release listed.
    */
   detachedEnforcement?: "warn" | "fail";
   /** Keys the route no longer accepts, each with what to write instead. */
   retiredKeys?: Readonly<Record<string, string>>;
   /**
    * Owned but not built yet: no reader, so nothing on it is checked. The
    * name is held so the near-miss scan and ownership work before it is.
    */
   reserved?: true;
   /**
    * An older spelling of this route, read as it is. The near-miss scan
    * never suggests an alias, and a note spelled as one is no near miss.
    */
   aliasOf?: string;
   /**
    * With {@link aliasOf}: the older spelling is no longer read, and every
    * note on it fails the load, with the rewrite to the route it aliases.
    */
   retired?: true;
   /**
    * A retired route that is no older spelling of another, but whose notes
    * now belong on this route under a key: `#(dbt)` for `#(pipeline)`. A
    * near miss of it points here, and a different case of it (`#(DBT)`)
    * fails as it does.
    */
   retiredFor?: string;
   /**
    * Whether the registry's own findings on this route fail the load
    * (`"fail"`, the default) or warn (`"warn"`): the placement, parse,
    * key and deprecation checks. A route warns while deployed packages still
    * write it, and moves to `"fail"` once none would stop loading.
    */
   enforcement?: "warn" | "fail";
   /**
    * The route is deprecated as a whole, and this is what to write instead.
    * Every note on it, where the route attaches, is one finding, set by
    * {@link deprecation}.
    */
   replacedBy?: string;
   /**
    * With {@link replacedBy}: whether a note on the route warns
    * `deprecated-<route>` (`"warn"`), still read, or fails the load as
    * `<route>-retired` (`"fail"`).
    */
   deprecation?: "warn" | "fail";
   /**
    * With `deprecation: "fail"`: no release read the route, so its notes are
    * not retired. They fail the load with this code. A bare tag that opens with
    * the word is not judged.
    */
   neverReadCode?: string;
   /**
    * With `deprecation: "warn"`: nothing reads the route, so its warning says
    * the note has no effect and is ignored.
    */
   ignored?: true;
   /**
    * With `deprecation: "warn"`: the release that refuses a new publish with
    * a note on the route, while a version already published keeps loading
    * ({@link newPublishRefused}). Its code stays the deprecated one until
    * then. deprecation:agent-hidden-annotation
    */
   failsIn?: string;
   /**
    * On the `#` route: the tags Publisher owns there, by top-level key, each
    * where it attaches. Malloy's render tags on the route stay Malloy's.
    */
   ownedTags?: Readonly<Record<string, OwnedTag>>;
   /**
    * Each note on the route is its own declaration (`#(rollup)`: each line
    * is one grain), rather than the route merged as one tag. A note that
    * only deletes keys belongs to the declaration beside it
    * ({@link routeDeclarations}).
    */
   declarationPerNote?: true;
}

/**
 * The value a route's key takes, as its readers take it:
 * - `string`: a quoted string.
 * - `table`: a quoted table name, its parts joined by `.`.
 * - `column`: one column name.
 * - `columns`: one column name, or a list of them.
 * - `fields`: a list of field names.
 * - `duration`: a whole number above 0 and a unit, `s`, `m`, `h`, `d` or `w`
 *   (`"2d"`).
 * - `duration-or-number`: a duration, or an unquoted number.
 * - `flag`: a bare word, with no value.
 * - `properties`: keys the author names (`query_metadata.team=`), each a
 *   string.
 * - a list of words: one of them, quoted or bare.
 */
export type KeyValue =
   | "string"
   | "table"
   | "column"
   | "columns"
   | "fields"
   | "duration"
   | "duration-or-number"
   | "flag"
   | "properties"
   | readonly string[];

/** One key of a route's tag, typed ({@link RouteSpec.keyTypes}). */
export interface KeySpec {
   /** Absent on a key refused whatever its value ({@link refusedAs}). */
   value?: KeyValue;
   /** The note is refused without it. */
   required?: true;
   /**
    * Other keys, each with its value, the key must be written beside: a note
    * that writes it without them is refused.
    */
   needs?: Readonly<Record<string, string>>;
   /**
    * The key passes the route's key check, and a later check then refuses
    * every note that writes it, with this code.
    */
   refusedAs?: string;
   /**
    * On a view or a named query, where the route stores a result: how a
    * note writing the key is refused there, `<route>-view-invalid` (or
    * `-query-invalid`) or `<route>-retired-key`. Absent, it is read there as
    * on a source.
    */
   onResult?: "invalid" | "retired-key";
   /** The reader takes the key but does not check its value's type. */
   unchecked?: true;
   /** What else bounds the value, in a phrase. */
   note?: string;
}

/**
 * A MOTLY tag Publisher owns on the `#` route where it attaches: `## artifact
 * { … }` on the model, `# drill { … }` on a field, `# label="…"` on a given.
 */
interface OwnedTag {
   /** Where Publisher reads it. Anywhere else, the tag is Malloy's, or nothing's. */
   attachesTo: readonly Placement[];
   /**
    * Its properties' closed key set: any other is `<tag>-unknown-key`
    * ({@link ownedTagUnknownKeyCode}). Absent, its properties are the author's
    * own names (`givens { REGION=… }`), or it takes a value and no properties.
    */
   keys?: ReadonlySet<string>;
   /**
    * Its own reader checks its keys, against {@link keys}: what it reports.
    * The registry's key check leaves the tag to it.
    */
   ownKeyCheck?: string;
   /** A key its own reader reports, which the key check leaves to it. */
   reportedElsewhere?: Readonly<Record<string, string>>;
   /** What to write for a key that lands in the tag by mistake. */
   hints?: Readonly<Record<string, string>>;
   /** What it holds, in a sentence: the reference page shows it. */
   grammar: string;
   /**
    * Whether an unknown key fails the load or warns. Every owned tag warns
    * today: a package that loads must not stop loading on a key nothing read.
    */
   enforcement: "warn" | "fail";
}

/** Where a query's result carries a tag: on the query, a view or a field. */
const RESULT_PLACEMENTS: ReadonlySet<Placement> = new Set([
   "query",
   "view",
   "dimension",
   "measure",
]);

/** The `#` route's owned tags ({@link RouteSpec.ownedTags}). */
const OWNED_TAGS: Readonly<Record<string, OwnedTag>> = {
   // On a named query, the original single-query dashboard form, still read
   // as a grid report.
   artifact: {
      attachesTo: ["model", "query"],
      keys: new Set(["title", "tiles", "givens", "autorun", "layout"]),
      reportedElsewhere: { kind: "`report-kind-removed`" },
      hints: {
         dashboard:
            "The grid width is a sibling of the artifact tag, not a property of it: close the artifact braces first, as `## artifact { … } dashboard { columns=N }`.",
         dashboard_columns:
            "The grid width is written beside the artifact tag: `## artifact { … } dashboard { columns=N }`.",
      },
      ownKeyCheck: "the report lint's `does nothing in Publisher` warning",
      grammar:
         "A report: `layout` `grid` or `linear`, `title`, `tiles` the list of tiles, `givens` starting values, `autorun`.",
      enforcement: "warn",
   },
   dashboard: {
      attachesTo: ["model"],
      keys: new Set(["columns"]),
      grammar:
         "A grid report's width, beside the artifact tag: `## dashboard { columns=N }`. On a query or a view, `# dashboard` is Malloy's render tag.",
      enforcement: "warn",
   },
   drill: {
      attachesTo: ["dimension", "measure", "view", "query"],
      keys: new Set(["to", "given"]),
      grammar:
         "Report click-through: `to` the report or reports to open, `given` the given the clicked value sets.",
      enforcement: "warn",
   },
   givens: {
      attachesTo: ["model"],
      grammar:
         "Starting values for a report's controls, keyed by given name: `## givens { REGION=f'US' }`.",
      enforcement: "warn",
   },
   query_metadata: {
      attachesTo: ["model"],
      grammar:
         'Properties written into every query this file runs, keyed by property name: `## query_metadata.team="growth"`.',
      enforcement: "warn",
   },
   label: {
      attachesTo: ["given"],
      grammar: "A given's control label.",
      enforcement: "warn",
   },
   control: {
      attachesTo: ["given"],
      grammar: "A given's control: `select` or `multiselect`.",
      enforcement: "warn",
   },
   range_min: {
      attachesTo: ["given"],
      grammar: "A numeric given's lowest value.",
      enforcement: "warn",
   },
   range_max: {
      attachesTo: ["given"],
      grammar: "A numeric given's highest value.",
      enforcement: "warn",
   },
   suggest: {
      attachesTo: ["given"],
      keys: new Set(["query", "source", "dimension"]),
      grammar:
         "Where a given's control finds its options: a `query`, or a `source` and a `dimension`.",
      enforcement: "warn",
   },
};

/**
 * The code of an unknown key on an owned tag: `given-control-unknown-key`
 * on a given, where every key of the `#` tag is Publisher's, and
 * `<tag>-unknown-key` elsewhere (`drill-unknown-key`).
 */
export function ownedTagUnknownKeyCode(tag: string): string {
   const owned = OWNED_TAGS[tag];
   return owned?.attachesTo.every((p) => p === "given")
      ? GIVEN_CONTROL_UNKNOWN_KEY_CODE
      : `${tag.replaceAll("_", "-")}-unknown-key`;
}

/** A key on a given's `#` tag that is not a control's. */
export const GIVEN_CONTROL_UNKNOWN_KEY_CODE = "given-control-unknown-key";

/**
 * A deprecated route's code, spelled with the route itself (an alias's own
 * name): `deprecated-<route>` while its `deprecation` is `"warn"`,
 * `<route>-retired` once it is `"fail"`, or its own where no release read it.
 */
export function deprecatedRouteCode(route: string): string {
   const word = route.replaceAll("_", "-");
   const spec = PUBLISHER_ROUTES[route];
   if (spec?.neverReadCode !== undefined) return spec.neverReadCode;
   return spec?.deprecation === "warn"
      ? `deprecated-${word}`
      : `${word}-retired`;
}

/** The owned tags that attach to `placement`, by name. */
export function ownedTagsAt(placement: Placement): [string, OwnedTag][] {
   return Object.entries(OWNED_TAGS).filter(([, tag]) =>
      tag.attachesTo.includes(placement),
   );
}

/**
 * The top-level keys Publisher owns on a query's result: the owned tags that
 * attach to a query, a view or a field, which the renderer reports as
 * unknown render tags because it does not read them. A model-level tag
 * (`## query_metadata`) never reaches a result as Publisher's, so the
 * renderer's warning on one there stands.
 */
export const OWNED_RESULT_TAGS: readonly string[] = Object.entries(OWNED_TAGS)
   .filter(([, tag]) => tag.attachesTo.some((p) => RESULT_PLACEMENTS.has(p)))
   .map(([name]) => name);

/** The `#@` persistence route's keys: `persist` and its directives. */
export const PERSIST_KEYS: ReadonlySet<string> = new Set([
   "persist",
   "name",
   "storage",
   "refresh",
   "watermark",
   "merge_key",
   "lookback",
   "freshness",
   "query_metadata",
]);

/**
 * Keys a route's key-set check leaves alone because they are an old key form
 * (old_key_forms.ts), which fails the load with its rewrite: one finding,
 * not an unknown key beside it. Read by nothing.
 */
export const OLD_FORM_KEYS: ReadonlySet<string> = new Set(["queryMetadata"]);

/**
 * `#(materialize)`'s keys: the `#@ persist` keys it
 * carries onto its generated build source, and `inline`, which the plan reads.
 * A closed set: any other key is malformed, which fails the publish and the load.
 */
export const MATERIALIZE_KEYS: ReadonlySet<string> = new Set([
   "name",
   "storage",
   "refresh",
   "watermark",
   "merge_key",
   "lookback",
   "freshness",
   "query_metadata",
   "inline",
]);

/**
 * `#(rollup)`'s keys: the grain it stores a measure at, where (a `storage=`
 * destination, or a `name=` whose container places it in the source's own
 * warehouse), and its `freshness` group, as on `#@ persist`. A closed set:
 * any other key is malformed, and the retired `namespace=` is
 * `rollup-retired-key`, with the `name=` to write.
 */
export const ROLLUP_ROUTE_KEYS: ReadonlySet<string> = new Set([
   "grain",
   "storage",
   "name",
   "freshness",
]);

/**
 * `#(extract)`'s keys: the target it builds into (`into=`), its `freshness`
 * group (`window`, `max`), the incremental build's keys (`refresh=`,
 * `watermark=`, `merge_key=`, `lookback=`), and the `query_metadata` its
 * origin reads carry. A closed set: any other key is a
 * finding that fails the load (service/extracts/extract_scan.ts). How an
 * output column compares is declared on the column (`#(column) compare=`).
 */
export const EXTRACT_KEYS: ReadonlySet<string> = new Set([
   "into",
   "freshness",
   "refresh",
   "watermark",
   "merge_key",
   "lookback",
   "query_metadata",
]);

/**
 * `#(extract)`'s `freshness` group: an extract is never answered live, so it
 * takes a window and a `max`, never a fallback.
 */
const EXTRACT_FRESHNESS_KEYS: ReadonlySet<string> = new Set(["window", "max"]);

/** The `freshness` group of a route that reads it as `#(materialize)` does. */
const FRESHNESS_GROUP: Readonly<Record<string, ReadonlySet<string>>> = {
   freshness: FRESHNESS_KEYS,
};

/**
 * `#(column)`'s keys: how an extract's output column compares
 * (`compare="exact"`). A closed set, on every field: any other key, `type=`
 * included, is `column-unknown-key`, which fails the load
 * (service/core/annotations/column_note.ts).
 */
const COLUMN_KEYS: ReadonlySet<string> = new Set(["compare"]);

/**
 * `#(dbmeta)`'s keys: the database's description of a table or column, the
 * one key retrieval reads (retrieval/model/package_entities.ts). A closed
 * set: any other key, or a path under `description`, is
 * `dbmeta-unknown-key`, which fails the load (service/core/annotations/dbmeta_note.ts).
 */
const DBMETA_KEYS: ReadonlySet<string> = new Set(["description"]);

/**
 * The rewrite for a `partition=` on `#@ persist` or `#(materialize)`, both of
 * which once laid a storage table out by the named columns. Partitioning was a
 * layout choice only, never isolation, so dropping the key costs scan time and
 * nothing else.
 */
const PARTITION_RETIRED =
   "remove it: partition= is not supported, and the stored table is written " +
   "unpartitioned. It was a layout choice only, so the cost is scan time; " +
   "what each caller sees is unchanged";

/** The rewrite for a `sharing=` on a materialization route. */
const SHARING_RETIRED =
   "set materialization.scope in publisher.json; a source no longer chooses its own sharing";

/** The rewrite for a `schedule=` on a materialization route. */
const SCHEDULE_RETIRED =
   "set materialization.schedule in publisher.json; a source no longer sets its own schedule";

/**
 * The materialization routes. A key outside a route's set is malformed
 * (`<route>-unknown-key`), on every route.
 */
export const MATERIALIZE_V2_ROUTES: ReadonlySet<string> = new Set([
   "materialize",
   "rollup",
]);

/** A reserved route: owned, not read yet, so never checked. */
const RESERVED: RouteSpec = {
   payload: "tag",
   governs: "none",
   attachesTo: [],
   grammar:
      "Reserved: nothing reads it yet, so nothing on a bracketed note is checked. A bare `#` or `##` tag opening with the route word fails the load.",
   reserved: true,
};

/**
 * A reserved route retired for `#(pipeline)`, whose note now names its tool
 * by key: `#(dbt) …` becomes `#(pipeline) dbt=…`. Not an alias: the rewrite
 * is not a rename, and `#(pipeline)` attaches nowhere yet.
 */
function retiredForPipeline(tool: string): RouteSpec {
   return {
      payload: "tag",
      governs: "none",
      attachesTo: [],
      grammar: `Retired: write \`#(pipeline) ${tool}=…\`.`,
      replacedBy: `write \`#(pipeline) ${tool}=…\`: dbt and dlt share the reserved \`#(pipeline)\` route, each by its own key, and nothing reads it yet`,
      deprecation: "fail",
      retiredFor: "pipeline",
   };
}

/**
 * `#(freshness)`, which no release reads. Ignored, it would read as a limit on
 * the age of the data, and nothing would hold it.
 */
const FRESHNESS_NOT_READ: RouteSpec = {
   payload: "tag",
   governs: "none",
   attachesTo: [],
   grammar: "Not read.",
   replacedBy:
      "write `freshness.window=`, `freshness.max=` or `freshness.fallback=` on the `#(materialize)` or `#(rollup)` of the table it is for (`#(extract)` takes `freshness.window=` and `freshness.max=`, `#(index)` takes `freshness.window=`), or set the package's default, `materialization.freshness`, in publisher.json; or remove it",
   deprecation: "fail",
   neverReadCode: "freshness-key-unknown",
};

/** A gate's payload. */
const GATE_GRAMMAR =
   "An unquoted Malloy expression over the source's fields and declared givens (`$NAME`).";

/** A prose route's payload. */
const PROSE_GRAMMAR = "Free text for a person.";

/**
 * The routes whose reader is Malloy's own `routeOf` (`Annotations.forRoute`),
 * which reads nothing glued to its prefix: `#(extract)into="…"` declares no
 * extract. Every other owned route's reader reads a glued payload
 * ({@link publisherRouteOf}).
 */
export const ROUTES_READ_BY_MALLOY: ReadonlySet<string> = new Set([
   ...MATERIALIZE_V2_ROUTES,
   "extract",
   "column",
]);

/** A freshness window, as every route that takes one reads it. */
const FRESHNESS_WINDOW_KEY: KeySpec = { value: "duration" };

/** A freshness bound: a duration no shorter than the window. */
const FRESHNESS_MAX_KEY: KeySpec = {
   value: "duration",
   note: "no shorter than the window; default twice the window",
};

/** What a source answers past its freshness bound. */
const FRESHNESS_FALLBACK_KEY: KeySpec = {
   value: ["live", "refuse"],
   note: "the retired `stale_ok` and `fail` fail the load",
};

/** The incremental build's keys after `refresh`, each read only beside it. */
const INCREMENTAL = { refresh: '"incremental"' } as const;

/** `#(materialize)`'s keys, typed. */
const MATERIALIZE_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   name: { value: "table", note: "the stored table" },
   storage: {
      refusedAs: "storage-retired",
      onResult: "retired-key",
      note: "retired: the refusal names the `#(extract)` to write; an empty value is `materialize-invalid`",
   },
   refresh: {
      value: ["full", "incremental"],
      note: "on a view or a named query, `incremental` is refused as the incremental keys are",
   },
   watermark: {
      value: "column",
      needs: INCREMENTAL,
      onResult: "invalid",
      note: "the column a new row is found by; a list of columns only on an incremental pair table",
   },
   merge_key: {
      value: "columns",
      needs: { ...INCREMENTAL, watermark: '"<column>"' },
      onResult: "invalid",
      note: "no column twice, and not the watermark",
   },
   lookback: {
      value: "duration",
      needs: {
         ...INCREMENTAL,
         watermark: '"<column>"',
         merge_key: '"<column>"',
      },
      onResult: "invalid",
      note: "how late a row may arrive; at most 365 days, over a date or timestamp watermark",
   },
   "freshness.window": FRESHNESS_WINDOW_KEY,
   "freshness.max": {
      ...FRESHNESS_MAX_KEY,
      note: `${FRESHNESS_MAX_KEY.note}; read from this declaration only`,
   },
   "freshness.fallback": FRESHNESS_FALLBACK_KEY,
   query_metadata: { value: "properties" },
   inline: {
      value: "fields",
      onResult: "invalid",
      note: "the source's joins; an empty list is taken",
   },
};

/** `#(rollup)`'s keys, typed. */
const ROLLUP_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   grain: {
      value: "fields",
      required: true,
      note: "the dimensions to store the measure at",
   },
   name: {
      value: "string",
      note: "`[container.]prefix`: the container places the table, the prefix names it",
   },
   storage: {
      refusedAs: "storage-retired",
      note: "retired; an empty value is `rollup-invalid`",
   },
   "freshness.window": FRESHNESS_WINDOW_KEY,
   "freshness.max": FRESHNESS_MAX_KEY,
   "freshness.fallback": FRESHNESS_FALLBACK_KEY,
};

/** `#(extract)`'s keys, typed. */
const EXTRACT_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   into: {
      value: "table",
      required: true,
      note: "`<connection>.<table>`, exactly two plain names",
   },
   refresh: { value: ["full", "incremental"] },
   watermark: { value: "column", needs: INCREMENTAL },
   merge_key: {
      value: "columns",
      needs: { ...INCREMENTAL, watermark: '"<column>"' },
      note: "one column: a list of more than one is `extract-merge-key-invalid`",
   },
   lookback: {
      value: "duration-or-number",
      needs: { ...INCREMENTAL, watermark: '"<column>"' },
      note: "a number over a numeric watermark",
   },
   "freshness.window": FRESHNESS_WINDOW_KEY,
   "freshness.max": FRESHNESS_MAX_KEY,
   query_metadata: { value: "properties" },
};

/** `#(index)`'s keys, typed. */
const INDEX_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   refresh: {
      value: ["full", "incremental"],
      refusedAs: "freshness-key-unknown",
   },
   "freshness.window": FRESHNESS_WINDOW_KEY,
   "freshness.fallback": {
      value: ["live", "refuse"],
      refusedAs: "freshness-fallback-not-allowed",
   },
};

/** A key the `#@` route no longer reads on a view or a named query. */
const PERSIST_RETIRED: KeySpec = {
   refusedAs: "persist-retired-key",
   note: "on a view or a named query; on a source the whole line is `persist-retired`",
};

/** The `#@` route's keys, typed. */
const PERSIST_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   persist: {
      value: "flag",
      refusedAs: "persist-retired",
      note: "`#@ -persist`, a deletion, writes nothing and stays valid: it opts a reader out",
   },
   name: PERSIST_RETIRED,
   storage: PERSIST_RETIRED,
   refresh: PERSIST_RETIRED,
   watermark: PERSIST_RETIRED,
   merge_key: PERSIST_RETIRED,
   lookback: PERSIST_RETIRED,
   "freshness.window": PERSIST_RETIRED,
   "freshness.max": PERSIST_RETIRED,
   "freshness.fallback": PERSIST_RETIRED,
   query_metadata: PERSIST_RETIRED,
};

/** `#(dbmeta)`'s keys, typed. */
const DBMETA_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   description: {
      value: "string",
      required: true,
      note: "the database's description of the table or column, quoted text that does not read the environment; anything else is `dbmeta-bad-value`; a key under it is `dbmeta-unknown-key`",
   },
};

/** `#(column)`'s keys, typed. */
const COLUMN_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   compare: { value: ["exact"] },
};

/** `#(filter)`'s keys, typed. */
const FILTER_KEY_TYPES: Readonly<Record<string, KeySpec>> = {
   dimension: {
      value: "column",
      required: true,
      unchecked: true,
      note: "a dimension of the source",
   },
   type: {
      value: ["equal", "in", "like", "greater_than", "less_than"],
      required: true,
   },
   name: {
      value: "string",
      unchecked: true,
      note: "the dimension's name, by default",
   },
   implicit: { value: "flag" },
   required: { value: "flag", note: "never `required=true`" },
};

/**
 * The routes Publisher reads, keyed by route: the bracketed app routes it
 * owns, the routes it reserves for what is not built yet, and the Malloy
 * routes it reads directives from (`@`, `!`, and `""` for MOTLY tags).
 * `docs/annotation-reference.md` is generated from this table
 * (`bun run generate-annotation-reference`).
 */
export const PUBLISHER_ROUTES: Readonly<Record<string, RouteSpec>> = {
   // A gate on a query, a field or the model is refused by the gate check
   // itself (`assertNoMisplacedAuthorizeAnnotations`).
   authorize: {
      payload: "expression",
      governs: "access",
      attachesTo: ["source"],
      grammar: GATE_GRAMMAR,
   },
   access_filter: {
      payload: "expression",
      governs: "access",
      attachesTo: ["source"],
      grammar: GATE_GRAMMAR,
   },
   classification: {
      payload: "list",
      governs: "classification",
      attachesTo: FIELD_PLACEMENTS,
      grammar:
         'A quoted class or a quoted, comma-separated list of classes: `"phi.direct_identifier"`, `["phi.direct_identifier", "gdpr.personal"]`.',
   },
   carries: {
      payload: "list",
      governs: "classification",
      attachesTo: ["source", "join"],
      grammar:
         'A quoted, comma-separated list of the classes the source may expose: `["phi.clinical", "none"]`.',
   },
   secure: {
      payload: "none",
      governs: "access",
      attachesTo: ["given"],
      grammar: "None: the route alone marks the given secure.",
   },
   index: {
      payload: "tag",
      governs: "none",
      attachesTo: ["dimension"],
      grammar:
         'MOTLY tag properties, written `#(index)` exactly, on a line of its own. `refresh` is `"full"` or `"incremental"`; `freshness.window` and `freshness.fallback` as on `#(materialize)`. A bare word (`#(index) primary_key`), another note on the same line, or a value its key does not take fails the load as `index-invalid`.',
      summary:
         "MOTLY tag properties, written `#(index)` exactly, on a line of its own. Publisher reports `freshness.window` as the dimension's `indexPolicy` and acts on it nowhere. A bare word (`#(index) primary_key`), another note on the same line, or a value its key does not take fails the load as `index-invalid`; over a source with a stored table, any key fails as `freshness-key-on-follower`.",
      keyTypes: INDEX_KEY_TYPES,
      keys: INDEX_KEYS,
      groups: INDEX_GROUPS,
      // Package-level knobs a dimension may not set.
      retiredKeys: {
         sharing: "set materialization.scope in publisher.json",
         schedule: "set materialization.schedule in publisher.json",
      },
   },
   // `#(index)`'s retired spelling, registered so every note on it fails
   // the load (service/core/annotations/index_note.ts) with the rewrite to `#(index)`.
   index_values: {
      payload: "tag",
      governs: "none",
      attachesTo: ["dimension"],
      grammar: "Retired: write `#(index)`.",
      keys: INDEX_KEYS,
      groups: INDEX_GROUPS,
      aliasOf: "index",
      retired: true,
   },
   dbmeta: {
      payload: "tag",
      governs: "none",
      attachesTo: ["source", "query", ...FIELD_PLACEMENTS],
      grammar:
         "MOTLY tag properties. `description` a quoted string, the database's description of the table or column. A connection with `dbmeta` on writes it.",
      summary: "MOTLY tag properties. A connection with `dbmeta` on writes it.",
      keyTypes: DBMETA_KEY_TYPES,
      keys: DBMETA_KEYS,
   },
   doc: {
      payload: "prose",
      governs: "none",
      attachesTo: EVERY_PLACEMENT,
      grammar: `${PROSE_GRAMMAR} The one description of what it sits on, a given's helper text included: retrieval, the Console and a report's controls read it. On a given, the deprecated \`#(description=…)\` and \`# description=\` warn as \`description-deprecated\`, with the rewrite to \`#(doc)\`, and are read when there is no \`#(doc)\` until 0.33.0 refuses a new publish with them (a version already published keeps loading). A near miss (\`#(docs)\`, \`#(doc "…")\`, \`# (doc)\`) is not read, and warns with the whole line to write.`,
   },
   // Report prose only, at the model level (a `##|(markdown) name` block).
   // On a source, a query or a given it is no description: `#(doc)` is.
   markdown: {
      payload: "prose",
      governs: "none",
      attachesTo: ["model"],
      grammar: `${PROSE_GRAMMAR} Markdown, shown as a report's prose: a model-level \`##|(markdown) name\` block. On a source, a query or a given it is read by nothing and warns as \`markdown-misplaced\`, with the rewrite to \`#(doc)\`, the one description, until 0.33.0 refuses a new publish with it (a version already published keeps loading).`,
      misplacedAs: "doc",
      detachedFrom: ["source", "query", "given"],
      // 0.33.0 refuses a new publish with it.
      detachedEnforcement: "warn",
   },
   // The report prose spelling `(markdown)` replaced, read only as a
   // floating `##(text)` note. Retired: a note on it fails the load.
   text: {
      payload: "prose",
      governs: "none",
      attachesTo: ["model"],
      grammar: `${PROSE_GRAMMAR} Markdown, shown as a report's prose.`,
      aliasOf: "markdown",
      replacedBy:
         "write `(markdown)` in place of `(text)`, at the same level, where `#(markdown)` is read; on a source, a field, a query or a given, write `(doc)`, the one description; remove the note on a query's output field",
      deprecation: "fail",
   },
   "@": {
      payload: "tag",
      governs: "none",
      attachesTo: ["source", "query", "view", "measure"],
      directives: {
         persist: ["source", "query", "view"],
      },
      grammar:
         "MOTLY tag properties: Malloy's `persist` directive. A positive `#@ persist` an author writes, on a source, a view or a named query, fails the load as `persist-retired`, its rewrite the `#(materialize)` line carrying the same keys (a line on a view or a named query that writes one of Publisher's keys, `name=`, `refresh=`, `freshness.*`, `watermark=`, `merge_key=`, `lookback=` or `query_metadata`, fails as `persist-retired-key`). `#@ -persist` stays valid: it opts a reader out. The retired `preaggregate` directive (`#@ preaggregate`, `#@ -preaggregate`) fails the load as `preaggregate-retired`, with the `#(rollup)` line to write instead.",
      summary:
         "MOTLY tag properties: Malloy's `persist` directive. A positive `#@ persist` an author writes, on a source, a view or a named query, fails the load as `persist-retired`, its rewrite the `#(materialize)` line carrying the same keys; on a view or a named query, each of Publisher's keys it writes also fails as `persist-retired-key`. The retired `preaggregate` directive (`#@ preaggregate`, `#@ -preaggregate`) fails the load as `preaggregate-retired`, with the `#(rollup)` line to write instead.",
      keyTypes: PERSIST_KEY_TYPES,
      keys: PERSIST_KEYS,
      groups: FRESHNESS_GROUP,
      retiredKeys: {
         sharing: SHARING_RETIRED,
         schedule: SCHEDULE_RETIRED,
         partition: PARTITION_RETIRED,
         realization:
            "remove it: every table is built by CREATE TABLE AS SELECT",
      },
   },
   // On a view or named query it stores the result, as `#@ persist` there
   // does (`plan/materialize_result.ts`).
   materialize: {
      payload: "tag",
      governs: "none",
      attachesTo: ["source", "query", "view"],
      grammar:
         'MOTLY tag properties. `name` a quoted table name; `refresh` `"incremental"`; `watermark` a column; `merge_key` a column or a list of columns; `lookback` how late a row may arrive (`"2d"`, `"48h"`); `freshness.window` a whole number and a unit (`s`, `m`, `h`, `d`, `w`); `freshness.max` the bound, a duration as the window is written (default twice the window), read from this declaration only; `freshness.fallback` `live` or `refuse`, what the source answers past the bound (the retired `stale_ok` and `fail` fail the load); `inline` a list of the source\'s joins; `storage` retired: on a source it fails the load as `storage-retired`, naming the `#(extract)` to write. On a view or a named query it stores the result, as `#@ persist` there does: `name`, `freshness` and `query_metadata` are read; `inline=` and the incremental keys are `materialize-view-invalid` or `materialize-query-invalid`, and `storage=` is `materialize-retired-key`.',
      summary:
         "MOTLY tag properties. On a view or a named query it stores the result, as `#@ persist` there did: the keys marked so below are refused there, as `materialize-view-invalid` or `materialize-query-invalid`, or `materialize-retired-key`.",
      keyTypes: MATERIALIZE_KEY_TYPES,
      keys: MATERIALIZE_KEYS,
      groups: FRESHNESS_GROUP,
      retiredKeys: {
         sharing: SHARING_RETIRED,
         schedule: SCHEDULE_RETIRED,
         partition: PARTITION_RETIRED,
      },
   },
   // A rollup on the source or on a field that is not a measure is refused
   // by the rollup planner itself (`rollup-not-a-measure`).
   rollup: {
      payload: "tag",
      governs: "none",
      attachesTo: ["measure"],
      grammar:
         "MOTLY tag properties. `grain` a list of the dimensions to store the measure at; `name` the quoted table name, whose container places it; `storage` a destination name; `freshness.window`, `freshness.max` and `freshness.fallback` as on `#(materialize)`. The retired `namespace=`, in any case, fails the load as `rollup-retired-key`, with the `name=` to write.",
      summary:
         "MOTLY tag properties, one declaration per note. The retired `namespace=`, in any case, fails the load as `rollup-retired-key`, with the `name=` to write.",
      keyTypes: ROLLUP_KEY_TYPES,
      keys: ROLLUP_ROUTE_KEYS,
      groups: FRESHNESS_GROUP,
      // Read in any case (plan/rollup_plan.ts, rollup_note.ts), which names
      // the exact `name=` for the rollup's grain.
      retiredKeys: {
         namespace: `write name="<namespace>.by_<grain>" in its place; ${RENAMED_TABLE_RECLAIM}`,
      },
      declarationPerNote: true,
   },
   // `#(rollup)`'s retired spelling, registered so every note on it, and
   // every `#@ preaggregate` line, fails the load as `preaggregate-retired`
   // (service/core/annotations/retired_preaggregate.ts) with the register's generic rewrite.
   preaggregate: {
      payload: "tag",
      governs: "none",
      attachesTo: ["measure"],
      grammar: "Retired: write `#(rollup)`.",
      keys: ROLLUP_ROUTE_KEYS,
      aliasOf: "rollup",
      retired: true,
      groups: FRESHNESS_GROUP,
      replacedBy: "write `#(rollup)` with the same keys",
      deprecation: "fail",
   },
   // An extract anywhere else is refused by the extract scan itself
   // (`extract-invalid`).
   extract: {
      payload: "tag",
      governs: "none",
      attachesTo: ["source", "query", "view"],
      grammar:
         "MOTLY tag properties. `into` the quoted target table; `freshness.window` and `freshness.max` durations; `refresh`, `watermark`, `merge_key`, `lookback` and `query_metadata` as on `#(materialize)`.",
      summary:
         "MOTLY tag properties. An extract is never answered live, so it takes no `freshness.fallback`.",
      keyTypes: EXTRACT_KEY_TYPES,
      keys: EXTRACT_KEYS,
      groups: { freshness: EXTRACT_FRESHNESS_KEYS },
      valueKeys: new Set([
         "into",
         "refresh",
         "watermark",
         "merge_key",
         "lookback",
         "freshness.window",
         "freshness.max",
      ]),
   },
   // How an extract's output column compares. On a source or the model it
   // is misplaced; its own reader checks its keys and its parse.
   column: {
      payload: "tag",
      governs: "none",
      attachesTo: FIELD_PLACEMENTS,
      grammar:
         'MOTLY tag properties. `compare` how an extract\'s output column compares: `"exact"`.',
      summary: "MOTLY tag properties: how an extract's output column compares.",
      keyTypes: COLUMN_KEY_TYPES,
      keys: COLUMN_KEYS,
   },
   // Deprecated, and read by nothing: a marked source is served to agents
   // and retrieval like any other. Every spelling `marksAgentHidden` lists
   // warns `deprecated-agent-hidden` (D3's `agent-hidden-deprecated`) in
   // 0.30.x; 1.0.0 refuses a new publish with it (annotation decision D1).
   "agent-hidden": {
      payload: "none",
      governs: "none",
      attachesTo: ["model", "source"],
      grammar:
         "Deprecated: has no effect and is ignored, so the source (or, as `##(agent-hidden)`, every source the model file declares) appears in agent retrieval and the agent catalog like any other. Warns until 1.0.0 refuses a new publish with it (a version already published keeps loading), with `agent-hidden-deprecated` (its 0.29.0 code) after `deprecated-agent-hidden` in `codes`.",
      replacedBy:
         "remove it. To keep a source from agents, leave it out of the package's `index.malloy` `export { … }` (docs/discovery-and-access.md); a curated-out source is not queryable by name either",
      deprecation: "warn",
      ignored: true,
      failsIn: "1.0.0",
      enforcement: "warn",
   },
   // Deprecated, still read (service/governance/filter.ts): every source declaring one
   // warns `deprecated-filter` (deprecated/lints.ts) with the rewrite to
   // `given:`. A malformed or misplaced note fails the load (annotation
   // decision D1), except the JSON notebook filter-bar setting on a field
   // and a note read as written that the tag parser cannot read, which warn
   // (filterNoteFindings).
   filter: {
      payload: "tag",
      governs: "none",
      attachesTo: ["source"],
      grammar:
         'Deprecated: write `given:` (docs/givens.md). MOTLY tag properties, written above the `source:` statement: `dimension` the dimension to filter, `type` one of `equal`, `in`, `like`, `greater_than`, `less_than`, `name` the filter\'s name (the dimension\'s, by default), and `implicit` and `required`, each a bare flag (`required`, never `required=true`). Keys and flags are read in any case. The JSON form on a field (`#(filter) {"type": "Star"}`) is a notebook filter-bar setting Publisher does not read.',
      summary:
         'Deprecated: write `given:` (docs/givens.md). MOTLY tag properties, written above the `source:` statement. Keys and flags are read in any case. The JSON form on a field (`#(filter) {"type": "Star"}`) is a notebook filter-bar setting Publisher does not read.',
      keyTypes: FILTER_KEY_TYPES,
      keys: new Set(["name", "dimension", "type", "implicit", "required"]),
      replacedBy:
         "declare a `given:` for each filter and read it in the source (docs/givens.md)",
      deprecation: "warn",
   },
   // Deprecated: a notebook's filter panel, which Publisher no longer has.
   // Publisher reads nothing on it.
   filters: {
      payload: "list",
      governs: "none",
      attachesTo: ["model"],
      grammar:
         'Deprecated: a list of `"source.dimension"` names that configured a notebook\'s filter panel. Publisher reads nothing on it.',
      replacedBy:
         "declare a `given:` for each filter and read it in the source, which every report renders as a control (docs/givens.md)",
      deprecation: "warn",
      enforcement: "warn",
   },
   test: RESERVED,
   // dbt and dlt share one route, each tool by its own key (`dbt=`, `dlt=`).
   pipeline: RESERVED,
   contract: RESERVED,
   // The routes `#(pipeline)` replaced while all three were reserved. Read
   // by nothing, so every note on one fails the load as `<route>-retired`,
   // wherever it is written, with the `#(pipeline)` line to write.
   dbt: retiredForPipeline("dbt"),
   ingest: retiredForPipeline("dlt"),
   freshness: FRESHNESS_NOT_READ,
   "!": {
      payload: "tag",
      governs: "none",
      attachesTo: EVERY_PLACEMENT,
      grammar: "Malloy's compiler flags, MOTLY tag properties.",
   },
   "": {
      payload: "tag",
      governs: "none",
      attachesTo: EVERY_PLACEMENT,
      grammar:
         "Malloy's MOTLY tags, read by the renderer, and the tags Publisher owns where they attach (below). On a given every key is Publisher's.",
      ownedTags: OWNED_TAGS,
   },
};

/** The routes that govern access or classification, which a near-miss spelling never escapes. */
const GOVERNANCE_ROUTES: ReadonlySet<string> = new Set(
   Object.entries(PUBLISHER_ROUTES)
      .filter(([, spec]) => spec.governs !== "none")
      .map(([route]) => route),
);

/** Whether `route` governs access or classification ({@link RouteSpec.governs}). */
export function isGovernanceRoute(route: string): boolean {
   return GOVERNANCE_ROUTES.has(route);
}

/**
 * Whether `route` governs access, and not classification
 * ({@link RouteSpec.governs}).
 */
export function isAccessRoute(route: string): boolean {
   return PUBLISHER_ROUTES[route]?.governs === "access";
}

/** The release that acts on a near miss that only warns until then. */
export const NEAR_MISS_ENFORCED_IN = "0.33.0";

/** What `release` does with a harmless note: only a new publish is refused. */
export function newPublishRefused(release: string): string {
   return (
      `${release} refuses a new publish with it, and a version already ` +
      `published keeps loading, with this warning`
   );
}

/** What `release` does with a note an author may take for protection. */
export function everyLoadRefused(release: string): string {
   return `${release} fails the load on it, versions already published included`;
}

/** What to use in place of a word that is no annotation, and what that does. */
interface AccessWordPointer {
   use: string;
   does: string;
}

const USE_CLASSIFICATION: AccessWordPointer = {
   use: "`#(classification)` on a field",
   does: "says which class of data it holds",
};
const USE_CARRIES: AccessWordPointer = {
   use: "`#(carries)` on a source",
   does: "says which classes it may expose",
};
const USE_AUTHORIZE: AccessWordPointer = {
   use: "`#(authorize)` on a source",
   does: "decides whether a caller may query it",
};
const USE_ACCESS_FILTER: AccessWordPointer = {
   use: "`#(access_filter)` on a source",
   does: "decides which of its rows a caller sees",
};
const USE_SECURE: AccessWordPointer = {
   use: "`#(secure)` on a given",
   does: "marks a value the host must set from the verified caller",
};
const USE_INDEX_MODEL: AccessWordPointer = {
   use: "the package's `index.malloy`",
   does: "decides which sources are published",
};

/**
 * Words that sound like an access rule and are no route of Publisher's, each
 * with what to use instead. Most are too far from any route for the near-miss
 * distances to find, so they are listed, folded ({@link foldRouteName}). A
 * word here is never a route or a tag Publisher owns.
 */
const ACCESS_WORDS: Readonly<Record<string, readonly AccessWordPointer[]>> = {
   // What a field is.
   classify: [USE_CLASSIFICATION],
   classified: [USE_CLASSIFICATION],
   sensitive: [USE_CLASSIFICATION],
   confidential: [USE_CLASSIFICATION],
   pii: [USE_CLASSIFICATION],
   phi: [USE_CLASSIFICATION],
   // Who may query a source.
   auth: [USE_AUTHORIZE],
   authz: [USE_AUTHORIZE],
   authorization: [USE_AUTHORIZE],
   authorized: [USE_AUTHORIZE],
   permission: [USE_AUTHORIZE],
   permissions: [USE_AUTHORIZE],
   // Which rows a caller sees.
   rowfilter: [USE_ACCESS_FILTER],
   rowaccess: [USE_ACCESS_FILTER],
   rowlevelsecurity: [USE_ACCESS_FILTER],
   rls: [USE_ACCESS_FILTER],
   // Either.
   access: [USE_AUTHORIZE, USE_ACCESS_FILTER],
   allow: [USE_AUTHORIZE, USE_ACCESS_FILTER],
   deny: [USE_AUTHORIZE, USE_ACCESS_FILTER],
   restrict: [USE_AUTHORIZE, USE_ACCESS_FILTER],
   restricted: [USE_AUTHORIZE, USE_ACCESS_FILTER],
   security: [USE_AUTHORIZE, USE_ACCESS_FILTER, USE_CLASSIFICATION],
   protected: [USE_AUTHORIZE, USE_ACCESS_FILTER, USE_CLASSIFICATION],
   secured: [USE_SECURE, USE_AUTHORIZE, USE_ACCESS_FILTER],
   private: [USE_INDEX_MODEL, USE_AUTHORIZE],
   // Nothing in Publisher does this ({@link MASKING_WORDS}).
   mask: [USE_CLASSIFICATION, USE_CARRIES],
   masked: [USE_CLASSIFICATION, USE_CARRIES],
   redact: [USE_CLASSIFICATION, USE_CARRIES],
};

/** The words that ask for a value to be hidden, which nothing here does. */
const MASKING_WORDS: ReadonlySet<string> = new Set([
   "mask",
   "masked",
   "redact",
]);

/**
 * The advice for a note whose bracketed name is one of {@link ACCESS_WORDS},
 * in any case or spacing, or `undefined`, and whether the word asks for
 * protection (`refused`) rather than only says what class a field is
 * (`#(pii)`, whose one advice is `#(classification)`). A name with a `/`, `.` or `:`
 * (`#(acme/private)`) is another tool's and never matches; nor does a bare tag
 * (`# private`), which is the renderer's.
 */
export function accessWordAdvice(
   text: string,
): { advice: string; refused: boolean } | undefined {
   const note = text.trimStart();
   if (!BRACKETED_NOTE.test(note.replace(/^##/, "#"))) return undefined;
   const opened = INDEX_ROUTE_WORD.exec(note);
   const word = opened?.[1];
   if (opened === null || word === undefined) return undefined;
   const after = note.slice(opened[0].length);
   if (/^[/.:]/.test(after)) return undefined;
   // After a space (`# (private) …`) only a whole bracketed name is one, as
   // the near-miss scan reads it, and `# { private }` is a tag's properties.
   if (routeOfNote(note) === "" && !/^\s*[)\]>]/.test(after)) return undefined;
   const folded = foldRouteName(word);
   if (!Object.hasOwn(ACCESS_WORDS, folded)) return undefined;
   const pointers = ACCESS_WORDS[folded];
   const uses = pointers
      .map(({ use, does }) => `${use}, which ${does}`)
      .join(", or ");
   return {
      advice:
         (MASKING_WORDS.has(folded)
            ? "nothing in Publisher masks a value: "
            : "") +
         `use ${uses}; for another tool's annotation, put the tool's name in ` +
         `it, as in \`#(acme/${word})\``,
      refused: pointers.some((pointer) => pointer !== USE_CLASSIFICATION),
   };
}

/**
 * The word a route's codes are spelled with: `persist` for `#@`, the route
 * an alias spells for an alias, and the route's own name otherwise, its `_`
 * written `-`.
 */
export function routeCodeWord(route: string): string {
   if (route === "@") return "persist";
   // A code is kebab-case: `access-filter-invalid`.
   return (PUBLISHER_ROUTES[route]?.aliasOf ?? route).replaceAll("_", "-");
}

/**
 * Where a note on `route` attaches: where each directive it names attaches
 * (`#@ persist`), else where the route does.
 */
export function attachesToOf(
   route: string,
   text: string,
): { placements: readonly Placement[]; directive?: string } {
   const spec = PUBLISHER_ROUTES[route];
   const named = Object.entries(spec?.directives ?? {}).filter(([directive]) =>
      sigilLineNames(text, route, directive),
   );
   if (named.length === 0) return { placements: spec?.attachesTo ?? [] };
   return {
      placements: [...new Set(named.flatMap(([, placements]) => placements))],
      directive: named.map(([directive]) => directive).join(" "),
   };
}

/** How a route is written: `#@` for a sigil route, `#(name)` for an app route. */
export function routeSpelling(route: string): string {
   return route === "@" || route === "!" || route === ""
      ? `#${route}`
      : `#(${route})`;
}

/**
 * Every key a `#@ persist` line may carry, retired ones included so they get
 * their own message rather than a vaguer "unknown key". The set is closed, as every materialization route's is: anything else is
 * `persist-unknown-key`, which fails the publish and the load, so a new
 * directive needs a Publisher change.
 */
export const RECOGNIZED_PERSIST_KEYS: ReadonlySet<string> = new Set([
   ...PERSIST_KEYS,
   ...Object.keys(PUBLISHER_ROUTES["@"]?.retiredKeys ?? {}),
]);

/**
 * The materialization warning-code taxonomy. The suffix tells the outcome:
 *
 *  - `*-invalid`, `*-unknown-key`, `*-retired-key`, `*-unparseable` and
 *    {@link MATERIALIZATION_TABLE_COLLISION_CODE} name an invalid annotation.
 *    They appear only on a load failure (the publish 4xx and `loadErrors`),
 *    never as a warning on a serving package.
 *  - `*-not-built` names a valid annotation Publisher cannot build here (an
 *    environment, dialect, capacity or governance limit): that item alone is
 *    refused, answers live, and the package loads. Severity `warn`, never
 *    `error`.
 */
export const MATERIALIZE_INVALID_CODE = "materialize-invalid";
export const PERSIST_INVALID_CODE = "persist-invalid";
export const ROLLUP_INVALID_CODE = "rollup-invalid";
/**
 * A second `#(rollup)` line on one measure at a grain (and `name=`) it
 * already declares (annotation decision D1).
 */
export const ROLLUP_MULTI_DECLARATION_CODE = "rollup-multi-declaration";
/** The retired `namespace=` on `#(rollup)`, in any case. */
export const ROLLUP_RETIRED_KEY_CODE = "rollup-retired-key";
export const PERSIST_VIEW_INVALID_CODE = "persist-view-invalid";
export const PERSIST_QUERY_INVALID_CODE = "persist-query-invalid";
export const PERSIST_VIEW_UNPARSEABLE_CODE = "persist-view-unparseable";
export const PERSIST_QUERY_UNPARSEABLE_CODE = "persist-query-unparseable";
export const MATERIALIZE_VIEW_INVALID_CODE = "materialize-view-invalid";
export const MATERIALIZE_QUERY_INVALID_CODE = "materialize-query-invalid";
export const MATERIALIZE_VIEW_UNPARSEABLE_CODE = "materialize-view-unparseable";
export const MATERIALIZE_QUERY_UNPARSEABLE_CODE =
   "materialize-query-unparseable";
/** A valid `#(materialize)` view Publisher refuses alone. */
export const MATERIALIZE_VIEW_NOT_BUILT_CODE = "materialize-view-not-built";
/** A valid `#(materialize)` named query Publisher refuses alone. */
export const MATERIALIZE_QUERY_NOT_BUILT_CODE = "materialize-query-not-built";

/** Two sources an author's `name=` puts on one table. */
export const MATERIALIZATION_TABLE_COLLISION_CODE =
   "materialization-table-collision";
/** A misspelled materialization route or directive (`#(materialise)`). */
export const MATERIALIZATION_NEAR_MISS_CODE = "materialization-near-miss";
/** A valid `#@ persist` source Publisher refuses alone. */
export const PERSIST_NOT_BUILT_CODE = "persist-not-built";
/** A valid `#(materialize)` source Publisher refuses alone. */
export const MATERIALIZE_NOT_BUILT_CODE = "materialize-not-built";
/** A valid rollup, or one measure of it, Publisher refuses alone. */
export const ROLLUP_NOT_BUILT_CODE = "rollup-not-built";

/**
 * A load failure's line: `text` ended with a full stop, then its `[code]`.
 */
export function codedLine(text: string, code: string): string {
   const trimmed = text.trimEnd();
   return `${/[.!?]$/.test(trimmed) ? trimmed : `${trimmed}.`} [${code}]`;
}

/**
 * The codes of a load failure's {@link codedLine}s, in order, each once: what
 * a `loadErrors` entry carries as `codes`, so a client never parses the
 * message for them.
 */
export function codesOfLines(text: string): string[] {
   const codes = [...text.matchAll(/ \[([a-z][a-z0-9-]*)\]$/gm)].map(
      (m) => m[1],
   );
   return [...new Set(codes)];
}

/**
 * Load-failure messages joined into one, as `loadErrors` and a stale entry
 * compose them: with a space, except after a part whose last line is a
 * {@link codedLine}, which keeps its line so {@link codesOfLines} still finds
 * its code wherever the part lands.
 */
export function joinLoadMessages(parts: readonly string[]): string {
   return parts
      .filter((part) => part !== "")
      .reduce(
         (joined, part) =>
            joined === ""
               ? part
               : `${joined}${/ \[[a-z][a-z0-9-]*\]$/.test(joined) ? "\n" : " "}${part}`,
         "",
      );
}

/** One diagnostic about an annotation, with its outcome under the outcome rule. */
export interface AnnotationFinding {
   route: string;
   /**
    * `malformed`: it cannot be read as written (an invalid annotation), and
    * fails the publish and the load. `unservable`: well-formed but not
    * honoured here; a coded warning, served live. `deprecated`: still read,
    * with its rewrite.
    */
   outcome: "malformed" | "unservable" | "deprecated";
   /** Stable, for counting and for clients: `persist-unknown-key`. */
   code: string;
   /** Every code of a finding that has more than one, `code` first. */
   codes?: readonly string[];
   /**
    * For an `unservable` finding that is a refusal: its bounded
    * `RefusedSource.reason` (`table_name_collision`), carried as the
    * package warning's `reason`.
    */
   reason?: string;
   message: string;
   /** The fix, when there is one. */
   rewrite?: string;
   /** For a retired key: the key. */
   key?: string;
   /** The key was written inside the `persist` key (`#@ persist { … }`). */
   nested?: true;
   /** The source or field the annotation is on. */
   subject?: string;
   at?: DocumentLocation;
}

/**
 * A route's tag, read without the server's environment (see `parseRouteTag`),
 * and a finding for each top-level key the route does not accept or has
 * retired. Both are `malformed`, which fails the publish and the load: every
 * route's key set is closed.
 */
export function readRouteTag(
   annotations: Annotations,
   route: string,
   /** The keys to accept, when narrower than the route's (a persist source's). */
   keys?: ReadonlySet<string>,
): {
   tag: Tag;
   /** The parse's own messages: an `error` means the payload does not parse. */
   log: LogMessage[];
   findings: AnnotationFinding[];
} {
   const { tag, log } = parseRouteTag(annotations, route);
   const spec = PUBLISHER_ROUTES[route];
   const accepted = keys ?? spec?.keys;
   const findings: AnnotationFinding[] = [];
   const spelled = routeSpelling(route);
   const retiredKeyCode = `${route === "@" ? "persist" : route}-retired-key`;
   if (accepted) {
      const unread = unreadRouteKeys(tag, route, { keys: accepted });
      const unknown = ({ path, near }: UnreadKey): AnnotationFinding => ({
         route,
         // Every route's key set is closed: a typo (`nmae=`) would otherwise
         // build under a defaulted name.
         outcome: "malformed",
         code: `${routeCodeWord(route)}-unknown-key`,
         message: `\`${path}=\` is not a key \`${spelled}\` reads, so it does nothing${didYouMean(route, near)}`,
      });
      for (const [key] of tag.entries()) {
         const retired = retiredRewrite(spec, key);
         if (retired !== undefined) {
            // Deleting a retired key (`-sharing`) declares nothing.
            if (!tag.has(key)) continue;
            findings.push({
               route,
               outcome: "malformed",
               code: retiredKeyCode,
               message: `\`${key}=\` is no longer read on \`${spelled}\``,
               rewrite: retired,
               key,
            });
            continue;
         }
         const top = unread.find((u) => !u.group && u.path === key);
         if (top) findings.push(unknown(top));
      }
      // A value the publisher cannot read is invalid, on `#@ persist` as on
      // every route that takes the group (`#(materialize)` and the rollup
      // routes check theirs where they are planned).
      const group = accepted.has("freshness")
         ? routeGroup(tag, "freshness")
         : undefined;
      const problem =
         route === "@" && group ? freshnessValueProblem(group) : undefined;
      if (problem !== undefined) {
         findings.push({
            route,
            outcome: "malformed",
            code: PERSIST_INVALID_CODE,
            message: `\`#@ persist\` ${problem}`,
         });
      }
      for (const u of unread) if (u.group) findings.push(unknown(u));
   }
   return { tag, log, findings };
}

/** A key a route's key sets leave unread, with the accepted key it is nearest. */
interface UnreadKey {
   /** `nmae`, or `freshness.windw` for a key in a group. */
   path: string;
   /** The accepted key within edit distance 2, spelled as `path` is. */
   near?: string;
   /** The group the key is in (`freshness`), for a key in one. */
   group?: string;
   /** The value key it is written under (`refresh`), for a key under one. */
   under?: string;
}

/**
 * The keys `tag` writes that `route` does not read, in the order written: each
 * top-level key outside its key set (or `keys`, when narrower), then each
 * key in one of its groups (`freshness`) outside the group's set, then each
 * key written under one of its value keys (`refresh.extra=`). A retired
 * key is not one: it has its own finding. Every route's readers ask this
 * here, and word their findings themselves.
 *
 * The one `-key` policy: a deletion is written like a key. Deleting a key
 * the route reads, or has retired, declares nothing and is not reported;
 * deleting any other key is reported as the unknown key it names.
 */
export function unreadRouteKeys(
   tag: Tag,
   route: string,
   {
      keys,
      countOldForms = false,
   }: {
      /** The keys to accept, when narrower than the route's. */
      keys?: ReadonlySet<string>;
      /**
       * Count an old key form (`queryMetadata`), which the old-key-form check
       * otherwise reports with its rewrite.
       */
      countOldForms?: boolean;
   } = {},
): UnreadKey[] {
   const spec = PUBLISHER_ROUTES[route];
   const accepted = keys ?? spec?.keys;
   if (!accepted) return [];
   const written = (t: Tag) => [...t.entries()].map(([key]) => key);
   const out: UnreadKey[] = [];
   for (const key of written(tag)) {
      if (accepted.has(key) || retiredRewrite(spec, key) !== undefined)
         continue;
      if (!countOldForms && OLD_FORM_KEYS.has(key)) continue;
      out.push({ path: key, near: nearestKey(key, accepted) });
   }
   for (const [name, groupKeys] of Object.entries(spec?.groups ?? {})) {
      if (!accepted.has(name)) continue;
      const group = routeGroup(tag, name);
      if (!group) continue;
      for (const key of written(group)) {
         if (groupKeys.has(key)) continue;
         const near = nearestKey(key, groupKeys);
         out.push({
            path: `${name}.${key}`,
            group: name,
            ...(near ? { near: `${name}.${near}` } : {}),
         });
      }
   }
   for (const under of spec?.valueKeys ?? []) {
      const value = routeGroup(tag, ...under.split("."));
      if (!value || !tag.has(...under.split("."))) continue;
      for (const key of written(value)) {
         out.push({ path: `${under}.${key}`, under });
      }
   }
   return out;
}

/**
 * The findings on one persist source's `#@` route: a retired key
 * (malformed) and an unknown key (unservable). A line that does not parse is
 * reported from Malloy's build log ({@link persistUnparseableFinding}). Each
 * names the source in `subject`, and its model in `model` when known.
 */
export function persistAnnotationFindings(
   annotations: Annotations,
   subject: string,
   model?: string,
   {
      incremental = false,
      subjectKind = "source",
      materializeTag,
   }: {
      incremental?: boolean;
      subjectKind?: "source" | "query";
      /**
       * The keys of the `#(materialize)` line the planner reads a source's
       * `#@ persist` as (`materializeNotes`): what a deprecation's rewrite
       * writes.
       */
      materializeTag?: Tag;
   } = {},
): PackageAnnotationFinding[] {
   return [
      ...readRouteTag(annotations, "@", RECOGNIZED_PERSIST_KEYS).findings,
      ...persistKeysRetiredFindings(annotations, subjectKind, materializeTag),
   ].map((finding) => {
      // On an incremental source a typo'd `merge_key=` has a quiet cost:
      // the delta is applied by range replace instead of by row identity.
      const consequence =
         incremental && finding.code === "persist-unknown-key"
            ? "; on this incremental source a misspelled merge_key= leaves its delta applied by range replace instead of by row identity"
            : "";
      return {
         ...finding,
         message: `#@ persist ${subjectKind} "${subject}": ${finding.message}${consequence}`,
         subject,
         ...(model ? { model } : {}),
      };
   });
}

/** The keys `#@ persist` carried for Publisher, now read on `#(materialize)` only. */
const PERSIST_PUBLISHER_KEYS: ReadonlySet<string> = new Set(
   [...PERSIST_KEYS].filter((k) => k !== "persist" && k !== "storage"),
);

/**
 * One MOTLY value as an author writes it, reading back as the same type: a
 * quoted string, a bare number, `@true`, a date as `@<ISO instant>`.
 */
function motlyScalar(value: unknown): string {
   if (typeof value === "number") return String(value);
   if (typeof value === "boolean") return value ? "@true" : "@false";
   if (value instanceof Date) return `@${value.toISOString()}`;
   return quoteString(String(value));
}

/**
 * `tag`'s properties as `key="value"` assignments, a group's as
 * `group.key="value"`, a flag with no value as its bare name.
 */
/**
 * `tag`'s Publisher keys in `order`'s key order, then any `order` does not
 * hold. A retired or unknown key is not carried, as the chain's own carry
 * leaves it out.
 */
function inWrittenOrder(tag: Tag, order: Tag): Tag {
   const keys = Object.keys(tag.properties ?? {}).filter((k) =>
      PERSIST_PUBLISHER_KEYS.has(k),
   );
   const first = Object.keys(order.properties ?? {}).filter((k) =>
      keys.includes(k),
   );
   const properties = Object.fromEntries(
      [...first, ...keys.filter((k) => !first.includes(k))].map((k) => [
         k,
         (tag.properties ?? {})[k],
      ]),
   );
   return new Tag({ properties } as ConstructorParameters<typeof Tag>[0]);
}

function motlyAssignments(tag: Tag, prefix = ""): string[] {
   const out: string[] = [];
   for (const [key, value] of tag.entries()) {
      const path = prefix ? `${prefix}.${key}` : key;
      const eq = value.getEq();
      if (Array.isArray(eq)) {
         out.push(
            `${path}=[${eq.map((i) => motlyScalar(i.getEq())).join(", ")}]`,
         );
      } else if (eq !== undefined) {
         out.push(`${path}=${motlyScalar(eq)}`);
      } else if (!value.hasProperties()) {
         // A flag with no value (`query_metadata`) is written as it was.
         out.push(path);
      }
      if (value.hasProperties()) out.push(...motlyAssignments(value, path));
   }
   return out;
}

/** A positive `#@ persist` an author writes: it fails the load. */
export const PERSIST_RETIRED_CODE = "persist-retired";

/**
 * A positive `#@ persist` an author writes on a source, a view or a named
 * query, with no Publisher key on it: it fails the load as
 * {@link PERSIST_RETIRED_CODE}, its rewrite the `#(materialize)` line.
 * `#@ -persist` stays valid and is never reported, and neither is a line
 * Publisher generates: only an author's notes are read. A line that writes a
 * Publisher key is {@link persistKeysRetiredFindings}.
 */
export function persistRetired(
   position: "source" | "view" | "query",
   /** The `#@ persist` line's location, when the note carries one. */
   at?: DocumentLocation,
): AnnotationFinding {
   const on =
      position === "source"
         ? "a source"
         : position === "view"
           ? "a view"
           : "a named query";
   return {
      route: "@",
      outcome: "malformed",
      code: PERSIST_RETIRED_CODE,
      message: `\`#@ persist\` on ${on} is no longer read: write \`#(materialize)\``,
      rewrite:
         position === "source"
            ? "write `#(materialize)` in place of the `#@ persist` line (`#@ -persist` stays valid). A query-shaped source then rebuilds once: the same table name and answers, under a new entity id, and a source whose own `where:` reads no given stores only the rows it admits (docs/materialization-migration.md)"
            : "write `#(materialize)` in place of the `#@ persist` line (`#@ -persist` stays valid)",
      ...(at ? { at } : {}),
   };
}

/**
 * A `#@ persist` line that writes a Publisher key (`name=`, `refresh=`,
 * `freshness.*`, the incremental keys, `query_metadata`) as one finding whose
 * rewrite is the `#(materialize)` line carrying the same keys. On a view or a
 * named query it is `persist-retired-key`; on a source it is
 * {@link PERSIST_RETIRED_CODE}. Each fails the load. A bare `#@ persist` is
 * {@link persistRetired}; a line Publisher generates is never
 * read: only an author's notes are read here. `storage=` on a
 * view or a named query is `persist-retired-key` too, its rewrite an
 * `#(extract)` line; on a source it is `storage-retired`
 * (extracts/storage_rewrite.ts).
 *
 * A key inside `persist { … }` is never read as a declaration. On a source it
 * is an old key form (old_key_forms.ts), which fails the load with its own
 * rewrite. On a view or a named query it is read here, the one place: a
 * Publisher key there is carried into the `persist-retired-key` rewrite, a
 * retired key is `persist-retired-key` and any other is `persist-unknown-key`.
 */
export function persistKeysRetiredFindings(
   annotations: Annotations,
   position: "source" | "view" | "query",
   /**
    * On a source, the keys of the `#(materialize)` line the planner reads it
    * as: the rewrite writes these, never a key the source only inherits from
    * a base that is not its own (a base's `name=`).
    */
   materializeTag?: Tag,
): AnnotationFinding[] {
   let tag: Tag;
   try {
      tag = parseRouteTag(annotations, "@").tag;
   } catch {
      return [];
   }
   if (!tag.has("persist")) return [];
   const nested =
      position === "source" ? undefined : routeGroup(tag, "persist");
   // `storage=` on a result is retired, as on `#(materialize)` there.
   const storage: AnnotationFinding[] =
      position !== "source" && (tag.has("storage") || !!nested?.has("storage"))
         ? [
              {
                 route: "@",
                 outcome: "malformed",
                 code: "persist-retired-key",
                 message: `\`storage=\` is not read on \`#@ persist\` on a ${position === "view" ? "view" : "named query"}`,
                 rewrite:
                    'write `#(extract) into="<connection>.<table>"` in place of the `#@ persist` line to copy the result into a managed database: storage= is retired, and a view or named query never stores into a destination',
                 key: "storage",
              },
           ]
         : [];
   const nestedKeys = nested ? nestedPersistKeyFindings(nested) : [];
   const carried = new Tag({});
   for (const from of [tag, nested]) {
      for (const [key, value] of from?.entries() ?? []) {
         // A deletion (`#@ -name`) writes no key to move.
         if (PERSIST_PUBLISHER_KEYS.has(key) && from?.has(key)) {
            carried.properties = { ...carried.properties, [key]: value };
         }
      }
   }
   const keys = Object.keys(carried.properties ?? {});
   if (keys.length === 0) return [...storage, ...nestedKeys];
   // malloy-text: key names and a rewrite shown in a finding's message, never compiled
   const named = keys.map((k) => `\`${k}\``).join(", ");
   const line = `#(materialize) ${motlyAssignments(
      position === "source" && materializeTag
         ? inWrittenOrder(materializeTag, carried)
         : carried,
   ).join(" ")}`.trimEnd();
   if (position === "source") {
      // An old key form on the line (`queryMetadata`, a retired spelling)
      // fails the load with its own `#(materialize)` rewrite
      // (old_key_forms.ts): that finding stands alone.
      const oldForm = annotations.texts("@").some(
         (text) =>
            oldKeyForms({
               route: "@",
               payload: payloadOfNote(text),
               placement: "field",
            }).length > 0,
      );
      if (oldForm) return [];
      return [
         {
            route: "@",
            outcome: "malformed",
            code: PERSIST_RETIRED_CODE,
            message: `\`#@ persist\` on a source is no longer read, nor its ${named}: Publisher's keys are written on \`#(materialize)\``,
            rewrite: `write \`${line}\` in place of the \`#@ persist\` line. A query-shaped source then rebuilds once: the same table name and answers, under a new entity id, and a source whose own \`where:\` reads no given stores only the rows it admits (docs/materialization-migration.md)`,
            key: keys[0],
         },
      ];
   }
   return [
      ...storage,
      ...nestedKeys,
      {
         route: "@",
         outcome: "malformed",
         code: "persist-retired-key",
         message: `\`#@ persist\` no longer reads ${named}: Publisher's keys are written on \`#(materialize)\``,
         rewrite: `write \`${line}\` in place of the \`#@ persist\` line (\`#@ -persist\` stays valid)`,
         key: keys[0],
      },
   ];
}

/** The `persist { … }` keys {@link persistKeysRetiredFindings} carries into its rewrite: Publisher's own. */
const NESTED_PERSIST_KEYS: ReadonlySet<string> = new Set(
   [...PERSIST_KEYS].filter((k) => k !== "persist"),
);

/**
 * A retired or unknown key inside a view's or a named query's
 * `persist { … }`: each fails the load.
 */
function nestedPersistKeyFindings(nested: Tag): AnnotationFinding[] {
   const spec = PUBLISHER_ROUTES["@"];
   const out: AnnotationFinding[] = [];
   for (const [key] of nested.entries()) {
      const retired = retiredRewrite(spec, key);
      if (retired !== undefined) {
         if (!nested.has(key)) continue;
         out.push({
            route: "@",
            outcome: "malformed",
            code: "persist-retired-key",
            message: `\`${key}=\` is no longer read on \`#@ persist { … }\``,
            rewrite: retired,
            key,
            nested: true,
         });
      } else if (!NESTED_PERSIST_KEYS.has(key) && !OLD_FORM_KEYS.has(key)) {
         const near = nearestKey(key, NESTED_PERSIST_KEYS);
         out.push({
            route: "@",
            outcome: "malformed",
            code: "persist-unknown-key",
            message: `\`${key}=\` is not a key \`#@ persist { … }\` reads, so it does nothing${didYouMean("@", near)}`,
            nested: true,
         });
      }
   }
   return out;
}

/**
 * The likely intended key, as an unknown-key finding suggests it. On the
 * `#@` route Publisher's keys are written on `#(materialize)`, so the
 * suggestion names that line, never a deprecated `#@ persist` key.
 */
function didYouMean(route: string, near: string | undefined): string {
   if (!near) return "";
   // `storage=` is retired on `#@`: its replacement is an extract.
   if (route === "@" && near === "storage") {
      return ' (to copy the result into a managed database, write `#(extract) into="<connection>.<table>"` in place of the `#@ persist` line)';
   }
   if (route === "@" && PERSIST_PUBLISHER_KEYS.has(near.split(".")[0])) {
      return ` (did you mean \`#(materialize) ${near}=\`? Publisher's keys are written on \`#(materialize)\`, in place of the \`#@ persist\` line)`;
   }
   return ` (did you mean \`${near}=\`?)`;
}

/**
 * What to write instead of `key` when `spec` retires it, or undefined. An own
 * key only: `constructor=` or `toString=` is an unknown key, never one
 * inherited from `Object.prototype`.
 */
function retiredRewrite(
   spec: RouteSpec | undefined,
   key: string,
): string | undefined {
   const retired = spec?.retiredKeys;
   return retired && Object.hasOwn(retired, key) ? retired[key] : undefined;
}

/**
 * The accepted key within edit distance 2 of `key`, closest first, or
 * undefined: the likely intended spelling of an unknown key.
 */
export function nearestKey(
   key: string,
   accepted: ReadonlySet<string>,
): string | undefined {
   let best: { key: string; distance: number } | undefined;
   for (const candidate of [...accepted].sort(byCodepoint)) {
      const distance = editDistance(key.toLowerCase(), candidate.toLowerCase());
      if (distance <= 2 && (!best || distance < best.distance)) {
         best = { key: candidate, distance };
      }
   }
   return best?.key;
}

/** Levenshtein distance between two short strings. */
export function editDistance(a: string, b: string): number {
   let previous = Array.from({ length: b.length + 1 }, (_, j) => j);
   for (let i = 1; i <= a.length; i++) {
      const current = [i];
      for (let j = 1; j <= b.length; j++) {
         current[j] = Math.min(
            (previous[j] ?? 0) + 1,
            (current[j - 1] ?? 0) + 1,
            (previous[j - 1] ?? 0) + (a[i - 1] === b[j - 1] ? 0 : 1),
         );
      }
      previous = current;
   }
   return previous[b.length] ?? 0;
}

/**
 * A finding as a package load carries it: which model it is in, when known,
 * and, for a valid declaration that is not built (`unservable`), the
 * refusal record the build plan lists it under (`refusedSources`).
 */
export type PackageAnnotationFinding = AnnotationFinding & {
   model?: string;
   refused?: RefusalKey;
   /** The source it is about, when the plan keeps it: a published version's target warning. */
   plannedSourceID?: string;
};

/** Where a refused declaration sits in the build plan's `refusedSources`. */
export interface RefusalKey {
   sourceID: string;
   name: string;
   tier: RefusedSource["tier"];
   reason: RefusedSource["reason"];
   /** The mechanism that declared it, when the planner dropped its table before origins are read. */
   origin?: RefusedSource["origin"];
}

/**
 * A `#@` tag Malloy's build walk could not parse. Malloy drops the source from
 * the build entirely, so nothing else records that it was annotated: this is
 * the only trace, and it is malformed: it fails the publish and the load.
 */
export function persistUnparseableFinding(
   entry: { message: string; at?: DocumentLocation },
   model: string,
   /**
    * The planned source the broken line is on, when Malloy still planned it
    * from its other `#@` lines; absent when the source was dropped.
    */
   planned?: { subject: string; line: string },
): PackageAnnotationFinding {
   const message = planned
      ? `#@ persist source "${planned.subject}": the #@ line ` +
        `\`${planned.line.trim()}\` does not parse (${entry.message}), so its ` +
        `directives cannot be read. Fix the line's syntax.`
      : `a #@ annotation does not parse (${entry.message}), so the ` +
        `source it is on cannot be read. Fix the annotation's syntax.`;
   return {
      route: "@",
      outcome: "malformed",
      code: "persist-unparseable",
      message,
      model,
      ...(planned ? { subject: planned.subject } : {}),
      ...(entry.at ? { at: entry.at } : {}),
   };
}

/** A package warning's severity for a finding's outcome: malformed is an error. */
export function findingSeverity(
   finding: Pick<AnnotationFinding, "outcome">,
): "error" | "warn" {
   return finding.outcome === "malformed" ? "error" : "warn";
}

/**
 * Read a list-route payload as a tag value: a quoted string (`"x"`) or a
 * quoted, comma-separated list (`["x", "y"]`), the form every list-valued
 * annotation in Publisher uses (`tiles=[…]`, `# drill { to=[…] }`). Parsed by
 * Malloy's own tag parser, so a malformed list is a parse error with its
 * reason, never a silent split. `values` is a sorted set; `malformed` says
 * what is wrong in the words the load uses.
 */
export function readRouteList(
   route: string,
   content: string,
   { list }: { list: "required" | "optional" },
): { values: string[]; malformed?: string } {
   const trimmed = content.trim();
   const example =
      route === "carries"
         ? '["phi.clinical", "none"]'
         : '"phi.direct_identifier" or ["phi.direct_identifier", "gdpr.personal"]';
   const fault = (why: string) => ({
      values: [] as string[],
      malformed: `has a #(${route}) annotation that ${why}; write ${list === "required" ? "a quoted, comma-separated list" : "a quoted string or a quoted, comma-separated list"}, such as #(${route}) ${example}`,
   });
   if (trimmed === "") return fault("names nothing");
   // An environment reference would be hydrated from the server's own
   // environment by the tag parser; never read one here.
   if (/@env\./.test(trimmed)) return fault("reads the environment");
   const isList = trimmed.startsWith("[");
   if (!isList && !trimmed.startsWith('"')) {
      return fault(`is not quoted ("${trimmed}")`);
   }
   if (!isList && list === "required") return fault("is not a list");
   let parsed: ReturnType<typeof parseAnnotation>;
   try {
      parsed = parseAnnotation(`# v=${trimmed}`);
   } catch (error) {
      return fault(
         `does not parse (${error instanceof Error ? error.message : String(error)})`,
      );
   }
   if (parsed.log.length > 0) {
      return fault(`does not parse (${parsed.log[0]?.message})`);
   }
   const items = isList
      ? parsed.tag.array("v")?.map((item) => item.text())
      : [parsed.tag.text("v")];
   if (!items || items.some((item) => typeof item !== "string")) {
      return fault("holds something other than quoted text");
   }
   const values = tokenSet((items as string[]).map((v) => v.trim()));
   if (values.length === 0) return fault("names nothing");
   if (values.some((v) => v === "")) return fault("names an empty value");
   return { values };
}

const REGEXP_SPECIAL = /[.*+?^${}()|[\]\\]/g;

/** A route name folded for comparison: lower case, no separators. */
export function foldRouteName(name: string): string {
   return name.toLowerCase().replace(/[-_\s]/g, "");
}

/** The two patterns {@link isRouteAttempt} tests, compiled once per name list. */
interface RouteAttemptPatterns {
   /** A malformed-prefix note reaching for a name: `#( doc )`, `#doc`. */
   malformed: RegExp;
   /** A MOTLY payload that is a bracketed name: `# (doc) …`. */
   motly: RegExp;
}

const routeAttemptPatternCache = new Map<string, RouteAttemptPatterns>();

/**
 * {@link isRouteAttempt}'s patterns for `names`, compiled on first use and
 * cached: the load sweep and the near-miss scan test every note against the
 * same few lists. `names` must not be empty (see isRouteAttempt).
 */
export function routeAttemptPatterns(
   names: readonly string[],
): RouteAttemptPatterns {
   const key = names.join("\u0000");
   const cached = routeAttemptPatternCache.get(key);
   if (cached) return cached;
   const words = names
      .map((name) => name.replace(REGEXP_SPECIAL, "\\$&"))
      .join("|");
   const patterns = {
      malformed: new RegExp(
         `^##?\\|?[ \\t]*(?:[([{<][ \\t]*)?(?:${words})`,
         "iu",
      ),
      motly: new RegExp(
         `^[ \\t]*[([{<][ \\t]*(?:${words})[ \\t]*[)\\]}>]`,
         "iu",
      ),
   };
   routeAttemptPatternCache.set(key, patterns);
   return patterns;
}

/**
 * Whether `text` reads as an author reaching for `route`, written as one of
 * `names` (case-insensitive), while Malloy routes it somewhere else, so no
 * reader of `route` ever sees it. Keyed on Malloy's route, so it cannot claim
 * another app's namespace:
 *
 *  - `""` (a MOTLY tag): only when the payload is a bracketed name, as in
 *    `# (doc) …`; an ordinary render tag never matches.
 *  - `undefined` (a malformed prefix): when the text was reaching for one of
 *    the names, as in `#( doc )`, `#(doc)X`, `#doc`.
 *  - any other route: when it is one of the names spelled another way
 *    (`#(Doc)`), never a different word.
 *
 * `names` must not be empty: an empty alternation would match every
 * malformed note. Shared by the gate refusal and the near-miss scan.
 */
export function isRouteAttempt(
   text: string,
   route: string,
   names: readonly string[],
): boolean {
   if (names.length === 0) {
      throw new Error(
         `No near-miss spellings for route \`${route}\`: an empty alternation ` +
            "matches every malformed note.",
      );
   }
   const trimmed = text.trimStart();
   const noted = routeOfNote(trimmed);
   if (noted === route) return false;
   if (noted === undefined) {
      return routeAttemptPatterns(names).malformed.test(trimmed);
   }
   if (noted === "") {
      return routeAttemptPatterns(names).motly.test(payloadOfNote(trimmed));
   }
   const lowered = noted.toLowerCase();
   return names.some((name) => name.toLowerCase() === lowered);
}
