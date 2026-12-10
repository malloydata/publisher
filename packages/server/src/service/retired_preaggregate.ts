// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The retired rollup spellings, `#(preaggregate)` and `#@ preaggregate`. Each
 * fails the load as `preaggregate-retired`, the finding naming the note as written
 * and the exact `#(rollup)` line to write instead.
 *
 * Detected from the note's parsed statements, never from its text: a `#@`
 * note is retired when any key it writes, at any depth and in any case, is
 * `preaggregate` (`#@ preaggregate`, `#@ Preaggregate{grain="a"}`,
 * `#@ preaggregate.grain="a"`, `#@ -preaggregate`); a bracketed note when its
 * route, trimmed and in any case, is `preaggregate` (`#(Preaggregate )`). A
 * `#@` note that does not parse is retired when the word appears outside its
 * quoted strings, so an unreadable one fails closed.
 *
 * The rewrite is built from the parsed keys and values, so a quoted value is
 * carried exactly as written:
 *
 *  - `grain` (a comma-separated string becomes a list), `name`, `namespace`
 *    and every `freshness.*` key carry over one to one, written beside the
 *    directive or inside it (the nested form wins, key by key);
 *  - `storage=`, which `#(rollup)` drops, and a key `#(rollup)` has no
 *    equivalent for are named, and left out;
 *  - a value that reads the environment (`name=@env.TABLE`), or that is no
 *    plain value, is named, to write by hand;
 *  - `#@ -preaggregate`, which cleared the lines above it, is removed.
 */

import type { DocumentLocation } from "@malloydata/malloy";
// A deep import: the statement parser keeps each key as written, a deletion
// included, which the tag the readers see does not (old_key_forms.ts reads
// it the same way).
import { parse } from "@malloydata/motly-ts-parser/build/parser/src/parser";
import type {
   Statement,
   TagValue,
} from "@malloydata/motly-ts-parser/build/parser/src/ast";
import {
   deprecatedRouteCode,
   payloadOfNote,
   payloadsOnRoute,
   publisherRouteOf,
   type AnnotationFinding,
} from "./annotation_reader";
import { annotationValue } from "./malloy_text";
import {
   isPlainNamePath,
   rollupLeafOfGrain,
} from "./materialization/domain/table_name";

/** The retired word, compared in lower case, and the route it is registered as. */
const RETIRED = "preaggregate";

/** `preaggregate-retired`: every note in a retired spelling fails with it. */
export const PREAGGREGATE_RETIRED_CODE = deprecatedRouteCode(RETIRED);

/** The `#@` keys carried onto `#(rollup)` with their value as written. */
const PLACEMENT_KEYS: ReadonlySet<string> = new Set(["name"]);

/**
 * A bracketed route spaced inside its brackets (`#(Preaggregate )`), which
 * the registry routes nowhere: read too, so it fails rather than goes unread.
 */
const SPACED_ROUTE = /^##?\|?\s*[([{<]\s*([A-Za-z_]\w*)\s*[)\]}>]/;

/** A payload wholly in braces: `{preaggregate grain="a"}`. */
const BRACED = /^\s*\{([\s\S]*)\}\s*$/;

/** A block note's closer, which its payload keeps. */
const BLOCK_CLOSER = /\|##?\s*$/;

/** A quoted string, removed before the fail-closed word scan. */
const QUOTED = /"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|`(?:[^`\\]|\\.)*`/g;

/** The retired word as a whole word, in any case. */
const RETIRED_WORD = /(?:^|[^\w])preaggregate(?!\w)/i;

/** A clearing line spaced after its `-`, which the parser refuses. */
const SPACED_CLEAR = /^\s*-\s+preaggregate\s*$/i;

/** The fallback rewrite, for a line whose keys cannot be read. */
const SAME_KEYS =
   'write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`)';

/** One key a note writes, its whole path from the note's top level. */
interface Written {
   path: string[];
   value?: TagValue;
   /** A bare key (`persist`, `-preaggregate`), and whether it deletes. */
   deleted?: boolean;
}

/** A note, read: which retired spelling it is in, and its keys. */
type Retired =
   | { form: "route"; level: "#" | "##"; written: Written[] | undefined }
   | { form: "directive"; written: Written[] | undefined };

/**
 * Whether `text` (a note's full text) is written in a retired rollup
 * spelling.
 */
export function isRetiredPreaggregate(text: string): boolean {
   return readRetired(text) !== undefined;
}

/**
 * The finding for a note written in a retired rollup spelling, or undefined
 * for any other note.
 */
export function retiredPreaggregateFinding(
   text: string,
   at?: DocumentLocation,
): AnnotationFinding | undefined {
   const retired = readRetired(text);
   if (retired === undefined) return undefined;
   const written =
      text
         .trimStart()
         .split(/[\r\n]/, 1)[0]
         ?.trimEnd() ?? "";
   const { why, rewrite } = rewriteOf(retired);
   return {
      route: RETIRED,
      outcome: "malformed",
      code: PREAGGREGATE_RETIRED_CODE,
      message: `\`${written}\` is no longer read: ${why}`,
      rewrite,
      ...(at ? { at } : {}),
   };
}

/** `text` read as a retired spelling, or undefined when it is not one. */
function readRetired(text: string): Retired | undefined {
   const trimmed = text.trimStart();
   const level = trimmed.startsWith("##") ? "##" : "#";
   // The route as the registry reads it: every bracket (`#(…)`, `#[…]`,
   // `#<…>`, `#{…}`), a block note (`#|(…) … |#`), a glued payload.
   const route = publisherRouteOf(trimmed);
   if (route !== undefined && route !== "@") {
      if (route.toLowerCase() !== RETIRED) return undefined;
      const [payload = ""] = payloadsOnRoute([trimmed], route);
      return {
         form: "route",
         level,
         written: statementsOf(payload.replace(BLOCK_CLOSER, "")),
      };
   }
   if (route === undefined) {
      const spaced = SPACED_ROUTE.exec(trimmed);
      if (spaced) {
         if (spaced[1]?.toLowerCase() !== RETIRED) return undefined;
         return {
            form: "route",
            level,
            written: statementsOf(
               trimmed.slice(spaced[0].length).replace(BLOCK_CLOSER, ""),
            ),
         };
      }
   }
   // `#@ …`, `#|@ … |#`, and `#@Preaggregate`, glued, which the registry
   // routes nowhere.
   // Read from the text, not the route, so a glued one fails closed too.
   if (route !== "@" && !trimmed.startsWith("#@")) return undefined;
   const payload = (
      route === "@" ? payloadOfNote(trimmed) : trimmed.slice("#@".length)
   ).replace(BLOCK_CLOSER, "");
   if (!payload.toLowerCase().includes(RETIRED)) return undefined;
   const written = statementsOf(payload);
   if (written === undefined) {
      // Unparseable: fail closed on the word outside quoted strings. A
      // clearing line with a space after its `-` (`#@ - preaggregate`) is
      // still the clearing line.
      const bare = payload.replace(QUOTED, " ");
      if (!RETIRED_WORD.test(bare)) return undefined;
      return {
         form: "directive",
         written: SPACED_CLEAR.test(bare)
            ? [{ path: [RETIRED], deleted: true }]
            : undefined,
      };
   }
   return written.some((w) => w.path.some((k) => k.toLowerCase() === RETIRED))
      ? { form: "directive", written }
      : undefined;
}

/** Every key `payload` writes, or undefined when it does not parse. */
function statementsOf(payload: string): Written[] | undefined {
   const read = (text: string): Written[] | undefined => {
      try {
         const out: Written[] = [];
         flatten(parse(text), [], out);
         return out;
      } catch {
         return undefined;
      }
   };
   // `#@ {preaggregate grain="a"}`: keys in braces, which the parser
   // refuses at the top level, read as the keys inside them.
   const braced = BRACED.exec(payload);
   return read(payload) ?? (braced ? read(braced[1] ?? "") : undefined);
}

function flatten(
   statements: readonly Statement[],
   prefix: string[],
   out: Written[],
): void {
   for (const statement of statements) {
      if (statement.kind === "clearAll") continue;
      const path = [...prefix, ...statement.path];
      if (statement.kind === "define") {
         out.push({ path, deleted: statement.deleted });
         continue;
      }
      if (statement.kind === "setEq" || statement.kind === "assignBoth") {
         out.push({ path, value: statement.value });
      }
      if (statement.properties) flatten(statement.properties, path, out);
   }
}

/** The finding's reason and its rewrite. */
function rewriteOf(retired: Retired): { why: string; rewrite: string } {
   const spelled =
      retired.form === "route" ? "`#(preaggregate)`" : "`#@ preaggregate`";
   const why = spelled + " is retired";
   const written = retired.written;
   if (written === undefined) return { why, rewrite: SAME_KEYS };
   if (
      retired.form === "directive" &&
      written.some(
         (w) => w.deleted === true && w.path.at(-1)?.toLowerCase() === RETIRED,
      )
   ) {
      return {
         why: why + ", and `#(rollup)` lines are not cleared",
         rewrite:
            "remove it, and the `#@ preaggregate` lines above it that it cleared",
      };
   }
   const level = retired.form === "route" ? retired.level : "#";
   const { parts, storage, dropped, byHand, placed, grains } =
      translate(written);
   if (grains.length > 1) {
      return {
         why:
            why +
            ", and it writes two grains, " +
            grains.join(" and ") +
            ", where one line is one rollup",
         rewrite:
            "write one `#(rollup)` line for each grain you meant, each with its own grain=[…]",
      };
   }
   const notes = [
      ...placed,
      ...(retired.form === "route" ? ["`#(rollup)` takes the same keys"] : []),
      ...(storage
         ? [
              "storage= is left out: a rollup is built in its base's own warehouse",
           ]
         : []),
      ...(dropped.length > 0
         ? [
              "`#(rollup)` has no equivalent for " +
                 dropped.join(", ") +
                 ", so the rewrite leaves " +
                 (dropped.length === 1 ? "it" : "them") +
                 " out",
           ]
         : []),
   ];
   if (byHand.length > 0) {
      return {
         why: [
            why,
            ...notes,
            byHand.join(", ") + " cannot be carried over as written",
         ].join("; "),
         rewrite: SAME_KEYS + ", and " + byHand.join(", ") + " written by hand",
      };
   }
   const line = [level + "(rollup)", ...parts].join(" ");
   return { why: [why, ...notes].join("; "), rewrite: `write \`${line}\`` };
}

/**
 * The `#(rollup)` keys `written` translates to, in the order first written,
 * the nested form winning, and what is left out: `storage=`, the keys with
 * no equivalent, and the values to write by hand.
 */
function translate(written: readonly Written[]): {
   parts: string[];
   storage: boolean;
   dropped: string[];
   byHand: string[];
   /** What became of a retired `namespace=`, for the message. */
   placed: string[];
   /** Each distinct grain written, as written into the rewrite. */
   grains: string[];
} {
   const parts = new Map<string, { text: string; nested: boolean }>();
   const dropped = new Set<string>();
   const byHand = new Set<string>();
   let storage = false;
   let grainNames: string[] = [];
   const grainsWritten = new Set<string>();
   let namespace: string | undefined;
   const put = (key: string, text: string, nested: boolean) => {
      const was = parts.get(key);
      if (was === undefined || nested || !was.nested) {
         parts.set(key, { text, nested });
      }
   };
   for (const w of written) {
      const nested = w.path[0]?.toLowerCase() === RETIRED;
      const path = nested ? w.path.slice(1) : w.path;
      const key = path[0];
      // The directive itself (`preaggregate`, `Preaggregate=true`).
      if (key === undefined) continue;
      const shown = path.join(".") + "=";
      if (key === "storage") {
         storage = true;
      } else if (key === "grain" && path.length === 1) {
         const grain = grainOf(w.value);
         if (grain !== undefined) {
            grainNames = grain;
            grainsWritten.add(
               "[" + grain.map(annotationValue).join(", ") + "]",
            );
         }
         if (grain === undefined) byHand.add(shown);
         else
            put(
               key,
               `grain=[${grain.map(annotationValue).join(", ")}]`,
               nested,
            );
      } else if (key.toLowerCase() === "namespace" && path.length === 1) {
         namespace = scalarOf(w.value);
         if (namespace === undefined) byHand.add(shown);
      } else if (
         (PLACEMENT_KEYS.has(key) && path.length === 1) ||
         (key === "freshness" && path.length <= 2)
      ) {
         const value = scalarOf(w.value);
         if (value === undefined) byHand.add(shown);
         else
            put(
               path.join("."),
               `${path.join(".")}=${annotationValue(value)}`,
               nested,
            );
      } else {
         dropped.add(key);
      }
   }
   const placed: string[] = [];
   if (namespace !== undefined) {
      const container = namespace.trim();
      if (parts.has("name")) {
         placed.push(
            "namespace= is retired too, and name= places the table, so the rewrite leaves it out",
         );
      } else if (!isPlainNamePath(container)) {
         byHand.add("namespace=");
      } else {
         put(
            "name",
            "name=" +
               annotationValue(container + "." + rollupLeafOfGrain(grainNames)),
            true,
         );
         placed.push(
            "namespace= is retired too, and is written as name=: a name= leaf cannot spell the readable name namespace= gave the table, so the table is renamed and rebuilt once under the new name, and an auto-run reclaims the old one under the rename rule (docs/materialization.md#the-rename-rule): never after a host-instructed run, nor while another run names it",
         );
      }
   }
   return {
      parts: [...parts.values()].map((p) => p.text),
      storage,
      dropped: [...dropped],
      byHand: [...byHand],
      placed,
      grains: [...grainsWritten],
   };
}

/** A plain value as text, or undefined for none, a reference or `@env.`. */
function scalarOf(value: TagValue | undefined): string | undefined {
   if (value?.kind !== "scalar") return undefined;
   const scalar = value.value;
   switch (scalar.kind) {
      case "string":
      case "date":
         return scalar.value;
      case "number":
      case "boolean":
         return String(scalar.value);
      default:
         return undefined;
   }
}

/**
 * A grain as a list of names: a list as written, or a string split on
 * commas (whitespace around each name dropped, empty entries left out);
 * undefined for a value that is neither.
 */
function grainOf(value: TagValue | undefined): string[] | undefined {
   if (value?.kind === "array") {
      const names = value.elements.map((e) => scalarOf(e.value ?? undefined));
      return names.every((n): n is string => n !== undefined)
         ? names
         : undefined;
   }
   return scalarOf(value)
      ?.split(",")
      .map((part) => part.trim())
      .filter((part) => part.length > 0);
}
