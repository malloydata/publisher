// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Trino type as `DESCRIBE OUTPUT` writes it, parsed: what the describe
 * maps to a DuckDB type (trino_describe.ts) and the build's exact read
 * walks at any depth (materialization/run/trino_origin_read.ts).
 */

/** The words that continue a type's name: `timestamp(3) with time zone`, `interval day to second`. */
const TYPE_WORDS: ReadonlySet<string> = new Set([
   "with",
   "without",
   "time",
   "zone",
   "day",
   "to",
   "second",
   "year",
   "month",
   "precision",
]);

/** A Trino type as `DESCRIBE OUTPUT` writes it, parsed. */
export type TrinoType =
   | {
        readonly kind: "named";
        /** Lower-cased, words joined by one space: `timestamp with time zone`. */
        readonly name: string;
        readonly args: readonly number[];
        readonly text: string;
     }
   | {
        readonly kind: "array";
        readonly element: TrinoType;
        readonly text: string;
     }
   | {
        readonly kind: "map";
        readonly key: TrinoType;
        readonly value: TrinoType;
        readonly text: string;
     }
   | {
        readonly kind: "row";
        readonly fields: readonly {
           readonly name?: string;
           readonly type: TrinoType;
        }[];
        readonly text: string;
     };

/**
 * `text`, a type as Trino writes it (`decimal(12,2)`, `timestamp(3) with
 * time zone`, `row(id bigint, "a b" varchar)`, `array(map(varchar,
 * integer))`), parsed; throws when it does not parse.
 */
export function parseTrinoType(text: string): TrinoType {
   let pos = 0;
   const space = () => {
      while (pos < text.length && /\s/.test(text[pos])) pos++;
   };
   const fail = (): never => {
      throw new Error(`a Trino type that does not parse: ${text}`);
   };
   const word = (): string | undefined => {
      space();
      const m = /^[A-Za-z_][A-Za-z0-9_]*/.exec(text.slice(pos));
      if (!m) return undefined;
      pos += m[0].length;
      return m[0];
   };
   const take = (ch: string): boolean => {
      space();
      if (text[pos] !== ch) return false;
      pos++;
      return true;
   };
   const quoted = (): string | undefined => {
      space();
      if (text[pos] !== '"') return undefined;
      let value = "";
      pos++;
      for (;;) {
         if (pos >= text.length) fail();
         if (text[pos] === '"') {
            if (text[pos + 1] === '"') {
               value += '"';
               pos += 2;
               continue;
            }
            pos++;
            return value;
         }
         value += text[pos++];
      }
   };
   const type = (): TrinoType => {
      const start = pos;
      const head = word()?.toLowerCase() ?? fail();
      if (head === "array") {
         if (!take("(")) fail();
         const element = type();
         if (!take(")")) fail();
         return { kind: "array", element, text: text.slice(start, pos).trim() };
      }
      if (head === "map") {
         if (!take("(")) fail();
         const key = type();
         if (!take(",")) fail();
         const value = type();
         if (!take(")")) fail();
         return {
            kind: "map",
            key,
            value,
            text: text.slice(start, pos).trim(),
         };
      }
      if (head === "row") {
         if (!take("(")) fail();
         const fields: { name?: string; type: TrinoType }[] = [];
         do {
            const name = quoted();
            if (name !== undefined) {
               fields.push({ name, type: type() });
               continue;
            }
            // `name type`, or an unnamed field's type alone (`integer`,
            // `decimal(10,2)`, `timestamp with time zone`).
            const save = pos;
            const first = word() ?? fail();
            space();
            const after = pos;
            const next = word()?.toLowerCase();
            pos = save;
            if (
               next === undefined ||
               TYPE_WORDS.has(next) ||
               /[,()]/.test(text[after] ?? "")
            ) {
               fields.push({ type: type() });
            } else {
               word();
               fields.push({ name: first, type: type() });
            }
         } while (take(","));
         if (!take(")")) fail();
         return { kind: "row", fields, text: text.slice(start, pos).trim() };
      }
      const args: number[] = [];
      if (take("(")) {
         do {
            space();
            const m = /^\d+/.exec(text.slice(pos)) ?? fail();
            args.push(Number(m[0]));
            pos += m[0].length;
         } while (take(","));
         if (!take(")")) fail();
      }
      const words = [head];
      // Trailing words of the type's own name.
      for (;;) {
         const save = pos;
         const w = word()?.toLowerCase();
         if (w === undefined) break;
         if (!TYPE_WORDS.has(w)) {
            pos = save;
            break;
         }
         words.push(w);
      }
      return {
         kind: "named",
         name: words.join(" "),
         args,
         text: text.slice(start, pos).trim(),
      };
   };
   const parsed = type();
   space();
   if (pos !== text.length) fail();
   return parsed;
}
