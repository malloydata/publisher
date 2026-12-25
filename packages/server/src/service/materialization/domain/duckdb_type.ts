// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB column type as `DESCRIBE` spells it, parsed: a leaf module, read
 * by the describe (duckdb_describe.ts) and by the build's DuckDB origin
 * read (materialization/run/duckdb_origin_read.ts).
 */

/** A parsed DuckDB type, as `DESCRIBE` spells it. */
export type DuckdbType =
   | { kind: "named"; name: string; text: string }
   | {
        kind: "struct";
        text: string;
        fields: { name: string; type: DuckdbType }[];
     }
   | { kind: "list"; text: string; element: DuckdbType; size?: number }
   | {
        kind: "opaque";
        head: string;
        text: string;
        /** A `MAP`'s key and value types. */
        map?: { key: DuckdbType; value: DuckdbType };
     };

/**
 * Types an extract cannot hold: refused, with a cast to text. Malloy cannot
 * declare `MAP`, `UNION`, `ENUM`, `BLOB` or `INTERVAL` on a reader; a build
 * cannot stage `BIT` or `BIGNUM` (`VARINT`); and DuckLake stores a `TIME
 * WITH TIME ZONE` normalized to UTC, which is another value.
 */
const UNDECLARABLE = new Set([
   "MAP",
   "UNION",
   "ENUM",
   "BLOB",
   "INTERVAL",
   "BIT",
   "BITSTRING",
   "BIGNUM",
   "VARINT",
   "TIME WITH TIME ZONE",
   "TIMETZ",
]);

/** Largest fixed array size a type may name (DuckDB's own limit). */
const MAX_ARRAY_SIZE = 100_000;

/** A cursor over a type string. */
class TypeReader {
   pos = 0;
   constructor(readonly s: string) {}
   skipSpace(): void {
      while (this.pos < this.s.length && /\s/.test(this.s[this.pos]))
         this.pos++;
   }
   peek(): string {
      this.skipSpace();
      return this.s[this.pos] ?? "";
   }
   expect(c: string): void {
      this.skipSpace();
      if (this.s[this.pos] !== c) {
         throw new Error(`expected ${c} at ${this.pos} in ${this.s}`);
      }
      this.pos++;
   }
   /** A balanced `( … )`, quotes respected, from the current `(`. */
   balanced(): string {
      this.skipSpace();
      const start = this.pos;
      let depth = 0;
      let quote: string | undefined;
      for (; this.pos < this.s.length; this.pos++) {
         const c = this.s[this.pos];
         if (quote) {
            if (c === quote) {
               if (this.s[this.pos + 1] === quote) this.pos++;
               else quote = undefined;
            }
            continue;
         }
         if (c === "'" || c === '"') quote = c;
         else if (c === "(") depth++;
         else if (c === ")" && --depth === 0) {
            this.pos++;
            return this.s.slice(start, this.pos);
         }
      }
      throw new Error(`unbalanced type ${this.s}`);
   }
   /** A field name: double-quoted, or a bare word. */
   name(): string {
      this.skipSpace();
      if (this.s[this.pos] === '"') {
         let out = "";
         this.pos++;
         while (this.pos < this.s.length) {
            const c = this.s[this.pos++];
            if (c === '"') {
               if (this.s[this.pos] === '"') {
                  out += '"';
                  this.pos++;
               } else return out;
            } else out += c;
         }
         throw new Error(`unterminated name in ${this.s}`);
      }
      const m = /^[^\s,()[\]]+/.exec(this.s.slice(this.pos));
      if (!m) throw new Error(`expected a name at ${this.pos} in ${this.s}`);
      this.pos += m[0].length;
      return m[0];
   }
}

/**
 * A type's name from `r`: a bare word (with a time zone suffix), or a
 * double-quoted one, as DuckDB 2.0 spells a type whose name is a keyword
 * (the `NULL` type of an untyped `NULL`: `"NULL"`, `"NULL"[]`).
 */
function readHead(r: TypeReader): { text: string; upper: string } {
   const start = r.pos;
   if (r.s[r.pos] === '"') {
      const name = r.name();
      return { text: r.s.slice(start, r.pos), upper: name.toUpperCase() };
   }
   const head = /^[A-Za-z_][A-Za-z0-9_]*(?: (?:WITH|WITHOUT) TIME ZONE)?/.exec(
      r.s.slice(r.pos),
   );
   if (!head) throw new Error(`expected a type at ${r.pos} in ${r.s}`);
   r.pos += head[0].length;
   return { text: head[0], upper: head[0].toUpperCase() };
}

/** One type from `r`, through its list and array suffixes. */
function readType(r: TypeReader): DuckdbType {
   r.skipSpace();
   const start = r.pos;
   const head = readHead(r);
   const upper = head.upper;
   let t: DuckdbType;
   if (upper === "STRUCT" && r.peek() === "(") {
      r.expect("(");
      const fields: { name: string; type: DuckdbType }[] = [];
      while (r.peek() !== ")") {
         if (fields.length > 0) r.expect(",");
         const name = r.name();
         fields.push({ name, type: readType(r) });
      }
      r.expect(")");
      t = { kind: "struct", text: r.s.slice(start, r.pos).trim(), fields };
   } else if (upper === "MAP" && r.peek() === "(") {
      r.expect("(");
      const key = readType(r);
      r.expect(",");
      const value = readType(r);
      r.expect(")");
      const text = r.s.slice(start, r.pos).trim();
      t = { kind: "opaque", head: upper, text, map: { key, value } };
   } else if (r.peek() === "(") {
      r.balanced();
      const text = r.s.slice(start, r.pos).trim();
      t = UNDECLARABLE.has(upper)
         ? { kind: "opaque", head: upper, text }
         : { kind: "named", name: upper, text };
   } else {
      t = UNDECLARABLE.has(upper)
         ? { kind: "opaque", head: upper, text: head.text }
         : { kind: "named", name: upper, text: head.text };
   }
   while (r.peek() === "[") {
      r.expect("[");
      r.skipSpace();
      const size = /^\d+/.exec(r.s.slice(r.pos));
      if (size) {
         if (Number(size[0]) < 1 || Number(size[0]) > MAX_ARRAY_SIZE) {
            throw new Error(`an array size out of range in ${r.s}`);
         }
         r.pos += size[0].length;
      }
      r.expect("]");
      t = {
         kind: "list",
         text: r.s.slice(start, r.pos).trim(),
         element: t,
         ...(size ? { size: Number(size[0]) } : {}),
      };
   }
   return t;
}

/** `text`, a `DESCRIBE` column type, parsed. */
export function parseDuckdbType(text: string): DuckdbType {
   const r = new TypeReader(text);
   const t = readType(r);
   r.skipSpace();
   if (r.pos !== text.length) throw new Error(`trailing text in ${text}`);
   return t;
}
