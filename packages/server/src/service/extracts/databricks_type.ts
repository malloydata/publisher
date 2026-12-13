// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Databricks' type grammar, as `DESCRIBE QUERY` writes a type
 * (`decimal(12,2)`, `string collate UTF8_LCASE`,
 * `array<struct<sku:string,qty:int>>`): read by the describe
 * (`databricks_describe.ts`) and by a build's exact read
 * (materialization/run/databricks_origin_read.ts).
 */

/** A Databricks type, parsed from the text `DESCRIBE QUERY` writes. */
export interface DatabricksType {
   /** The type's name, lower-cased: `decimal`, `array`, `interval day to second`. */
   readonly base: string;
   /** Its parenthesized arguments: `["12", "2"]`. */
   readonly args: readonly string[];
   readonly element?: DatabricksType;
   readonly key?: DatabricksType;
   readonly value?: DatabricksType;
   readonly fields?: readonly {
      readonly name: string;
      readonly type: DatabricksType;
   }[];
   /** A `collate` clause's collation, as written. */
   readonly collation?: string;
}

/** One token of a type's text. */
type Token =
   | { readonly kind: "word" | "name" | "string"; readonly text: string }
   | { readonly kind: "punct"; readonly text: string };

function typeWords(text: string): Token[] | undefined {
   const out: Token[] = [];
   let i = 0;
   while (i < text.length) {
      const c = text[i];
      if (/\s/.test(c)) {
         i++;
      } else if (/[A-Za-z0-9_]/.test(c)) {
         const m = /^[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*/.exec(text.slice(i))!;
         out.push({ kind: "word", text: m[0] });
         i += m[0].length;
      } else if (c === "`" || c === "'") {
         let value = "";
         let j = i + 1;
         for (;;) {
            if (j >= text.length) return undefined;
            if (text[j] === c) {
               if (text[j + 1] === c) {
                  value += c;
                  j += 2;
                  continue;
               }
               break;
            }
            if (c === "'" && text[j] === "\\" && j + 1 < text.length) {
               value += text[j + 1];
               j += 2;
               continue;
            }
            value += text[j++];
         }
         out.push({ kind: c === "`" ? "name" : "string", text: value });
         i = j + 1;
      } else if ("<>(),:".includes(c)) {
         out.push({ kind: "punct", text: c });
         i++;
      } else {
         return undefined;
      }
   }
   return out;
}

/** `text`, a type as `DESCRIBE QUERY` writes it, parsed; undefined when it does not parse. */
export function parseDatabricksType(text: string): DatabricksType | undefined {
   const tokens = typeWords(text);
   if (!tokens) return undefined;
   let i = 0;
   const peek = (t: string) =>
      tokens[i]?.kind === "punct" && tokens[i].text === t;
   const word = (w: string) =>
      tokens[i]?.kind === "word" && tokens[i].text.toLowerCase() === w;
   const expect = (t: string) => {
      if (!peek(t)) throw new Error(t);
      i++;
   };
   const type = (): DatabricksType => {
      const head = tokens[i++];
      if (head?.kind !== "word") throw new Error("type");
      let base = head.text.toLowerCase();
      if (base === "interval") {
         while (tokens[i]?.kind === "word" && !word("collate")) {
            base += ` ${tokens[i++].text.toLowerCase()}`;
         }
      }
      if (
         (base === "array" || base === "map" || base === "struct") &&
         peek("<")
      ) {
         i++;
         if (base === "array") {
            const element = type();
            expect(">");
            return { base, args: [], element };
         }
         if (base === "map") {
            const key = type();
            expect(",");
            const value = type();
            expect(">");
            return { base, args: [], key, value };
         }
         const fields: { name: string; type: DatabricksType }[] = [];
         while (!peek(">")) {
            if (fields.length > 0) expect(",");
            const name = tokens[i++];
            if (name?.kind !== "word" && name?.kind !== "name") {
               throw new Error("field");
            }
            expect(":");
            fields.push({ name: name.text, type: type() });
            if (word("not")) {
               i++;
               if (!word("null")) throw new Error("null");
               i++;
            }
            if (word("comment")) {
               i++;
               if (tokens[i++]?.kind !== "string") throw new Error("comment");
            }
         }
         i++;
         return { base, args: [], fields };
      }
      const args: string[] = [];
      if (peek("(")) {
         i++;
         let arg = "";
         for (let depth = 1; ; ) {
            const t = tokens[i++];
            if (t === undefined) throw new Error(")");
            if (t.kind === "punct" && t.text === "(") depth++;
            if (t.kind === "punct" && t.text === ")" && --depth === 0) break;
            if (t.kind === "punct" && t.text === "," && depth === 1) {
               args.push(arg);
               arg = "";
            } else {
               arg += t.text;
            }
         }
         args.push(arg);
      }
      if (word("collate")) {
         i++;
         const name = tokens[i++];
         if (name?.kind !== "word" && name?.kind !== "name") {
            throw new Error("collation");
         }
         return { base, args, collation: name.text };
      }
      return { base, args };
   };
   try {
      const t = type();
      return i === tokens.length ? t : undefined;
   } catch {
      return undefined;
   }
}
