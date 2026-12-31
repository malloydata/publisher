// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { HighlightedToken } from "../highlighter";
import type { ParsedModelText } from "../ModelViewer/modelTextParse";

/** The quoted path of one `import` statement, where it sits, and the file it names. */
export interface ImportLink {
   line: number;
   /** The path's characters on that line, quotes excluded: [start, end). */
   start: number;
   end: number;
   /** The imported file's path in the package. */
   target: string;
}

/**
 * The package path an import names, read as Malloy reads it: relative to the
 * importing file. Undefined for a path that leaves the package or names a
 * scheme (`https://…`), which has no code view to open.
 */
export function resolveImportPath(
   modelPath: string,
   importUrl: string,
): string | undefined {
   if (/^[a-z][a-z0-9+.-]*:/i.test(importUrl)) return undefined;
   const base = modelPath.split("/").slice(0, -1);
   const parts = importUrl.startsWith("/") ? [] : [...base];
   for (let part of importUrl.split("/")) {
      // Malloy opens an import as a file URL, which decodes a percent
      // escape (`base%20model.malloy` is `base model.malloy`) and refuses an
      // encoded "/" or a malformed escape.
      let decoded: string;
      try {
         decoded = decodeURIComponent(part);
      } catch {
         return undefined;
      }
      if (decoded.includes("/")) return undefined;
      part = decoded;
      if (part === "" || part === ".") continue;
      if (part === "..") {
         if (parts.length === 0) return undefined;
         parts.pop();
      } else parts.push(part);
   }
   return parts.length === 0 ? undefined : parts.join("/");
}

/**
 * Every `import "…"` in the file, by the parser's import symbols, so a quoted
 * path in a comment or a string is never one. Each is the first occurrence of
 * the quoted path inside its statement's range.
 */
export function importLinks(
   parsed: ParsedModelText | undefined,
   modelPath: string,
): ImportLink[] {
   if (!parsed) return [];
   const out: ImportLink[] = [];
   for (const symbol of parsed.symbols) {
      if (symbol.type !== "import") continue;
      const target = resolveImportPath(modelPath, symbol.name);
      if (!target) continue;
      const { start, end } = symbol.range;
      for (let line = start.line; line <= end.line; line++) {
         const text = parsed.lines[line] ?? "";
         const from = line === start.line ? start.character : 0;
         const at = findQuoted(text, symbol.name, from);
         if (at === undefined) continue;
         out.push({ line, start: at, end: at + symbol.name.length, target });
         break;
      }
   }
   return out;
}

function findQuoted(
   text: string,
   value: string,
   from: number,
): number | undefined {
   for (const quote of ['"', "'"]) {
      const at = text.indexOf(`${quote}${value}${quote}`, from);
      if (at !== -1) return at + 1;
   }
   return undefined;
}

/** A source name as the parser reports it, without its backticks. */
const unquote = (name: string) => name.replace(/^`(.*)`$/, "$1");

/**
 * The lines that declare `sourceName` in this file, first and last (0-based),
 * the annotations above it included when the statement declares it alone. Undefined
 * when this file does not declare it: it comes from a file this one imports.
 */
export function declarationLines(
   parsed: ParsedModelText | undefined,
   sourceName: string | undefined,
): { first: number; last: number } | undefined {
   if (!parsed || !sourceName) return undefined;
   const symbol = parsed.symbols.find(
      (s) => s.type === "explore" && unquote(s.name) === sourceName,
   );
   if (!symbol) return undefined;
   const range = symbol.lensRange ?? symbol.range;
   return { first: range.start.line, last: symbol.range.end.line };
}

/** A run of one line as drawn: its tokens, with the import link's part marked. */
export interface LineSegment extends HighlightedToken {
   href?: string;
}

/**
 * A line's tokens with each link's characters [start, end) carried as linked
 * runs, splitting the tokens that straddle a link's edges. The text is
 * unchanged: joining the segments' content gives the line back. The links
 * must not overlap.
 */
export function segmentLine(
   tokens: readonly HighlightedToken[],
   links: readonly { start: number; end: number; href: string }[] = [],
): LineSegment[] {
   if (links.length === 0) return [...tokens];
   const sorted = [...links].sort((a, b) => a.start - b.start);
   const out: LineSegment[] = [];
   let at = 0;
   for (const token of tokens) {
      const from = at;
      const to = at + token.content.length;
      at = to;
      // Cut the token at every link edge inside it; each piece is linked
      // when it falls inside a link.
      const cuts = [from, to];
      for (const link of sorted)
         for (const edge of [link.start, link.end])
            if (edge > from && edge < to) cuts.push(edge);
      cuts.sort((a, b) => a - b);
      for (let i = 0; i + 1 < cuts.length; i++) {
         const [a, b] = [cuts[i], cuts[i + 1]];
         if (a >= b) continue;
         const link = sorted.find((l) => l.start <= a && b <= l.end);
         out.push({
            ...token,
            content: token.content.slice(a - from, b - from),
            ...(link ? { href: link.href } : {}),
         });
      }
   }
   return out;
}
