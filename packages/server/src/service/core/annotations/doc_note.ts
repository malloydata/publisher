// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(doc)` note's body: the one author-written description of what the
 * note sits on (a source, a field, a view, a query, a given). Retrieval, the
 * Console and a report's controls read it.
 */

import { isOnRoute } from "./annotation_reader";

// Block-annotation forms (`#|(doc)\n…`) are emitted by Malloy as a single note
// whose first line is the prefix and whose dedented body follows, joined with
// `\n`. Line forms (`#(doc) …`) carry the body inline after the prefix. We
// accept both.
const DOC_BLOCK_PREFIXES = ["#|(doc)"] as const;
const DOC_LINE_PREFIXES = ["#(doc)"] as const;

// Normalize line endings to `\n`: CRLF (Windows-authored files) and lone CRs
// both collapse to `\n` so the stored description has clean newlines. (A lone
// mid-line CR is rejected by the Malloy lexer upstream, so this mainly handles
// the CRLF case.)
const normalizeNewlines = (s: string): string => s.replace(/\r\n?/g, "\n");

/**
 * Parses a single Malloy annotation/note into its documentation body, or null
 * if the annotation isn't a doc annotation. Internal newlines in the block-form
 * body are preserved (callers that embed the body into a line-oriented format
 * must flatten them); only outer whitespace is trimmed.
 */
export function parseDocAnnotation(text: string | undefined): string | null {
   // On the `doc` route as Publisher reads it, not by prefix: `startsWith`
   // took `#(docs) …` for a doc.
   if (!text || !isOnRoute(text, "doc")) return null;
   const trimmed = text.trim();
   for (const prefix of DOC_BLOCK_PREFIXES) {
      if (trimmed === prefix) return "";
      if (trimmed.startsWith(prefix)) {
         // The body is the lines after the prefix line, plus any text the
         // author put on the prefix line itself (`#|(doc) First line\n…`) —
         // the compiler emits that inline text as part of the same tagline,
         // so it must be kept as the first body line, not discarded.
         const afterPrefix = normalizeNewlines(trimmed.slice(prefix.length));
         const firstNewline = afterPrefix.indexOf("\n");
         if (firstNewline < 0) {
            return afterPrefix.trim();
         }
         const inline = afterPrefix.slice(0, firstNewline).trim();
         const rest = afterPrefix.slice(firstNewline + 1);
         return (inline ? `${inline}\n${rest}` : rest).trim();
      }
   }
   for (const prefix of DOC_LINE_PREFIXES) {
      if (trimmed.startsWith(prefix)) {
         return normalizeNewlines(trimmed.slice(prefix.length)).trim();
      }
   }
   return null;
}

/**
 * The description `texts` (a declaration's own notes) carry: each `#(doc)`
 * note's body, joined with `\n`, or undefined when none says anything.
 */
export function docOf(texts: readonly string[]): string | undefined {
   const parts = texts
      .map((text) => parseDocAnnotation(text))
      .filter((doc): doc is string => !!doc && doc.length > 0);
   return parts.length > 0 ? parts.join("\n") : undefined;
}
