// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where to splice a snippet of ASCII markup into an HTML document's bytes. The
 * bytes are never decoded, since the snippet is ASCII and any charset reads it
 * the same; a latin1 view keeps one character per byte for scanning the start.
 */

/** Past this size a page is not worth buffering to splice; it is sent as is. */
export const MAX_INJECTABLE_HTML_BYTES = 2 * 1024 * 1024;

/** How far into a document its leading markup is scanned; past it, the snippet goes at the start. */
const SCAN_BYTES = 64 * 1024;

/** How far an open tag is followed to its closing `>`, quoted attribute values included. */
const MAX_TAG_BYTES = 2048;

const DOCTYPE = /<!doctype[^>]*>/iy;
const HTML_OPEN = /<html(?=[\t\n\f\r />])/iy;
const HEAD_OPEN = /<head(?=[\t\n\f\r />])/iy;
const UTF8_BOM = Buffer.from([0xef, 0xbb, 0xbf]);

const isBlank = (code: number) =>
   code === 0x20 ||
   code === 0x09 ||
   code === 0x0a ||
   code === 0x0c ||
   code === 0x0d;

/**
 * Where the open tag at the `<` at `at` ends, with quoted attribute values
 * honored (one opens only right after `=`), so a `>` or `<` inside one is not
 * taken for markup. Undefined when `at` starts no tag. `closed` is false when
 * the scan gave up (no `>` or an unpaired quote within the bound): `end` is
 * then where it stopped, which a caller resumes from, so a run of such tags is
 * scanned once, not once per `<`. `max` bounds the scan, in bytes from `at`.
 */
export function openTagEnd(
   text: string,
   at: number,
   max = MAX_TAG_BYTES,
): { end: number; closed: boolean } | undefined {
   if (!/[a-z]/i.test(text[at + 1] ?? "")) return undefined;
   const limit = Math.min(text.length, at + max);
   const span = text.slice(at + 1, limit);
   // HTML whitespace only; `\s` would also take \v and \xA0.
   const stop = /=[\t\n\f\r ]*(["'])|>/g;
   // lastIndex only moves forward within the capped span, so this stays linear in it.
   for (let m = stop.exec(span); m; m = stop.exec(span)) {
      if (m[0] === ">") return { end: at + 1 + m.index + 1, closed: true };
      const close = span.indexOf(m[1], stop.lastIndex);
      if (close === -1) break;
      stop.lastIndex = close + 1;
   }
   return { end: limit, closed: false };
}

/** `from` past blanks, comments and `<?` prologs; undefined when one is never closed. */
function skipLeadingMarkup(text: string, from: number): number | undefined {
   let i = from;
   for (;;) {
      while (isBlank(text.charCodeAt(i))) i++;
      // A `<?` prolog is a bogus comment to the HTML parser, so a script placed before it would start quirks mode.
      const bogus = text.startsWith("<?", i);
      if (!bogus && !text.startsWith("<!--", i)) return i;
      const close = text.indexOf(bogus ? ">" : "-->", i + 2);
      if (close === -1) return undefined;
      i = close + (bogus ? 1 : 3);
   }
}

/** Where the complete open tag `name` at `at` ends, or undefined when none is there. */
function openTagEndOf(
   text: string,
   at: number,
   name: RegExp,
): number | undefined {
   name.lastIndex = at;
   if (!name.test(text)) return undefined;
   // The scan slice already bounds the tag; a cap here would leave a long-attribute head unmatched and the context unplaced.
   const tag = openTagEnd(text, at, text.length);
   return tag?.closed ? tag.end : undefined;
}

/**
 * The offset to splice at: after the doctype, then after a leading `<html …>`
 * and after a leading `<head …>`, each only if present. After the doctype keeps
 * the page out of quirks mode; after `<head>` because a script placed before an
 * authored head makes the parser create a head of its own and drop the authored
 * tag's attributes.
 */
function insertionPoint(text: string, start: number): number {
   let at = start;
   const lead = skipLeadingMarkup(text, start);
   if (lead !== undefined) {
      DOCTYPE.lastIndex = lead;
      const doctype = DOCTYPE.exec(text);
      if (doctype) at = lead + doctype[0].length;
   }
   for (const open of [HTML_OPEN, HEAD_OPEN]) {
      const next = skipLeadingMarkup(text, at);
      const end =
         next === undefined ? undefined : openTagEndOf(text, next, open);
      if (end !== undefined) at = end;
   }
   return at;
}

/**
 * The byte offset of `html` to splice a snippet at, or undefined for a UTF-16
 * byte-order mark (its bytes cannot be scanned as ASCII). A document with no
 * doctype, `<html>` or `<head>` gets it at the start, past a UTF-8 byte-order
 * mark.
 */
export function injectionOffset(html: Buffer): number | undefined {
   if (isUtf16(html)) return undefined;
   const start = html.subarray(0, UTF8_BOM.length).equals(UTF8_BOM)
      ? UTF8_BOM.length
      : 0;
   return insertionPoint(
      html.subarray(0, SCAN_BYTES).toString("latin1"),
      start,
   );
}

function isUtf16(html: Buffer): boolean {
   return (
      html.length >= 2 &&
      ((html[0] === 0xff && html[1] === 0xfe) ||
         (html[0] === 0xfe && html[1] === 0xff))
   );
}
