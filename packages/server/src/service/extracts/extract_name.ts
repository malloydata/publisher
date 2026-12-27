// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extract table names in text a package's reader sees: its own extracts'
 * addresses named by their declared targets, any other package's by no
 * name. The address itself is address/extract_name.ts's.
 */

import { EXTRACT_TABLE_NAME } from "../materialization/domain/extract_generation";

/**
 * `text` naming extract tables as a package's model writes them: each of
 * `own` (the package's own extracts) by its declared target, never its
 * address or a generation of it, and any other package's by no name.
 */
export function scrubPhysicalNames(
   text: string,
   own: Iterable<{ address: string; declared: string }>,
): string {
   const out = ownByDeclared(text, [...own]);
   // Both replaces below match only a name with `__x` in it.
   if (!out.includes("__x")) return out;
   return (
      out
         .replace(EXTRACT_TABLE_NAME, OTHER_EXTRACT)
         // An address run into more name (`…__x<hex>_tmp`, `…__x<hex>__g`,
         // `…__g3_x`), which the whole-name match above stops short of,
         // still names no physical table.
         .replace(CUT_EXTRACT_NAME, OTHER_EXTRACT)
   );
}

/**
 * `text` with each of `own` named by its declared target, wherever its address
 * or a generation of it appears, with up to two dotted names before it.
 *
 * One scan, however many extracts there are: a model read's text runs to tens
 * of megabytes and a package can hold dozens of extracts, and a scan per
 * extract held the main thread for seconds. An address is `<target>__x` and 16
 * hex (`extractPhysicalName`), or `<target>__xrefused` for a refused extract
 * (`ExtractBinder`), so the scan finds each name that ends in one of these
 * endings and looks its extract up by the ending. Another package's address
 * has no such ending, so the scan passes over it, as a scan per extract did. A
 * name that runs on before the address (`x_<address>`) keeps what precedes it,
 * as a scan for the address finds it there too. An address of any other shape
 * falls back to a scan per extract.
 */
function ownByDeclared(
   text: string,
   own: readonly { address: string; declared: string }[],
): string {
   if (own.length === 0) return text;
   if (!own.every((t) => OWN_ADDRESS.test(t.address))) {
      let out = text;
      for (const t of own) {
         out = out.replace(
            new RegExp(
               `(?:[A-Za-z0-9_]+\\.){0,2}${t.address}(?:__g[0-9]+)?\\b`,
               "g",
            ),
            () => t.declared,
         );
      }
      return out;
   }
   const byHash = new Map<string, { address: string; declared: string }[]>();
   for (const t of own) {
      const hash = t.address.slice(t.address.lastIndexOf("__x") + 3);
      byHash.set(hash, [...(byHash.get(hash) ?? []), t]);
   }
   // A name ending in one of the endings, with up to two dotted names before it
   // and any generation after it: the dotted names, the name, and the ending.
   const named = `((?:[A-Za-z0-9_]+\\.){0,2})([A-Za-z0-9_]+__x(${[...byHash.keys()].join("|")}))(?:__g[0-9]+)?\\b`;
   const scan = (s: string): string =>
      s.replace(
         new RegExp(named, "g"),
         (whole: string, dotted: string, name: string, hash: string) => {
            const t = byHash.get(hash)?.find((c) => name.endsWith(c.address));
            // The whole name is an address: it goes, with the names before it.
            if (t && name.length === t.address.length) return t.declared;
            // Otherwise the names before it stay, each an address or not.
            const before = dotted === "" ? "" : scan(dotted);
            if (!t) return before + whole.slice(dotted.length);
            return (
               before +
               name.slice(0, name.length - t.address.length) +
               t.declared
            );
         },
      );
   return scan(text);
}

/** An address the binder gives an extract: a target, `__x`, and 16 hex or `refused`. */
const OWN_ADDRESS = /^[A-Za-z0-9_]+__x(?:[0-9a-f]{16}|refused)$/;

/** What another package's extract table, or a cut one, is shown as. */
const OTHER_EXTRACT = "a table that is not one of this package's extracts";

/**
 * An extract address wherever it appears, whatever follows it: its whole
 * 16-hex hash (or `refused`), so a real name such as `tax__xfee` is not one.
 */
const CUT_EXTRACT_NAME =
   /(?:[A-Za-z0-9_]+\.){0,2}[A-Za-z0-9_]+__x(?:[0-9a-f]{16}|refused)(?:__g[0-9]*)?[A-Za-z0-9_]*/g;
