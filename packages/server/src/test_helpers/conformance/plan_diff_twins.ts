// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package twins a plan-diff plans with the candidate to prove two of its
 * classes rather than assume them:
 *
 *  - E11's twin writes each `#@ preaggregate` line as the `#(rollup)` line it
 *    means, so the candidate's plan of the package must equal its plan of
 *    the twin, apart from the deprecation warning;
 *  - E12's twin drops the incremental keys of the sources whose incremental
 *    declaration now fails the load, so every other source is still compared
 *    with the base's plan;
 *  - E11's base twin drops every `#@ preaggregate` line, so a base whose load
 *    failed only on the rules v1 applied to that spelling plans the rest of
 *    the package, and each source but a rollup is compared with the
 *    candidate's.
 *
 * Pure text rewriting over a copied package directory.
 */

import * as fs from "fs";
import * as path from "path";

/** A `#@` line naming `preaggregate` as one of its keys. */
const PREAGGREGATE_LINE = /^(\s*)#@(.*\s|)preaggregate\b(.*)$/;

/**
 * `text` with each `#@ preaggregate` line written as its `#(rollup)` line
 * (`grain="a, b"` as `grain=["a", "b"]`, every other key as written), or
 * undefined when a line cannot be written so: a clearing `#@ -preaggregate`
 * or the nested form, which `#(rollup)` has no line for.
 */
export function rollupTwinText(text: string): string | undefined {
   let unwritable = false;
   const out = text.split("\n").map((line) => {
      if (/^\s*#@[^\n]*-\s*preaggregate\b/.test(line)) unwritable = true;
      const m = PREAGGREGATE_LINE.exec(line);
      if (!m) return line;
      if (line.includes("{")) unwritable = true;
      const keys = `${m[2]} ${m[3]}`
         .replace(/grain\s*=\s*"([^"]*)"/, (_: string, g: string) => {
            const dims = g
               .split(",")
               .map((d) => d.trim())
               .filter((d) => d.length > 0);
            return `grain=[${dims.map((d) => JSON.stringify(d)).join(", ")}]`;
         })
         .replace(/\s+/g, " ")
         .trim();
      return `${m[1]}#(rollup) ${keys}`;
   });
   return unwritable ? undefined : out.join("\n");
}

/** `text` with every `#@` line naming `preaggregate` (or clearing it) removed. */
export function preaggregateStrippedText(text: string): string {
   return text
      .split("\n")
      .filter((line) => !/^\s*#@[^\n]*(?:^|[\s{-])preaggregate\b/.test(line))
      .join("\n");
}

/** The incremental keys a twin drops: what an incremental declaration writes. */
const INCREMENTAL_KEY =
   /\s(?:refresh|merge_key|watermark|lookback)\s*=\s*(?:"[^"]*"|\[[^\]]*\]|[^\s{}]+)/g;

/**
 * `text` with the incremental keys removed from the annotation lines directly
 * above each declaration of a source in `names`.
 */
export function incrementalTwinText(
   text: string,
   names: ReadonlySet<string>,
): string {
   const lines = text.split("\n");
   for (let i = 0; i < lines.length; i++) {
      const declared = /^\s*source:\s*`?([A-Za-z_]\w*)`?\s*(?:\(|\s+is\b)/.exec(
         lines[i],
      );
      if (!declared || !names.has(declared[1])) continue;
      for (let j = i - 1; j >= 0 && /^\s*#/.test(lines[j]); j--) {
         if (/^\s*(?:#@|#\(materialize\))/.test(lines[j])) {
            lines[j] = lines[j].replace(INCREMENTAL_KEY, "");
         }
      }
   }
   return lines.join("\n");
}

/**
 * Copy `packageDir` to `outDir` with every `.malloy` file rewritten by
 * `rewrite`; false when a file cannot be rewritten (the twin proves nothing).
 */
export function writeTwin(
   packageDir: string,
   outDir: string,
   rewrite: (text: string) => string | undefined,
): boolean {
   fs.cpSync(packageDir, outDir, { recursive: true });
   const walk = (dir: string): boolean => {
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
         const full = path.join(dir, entry.name);
         if (entry.isDirectory()) {
            if (!walk(full)) return false;
         } else if (entry.name.endsWith(".malloy")) {
            const text = rewrite(fs.readFileSync(full, "utf8"));
            if (text === undefined) return false;
            fs.writeFileSync(full, text);
         }
      }
      return true;
   };
   return walk(outDir);
}
