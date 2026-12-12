// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package twin a plan-diff plans with the candidate to prove E12 rather
 * than assume it: it drops the incremental keys of the sources whose
 * incremental declaration now fails the load, so every other source is
 * still compared with the base's plan.
 *
 * Pure text rewriting over a copied package directory.
 */

import * as fs from "fs";
import * as path from "path";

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
