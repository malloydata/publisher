// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * P0 characterization (design-server-domain §4.3): today's module graph of
 * the server's production sources, by count. The layer phases (P1's core and
 * back-edge moves, P1b's `run/` moves, P7's seams) only shrink these; a
 * change here must be deliberate, in the phase that makes it. The exact
 * layer order and its `UPWARD_EDGES` come with P1; this pins the numbers it
 * starts from:
 *
 * - the largest strongly connected component of the directory graph (a
 *   directory imports another when any file in it does, by a value or a
 *   type-only import), in directories;
 * - the largest file-level cycle, in files, over value imports and over
 *   value and type-only imports together (RS-D8 counts type-only edges);
 * - the import-direction allowlist's size (eslint.config.mjs, kept exact by
 *   import_direction.spec.ts);
 * - type-only edges counted apart from value edges.
 *
 * A count that drops is progress: lower the pinned number in the same change.
 */

import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";

const SRC = import.meta.dir;

/** Today's counts. Lower them as the phases shrink them; never raise them. */
const TODAY = {
   largestDirectoryScc: 42,
   // No file-level cycle today, with or without type-only imports.
   largestFileScc: 1,
   largestFileSccWithTypes: 1,
   allowlist: 46,
};

function productionFiles(dir: string, out: string[] = []): string[] {
   for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
         if (entry.name === "test_helpers" || entry.name === "testdata")
            continue;
         productionFiles(full, out);
      } else if (
         entry.name.endsWith(".ts") &&
         !entry.name.endsWith(".spec.ts") &&
         !entry.name.endsWith(".d.ts")
      ) {
         out.push(full);
      }
   }
   return out;
}

const IMPORT =
   /^\s*(import|export)\s+(type\s+)?(?:[^'";]*?\s+from\s+)?["'](\.{1,2}\/[^"']+)["']/gm;

function resolve(from: string, spec: string): string | undefined {
   const base = path.resolve(path.dirname(from), spec);
   for (const candidate of [
      base,
      `${base}.ts`,
      path.join(base, "index.ts"),
      base.replace(/\.js$/, ".ts"),
   ]) {
      if (candidate.endsWith(".ts") && fs.existsSync(candidate))
         return candidate;
   }
   return undefined;
}

interface Graph {
   files: string[];
   value: Map<string, Set<string>>;
   /** Value and type-only edges together. */
   all: Map<string, Set<string>>;
   typeOnly: number;
}

function graph(): Graph {
   const files = productionFiles(SRC).sort();
   const value = new Map<string, Set<string>>();
   const all = new Map<string, Set<string>>();
   let typeOnly = 0;
   for (const file of files) {
      const text = fs.readFileSync(file, "utf8");
      const targets = new Set<string>();
      const any = new Set<string>();
      for (const match of text.matchAll(IMPORT)) {
         const target = resolve(file, match[3]);
         if (!target || target.endsWith(".spec.ts")) continue;
         any.add(target);
         if (match[2]) typeOnly++;
         else targets.add(target);
      }
      value.set(file, targets);
      all.set(file, any);
   }
   return { files, value, all, typeOnly };
}

/** Tarjan's strongly connected components; returns each component's size. */
function sccSizes(
   nodes: string[],
   edges: (n: string) => Iterable<string>,
): number[] {
   let index = 0;
   const indices = new Map<string, number>();
   const low = new Map<string, number>();
   const stack: string[] = [];
   const onStack = new Set<string>();
   const sizes: number[] = [];
   const visit = (v: string) => {
      indices.set(v, index);
      low.set(v, index);
      index++;
      stack.push(v);
      onStack.add(v);
      for (const w of edges(v)) {
         if (!indices.has(w)) {
            visit(w);
            low.set(v, Math.min(low.get(v)!, low.get(w)!));
         } else if (onStack.has(w)) {
            low.set(v, Math.min(low.get(v)!, indices.get(w)!));
         }
      }
      if (low.get(v) === indices.get(v)) {
         let size = 0;
         let w: string;
         do {
            w = stack.pop()!;
            onStack.delete(w);
            size++;
         } while (w !== v);
         sizes.push(size);
      }
   };
   for (const n of nodes) if (!indices.has(n)) visit(n);
   return sizes;
}

async function counts(): Promise<
   typeof TODAY & {
      files: number;
      valueEdges: number;
      typeOnlyEdges: number;
   }
> {
   // Read as ESLint reads it; a variable path keeps tsc from typing the .mjs.
   const configPath = path.join(SRC, "..", "eslint.config.mjs");
   const { IMPORT_DIRECTION_ALLOWLIST } = (await import(configPath)) as {
      IMPORT_DIRECTION_ALLOWLIST: Record<string, string>;
   };
   const g = graph();
   const directories = [...new Set(g.files.map((f) => path.dirname(f)))].sort();
   const directoryEdges = new Map<string, Set<string>>(
      directories.map((d) => [d, new Set<string>()]),
   );
   let valueEdges = 0;
   for (const targets of g.value.values()) valueEdges += targets.size;
   for (const [file, targets] of g.all) {
      for (const target of targets) {
         const from = path.dirname(file);
         const to = path.dirname(target);
         if (from !== to) directoryEdges.get(from)!.add(to);
      }
   }
   return {
      files: g.files.length,
      valueEdges,
      typeOnlyEdges: g.typeOnly,
      largestDirectoryScc: Math.max(
         ...sccSizes(directories, (d) => directoryEdges.get(d) ?? []),
      ),
      largestFileScc: Math.max(
         ...sccSizes(g.files, (f) => g.value.get(f) ?? []),
      ),
      largestFileSccWithTypes: Math.max(
         ...sccSizes(g.files, (f) => g.all.get(f) ?? []),
      ),
      allowlist: Object.keys(IMPORT_DIRECTION_ALLOWLIST).length,
   };
}

describe("the module graph", () => {
   it("has today's counts", async () => {
      const actual = await counts();
      if (process.env.UPDATE_GOLDEN) console.log(JSON.stringify(actual));
      // Files and edges move with every feature; only the cycle sizes and
      // the allowlist are pinned exactly.
      expect({
         largestDirectoryScc: actual.largestDirectoryScc,
         largestFileScc: actual.largestFileScc,
         largestFileSccWithTypes: actual.largestFileSccWithTypes,
         allowlist: actual.allowlist,
      }).toEqual({
         largestDirectoryScc: TODAY.largestDirectoryScc,
         largestFileScc: TODAY.largestFileScc,
         largestFileSccWithTypes: TODAY.largestFileSccWithTypes,
         allowlist: TODAY.allowlist,
      });
   });
});
