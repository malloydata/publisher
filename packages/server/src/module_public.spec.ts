// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   MODULE_PUBLIC_ALLOWLIST,
   MODULE_PUBLIC_RULE,
} from "../module_public.mjs";

/**
 * R21's ratchet (module_public.mjs) only shrinks. New violations fail the
 * lint, which reports with this list as its only exception; this spec fails
 * on a stale entry: its importer is gone, it no longer imports the module, or
 * the module is now public. Delete the entry.
 */

const SRC = path.resolve(__dirname);

// The modules a file names by a relative specifier, src-relative, without
// extension or `/index`: the form the lint keys a pair by. Broad on purpose
// (any relative string literal), so an entry is never called stale while
// some form of the import remains.
function importedModules(file: string): Set<string> {
   const text = fs.readFileSync(path.join(SRC, file), "utf8");
   const out = new Set<string>();
   for (const m of text.matchAll(/(['"`])(\.{1,2}\/[^'"`\n$]*)\1/g)) {
      out.add(
         path.posix
            .normalize(path.posix.join(path.posix.dirname(file), m[2]))
            .replace(/\.(ts|js|mjs|cjs)$/, "")
            .replace(/\/index$/, ""),
      );
   }
   return out;
}

describe("R21's ratchet", () => {
   it("names only pairs that still import a module's internals", () => {
      const stale: string[] = [];
      for (const key of Object.keys(MODULE_PUBLIC_ALLOWLIST)) {
         const [from, to] = key.split(" -> ");
         const exists = fs.existsSync(path.join(SRC, from));
         if (
            !exists ||
            !importedModules(from).has(to) ||
            !MODULE_PUBLIC_RULE.from(from) ||
            !MODULE_PUBLIC_RULE.to(to, from, undefined, {
               ignoreAllowlist: true,
            })
         )
            stale.push(key);
      }
      expect(stale).toEqual([]);
   });
});
