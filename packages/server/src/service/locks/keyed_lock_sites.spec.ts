// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-Q14 (docs/design/server-domain.md, Appendix A): every lock is a field of
 * the object it protects, and no keyed lock map is built, except the two
 * named exceptions below, each with the phase that removes it. A
 * `new KeyedLock` anywhere else in production source fails here; an
 * exception whose file stops building one fails too, so the list only
 * shrinks.
 */

import fs from "fs";
import path from "path";
import { describe, expect, it } from "bun:test";

const SRC = path.resolve(import.meta.dir, "../..");

/** The files allowed to build a KeyedLock, and the phase that removes each. */
const EXCEPTIONS: Record<string, string> = {
   // SD-L4 (`tableSet`): moves onto the package's TableSet with the
   // TableSet/PackageNode phase.
   "service/materialization/run/table_claims.ts": "SD-L4 until TableSet",
   // SD-L5 (`tableName`): the owned-name lock, until SD-B5's second step.
   "service/materialization/run/table_ownership.ts": "SD-L5 until SD-B5",
};

function productionSources(dir: string): string[] {
   const out: string[] = [];
   for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      const rel = path.relative(SRC, full).split(path.sep).join("/");
      if (entry.isDirectory()) {
         if (rel === "test_helpers" || entry.name === "node_modules") continue;
         out.push(...productionSources(full));
      } else if (
         /\.tsx?$/.test(entry.name) &&
         !/\.spec\.tsx?$/.test(entry.name)
      ) {
         out.push(rel);
      }
   }
   return out;
}

describe("keyed locks (SD-Q14)", () => {
   it("are built only by the named exceptions, and each still builds one", () => {
      const building = productionSources(SRC)
         .filter((rel) =>
            /\bnew\s+KeyedLock\s*\(/.test(
               fs.readFileSync(path.join(SRC, rel), "utf8"),
            ),
         )
         .sort();
      expect(building).toEqual(Object.keys(EXCEPTIONS).sort());
   });
});
