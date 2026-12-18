// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The golden CI rule (address_golden_rule.ts), over a pull request:
 *
 *   bun packages/server/scripts/check-address-goldens.ts <base ref>
 *
 * Exits 0 when the rule holds, 1 when it does not (printing what to do), 2
 * on a usage error.
 */

import { execFileSync } from "child_process";
import * as fs from "fs";
import * as path from "path";
import {
   addressGoldenVerdict,
   BUMP_SITES,
   EPOCH_FILE,
} from "./address_golden_rule";

const base = process.argv[2];
if (!base) {
   console.error(
      "usage: bun packages/server/scripts/check-address-goldens.ts <base ref>",
   );
   process.exit(2);
}
const repo = execFileSync("git", ["rev-parse", "--show-toplevel"], {
   encoding: "utf8",
}).trim();
const git = (...args: string[]) =>
   execFileSync("git", args, { cwd: repo, encoding: "utf8" });
const range = `${base}...HEAD`;
const changed = git("diff", "--name-only", range).split("\n").filter(Boolean);
const bumpLines: Record<string, string[]> = {};
for (const file of Object.keys(BUMP_SITES)) {
   if (!changed.includes(file)) continue;
   bumpLines[file] = git("diff", "-U0", range, "--", file)
      .split("\n")
      .filter((l) => /^[+-][^+-]/.test(l))
      .map((l) => l.slice(1));
}
const changesets = changed
   .filter((f) => f.startsWith(".changeset/") && f.endsWith(".md"))
   .filter((f) => fs.existsSync(path.join(repo, f)))
   .map((f) => fs.readFileSync(path.join(repo, f), "utf8"));
/** `file` on the base, empty when the base has none. */
const atBase = (file: string): string => {
   try {
      return execFileSync("git", ["show", `${base}:${file}`], {
         cwd: repo,
         encoding: "utf8",
         stdio: ["ignore", "pipe", "ignore"],
      });
   } catch {
      return "";
   }
};
const storedAddress = changed.includes(EPOCH_FILE)
   ? {
        base: atBase(EPOCH_FILE),
        head: fs.existsSync(path.join(repo, EPOCH_FILE))
           ? fs.readFileSync(path.join(repo, EPOCH_FILE), "utf8")
           : "",
     }
   : undefined;
const verdict = addressGoldenVerdict({
   changed,
   bumpLines,
   changesets,
   ...(storedAddress ? { storedAddress } : {}),
});
if (verdict) {
   console.error(verdict);
   process.exit(1);
}
console.log("address goldens: the rule holds");
