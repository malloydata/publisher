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
// The merge base, for the changed paths and the base text alike, so a bump
// made on the base after the branch diverged is not read as this one's.
const mergeBase = git("merge-base", base, "HEAD").trim();
const changed = git("diff", "--name-only", mergeBase, "HEAD")
   .split("\n")
   .filter(Boolean);
const changesets = changed
   .filter((f) => f.startsWith(".changeset/") && f.endsWith(".md"))
   .filter((f) => fs.existsSync(path.join(repo, f)))
   .map((f) => fs.readFileSync(path.join(repo, f), "utf8"));
/** `file` at the merge base, empty when it has none. */
const atBase = (file: string): string => {
   try {
      return execFileSync("git", ["show", `${mergeBase}:${file}`], {
         cwd: repo,
         encoding: "utf8",
         stdio: ["ignore", "pipe", "ignore"],
      });
   } catch {
      return "";
   }
};
/** `file` on the pull request, empty when it has none. */
const atHead = (file: string): string =>
   fs.existsSync(path.join(repo, file))
      ? fs.readFileSync(path.join(repo, file), "utf8")
      : "";
const bumpSites: Record<string, { base: string; head: string }> = {};
for (const file of Object.keys(BUMP_SITES)) {
   if (changed.includes(file)) {
      bumpSites[file] = { base: atBase(file), head: atHead(file) };
   }
}
const storedAddress = changed.includes(EPOCH_FILE)
   ? { base: atBase(EPOCH_FILE), head: atHead(EPOCH_FILE) }
   : undefined;
const verdict = addressGoldenVerdict({
   changed,
   bumpSites,
   changesets,
   ...(storedAddress ? { storedAddress } : {}),
});
if (verdict) {
   console.error(verdict);
   process.exit(1);
}
console.log("address goldens: the rule holds");
