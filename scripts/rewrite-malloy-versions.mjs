#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package.json step of scripts/upgrade-malloy.sh: point every @malloydata
 * dependency and resolution, in the root package.json and in each
 * packages/<name>/package.json under the current directory, at a new Malloy
 * version.
 *
 * A `patchedDependencies` entry is not a version spec: its key names the exact
 * version a patch applies to, and its value is the patch file. Rewriting it as
 * a spec (`"@malloydata/render@0.0.441": "^0.0.442"`) breaks `bun install`. So
 * a patch on an @malloydata package is carried to the new version instead: the
 * key and the patch file are renamed to it, and the script warns that the
 * patch has to be checked against the new release, and re-ported if it no
 * longer applies, or dropped if the fix is now upstream.
 *
 * Usage (from the repository root):
 *   node scripts/rewrite-malloy-versions.mjs <NEW_VERSION> <EXPLORER_SPEC>
 *
 * EXPLORER_SPEC is the spec @malloydata/malloy-explorer gets, which is not
 * published for every Malloy release; every other package gets ^NEW_VERSION.
 * Prints each file it edits and, last, one warning line per carried patch.
 */

import fs from "fs";
import path from "path";

const [newVersion, explorerSpec] = process.argv.slice(2);
if (!newVersion || !explorerSpec || process.argv.length !== 4) {
  console.error(
    "Usage: node scripts/rewrite-malloy-versions.mjs <NEW_VERSION> <EXPLORER_SPEC>",
  );
  process.exit(1);
}
if (!/^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/.test(newVersion)) {
  console.error(`Not a version: "${newVersion}".`);
  process.exit(1);
}

const specFor = (pkg) =>
  pkg === "@malloydata/malloy-explorer" ? explorerSpec : `^${newVersion}`;

/** The `"patchedDependencies": { … }` object's span in the text, if any. */
function patchedSpan(text) {
  const m = /"patchedDependencies"\s*:\s*\{[^}]*\}/.exec(text);
  return m ? { start: m.index, end: m.index + m[0].length } : null;
}

/** Every `"@malloydata/<name>": "<spec>"` in `text`, at the new version. */
function rewriteSpecs(text) {
  return text.replace(
    /"(@malloydata\/[^"@]+)"(\s*:\s*)"[^"]*"/g,
    (_all, pkg, sep) => `"${pkg}"${sep}"${specFor(pkg)}"`,
  );
}

const warnings = [];

/**
 * Carry each @malloydata patch to the new version: rename the key and the
 * patch file, and queue a warning that it must be checked.
 */
function carryPatches(block) {
  return block.replace(
    /"(@malloydata\/[^"@]+)@([^"]+)"(\s*:\s*)"([^"]*)"/g,
    (all, pkg, oldVersion, sep, patchPath) => {
      if (oldVersion === newVersion) return all;
      const newPatchPath = patchPath.split(oldVersion).join(newVersion);
      if (newPatchPath !== patchPath) {
        if (!fs.existsSync(patchPath)) {
          console.error(
            `The patch for ${pkg}@${oldVersion}, ${patchPath}, does not exist.`,
          );
          process.exit(1);
        }
        fs.renameSync(patchPath, newPatchPath);
      }
      warnings.push(
        `WARNING: the patch on ${pkg} was renamed from ${oldVersion} to ` +
          `${newVersion} (${newPatchPath}) but not re-ported. Check it ` +
          `against ${pkg}@${newVersion}: re-port it if \`bun install\` ` +
          "fails to apply it, drop it if the fix is now upstream, and " +
          "confirm the behavior it fixes either way.",
      );
      return `"${pkg}@${newVersion}"${sep}"${newPatchPath}"`;
    },
  );
}

function rewriteFile(file) {
  const text = fs.readFileSync(file, "utf8");
  const span = patchedSpan(text);
  const updated = span
    ? rewriteSpecs(text.slice(0, span.start)) +
      carryPatches(text.slice(span.start, span.end)) +
      rewriteSpecs(text.slice(span.end))
    : rewriteSpecs(text);
  if (updated !== text) {
    console.log(`editing ${file}`);
    fs.writeFileSync(file, updated);
  }
}

const files = ["package.json"];
if (fs.existsSync("packages")) {
  for (const name of fs.readdirSync("packages").sort()) {
    const file = path.join("packages", name, "package.json");
    if (fs.existsSync(file)) files.push(file);
  }
}
for (const file of files) rewriteFile(file);
for (const warning of warnings) console.warn(warning);
