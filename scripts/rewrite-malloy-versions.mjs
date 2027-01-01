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
 * longer applies, or dropped if the fix is now upstream. A patch on the
 * explorer is carried to EXPLORER_SPEC, which must then be an exact version.
 * The script refuses, changing nothing, when a patch file is missing or its
 * new name is already taken.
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
const EXACT_VERSION = /^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/;
if (!EXACT_VERSION.test(newVersion)) {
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

/**
 * Packages in the @malloydata scope that are not released with Malloy and
 * have their own version line. Their spec is left as it is: Malloy's own
 * packages say which version of them they need.
 */
const OWN_VERSION_LINE = new Set(["@malloydata/motly-ts-parser"]);

/** Every `"@malloydata/<name>": "<spec>"` in `text`, at the new version. */
function rewriteSpecs(text) {
  return text.replace(
    /"(@malloydata\/[^"@]+)"(\s*:\s*)"[^"]*"/g,
    (all, pkg, sep) =>
      OWN_VERSION_LINE.has(pkg) ? all : `"${pkg}"${sep}"${specFor(pkg)}"`,
  );
}

const warnings = [];
/** Patch files to rename, applied only once every file has been scanned. */
const renames = [];
/** Why the script must stop; when any is recorded, nothing is written. */
const problems = [];

/**
 * The exact version a patch on `pkg` moves to: NEW_VERSION, or for the
 * explorer, EXPLORER_SPEC when that is an exact version. Null, with the
 * problem recorded, when the explorer's spec is a range.
 */
function patchVersionFor(pkg) {
  if (pkg !== "@malloydata/malloy-explorer") return newVersion;
  if (EXACT_VERSION.test(explorerSpec)) return explorerSpec;
  problems.push(
    `The patch on ${pkg} has to be keyed by an exact version, and ` +
      `EXPLORER_SPEC "${explorerSpec}" is not one. Pass an exact version, ` +
      "or move the patch by hand.",
  );
  return null;
}

/**
 * Carry each @malloydata patch to its new version: rename the key, queue the
 * patch file's rename, and queue a warning that it must be checked. A patch
 * file that does not exist, or a rename onto a file that already exists, is
 * recorded as a problem instead, and then nothing is written.
 */
function carryPatches(block) {
  return block.replace(
    /"(@malloydata\/[^"@]+)@([^"]+)"(\s*:\s*)"([^"]*)"/g,
    (all, pkg, oldVersion, sep, patchPath) => {
      const target = patchVersionFor(pkg);
      if (target === null || oldVersion === target) return all;
      const newPatchPath = patchPath.split(oldVersion).join(target);
      const renamed = newPatchPath !== patchPath;
      if (renamed) {
        if (!fs.existsSync(patchPath)) {
          problems.push(
            `The patch for ${pkg}@${oldVersion}, ${patchPath}, does not exist.`,
          );
        } else if (
          fs.existsSync(newPatchPath) ||
          renames.some(([, to]) => to === newPatchPath)
        ) {
          problems.push(
            `The patch for ${pkg}@${oldVersion} would be renamed to ` +
              `${newPatchPath}, which already exists. Remove whichever of ` +
              "the two is stale, then run the upgrade again.",
          );
        }
        renames.push([patchPath, newPatchPath]);
      }
      const moved = renamed
        ? `was renamed from ${oldVersion} to ${target} (${newPatchPath})`
        : `moved from key ${pkg}@${oldVersion} to ${pkg}@${target} ` +
          `(its file, ${patchPath}, keeps its name)`;
      warnings.push(
        `WARNING: the patch on ${pkg} ${moved} but was not re-ported. Check ` +
          `it against ${pkg}@${target}: re-port it if \`bun install\` ` +
          "fails to apply it, drop it if the fix is now upstream, and " +
          "confirm the behavior it fixes either way.",
      );
      return `"${pkg}@${target}"${sep}"${newPatchPath}"`;
    },
  );
}

/** The file's text at the new version, or null when it does not change. */
function rewrite(file) {
  const text = fs.readFileSync(file, "utf8");
  const span = patchedSpan(text);
  const updated = span
    ? rewriteSpecs(text.slice(0, span.start)) +
      carryPatches(text.slice(span.start, span.end)) +
      rewriteSpecs(text.slice(span.end))
    : rewriteSpecs(text);
  return updated === text ? null : updated;
}

const files = ["package.json"];
if (fs.existsSync("packages")) {
  for (const name of fs.readdirSync("packages").sort()) {
    const file = path.join("packages", name, "package.json");
    if (fs.existsSync(file)) files.push(file);
  }
}
// Every rewrite and rename is worked out before any is applied, so a problem
// with any patch stops the script with nothing written or renamed.
const updates = files
  .map((file) => [file, rewrite(file)])
  .filter(([, updated]) => updated !== null);
if (problems.length > 0) {
  for (const problem of problems) console.error(problem);
  console.error("Nothing was changed.");
  process.exit(1);
}
for (const [from, to] of renames) fs.renameSync(from, to);
for (const [file, updated] of updates) {
  console.log(`editing ${file}`);
  fs.writeFileSync(file, updated);
}
for (const warning of warnings) console.warn(warning);
