#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Pack built workspace packages into the tarballs a release or prerelease
// publishes.
//
//   node scripts/release/pack-npm.mjs --out <dir> <package dir>...
//
// Each package is packed at the version its package.json declares, with its
// pack scripts (`prepack`) run, as `npm publish` would run them. Each
// `workspace:*` dependency is rewritten to `^` the version that workspace
// declares in this same checkout first (npm does not understand the protocol),
// `gitHead` is set to the commit packed, which npm records only when it
// publishes from a checkout and these tarballs are published as files, and the
// package.json is restored afterwards. Prints each tarball's path.
//
// A release packs once, before it tags anything, and publishes these exact
// files; publish-npm.mjs can then tell a version npm already has from a
// different one by its integrity.

import { execFileSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

/** The version every workspace package declares, by name. */
export function workspaceVersions(root) {
  const versions = new Map();
  for (const dir of readdirSync(path.join(root, "packages"))) {
    try {
      const pkg = JSON.parse(
        readFileSync(path.join(root, "packages", dir, "package.json"), "utf8"),
      );
      versions.set(pkg.name, pkg.version);
    } catch {
      // not a package directory
    }
  }
  return versions;
}

/** Rewrite `workspace:` ranges in a package.json text to `^<version>`. */
export function resolveWorkspaceRanges(text, versions) {
  return text.replace(/"(@[^"]+)": "workspace:[^"]*"/g, (whole, name) => {
    const version = versions.get(name);
    if (!version) throw new Error(`no workspace declares ${name}`);
    return `"${name}": "^${version}"`;
  });
}

/** The file name `npm pack` gives a package's tarball. */
export function tarballName(name, version) {
  return `${name.replace(/^@/, "").replace("/", "-")}-${version}.tgz`;
}

function main(args) {
  const outIndex = args.indexOf("--out");
  const out = outIndex === -1 ? null : path.resolve(args[outIndex + 1]);
  const dirs = args.filter(
    (arg, i) => !arg.startsWith("--") && i !== outIndex + 1,
  );
  if (!out || dirs.length === 0) {
    console.error("usage: pack-npm.mjs --out <dir> <package dir>...");
    process.exit(1);
  }
  mkdirSync(out, { recursive: true });

  const versions = workspaceVersions(process.cwd());
  const gitHead = execFileSync("git", ["rev-parse", "HEAD"], {
    encoding: "utf8",
  }).trim();
  for (const dir of dirs) {
    const file = path.join(dir, "package.json");
    const before = readFileSync(file, "utf8");
    const { name, version } = JSON.parse(before);
    const packed = JSON.parse(resolveWorkspaceRanges(before, versions));
    packed.gitHead = gitHead;
    writeFileSync(file, `${JSON.stringify(packed, null, 2)}\n`);
    try {
      // npm's own output, and its pack scripts', go to stderr: stdout is the
      // list of tarballs. So --json cannot be read, and the tarball's name is
      // derived the way npm derives it.
      execFileSync("npm", ["pack", "--pack-destination", out], {
        cwd: dir,
        stdio: ["ignore", 2, 2],
      });
    } finally {
      writeFileSync(file, before);
    }
    const tarball = path.join(out, tarballName(name, version));
    if (!existsSync(tarball)) throw new Error(`npm pack wrote no ${tarball}`);
    console.log(tarball);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2));
}
