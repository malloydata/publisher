// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one folder every package compiles under, whatever folder its files are
 * in: a compiled model names its files by URL (locations, sourceIDs, imports),
 * so two copies of one package compile to equal models.
 *
 * Nothing is read from this folder and none is made. The package's readers
 * (utils.ts) find a file under it in the package's own folder
 * ({@link diskFile}), and a name that leaves the server is turned back into
 * that folder's ({@link inPackageFolder}).
 *
 * One file has one URL here unless an import spells the package's own folder
 * (its absolute path, or `../<its folder>/x.malloy`). That import still reads
 * the file, under a second URL, which the build plan takes for a file outside
 * the package: what is stored over a source it reaches is not built, with a
 * load warning, and is answered live.
 *
 * Imports no driver, so the package-load worker reads it too.
 */

import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { stepsOutside } from "../../path_safety";

const TOP = path.resolve(path.sep === "\\" ? "C:\\" : "/", ".compile-root");

/**
 * Three folders below {@link TOP}, as a published version is below the server
 * root's data folder, so an import that climbs out of the package
 * (`../../x.malloy`) names the file it names in the package's own folder.
 */
export const COMPILE_ROOT = path.join(TOP, "environment", "package", "version");

/** `modelPath` (package-relative) in the compile folder. */
export function compileFile(modelPath: string): string {
   return path.join(COMPILE_ROOT, modelPath);
}

/** The URL `modelPath` (package-relative) compiles under. */
export function compileURL(modelPath: string): URL {
   return pathToFileURL(compileFile(modelPath));
}

/**
 * Where the file `file` names (a path, or a `file:` URL) is on disk, for the
 * package in `packagePath`. One outside the compile folder is itself: an
 * import may spell the package's own absolute path.
 */
export function diskFile(packagePath: string, file: string | URL): string {
   const named =
      file instanceof URL || file.startsWith("file:")
         ? fileURLToPath(file)
         : file;
   return stepsOutside(path.relative(TOP, named))
      ? named
      : path.join(packagePath, path.relative(COMPILE_ROOT, named));
}

/** Each folder from the package's up to the top, in both places, deepest first. */
function folders(packagePath: string): [compile: string, disk: string][] {
   const pairs: [string, string][] = [];
   let compile = COMPILE_ROOT;
   let disk = path.resolve(packagePath);
   for (;;) {
      pairs.push([pathToFileURL(compile).href, pathToFileURL(disk).href]);
      pairs.push([compile, disk]);
      // The path again as JSON text holds it, where that differs (Windows).
      if (path.sep === "\\") pairs.push([escaped(compile), escaped(disk)]);
      if (compile === TOP) return pairs;
      compile = path.dirname(compile);
      disk = path.dirname(disk);
   }
}

/** `file` as it stands inside a JSON string. */
const escaped = (file: string) => JSON.stringify(file).slice(1, -1);

/** A URL with its length before it, as Malloy spells one in a given's ID. */
const COUNTED_URL = /(\d+):(file:[^\s"]+)/g;

/** `text` with every file of the compile folder named in `packagePath`. */
export function inPackageFolder(text: string, packagePath: string): string {
   if (!text.includes(path.basename(TOP))) return text;
   const pairs = folders(packagePath);
   const turned = (part: string) =>
      pairs.reduce(
         (named, [compile, disk]) => named.replaceAll(compile, () => disk),
         part,
      );
   return turned(
      text.replace(COUNTED_URL, (whole, count: string, url: string) => {
         const named = turned(url);
         return Number(count) === url.length
            ? `${named.length}:${named}`
            : whole;
      }),
   );
}

/** `value`, its strings and keys read by {@link inPackageFolder}; `value` itself is not written. */
export function valueInPackageFolder<T>(value: T, packagePath: string): T {
   const read = (node: unknown): unknown => {
      if (typeof node === "string") return inPackageFolder(node, packagePath);
      if (Array.isArray(node)) return node.map(read);
      if (!node || typeof node !== "object") return node;
      const proto = Object.getPrototypeOf(node);
      if (proto !== Object.prototype && proto !== null) return node;
      return Object.fromEntries(
         Object.entries(node).map(([k, v]) => [
            inPackageFolder(k, packagePath),
            read(v),
         ]),
      );
   };
   return read(value) as T;
}

/**
 * `text` with the package's folder, however its URL spells it, turned into the
 * compile folder: a name a caller sends back, or one an import gave a file.
 *
 * The folder's own URL is read encoded and decoded, because Malloy decodes the
 * URL of an import: a plan of 0.30 and before named a source of an imported
 * file by the decoded one. An import that leaves the package and comes back
 * (`../<its folder>/x.malloy`) names it in the compile folder's parents.
 */
export function inCompileFolder(text: string, packagePath: string): string {
   const own = path.resolve(packagePath);
   const spelled = new Set([pathToFileURL(own).href]);
   for (const up of ["..", "../..", "../../.."]) {
      const back = path.relative(path.join(own, up), own);
      spelled.add(pathToFileURL(path.join(COMPILE_ROOT, up, back)).href);
   }
   let named = text;
   for (const href of spelled) {
      for (const form of new Set([href, decodeURI(href)])) {
         named = named.replaceAll(
            `${form}/`,
            () => `${pathToFileURL(COMPILE_ROOT).href}/`,
         );
      }
   }
   return named;
}
