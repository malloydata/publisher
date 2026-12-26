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
 * An import that names the package's own folder (its absolute path, or
 * `../<its folder>/x.malloy`) would give a file a second URL, outside this one, so
 * the readers a compile uses refuse it (utils.ts, refuseOwnFolderImport).
 *
 * Imports no driver, so the package-load worker reads it too.
 */

import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { stepsOutside } from "../../path_safety";

const TOP = path.resolve(path.sep === "\\" ? "C:\\" : "/", ".compile-root");

const TOP_NAME = path.basename(TOP);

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
 * package in `packagePath`. One outside the compile folder is itself: our own
 * code may name a file by its path on disk.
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

/** What names every file of the compile folder in `packagePath`, for the many texts of one value. */
export function packageFolderNamer(
   packagePath: string,
): (text: string) => string {
   let pairs: [compile: string, disk: string][] | undefined;
   const turned = (part: string) =>
      (pairs ??= folders(packagePath)).reduce(
         (named, [compile, disk]) => named.replaceAll(compile, () => disk),
         part,
      );
   return (text) =>
      text.includes(TOP_NAME)
         ? turned(
              text.replace(COUNTED_URL, (whole, count: string, url: string) => {
                 const named = turned(url);
                 return Number(count) === url.length
                    ? `${named.length}:${named}`
                    : whole;
              }),
           )
         : text;
}

/** `text` with every file of the compile folder named in `packagePath`. */
export function inPackageFolder(text: string, packagePath: string): string {
   return packageFolderNamer(packagePath)(text);
}

/** `value`, its strings and keys read by {@link inPackageFolder}; `value` itself is not written. */
export function valueInPackageFolder<T>(value: T, packagePath: string): T {
   const named = packageFolderNamer(packagePath);
   const read = (node: unknown): unknown => {
      if (typeof node === "string") return named(node);
      if (Array.isArray(node)) return node.map(read);
      if (!node || typeof node !== "object") return node;
      const proto = Object.getPrototypeOf(node);
      if (proto !== Object.prototype && proto !== null) return node;
      return Object.fromEntries(
         Object.entries(node).map(([k, v]) => [named(k), read(v)]),
      );
   };
   return read(value) as T;
}

/** Whether `file` is in the compile folder, where every import of a package file leads. */
export function isCompileFile(file: string): boolean {
   return !stepsOutside(path.relative(COMPILE_ROOT, file));
}

/**
 * `text` with the package's own folder's URL turned into the compile folder's:
 * a name a caller sends back. The URL is read encoded and decoded, because
 * Malloy decodes the URL of an import: a plan of 0.30 and before named a source
 * of an imported file by the decoded one.
 */
export function inCompileFolder(text: string, packagePath: string): string {
   const own = pathToFileURL(path.resolve(packagePath)).href;
   return [own, decodeURI(own)].reduce(
      (named, href) =>
         named.replaceAll(
            `${href}/`,
            () => `${pathToFileURL(COMPILE_ROOT).href}/`,
         ),
      text,
   );
}
