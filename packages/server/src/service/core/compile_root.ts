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

/** Each folder from the package's up to the top, in both places, deepest first; `spelled` writes the URL on disk. */
function folders(
   packagePath: string,
   spelled: (href: string) => string,
): [compile: string, disk: string][] {
   const pairs: [string, string][] = [];
   let compile = COMPILE_ROOT;
   let disk = path.resolve(packagePath);
   for (;;) {
      pairs.push([
         pathToFileURL(compile).href,
         spelled(pathToFileURL(disk).href),
      ]);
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

/** The length Malloy writes before a URL in a given's ID. */
const URL_LENGTH = /(\d+):(?=file:)/g;

/**
 * What names every file of the compile folder in `packagePath`, for the many
 * texts of one value.
 *
 * With `modelPath`, the texts are of that model's definition, and are named as
 * a compile in the package's own folder names them: Malloy decodes the URL of
 * an imported file, and not the model's own.
 */
export function packageFolderNamer(
   packagePath: string,
   modelPath?: string,
): (text: string) => string {
   let encoded: [compile: string, disk: string][] | undefined;
   let decoded: [compile: string, disk: string][] | undefined;
   const own = modelPath === undefined ? "" : compileURL(modelPath).href;
   const turned = (part: string) =>
      // A definition's text names one file, at its end.
      (part.endsWith(own)
         ? (encoded ??= folders(packagePath, (href) => href))
         : (decoded ??= folders(packagePath, decodeURI))
      ).reduce(
         (named, [compile, disk]) => named.replaceAll(compile, () => disk),
         part,
      );
   return (text) => {
      if (!text.includes(TOP_NAME)) return text;
      let named = "";
      let at = 0;
      for (const { index, 0: found, 1: length } of text.matchAll(URL_LENGTH)) {
         const from = index + found.length;
         const to = from + Number(length);
         // The URL can hold a space, so only its length says where it ends.
         if (from < at || to > text.length || /^[^\s",]/.test(text.slice(to)))
            continue;
         const url = turned(text.slice(from, to));
         named += `${turned(text.slice(at, index))}${url.length}:${url}`;
         at = to;
      }
      return named + turned(text.slice(at));
   };
}

/**
 * `text`, a string of `modelPath`'s definition, with a file it ends with spelled as
 * Malloy names an import: decoded, unless it is the model's own. For a stored key
 * made from a definition when imports were named so.
 */
export function spelledAsImported(text: string, modelPath: string): string {
   const from = text.lastIndexOf(pathToFileURL(TOP).href);
   const url = from < 0 ? "" : text.slice(from);
   if (!url.includes("%") || url === compileURL(modelPath).href) return text;
   let decoded: string;
   try {
      decoded = decodeURI(url);
   } catch {
      return text;
   }
   // A given's ID holds the length of its URL before it.
   const length = `${url.length}:`;
   const before = text.slice(0, from);
   return before.endsWith(length)
      ? `${before.slice(0, -length.length)}${decoded.length}:${decoded}`
      : before + decoded;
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
