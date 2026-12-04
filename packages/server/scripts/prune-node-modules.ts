// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import { createRequire } from "module";
import path from "path";
import { EXTERNALS } from "../externals";

export interface Platform {
   platform: string;
   arch: string;
   libc: "glibc" | "musl";
}

export interface InstalledPackage {
   name: string;
   version: string;
   /** The package directory, after realpath. */
   dir: string;
}

/** Packages the walker skips, by name, with why. */
export const NOT_SHIPPED: ReadonlyMap<string, string> = new Map([
   ["pg-native", "pg's optional native binding, never installed"],
   // Remove when db-duckdb stops declaring these as hard dependencies.
   ["@duckdb/duckdb-wasm", "reached only from db-duckdb's ./wasm entry"],
   ["@motherduck/wasm-client", "reached only from db-duckdb's ./wasm entry"],
]);

interface Manifest {
   name?: string;
   version?: string;
   dependencies?: Record<string, string>;
   optionalDependencies?: Record<string, string>;
   peerDependencies?: Record<string, string>;
   os?: string | string[];
   cpu?: string | string[];
   libc?: string | string[];
}

function defaultPlatform(): Platform {
   // The check @duckdb/node-bindings' loader makes, so this names the binding that loads.
   const bindings = createRequire(import.meta.url).resolve(
      "@duckdb/node-bindings/package.json",
   );
   const family = (
      createRequire(bindings)("detect-libc") as { familySync(): string | null }
   ).familySync();
   return {
      platform: process.platform,
      arch: process.arch,
      libc: family === "musl" ? "musl" : "glibc",
   };
}

const toList = (field: string | string[] | undefined): string[] =>
   typeof field === "string" ? [field] : (field ?? []);

/** npm-install-checks' rule for an os, cpu or libc list: `!x` excludes x, `any` allows all, else the value must be listed. */
function allows(list: string[], value: string): boolean {
   if (list.length === 0 || (list.length === 1 && list[0] === "any"))
      return true;
   if (list.includes(`!${value}`)) return false;
   const positive = list.filter((entry) => !entry.startsWith("!"));
   return positive.length === 0 || positive.includes(value);
}

function matchesOsAndCpu(m: Manifest, p: Platform): boolean {
   return allows(toList(m.os), p.platform) && allows(toList(m.cpu), p.arch);
}

/** Off Linux there is no libc, so a package that names one is not allowed. */
function matchesLibc(m: Manifest, p: Platform): boolean {
   const list = toList(m.libc);
   if (list.length === 0) return true;
   return p.platform === "linux" && allows(list, p.libc);
}

/** The package `name` as Node resolves it from `fromDir`, or undefined. */
function resolveInstalled(
   name: string,
   fromDir: string,
): { dir: string; manifest: Manifest } | undefined {
   for (let dir = fromDir; ; dir = path.dirname(dir)) {
      if (path.basename(dir) !== "node_modules") {
         const manifestPath = path.join(
            dir,
            "node_modules",
            name,
            "package.json",
         );
         if (fs.existsSync(manifestPath)) {
            return {
               dir: fs.realpathSync(path.dirname(manifestPath)),
               manifest: JSON.parse(fs.readFileSync(manifestPath, "utf8")),
            };
         }
      }
      if (path.dirname(dir) === dir) return undefined;
   }
}

/**
 * Every installed package reachable from `roots` through dependencies,
 * optionalDependencies and peerDependencies, keyed by realpath. An optional
 * dependency the platform excludes (npm's os, cpu and libc rule) is skipped.
 */
export function dependencyClosure(opts: {
   from: string;
   roots: readonly string[];
   platform?: Platform;
   /** Names the roots' dependent in a missing-root error. */
   rootLabel?: string;
}): Map<string, InstalledPackage> {
   const platform = opts.platform ?? defaultPlatform();
   const closure = new Map<string, InstalledPackage>();

   const visit = (
      name: string,
      fromDir: string,
      dependent: string,
      required: boolean,
   ): void => {
      if (NOT_SHIPPED.has(name) || name.startsWith("@types/")) return;
      const found = resolveInstalled(name, fromDir);
      if (!found) {
         if (required)
            throw new Error(
               `${name}, needed by ${dependent}, is not installed`,
            );
         return;
      }
      if (closure.has(found.dir)) return;
      const { dir, manifest } = found;
      if (typeof manifest.version !== "string")
         throw new Error(`${dir}/package.json has no version`);
      const installed = {
         name: manifest.name ?? name,
         version: manifest.version,
         dir,
      };
      closure.set(dir, installed);

      for (const dep of Object.keys(manifest.dependencies ?? {}))
         visit(dep, dir, installed.name, true);
      for (const dep of Object.keys(manifest.peerDependencies ?? {}))
         visit(dep, dir, installed.name, false);

      const optionals = Object.keys(manifest.optionalDependencies ?? {})
         .filter((dep) => !NOT_SHIPPED.has(dep))
         .map((dep) => ({
            dep,
            manifest: resolveInstalled(dep, dir)?.manifest,
         }))
         .filter(
            (o): o is { dep: string; manifest: Manifest } =>
               o.manifest !== undefined &&
               matchesOsAndCpu(o.manifest, platform),
         );
      const kept = optionals.filter(({ manifest }) =>
         matchesLibc(manifest, platform),
      );
      if (optionals.length > 0 && kept.length === 0) {
         throw new Error(
            `${installed.name}@${installed.version} has no installed optional dependency for ${platform.platform}/${platform.arch}/${platform.libc}: ${optionals.map((o) => o.dep).join(", ")} all need another libc`,
         );
      }
      for (const { dep } of kept) visit(dep, dir, installed.name, false);
   };

   for (const root of opts.roots)
      visit(root, opts.from, opts.rootLabel ?? "the bundle", true);
   return closure;
}

/** Removes a package directory, or a link to one without following it. */
function removeEntry(entry: string): void {
   if (fs.lstatSync(entry).isSymbolicLink()) fs.unlinkSync(entry);
   else fs.rmSync(entry, { recursive: true, force: true });
}

/**
 * Deletes every package under `nodeModules` that is not in the dependency
 * closure of `roots`, recursing into kept packages' own node_modules. A link
 * is unlinked, so a workspace link's target is untouched. `removed` holds
 * `/`-separated paths relative to `nodeModules`.
 */
export function pruneNodeModules(opts: {
   from: string;
   nodeModules: string;
   roots: readonly string[];
   platform?: Platform;
}): { kept: number; removed: string[] } {
   const closure = dependencyClosure(opts);
   const realNodeModules = fs.realpathSync(opts.nodeModules);
   // A target outside `from`'s Node lookup would be emptied while the post-condition still held.
   const lookup: string[] = [];
   for (let dir = path.resolve(opts.from); ; dir = path.dirname(dir)) {
      const candidate = path.join(dir, "node_modules");
      if (path.basename(dir) !== "node_modules" && fs.existsSync(candidate))
         lookup.push(fs.realpathSync(candidate));
      if (path.dirname(dir) === dir) break;
   }
   if (!lookup.includes(realNodeModules)) {
      throw new Error(
         `${opts.nodeModules} is not where ${opts.from} resolves its packages`,
      );
   }
   const removed: string[] = [];
   const record = (entry: string): void => {
      removed.push(
         path.relative(opts.nodeModules, entry).split(path.sep).join("/"),
      );
   };

   const pruneEntry = (entry: string): void => {
      let real: string | undefined;
      try {
         real = fs.realpathSync(entry);
      } catch (error) {
         // A dangling link has no package to keep.
         const code = (error as NodeJS.ErrnoException).code;
         if (code !== "ENOENT" && code !== "ELOOP") throw error;
      }
      if (real !== undefined && closure.has(real)) {
         // A kept link to outside the tree is not ours to prune.
         const rel = path.relative(realNodeModules, real);
         if (rel.startsWith("..") || path.isAbsolute(rel)) return;
         const nested = path.join(real, "node_modules");
         if (!fs.existsSync(nested)) return;
         // Through a link, the walk would leave the tree it was asked to prune.
         if (fs.lstatSync(nested).isSymbolicLink())
            throw new Error(`${nested} is a link, not a directory`);
         pruneDir(nested);
         return;
      }
      removeEntry(entry);
      record(entry);
   };

   const pruneDir = (nodeModules: string): void => {
      for (const dirent of fs.readdirSync(nodeModules, {
         withFileTypes: true,
      })) {
         if (dirent.name.startsWith(".")) continue;
         const entry = path.join(nodeModules, dirent.name);
         if (!dirent.name.startsWith("@")) {
            pruneEntry(entry);
            continue;
         }
         if (!dirent.isDirectory())
            throw new Error(`${entry} is a scope, but not a directory`);
         for (const member of fs.readdirSync(entry)) {
            pruneEntry(path.join(entry, member));
         }
         if (fs.readdirSync(entry).length === 0) fs.rmdirSync(entry);
      }
      pruneBin(path.join(nodeModules, ".bin"));
   };

   // A .bin link whose target was pruned would dangle.
   const pruneBin = (bin: string): void => {
      if (!fs.existsSync(bin)) return;
      // Through a link, the walk would leave the tree it was asked to prune.
      if (fs.lstatSync(bin).isSymbolicLink())
         throw new Error(`${bin} is a link, not a directory`);
      for (const name of fs.readdirSync(bin)) {
         const entry = path.join(bin, name);
         if (fs.lstatSync(entry).isSymbolicLink() && !fs.existsSync(entry)) {
            fs.unlinkSync(entry);
            record(entry);
         }
      }
   };

   pruneDir(opts.nodeModules);
   for (const { name, dir } of closure.values()) {
      if (!fs.existsSync(path.join(dir, "package.json")))
         throw new Error(`the prune removed ${name}, which the closure keeps`);
   }
   return { kept: closure.size, removed: removed.sort() };
}

if (import.meta.main) {
   const nodeModules = process.argv[2];
   if (!nodeModules) {
      console.error("usage: bun prune-node-modules.ts <node_modules to prune>");
      process.exit(2);
   }
   const platform = defaultPlatform();
   const { kept, removed } = pruneNodeModules({
      from: path.resolve(import.meta.dirname, ".."),
      nodeModules: path.resolve(nodeModules),
      roots: EXTERNALS,
      platform,
   });
   console.log(
      `kept ${kept} packages, removed ${removed.length} (${platform.platform}/${platform.arch}/${platform.libc})`,
   );
}
