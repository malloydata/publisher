// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import path from "path";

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
const NOT_SHIPPED: ReadonlyMap<string, string> = new Map([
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
   os?: string[];
   cpu?: string[];
   libc?: string[];
}

function defaultPlatform(): Platform {
   // The check @duckdb/node-bindings' loader makes, so this names the binding that loads.
   const family = (
      require("detect-libc") as { familySync(): string | null }
   ).familySync();
   return {
      platform: process.platform,
      arch: process.arch,
      libc: family === "musl" ? "musl" : "glibc",
   };
}

/** npm's rule for an os, cpu or libc list: `!x` excludes x; otherwise the value must be listed. */
function allows(list: string[] | undefined, value: string): boolean {
   if (!list || list.length === 0) return true;
   if (list.includes(`!${value}`)) return false;
   const positive = list.filter((entry) => !entry.startsWith("!"));
   return positive.length === 0 || positive.includes(value);
}

function matchesOsAndCpu(m: Manifest, p: Platform): boolean {
   return allows(m.os, p.platform) && allows(m.cpu, p.arch);
}

function matchesLibc(m: Manifest, p: Platform): boolean {
   return p.platform !== "linux" || allows(m.libc, p.libc);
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
      const installed = {
         name: manifest.name ?? name,
         version: manifest.version ?? "",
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

   for (const root of opts.roots) visit(root, opts.from, "the bundle", true);
   return closure;
}
