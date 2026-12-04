// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import { builtinModules } from "module";
import path from "path";

// Bun's metafile can't serve as this guard: it marks type-only imports
// external and misses createRequire reads, which is why the output is scanned.
const LOAD_PATTERNS = [
   /\b__require(?:\.resolve)?\(\s*["']([^"']+)["']\s*\)/g,
   /\bcreateRequire\d*\([^()]*\)(?:\.resolve)?\(\s*["']([^"']+)["']\s*\)/g,
   /\bimport\.meta\.resolve\(\s*["']([^"']+)["']\s*\)/g,
   /\bimport\(\s*["']([^"']+)["']\s*\)/g,
];

/** The package a bare specifier names: `@s/b/x` is `@s/b`, `a/x` is `a`. */
function packageOf(specifier: string): string {
   const [first, second] = specifier.split("/");
   return first.startsWith("@") ? `${first}/${second}` : first;
}

/** The sorted npm package names that bundled code loads at run time. */
export function runtimeLoads(code: string): string[] {
   const names = new Set<string>();
   for (const pattern of LOAD_PATTERNS) {
      for (const [, specifier] of code.matchAll(pattern)) {
         if (/^[./]|^(node|bun):/.test(specifier)) continue;
         if (builtinModules.includes(specifier.split("/")[0])) continue;
         names.add(packageOf(specifier));
      }
   }
   return [...names].sort();
}

/**
 * The npm packages whose files Bun bundled, from the metafile's inputs
 * (relative to `root`). Workspace sources have no node_modules segment.
 */
export function bundledPackages(
   inputs: Iterable<string>,
   root: string,
): { name: string; version: string }[] {
   const found = new Map<string, { name: string; version: string }>();
   for (const input of inputs) {
      const file = fs
         .realpathSync(path.resolve(root, input))
         .replaceAll("\\", "/");
      const marker = "/node_modules/";
      const at = file.lastIndexOf(marker);
      if (at === -1) continue;
      const parts = file.slice(at + marker.length).split("/");
      const dir = `${file.slice(0, at + marker.length)}${parts.slice(0, parts[0].startsWith("@") ? 2 : 1).join("/")}`;
      const manifest = JSON.parse(
         fs.readFileSync(`${dir}/package.json`, "utf8"),
      ) as { name?: unknown; version?: unknown };
      if (
         typeof manifest.name !== "string" ||
         typeof manifest.version !== "string"
      )
         throw new Error(`${dir}/package.json has no name or version`);
      found.set(`${manifest.name}@${manifest.version}`, {
         name: manifest.name,
         version: manifest.version,
      });
   }
   return [...found.entries()]
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, pkg]) => pkg);
}

/** A CycloneDX 1.5 list of npm packages, one component per name@version. */
export function cycloneDx(
   pkgs: readonly { name: string; version: string }[],
): object {
   const components = new Map<string, object>();
   for (const { name, version } of pkgs) {
      const purl = `pkg:npm/${name.replace(/^@/, "%40")}@${version}`;
      components.set(purl, {
         type: "library",
         name,
         version,
         purl,
         "bom-ref": purl,
      });
   }
   return {
      bomFormat: "CycloneDX",
      specVersion: "1.5",
      version: 1,
      metadata: {
         component: { type: "application", name: "@malloy-publisher/server" },
      },
      components: [...components.entries()]
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
         .map(([, component]) => component),
   };
}
