// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import { builtinModules } from "module";
import path from "path";
import { dependencyClosure } from "./scripts/prune-node-modules";

/**
 * Packages the bundle references only through absolute paths Bun baked in from
 * `__dirname`, which the image deliberately does not install.
 */
export const PATH_LOADS_NOT_SHIPPED: ReadonlyMap<string, string> = new Map([
   [
      "@grpc/grpc-js",
      "its channelz, xDS and ORCA .proto files load only when those features are enabled, which Publisher never does",
   ],
   [
      "ssh2",
      "pagent.exe is the Windows SSH agent, never used in the Linux image",
   ],
]);

/** The sdk's devDependencies that its Vite build inlines into the Console (highlighter.ts). */
const CONSOLE_INLINED_DEV_DEPENDENCIES = [
   "shiki",
   "@shikijs/langs",
   "@shikijs/themes",
];

// Bun's builtinModules lists these, but under Node they are npm packages.
const NPM_PACKAGES_IN_BUN_BUILTINS = new Set(["ws", "undici", "bun"]);

const ARGUMENT = String.raw`(?:[^()]|\([^()]*\))*`;
const LITERAL = String.raw`\(\s*["']([^"']+)["']\s*\)`;
const BINDING =
   /\b(?:var|let|const)\s+([\w$]+)\s*=\s*(?:\/\*[^*]*\*\/\s*)?(?:[\w$]+\.)?createRequire\d*\(/g;
const DIRECT_LOADS = [
   new RegExp(
      String.raw`\bcreateRequire\d*\(${ARGUMENT}\)(?:\.resolve)?${LITERAL}`,
      "g",
   ),
   new RegExp(String.raw`\bimport\.meta\.resolve${LITERAL}`, "g"),
   new RegExp(String.raw`(?<![\w$.])import${LITERAL}`, "g"),
];
const ABSOLUTE_PATH = /["']((?:\/|[A-Za-z]:[\\/])[^"'\n]*)["']/g;

/** The package a bare specifier or a path below node_modules names: `@s/b/x` is `@s/b`. */
function packageOf(specifier: string): string {
   const [first, second] = specifier.split("/");
   return first.startsWith("@") ? `${first}/${second}` : first;
}

function scan(code: string): { named: Set<string>; baked: Set<string> } {
   const named = new Set<string>();
   const baked = new Set<string>();

   // `var require2 = createRequire2(import.meta.url)` is how Bun emits a createRequire read.
   const requires = new Set(["__require"]);
   for (const [, name] of code.matchAll(BINDING)) requires.add(name);
   const loads = [
      ...DIRECT_LOADS,
      ...[...requires].map(
         (name) =>
            new RegExp(
               String.raw`(?<![\w$.])${name.replaceAll("$", String.raw`\$`)}(?:\.resolve)?${LITERAL}`,
               "g",
            ),
      ),
   ];
   for (const pattern of loads) {
      for (const [, specifier] of code.matchAll(pattern)) {
         if (/^[./]|^[a-z][\w+.-]*:/i.test(specifier)) continue;
         const first = specifier.split("/")[0];
         if (
            builtinModules.includes(first) &&
            !NPM_PACKAGES_IN_BUN_BUILTINS.has(first)
         )
            continue;
         named.add(packageOf(specifier));
      }
   }

   const marker = "/node_modules/";
   for (const [, literal] of code.matchAll(ABSOLUTE_PATH)) {
      const file = literal.replace(/\\+/g, "/");
      const at = file.lastIndexOf(marker);
      if (at === -1) continue;
      const name = packageOf(file.slice(at + marker.length));
      if (name && name !== "@") baked.add(name);
   }
   return { named, baked };
}

/**
 * The sorted npm package names that bundled code loads at run time: through
 * require, createRequire, import.meta.resolve or import() with a literal, or
 * through an absolute path below node_modules that Bun baked into the output.
 */
export function runtimeLoads(code: string): string[] {
   const { named, baked } = scan(code);
   return [...new Set([...named, ...baked])].sort();
}

/**
 * The runtime loads that are neither in `externals` nor a baked path to a
 * package in PATH_LOADS_NOT_SHIPPED. The image installs only `externals`.
 */
export function unexpectedRuntimeLoads(
   code: string,
   externals: readonly string[],
): string[] {
   const { named, baked } = scan(code);
   return [...new Set([...named, ...baked])]
      .filter(
         (name) =>
            !externals.includes(name) &&
            !(
               baked.has(name) &&
               !named.has(name) &&
               PATH_LOADS_NOT_SHIPPED.has(name)
            ),
      )
      .sort();
}

type NamedPackage = { name: string; version: string };

const byKey = ([a]: [string, unknown], [b]: [string, unknown]): number =>
   a < b ? -1 : a > b ? 1 : 0;

const uniqueSorted = (pkgs: Iterable<NamedPackage>): NamedPackage[] =>
   [
      ...new Map(
         [...pkgs].map((p): [string, NamedPackage] => [
            `${p.name}@${p.version}`,
            { name: p.name, version: p.version },
         ]),
      ).entries(),
   ]
      .sort(byKey)
      .map(([, pkg]) => pkg);

/**
 * The npm packages whose files Bun bundled, from the metafile's inputs
 * (relative to `root`). Workspace sources have no node_modules segment.
 */
export function bundledPackages(
   inputs: Iterable<string>,
   root: string,
): NamedPackage[] {
   const found: NamedPackage[] = [];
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
      found.push({ name: manifest.name, version: manifest.version });
   }
   return uniqueSorted(found);
}

/**
 * The npm packages in the Console: what its two Vite builds bundle, taken as
 * the dependency closure of the app's and the sdk's dependencies.
 */
export function consolePackages(opts: {
   appDir: string;
   sdkDir: string;
}): NamedPackage[] {
   const dependencies = (dir: string): string[] =>
      Object.keys(
         (
            JSON.parse(
               fs.readFileSync(path.join(dir, "package.json"), "utf8"),
            ) as { dependencies?: Record<string, string> }
         ).dependencies ?? {},
      );
   const closures = [
      dependencyClosure({
         from: opts.appDir,
         roots: dependencies(opts.appDir),
         rootLabel: "the Console (packages/app)",
      }),
      dependencyClosure({
         from: opts.sdkDir,
         roots: [
            ...dependencies(opts.sdkDir),
            ...CONSOLE_INLINED_DEV_DEPENDENCIES,
         ],
         rootLabel: "the Console (packages/sdk)",
      }),
   ];
   return uniqueSorted(
      closures
         .flatMap((closure) => [...closure.values()])
         // Workspace packages (the sdk, reached through the app) are not npm packages.
         .filter(({ dir }) =>
            dir.replaceAll("\\", "/").includes("/node_modules/"),
         ),
   );
}

/** A CycloneDX 1.5 list of npm packages, one component per name@version. */
export function cycloneDx(pkgs: readonly NamedPackage[]): object {
   const components = new Map<string, object>();
   for (const { name, version } of pkgs) {
      const purl = `pkg:npm/${name.replace(/^@/, "%40")}@${encodeURIComponent(version)}`;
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
         .sort(byKey)
         .map(([, component]) => component),
   };
}
