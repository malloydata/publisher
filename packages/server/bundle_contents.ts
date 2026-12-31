// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import { builtinModules } from "module";
import path from "path";
import { dependencyClosure } from "./scripts/prune-node-modules";

/**
 * Absolute paths into packages the image does not install, which Bun baked in
 * from `__dirname`, keyed by the path below `node_modules/`. Each is never read.
 */
export const PATH_LOADS_NOT_SHIPPED: ReadonlyMap<string, string> = new Map([
   [
      "@grpc/grpc-js/build/src",
      "its channelz, xDS and ORCA .proto files load only when those features are enabled, which Publisher never does",
   ],
   [
      "ssh2/lib",
      "its only reader is pagent.exe, the Windows SSH agent, never used in the Linux image",
   ],
   [
      "ssh2/lib/protocol/crypto",
      "poly1305.js bakes __dirname harmlessly because its wasm is an inline data: URI",
   ],
   [
      "ssh2/lib/protocol/crypto/poly1305.js",
      "poly1305.js bakes __filename harmlessly because its wasm is an inline data: URI",
   ],
]);

/** The sdk's devDependencies that its Vite build inlines into the Console (highlighter.ts). */
const CONSOLE_INLINED_DEV_DEPENDENCIES = [
   "shiki",
   "@shikijs/langs",
   "@shikijs/themes",
   // Malloy's published grammars, and the tag grammar they embed.
   "@malloydata/syntax-highlight",
   "@malloydata/motly-ts-parser",
];

// Bun's builtinModules lists these, but under Node they are npm packages.
const NPM_PACKAGES_IN_BUN_BUILTINS = new Set(["ws", "undici", "bun"]);

const ARGUMENT = String.raw`(?:[^()]|\([^()]*\))*`;
const LITERAL = String.raw`\(\s*["']([^"']+)["']\s*\)`;
const ABSOLUTE_PATH = /["']((?:\/|[A-Za-z]:[\\/])[^"'\n]*)["']/g;

/** The package a bare specifier or a path below node_modules names: `@s/b/x` is `@s/b`. */
export function packageOf(specifier: string): string {
   const [first, second] = specifier.split("/");
   return first.startsWith("@") ? `${first}/${second}` : first;
}

function scan(code: string): {
   named: Set<string>;
   /** Each absolute path below node_modules, keyed by the part below it. */
   baked: Map<string, string>;
} {
   // What `createRequire` is called in this output: Bun numbers its helper
   // imports, and an `import { createRequire as cr }` stays `cr`.
   const factories = [
      "createRequire\\d*",
      ...[...code.matchAll(/\bcreateRequire\s+as\s+([\w$]+)/g)].map(
         ([, alias]) => alias.replaceAll("$", String.raw`\$`),
      ),
   ].join("|");
   // A member `createRequire` follows any expression (`__require("module").createRequire(u)`,
   // `(0, m.createRequire)(u)`); a bare name or alias must not be a member itself.
   const call = String.raw`(?:\.createRequire\d*\)?|(?<![\w$.])(?:${factories}))\(${ARGUMENT}\)`;

   // A binding holds a createRequire result, as in `var r = createRequire(u)` or,
   // inside Bun's `__esm` wrappers, a bare `r = createRequire(u)` hoisted by `var r;`.
   // A call on the result, as in `x = createRequire(u)("p")`, is not one.
   const bindings = new RegExp(
      String.raw`(?<![\w$.])([\w$]+)\s*=\s*(?:\/\*[^*]*\*\/\s*)?(?:(?:\(0,\s*)?(?:[\w$]+(?:\([^()]*\))?\.)*createRequire\d*\)?|${factories})\(${ARGUMENT}\)(?!\s*[.(\[])`,
      "g",
   );
   const requires = new Set(["__require"]);
   for (const [, name] of code.matchAll(bindings)) requires.add(name);

   const loads = [
      new RegExp(`${call}(?:\\.resolve)?${LITERAL}`, "g"),
      new RegExp(String.raw`\bimport\.meta\.resolve${LITERAL}`, "g"),
      new RegExp(String.raw`(?<![\w$.])import${LITERAL}`, "g"),
      ...[...requires].map(
         (name) =>
            new RegExp(
               String.raw`(?<![\w$.])${name.replaceAll("$", String.raw`\$`)}(?:\.resolve)?${LITERAL}`,
               "g",
            ),
      ),
   ];
   const named = new Set<string>();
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

   const baked = new Map<string, string>();
   const marker = "/node_modules/";
   for (const [, literal] of code.matchAll(ABSOLUTE_PATH)) {
      const file = literal.replace(/\\+/g, "/");
      const at = file.lastIndexOf(marker);
      if (at === -1) continue;
      const below = file.slice(at + marker.length).replace(/\/$/, "");
      const name = packageOf(below);
      if (name && name !== "@" && !baked.has(below)) baked.set(below, literal);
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
   return [...new Set([...named, ...[...baked.keys()].map(packageOf)])].sort();
}

/**
 * The runtime loads of `code` (`loads`) and those the image does not cover:
 * `named` ones that are not in `externals`, and `baked` paths below a package
 * that is not external, unless PATH_LOADS_NOT_SHIPPED lists the path.
 */
export function unexpectedRuntimeLoads(
   code: string,
   externals: readonly string[],
): {
   loads: string[];
   named: string[];
   baked: { name: string; path: string; literal: string }[];
} {
   const { named, baked } = scan(code);
   const covered = (name: string): boolean => externals.includes(name);
   return {
      loads: [
         ...new Set([...named, ...[...baked.keys()].map(packageOf)]),
      ].sort(),
      named: [...named].filter((name) => !covered(name)).sort(),
      baked: [...baked]
         .map(([path, literal]) => ({ name: packageOf(path), path, literal }))
         .filter(
            ({ name, path }) =>
               !named.has(name) &&
               !covered(name) &&
               !PATH_LOADS_NOT_SHIPPED.has(path),
         )
         .sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0)),
   };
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
      const dir = `${file.slice(0, at + marker.length)}${packageOf(file.slice(at + marker.length))}`;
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
