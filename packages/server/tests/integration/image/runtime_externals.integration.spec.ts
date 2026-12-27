// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   bundledPackages,
   consolePackages,
   cycloneDx,
   packageOf,
   runtimeLoads,
   unexpectedRuntimeLoads,
} from "../../../bundle_contents";
import { EXTERNALS } from "../../../externals";
import {
   dependencyClosure,
   NOT_SHIPPED,
   pruneNodeModules,
   type Platform,
} from "../../../scripts/prune-node-modules";

const roots: string[] = [];
const tmp = (): string => {
   const dir = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "externals-")),
   );
   roots.push(dir);
   return dir;
};
afterEach(() => {
   for (const dir of roots.splice(0))
      fs.rmSync(dir, { recursive: true, force: true });
});

/** Installs `<root>/node_modules/<name>` with a package.json and an index.js. */
function pkg(
   root: string,
   name: string,
   manifest: Record<string, unknown> = { version: "1.0.0" },
): string {
   const dir = path.join(root, "node_modules", name);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "package.json"),
      JSON.stringify({ name, ...manifest }),
   );
   fs.writeFileSync(path.join(dir, "index.js"), "");
   return dir;
}

const norm = (p: string): string => p.replaceAll("\\", "/");

describe("runtimeLoads", () => {
   it("names every package a real Bun bundle loads at run time", async () => {
      const root = tmp();
      pkg(root, "target-a");
      pkg(root, "cjs-dep", { version: "1.0.0" });
      fs.writeFileSync(
         path.join(root, "node_modules/cjs-dep/index.js"),
         'const fs = require("fs");\nexports.resolved = require.resolve("target-a");\nexports.data = fs.readFileSync(__dirname + "/data.txt");\nexports.ws = require("ws");\n',
      );
      pkg(root, "esm-dep", { version: "1.0.0", type: "module" });
      fs.writeFileSync(
         path.join(root, "node_modules/esm-dep/index.js"),
         [
            'import { createRequire } from "module";',
            'import { fileURLToPath } from "url";',
            "const require = createRequire(import.meta.url);",
            'export const b = require("target-b");',
            'export const c = require.resolve("target-c");',
            'export const d = require("target-d/package.json");',
            'export const e = createRequire(fileURLToPath(import.meta.url))("target-e");',
            'export const f = import.meta.resolve("target-f");',
         ].join("\n"),
      );
      pkg(root, "alias-dep", { version: "1.0.0", type: "module" });
      fs.writeFileSync(
         path.join(root, "node_modules/alias-dep/index.js"),
         'import { createRequire as cr } from "module";\nconst r = cr(import.meta.url);\nexport const i = r("target-i");\n',
      );
      pkg(root, "cjs-cr", { version: "1.0.0" });
      fs.writeFileSync(
         path.join(root, "node_modules/cjs-cr/index.js"),
         'exports.a = require("module").createRequire(__filename)("target-x1");\nvar r3 = require("node:module").createRequire(__filename);\nexports.c = r3("target-x3");\n',
      );
      pkg(root, "builtin-dep", { version: "1.0.0", type: "module" });
      fs.writeFileSync(
         path.join(root, "node_modules/builtin-dep/index.js"),
         'export const g = process.getBuiltinModule("module").createRequire(import.meta.url)("target-g2");\n',
      );
      // Required from the entry, esm-dep becomes one of Bun's lazy __esm wrappers.
      fs.writeFileSync(
         path.join(root, "entry.js"),
         'import * as alias from "alias-dep";\nimport * as builtin from "builtin-dep";\nimport cjs from "cjs-dep";\nimport cr from "cjs-cr";\nconst esm = require("esm-dep");\nconsole.log(alias, builtin, cjs, cr, esm);\n',
      );
      const built = await Bun.build({
         entrypoints: [path.join(root, "entry.js")],
         target: "node",
         format: "esm",
         external: ["ws"],
      });
      expect(built.success).toBe(true);
      const output = await built.outputs[0].text();
      expect(output).toContain("__esm(");
      expect(runtimeLoads(output)).toEqual([
         "cjs-cr",
         "cjs-dep",
         "target-a",
         "target-b",
         "target-c",
         "target-d",
         "target-e",
         "target-f",
         "target-g2",
         "target-i",
         "target-x1",
         "target-x3",
         "ws",
      ]);
   });

   it("follows a createRequire result, however Bun names or hoists it, but not a call's result", () => {
      const code = [
         'import { createRequire as cr } from "node:module"',
         'var r = cr(import.meta.url); r("alias-load")',
         'var hoisted; hoisted = /* @__PURE__ */ createRequire2(import.meta.url); hoisted.resolve("hoisted-load")',
         'const h = createRequire(u)("p"); h("span")',
         'entry = loaded(x); entry("result-call")',
         'var r5 = (0, import_module.createRequire)(u); r5("t5")',
         'import_module.default.createRequire(u)("t6")',
      ].join(";\n");
      expect(runtimeLoads(code)).toEqual([
         "alias-load",
         "hoisted-load",
         "p",
         "t5",
         "t6",
      ]);
   });

   it("skips builtins, URL schemes, member calls and relative paths", () => {
      const code = [
         'x.import("y")',
         'import("data:text/javascript,1")',
         '__require("node:path")',
         '__require("fs")',
         '__require("fs/promises")',
         '__require("bun:sqlite")',
         '__require("./x")',
         'createRequire2(entry)("./lang/x")',
         'import("c-pkg")',
      ].join(";\n");
      expect(runtimeLoads(code)).toEqual(["c-pkg"]);
   });

   it("reads an absolute path below node_modules as a load of the last package", () => {
      const code =
         '__require.resolve("/abs/node_modules/a/node_modules/@s/c/x.js"); var p = "C:\\\\app\\\\node_modules\\\\d\\\\x.js"; var q = "/abs/src/x.js";';
      expect(runtimeLoads(code)).toEqual(["@s/c", "d"]);
   });
});

describe("unexpectedRuntimeLoads", () => {
   it("allows externals, and baked paths only to the exact paths the image leaves out", () => {
      const code =
         '__require("@malloydata/malloy"); var p = "/abs/node_modules/ssh2/lib/protocol/crypto/poly1305.js"; var q = "/abs/node_modules/other/x.js";';
      expect(unexpectedRuntimeLoads(code, EXTERNALS)).toEqual({
         loads: ["@malloydata/malloy", "other", "ssh2"],
         named: [],
         baked: [
            {
               name: "other",
               path: "other/x.js",
               literal: "/abs/node_modules/other/x.js",
            },
         ],
      });
      expect(
         unexpectedRuntimeLoads(`${code} __require("ssh2");`, EXTERNALS),
      ).toMatchObject({ named: ["ssh2"] });
   });

   it("fails a second baked path into a package that has an allowed one", () => {
      const code =
         'var a = "/abs/node_modules/ssh2/lib"; var b = "/abs/node_modules/ssh2/lib/other.js"; var c = "/abs/node_modules/@grpc/grpc-js/build/src/extra.js";';
      expect(unexpectedRuntimeLoads(code, EXTERNALS).baked).toEqual([
         {
            name: "@grpc/grpc-js",
            path: "@grpc/grpc-js/build/src/extra.js",
            literal: "/abs/node_modules/@grpc/grpc-js/build/src/extra.js",
         },
         {
            name: "ssh2",
            path: "ssh2/lib/other.js",
            literal: "/abs/node_modules/ssh2/lib/other.js",
         },
      ]);
   });
});

describe("bundledPackages and cycloneDx", () => {
   function fixture(): string {
      const root = tmp();
      pkg(root, "a", { version: "1.0.0" });
      fs.mkdirSync(path.join(root, "node_modules/a/lib"));
      fs.writeFileSync(path.join(root, "node_modules/a/lib/x.js"), "");
      pkg(root, "@s/b", { version: "2.0.0" });
      fs.mkdirSync(path.join(root, "node_modules/@s/b/dist"));
      fs.writeFileSync(path.join(root, "node_modules/@s/b/dist/y.js"), "");
      pkg(path.join(root, "node_modules/a"), "c", { version: "3.0.0" });
      pkg(root, "c", { version: "4.0.0" });
      pkg(root, "c-alias", { name: "c", version: "4.0.0" });
      fs.mkdirSync(path.join(root, "packages/pkg"), { recursive: true });
      fs.writeFileSync(path.join(root, "packages/pkg/i.js"), "");
      fs.writeFileSync(
         path.join(root, "packages/pkg/package.json"),
         JSON.stringify({ name: "@ws/pkg", version: "9.9.9" }),
      );
      fs.mkdirSync(path.join(root, "node_modules/@ws"), { recursive: true });
      fs.symlinkSync(
         path.join(root, "packages/pkg"),
         path.join(root, "node_modules/@ws/pkg"),
         "junction",
      );
      fs.mkdirSync(path.join(root, "src/boot"), { recursive: true });
      fs.writeFileSync(path.join(root, "src/boot/server.ts"), "");
      return root;
   }
   const INPUTS = [
      "node_modules/a/index.js",
      "node_modules/a/lib/x.js",
      "node_modules/@s/b/dist/y.js",
      "node_modules/a/node_modules/c/index.js",
      "node_modules/c/index.js",
      "node_modules/c-alias/index.js",
      "node_modules/@ws/pkg/i.js",
      "src/boot/server.ts",
   ];
   const EXPECTED = [
      { name: "@s/b", version: "2.0.0" },
      { name: "a", version: "1.0.0" },
      { name: "c", version: "3.0.0" },
      { name: "c", version: "4.0.0" },
   ];

   it("lists each real name@version once, and skips workspace sources", () => {
      expect(bundledPackages(INPUTS, fixture())).toEqual(EXPECTED);
   });

   it("throws for a package.json with no version", () => {
      const root = tmp();
      pkg(root, "nover", {});
      expect(() =>
         bundledPackages(["node_modules/nover/index.js"], root),
      ).toThrow(/nover/);
   });

   it("writes a CycloneDX list with scope-encoded purls", () => {
      const bom = cycloneDx(bundledPackages(INPUTS, fixture())) as {
         bomFormat: string;
         specVersion: string;
         components: { purl: string }[];
      };
      expect(bom.bomFormat).toBe("CycloneDX");
      expect(bom.specVersion).toBe("1.5");
      expect(bom.components).toHaveLength(4);
      expect(bom.components.map((c) => c.purl)).toContain(
         "pkg:npm/%40s/b@2.0.0",
      );
   });

   it("lists a name@version given twice once, and encodes the version in the purl", () => {
      const bom = cycloneDx([
         { name: "a", version: "1.0.0+build" },
         { name: "a", version: "1.0.0+build" },
      ]) as { components: { purl: string }[] };
      expect(bom.components.map((c) => c.purl)).toEqual([
         "pkg:npm/a@1.0.0%2Bbuild",
      ]);
   });
});

describe("consolePackages", () => {
   it("takes the app's and the sdk's dependencies and the inlined dev dependencies, not workspace packages", () => {
      const root = tmp();
      const sdk = path.join(root, "packages/sdk");
      const app = path.join(root, "packages/app");
      for (const dir of [sdk, app]) fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(
         path.join(sdk, "package.json"),
         JSON.stringify({
            name: "@ws/sdk",
            version: "0.0.1",
            dependencies: { "sdk-dep": "*" },
            devDependencies: { shiki: "*", "dev-only": "*" },
         }),
      );
      fs.writeFileSync(
         path.join(app, "package.json"),
         JSON.stringify({
            name: "@ws/app",
            version: "0.0.1",
            dependencies: { "@ws/sdk": "workspace:*", "app-dep": "*" },
         }),
      );
      pkg(root, "app-dep", { version: "1.0.0", dependencies: { leaf: "*" } });
      pkg(root, "leaf", { version: "2.0.0" });
      pkg(root, "sdk-dep", { version: "3.0.0" });
      pkg(root, "shiki", { version: "4.0.0" });
      pkg(root, "@shikijs/langs", { version: "4.1.0" });
      pkg(root, "@shikijs/themes", { version: "4.2.0" });
      pkg(root, "@malloydata/syntax-highlight", { version: "4.3.0" });
      pkg(root, "@malloydata/motly-ts-parser", { version: "4.4.0" });
      pkg(root, "dev-only", { version: "5.0.0" });
      fs.mkdirSync(path.join(root, "node_modules/@ws"), { recursive: true });
      fs.symlinkSync(sdk, path.join(root, "node_modules/@ws/sdk"), "junction");
      expect(consolePackages({ appDir: app, sdkDir: sdk })).toEqual([
         { name: "@malloydata/motly-ts-parser", version: "4.4.0" },
         { name: "@malloydata/syntax-highlight", version: "4.3.0" },
         { name: "@shikijs/langs", version: "4.1.0" },
         { name: "@shikijs/themes", version: "4.2.0" },
         { name: "app-dep", version: "1.0.0" },
         { name: "leaf", version: "2.0.0" },
         { name: "sdk-dep", version: "3.0.0" },
         { name: "shiki", version: "4.0.0" },
      ]);
   });

   it("names the Console when a root is missing", () => {
      const root = tmp();
      fs.writeFileSync(
         path.join(root, "package.json"),
         JSON.stringify({ dependencies: { absent: "*" } }),
      );
      expect(() => consolePackages({ appDir: root, sdkDir: root })).toThrow(
         /absent, needed by the Console \(packages\/app\), is not installed/,
      );
   });
});

describe("the Console's SBOM list", () => {
   const packages = path.resolve(import.meta.dir, "../../../..");
   const SKIPPED =
      /\.(spec|test)\.[cm]?[jt]sx?$|(^|\/)(test|__tests__)\/|components\/ReportBuilder\/testing\//;
   const IMPORTS = [
      /^\s*(?:import|export)\s+(?!type\b)[^'"]*?\bfrom\s*["']([^"']+)["']/gm,
      /^\s*import\s*["']([^"']+)["']/gm,
      /(?<![\w$.])import\(\s*["']([^"']+)["']\s*\)/g,
   ];

   /** The package name of each bare specifier the Console's source imports at run time. */
   function importedPackages(dir: string): Set<string> {
      const found = new Set<string>();
      for (const entry of fs.readdirSync(path.join(dir, "src"), {
         recursive: true,
      }) as string[]) {
         const file = norm(entry);
         if (!/\.[cm]?[jt]sx?$/.test(file) || SKIPPED.test(file)) continue;
         const code = fs
            .readFileSync(path.join(dir, "src", entry), "utf8")
            .replace(/\/\*[\s\S]*?\*\//g, "")
            .replace(/^\s*\/\/.*$/gm, "");
         for (const pattern of IMPORTS) {
            for (const [, specifier] of code.matchAll(pattern)) {
               if (/^[./]|^[a-z][\w+.-]*:/i.test(specifier)) continue;
               found.add(packageOf(specifier));
            }
         }
      }
      return found;
   }

   it("leaves out no package, at the version the importer resolves, that the sdk or app source imports", () => {
      const listed = new Set(
         consolePackages({
            appDir: path.join(packages, "app"),
            sdkDir: path.join(packages, "sdk"),
         }).map((pkg) => `${pkg.name}@${pkg.version}`),
      );
      const missing = ["sdk", "app"].flatMap((dir) =>
         [...importedPackages(path.join(packages, dir))]
            .filter(
               (name) =>
                  !name.startsWith("@malloy-publisher/") &&
                  !name.startsWith("@types/"),
            )
            .map((name) => {
               // The first entry is the root, the package as `dir` resolves it.
               const [resolved] = dependencyClosure({
                  from: path.join(packages, dir),
                  roots: [name],
               }).values();
               return `${dir}: ${resolved.name}@${resolved.version}`;
            })
            .filter(
               (entry) => !listed.has(entry.slice(entry.indexOf(" ") + 1)),
            ),
      );
      expect(missing).toEqual([]);
   });
});

describe("EXTERNALS", () => {
   const serverDir = path.resolve(import.meta.dir, "../../..");
   const NOT_SOURCE =
      /\.spec\.ts$|(^|\/)(test_helpers|test_fixtures|testdata|__fixtures__|__snapshots__)\//;

   /** Each specifier the server's source imports from an external package, with the first file that does. */
   function externalSpecifiers(): Map<string, string> {
      const transpiler = new Bun.Transpiler({ loader: "ts" });
      const found = new Map<string, string>();
      for (const entry of fs.readdirSync(path.join(serverDir, "src"), {
         recursive: true,
      }) as string[]) {
         const file = norm(entry);
         if (!file.endsWith(".ts") || NOT_SOURCE.test(file)) continue;
         const code = fs.readFileSync(
            path.join(serverDir, "src", entry),
            "utf8",
         );
         for (const { path: specifier } of transpiler.scanImports(code)) {
            if (/^[./]|^[a-z][\w+.-]*:/i.test(specifier)) continue;
            const name = packageOf(specifier);
            if (!EXTERNALS.includes(name) || name === "pg-native") continue;
            if (!found.has(specifier)) found.set(specifier, `src/${file}`);
         }
      }
      return found;
   }

   /** The never-shipped packages that `specifier`'s own files import, with every bare import left external. */
   async function reachedNeverShipped(
      specifier: string,
      importer: string,
   ): Promise<string[]> {
      let entry: string;
      try {
         entry = Bun.resolveSync(specifier, serverDir);
      } catch (error) {
         throw new Error(
            `${specifier}, imported by ${importer}, does not resolve from packages/server: ${(error as Error).message}`,
         );
      }
      const built = await Bun.build({
         entrypoints: [entry],
         target: "node",
         packages: "external",
         metafile: true,
      });
      if (!built.success)
         throw new Error(
            `${specifier}, imported by ${importer}, did not build: ${built.logs.join("\n")}`,
         );
      return [
         ...new Set(
            Object.values(built.metafile?.inputs ?? {})
               .flatMap((input) => input.imports.map(({ path: p }) => p))
               .filter((p) => !p.startsWith("."))
               .map(packageOf)
               .filter((name) => NOT_SHIPPED.has(name)),
         ),
      ].sort();
   }

   it("are all server dependencies, bar the three nobody declares", () => {
      const manifest = JSON.parse(
         fs.readFileSync(
            path.resolve(import.meta.dir, "../../../package.json"),
            "utf8",
         ),
      ) as { dependencies: Record<string, string> };
      const missing = EXTERNALS.filter(
         (name) =>
            name !== "pg-native" &&
            name !== "@duckdb/node-bindings" &&
            name !== "@databricks/sql" &&
            !(name in manifest.dependencies),
      );
      expect(missing).toEqual([]);
   });

   it("no external entry the server imports reaches a package that is never shipped", async () => {
      const specifiers = externalSpecifiers();
      expect(specifiers.has("@malloydata/db-bigquery")).toBe(true);
      const reached = await Promise.all(
         [...specifiers].map(async ([specifier, importer]) => ({
            specifier,
            importer,
            names: await reachedNeverShipped(specifier, importer),
         })),
      );
      expect(
         reached
            .filter(({ names }) => names.length > 0)
            .map(
               ({ specifier, importer, names }) =>
                  `${specifier}, imported by ${importer}, reaches ${names.join(", ")}`,
            ),
      ).toEqual([]);
   }, 120_000);

   it("fails for a specifier that does not resolve, naming it and its importer", async () => {
      await expect(
         reachedNeverShipped(
            "@malloydata/db-duckdb/does-not-exist",
            "src/x.ts",
         ),
      ).rejects.toThrow(
         /@malloydata\/db-duckdb\/does-not-exist, imported by src\/x\.ts, does not resolve/,
      );
   });

   it("sees a never-shipped package that an external subpath reaches", async () => {
      expect(
         await reachedNeverShipped("@malloydata/db-duckdb/wasm", "src/x.ts"),
      ).toContain("@duckdb/duckdb-wasm");
   });
});

describe("dependencyClosure", () => {
   const linuxX64: Platform = { platform: "linux", arch: "x64", libc: "glibc" };
   const names = (closure: ReturnType<typeof dependencyClosure>): string[] =>
      [...closure.values()].map((p) => `${p.name}@${p.version}`).sort();

   it("follows dependencies, optional and peer dependencies, and nothing else", () => {
      const root = tmp();
      pkg(root, "a", {
         version: "1.0.0",
         dependencies: { b: "*" },
         optionalDependencies: { c: "*" },
         peerDependencies: { d: "*" },
         devDependencies: { dev: "*" },
      });
      for (const n of ["b", "c", "d", "dev", "express"]) pkg(root, n);
      expect(
         names(
            dependencyClosure({ from: root, roots: ["a"], platform: linuxX64 }),
         ),
      ).toEqual(["a@1.0.0", "b@1.0.0", "c@1.0.0", "d@1.0.0"]);
   });

   it("resolves a dependency from its dependent's own node_modules first", () => {
      const root = tmp();
      const a = pkg(root, "a", { version: "1.0.0", dependencies: { b: "*" } });
      pkg(root, "b", { version: "1.0.0" });
      pkg(a, "b", { version: "2.0.0" });
      const closure = dependencyClosure({
         from: root,
         roots: ["a"],
         platform: linuxX64,
      });
      expect(names(closure)).toEqual(["a@1.0.0", "b@2.0.0"]);
      expect(
         [...closure.keys()]
            .map(norm)
            .some((d) => d.endsWith("a/node_modules/b")),
      ).toBe(true);
   });

   describe("platform optionals", () => {
      const manifests: Record<string, Record<string, unknown>> = {
         "bindings-linux-x64": { os: ["linux"], cpu: ["x64"] },
         "bindings-linux-x64-musl": {
            os: ["linux"],
            cpu: ["x64"],
            libc: ["musl"],
         },
         "bindings-linux-arm64": { os: ["linux"], cpu: ["arm64"] },
      };
      function bindings(installed: string[]): string {
         const root = tmp();
         pkg(root, "bindings", {
            version: "1.0.0",
            optionalDependencies: Object.fromEntries(
               Object.keys(manifests).map((n) => [n, "*"]),
            ),
         });
         for (const n of installed)
            pkg(root, n, { version: "1.0.0", ...manifests[n] });
         return root;
      }

      it("keeps only the binding that matches os, cpu and libc", () => {
         const root = bindings(Object.keys(manifests));
         expect(
            names(
               dependencyClosure({
                  from: root,
                  roots: ["bindings"],
                  platform: linuxX64,
               }),
            ),
         ).toEqual(["bindings-linux-x64@1.0.0", "bindings@1.0.0"]);
         expect(
            names(
               dependencyClosure({
                  from: root,
                  roots: ["bindings"],
                  platform: { platform: "linux", arch: "arm64", libc: "glibc" },
               }),
            ),
         ).toEqual(["bindings-linux-arm64@1.0.0", "bindings@1.0.0"]);
      });

      it("throws when libc drops every binding that matches os and cpu", () => {
         const root = bindings(["bindings-linux-x64-musl"]);
         expect(() =>
            dependencyClosure({
               from: root,
               roots: ["bindings"],
               platform: linuxX64,
            }),
         ).toThrow(/bindings@1\.0\.0/);
      });

      it("follows npm's rule: !x excludes, a string is a list, any allows all, and off linux a libc is never allowed", () => {
         const root = tmp();
         pkg(root, "p", {
            version: "1.0.0",
            optionalDependencies: {
               "not-win": "*",
               "mac-musl": "*",
               "mac-string": "*",
               "any-os": "*",
            },
         });
         pkg(root, "not-win", { version: "1.0.0", os: ["!win32"] });
         pkg(root, "mac-musl", {
            version: "1.0.0",
            os: ["darwin"],
            libc: ["musl"],
         });
         pkg(root, "mac-string", {
            version: "1.0.0",
            os: "darwin",
            cpu: "arm64",
         });
         pkg(root, "any-os", { version: "1.0.0", os: ["any"] });
         const mac: Platform = {
            platform: "darwin",
            arch: "arm64",
            libc: "glibc",
         };
         expect(
            names(
               dependencyClosure({ from: root, roots: ["p"], platform: mac }),
            ),
         ).toEqual([
            "any-os@1.0.0",
            "mac-string@1.0.0",
            "not-win@1.0.0",
            "p@1.0.0",
         ]);
         expect(
            names(
               dependencyClosure({
                  from: root,
                  roots: ["p"],
                  platform: { platform: "win32", arch: "x64", libc: "glibc" },
               }),
            ),
         ).toEqual(["any-os@1.0.0", "p@1.0.0"]);
      });
   });

   it("skips a missing optional or peer dependency, and ends a cycle", () => {
      const root = tmp();
      pkg(root, "a", {
         version: "1.0.0",
         dependencies: { b: "*" },
         optionalDependencies: { "no-such-optional": "*" },
         peerDependencies: { "no-such-peer": "*" },
      });
      pkg(root, "b", { version: "1.0.0", dependencies: { a: "*" } });
      expect(
         names(
            dependencyClosure({ from: root, roots: ["a"], platform: linuxX64 }),
         ),
      ).toEqual(["a@1.0.0", "b@1.0.0"]);
   });

   it("throws for an installed package with no version", () => {
      const root = tmp();
      pkg(root, "nover", {});
      expect(() =>
         dependencyClosure({
            from: root,
            roots: ["nover"],
            platform: linuxX64,
         }),
      ).toThrow(/nover.*has no version/);
   });

   it("leaves out what is never shipped and @types", () => {
      const root = tmp();
      pkg(root, "a", {
         version: "1.0.0",
         dependencies: { "@duckdb/duckdb-wasm": "*", "@types/node": "*" },
      });
      pkg(root, "@duckdb/duckdb-wasm");
      pkg(root, "@types/node");
      expect(
         names(
            dependencyClosure({ from: root, roots: ["a"], platform: linuxX64 }),
         ),
      ).toEqual(["a@1.0.0"]);
   });

   it("does not throw for a root that is never installed", () => {
      expect(
         dependencyClosure({
            from: tmp(),
            roots: ["pg-native"],
            platform: linuxX64,
         }).size,
      ).toBe(0);
   });

   it("throws for a missing root or hard dependency, naming who needed it", () => {
      expect(() =>
         dependencyClosure({
            from: tmp(),
            roots: ["absent"],
            platform: linuxX64,
         }),
      ).toThrow(/absent, needed by the bundle, is not installed/);
      const root = tmp();
      pkg(root, "a", { version: "1.0.0", dependencies: { b: "*" } });
      expect(() =>
         dependencyClosure({ from: root, roots: ["a"], platform: linuxX64 }),
      ).toThrow(/b, needed by a, is not installed/);
   });
});

describe("pruneNodeModules", () => {
   const linuxX64: Platform = { platform: "linux", arch: "x64", libc: "glibc" };
   const exists = (p: string): boolean => fs.existsSync(p);

   it("prunes to the closure", () => {
      const root = tmp();
      pkg(root, "a", { version: "1.0.0", dependencies: { b: "*" } });
      pkg(root, "b");
      pkg(root, "express");
      pkg(path.join(root, "node_modules/express"), "y");
      pkg(path.join(root, "node_modules/a"), "nested");
      pkg(path.join(root, "node_modules/b"), "gone");
      pkg(root, "@s/unused");
      const bin = path.join(root, "node_modules/.bin");
      fs.mkdirSync(bin);
      const nm = path.join(root, "node_modules");
      for (const name of ["express", "a"])
         fs.symlinkSync(path.join(nm, name), path.join(bin, name), "junction");
      fs.mkdirSync(path.join(root, "node_modules/.cache"));

      const result = pruneNodeModules({
         from: root,
         nodeModules: path.join(root, "node_modules"),
         roots: ["a"],
         platform: linuxX64,
      });

      expect(result.kept).toBe(2);
      expect(result.removed).toEqual([
         ".bin/express",
         "@s/unused",
         "a/node_modules/nested",
         "b/node_modules/gone",
         "express",
      ]);
      expect(exists(path.join(nm, "express"))).toBe(false);
      expect(exists(path.join(nm, "@s"))).toBe(false);
      expect(exists(path.join(bin, "express"))).toBe(false);
      expect(fs.lstatSync(path.join(bin, "a")).isSymbolicLink()).toBe(true);
      expect(exists(path.join(nm, ".cache"))).toBe(true);
      expect(exists(path.join(nm, "a/index.js"))).toBe(true);
      expect(exists(path.join(nm, "b/index.js"))).toBe(true);
   });

   it("a workspace symlink is unlinked, its target untouched", () => {
      const root = tmp();
      pkg(root, "a");
      const target = path.join(root, "packages/server");
      fs.mkdirSync(target, { recursive: true });
      fs.writeFileSync(path.join(target, "package.json"), "{}");
      fs.mkdirSync(path.join(root, "node_modules/@malloy-publisher"));
      fs.symlinkSync(
         target,
         path.join(root, "node_modules/@malloy-publisher/server"),
         "junction",
      );

      const result = pruneNodeModules({
         from: root,
         nodeModules: path.join(root, "node_modules"),
         roots: ["a"],
         platform: linuxX64,
      });

      expect(result.removed).toEqual(["@malloy-publisher/server"]);
      expect(exists(path.join(root, "node_modules/@malloy-publisher"))).toBe(
         false,
      );
      expect(exists(path.join(target, "package.json"))).toBe(true);
   });

   it("prunes a platform-excluded optional", () => {
      const root = tmp();
      pkg(root, "bindings", {
         version: "1.0.0",
         optionalDependencies: {
            "bindings-linux-x64": "*",
            "bindings-linux-x64-musl": "*",
         },
      });
      const native = { version: "1.0.0", os: ["linux"], cpu: ["x64"] };
      pkg(root, "bindings-linux-x64", { ...native, libc: ["glibc"] });
      pkg(root, "bindings-linux-x64-musl", { ...native, libc: ["musl"] });

      const result = pruneNodeModules({
         from: root,
         nodeModules: path.join(root, "node_modules"),
         roots: ["bindings"],
         platform: linuxX64,
      });

      expect(result.removed).toEqual(["bindings-linux-x64-musl"]);
      expect(exists(path.join(root, "node_modules/bindings-linux-x64"))).toBe(
         true,
      );
   });

   it("a kept package that is a link is not recursed into", () => {
      const root = tmp();
      const target = path.join(tmp(), "a");
      fs.mkdirSync(target);
      fs.writeFileSync(
         path.join(target, "package.json"),
         '{"name":"a","version":"1.0.0"}',
      );
      pkg(target, "junk");
      fs.mkdirSync(path.join(root, "node_modules"));
      fs.symlinkSync(target, path.join(root, "node_modules/a"), "junction");

      const result = pruneNodeModules({
         from: root,
         nodeModules: path.join(root, "node_modules"),
         roots: ["a"],
         platform: linuxX64,
      });

      expect(result).toEqual({ kept: 1, removed: [] });
      expect(exists(path.join(root, "node_modules/a"))).toBe(true);
      expect(exists(path.join(target, "node_modules/junk"))).toBe(true);
   });

   it("throws when the prune removed a package the closure keeps", () => {
      const root = tmp();
      pkg(root, "x");
      // k resolves from inside x, which is not in the closure, so x's removal takes k.
      pkg(path.join(root, "node_modules/x"), "k");
      expect(() =>
         pruneNodeModules({
            from: path.join(root, "node_modules/x"),
            nodeModules: path.join(root, "node_modules"),
            roots: ["k"],
            platform: linuxX64,
         }),
      ).toThrow(/the prune removed k, which the closure keeps/);
   });

   it("refuses a node_modules that from does not resolve into", () => {
      const from = tmp();
      pkg(from, "a");
      const other = tmp();
      pkg(other, "z");
      expect(() =>
         pruneNodeModules({
            from,
            nodeModules: path.join(other, "node_modules"),
            roots: ["a"],
            platform: linuxX64,
         }),
      ).toThrow(/is not where .* resolves its packages/);
      expect(fs.existsSync(path.join(other, "node_modules/z"))).toBe(true);
   });

   it("throws on a kept package whose node_modules is a link", () => {
      const root = tmp();
      pkg(root, "a");
      const outside = tmp();
      pkg(outside, "z");
      fs.symlinkSync(
         path.join(outside, "node_modules"),
         path.join(root, "node_modules/a/node_modules"),
         "junction",
      );
      expect(() =>
         pruneNodeModules({
            from: root,
            nodeModules: path.join(root, "node_modules"),
            roots: ["a"],
            platform: linuxX64,
         }),
      ).toThrow(/is a link, not a directory/);
      expect(fs.existsSync(path.join(outside, "node_modules/z"))).toBe(true);
   });

   it("throws on a .bin that is a link", () => {
      const root = tmp();
      pkg(root, "a");
      const outside = path.join(tmp(), "bin");
      fs.mkdirSync(outside);
      fs.symlinkSync(
         path.join(outside, "nowhere"),
         path.join(outside, "dangling"),
      );
      fs.symlinkSync(outside, path.join(root, "node_modules/.bin"), "junction");
      expect(() =>
         pruneNodeModules({
            from: root,
            nodeModules: path.join(root, "node_modules"),
            roots: ["a"],
            platform: linuxX64,
         }),
      ).toThrow(/\.bin is a link, not a directory/);
      expect(
         fs.lstatSync(path.join(outside, "dangling")).isSymbolicLink(),
      ).toBe(true);
   });

   it("throws on a scope that is a link", () => {
      const root = tmp();
      pkg(root, "a");
      const target = path.join(tmp(), "scope");
      fs.mkdirSync(target);
      fs.symlinkSync(target, path.join(root, "node_modules/@s"), "junction");
      expect(() =>
         pruneNodeModules({
            from: root,
            nodeModules: path.join(root, "node_modules"),
            roots: ["a"],
            platform: linuxX64,
         }),
      ).toThrow(/@s is a scope, but not a directory/);
   });
});
