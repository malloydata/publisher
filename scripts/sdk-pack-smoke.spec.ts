// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Guards the module formats @malloy-publisher/sdk publishes (#1775).
//
// The package is `"type": "module"`, so Node reads every `.js` file in it as
// ESM. The CommonJS bundles were named `*.cjs.js`, so every `require()` entry
// loaded a CommonJS file as ESM and threw `exports is not defined`. Nothing
// noticed, because the app, the tests and every bundler take the `import`
// condition. Two things fixed it, and this file checks both:
//
// - the CommonJS files end in `.cjs`, in vite.config.ts and in the exports
//   map;
// - the CommonJS output reads a dependency's `.default` when it sets
//   `__esModule` (@emotion/styled, markdown-to-jsx). Without that the main
//   and builder entries still threw once the extension was right.
//
// TypeScript reads a `.d.ts` in an ESM package as ESM too, so a CommonJS
// consumer compiled with `module: node16` failed with TS1479 on every entry.
// Each `require` condition names a `.d.cts` copy of the types
// (scripts/emit-cjs-types.mjs), and each `import` condition the `.d.ts`.
//
// The second half packs the package as npm publishes it, installs the tarball
// into a scratch directory, and loads each entry in a fresh Node process
// through both `require()` and `import()`, then compiles a CommonJS and an
// ESM TypeScript consumer of every entry against it. It needs a built SDK
// (`bun run build:sdk`). A checkout with no `packages/sdk/dist` skips it,
// unless SDK_PACK_SMOKE=1 says it must run, which is how CI's Typecheck job
// runs it after its own SDK build.
//
// "Installs" links the dependencies from this checkout's node_modules rather
// than fetching them: what is under test is the SDK's own files and exports
// map, and a registry fetch would make the check slow and networked.

import { describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const ROOT = path.resolve(import.meta.dir, "..");
const SDK = path.join(ROOT, "packages", "sdk");
const NAME = "@malloy-publisher/sdk";

/** A condition's target: a path, or nested conditions (`{ types, default }`). */
type Target = string | { types?: string; default: string };
type Conditions = Record<string, Target>;

/** The file a condition loads at runtime. */
const runtime = (target: Target | undefined) =>
  typeof target === "string" ? target : target?.default;
/** The types a condition names, nested in it. */
const typesOf = (target: Target | undefined) =>
  typeof target === "string" ? undefined : target?.types;
const pkg = JSON.parse(
  readFileSync(path.join(SDK, "package.json"), "utf8"),
) as {
  type?: string;
  main: string;
  exports: Record<string, Conditions>;
};

/** The exports-map entries that load JavaScript: no CSS, no pattern. */
const ENTRIES = Object.entries(pkg.exports)
  .filter(([key, c]) => !key.includes("*") && (c.require || c.import))
  .map(([key]) => key);

describe("the sdk's exports map", () => {
  test("is the four entries this file loads", () => {
    expect(ENTRIES).toEqual([".", "./client", "./builder", "./text"]);
  });

  test("names a .cjs file for main and every require target, since the package is ESM", () => {
    expect(pkg.type).toBe("module");
    expect(pkg.main).toMatch(/\.cjs$/);
    for (const key of ENTRIES) {
      expect({ key, require: runtime(pkg.exports[key].require) }).toEqual({
        key,
        require: expect.stringMatching(/\.cjs$/),
      });
      expect({ key, import: runtime(pkg.exports[key].import) }).toEqual({
        key,
        import: expect.stringMatching(/\.js$/),
      });
    }
  });

  test("types each require target with a .d.cts and each import target with a .d.ts", () => {
    for (const key of ENTRIES) {
      const conditions = pkg.exports[key];
      expect({ key, types: typesOf(conditions.require) }).toEqual({
        key,
        types: expect.stringMatching(/\.d\.cts$/),
      });
      expect({ key, types: typesOf(conditions.import) }).toEqual({
        key,
        types: expect.stringMatching(/\.d\.ts$/),
      });
      // The fallback for a resolver that takes neither condition comes after
      // both, so TypeScript never reads it for a require().
      const order = Object.keys(conditions);
      expect(order.indexOf("types")).toBeGreaterThan(order.indexOf("require"));
    }
  });

  test("keeps the ./client/* pattern's runtime targets as 0.26.0 shipped them", () => {
    // `@malloy-publisher/sdk/client/index.es` resolves through it to
    // dist/client/index.es.js, under import and require alike; a patch
    // keeps every import that resolved.
    expect(pkg.exports["./client/*"]).toEqual({
      types: "./dist/client/*.d.ts",
      import: "./dist/client/*.js",
      require: "./dist/client/*.js",
      default: "./dist/client/*.js",
    });
  });
});

const built = existsSync(path.join(SDK, "dist", "index.es.js"));
const required = process.env.SDK_PACK_SMOKE === "1";

/** Link every package in `from` into `to`, keeping what `to` already has. */
function linkPackages(from: string, to: string) {
  if (!existsSync(from)) return;
  for (const name of readdirSync(from)) {
    if (name.startsWith(".")) continue;
    if (name.startsWith("@")) {
      mkdirSync(path.join(to, name), { recursive: true });
      for (const sub of readdirSync(path.join(from, name))) {
        const target = path.join(to, name, sub);
        if (!existsSync(target))
          symlinkSync(path.join(from, name, sub), target);
      }
    } else {
      const target = path.join(to, name);
      if (!existsSync(target)) symlinkSync(path.join(from, name), target);
    }
  }
}

/** Pack the SDK and install the tarball into a scratch project. */
function installPacked(dir: string) {
  const packed = spawnSync(
    "npm",
    ["pack", "--ignore-scripts", "--json", "--pack-destination", dir],
    { cwd: SDK, encoding: "utf8" },
  );
  if (packed.status !== 0) throw new Error(`npm pack failed: ${packed.stderr}`);
  const [{ filename }] = JSON.parse(packed.stdout) as { filename: string }[];
  const modules = path.join(dir, "node_modules");
  const target = path.join(modules, ...NAME.split("/"));
  mkdirSync(target, { recursive: true });
  // Relative paths from `dir`: GNU tar on Windows reads the "D:" of an
  // absolute path as a remote host and fails ("Cannot connect to D").
  const untar = spawnSync(
    "tar",
    [
      "-xzf",
      filename,
      "-C",
      path.relative(dir, target),
      "--strip-components=1",
    ],
    { cwd: dir, encoding: "utf8" },
  );
  if (untar.status !== 0) throw new Error(`tar failed: ${untar.stderr}`);
  // The SDK's own node_modules first, so its pinned versions win.
  linkPackages(path.join(SDK, "node_modules"), modules);
  linkPackages(path.join(ROOT, "node_modules"), modules);
}

/**
 * Compile a TypeScript consumer of every entry in `dir` with `module: node16`,
 * as CommonJS (`.cts`) and as ESM (`.mts`). Returns tsc's output.
 */
function compileConsumers(dir: string) {
  const imports = ENTRIES.map((key, i) => {
    const specifier = key === "." ? NAME : `${NAME}/${key.slice(2)}`;
    return `import * as entry${i} from ${JSON.stringify(specifier)};`;
  });
  const uses = `export const loaded = [${ENTRIES.map((_, i) => `entry${i}`).join(", ")}];`;
  writeFileSync(
    path.join(dir, "consumer.cts"),
    [...imports, uses, ""].join("\n"),
  );
  writeFileSync(
    path.join(dir, "consumer.mts"),
    [...imports, uses, ""].join("\n"),
  );
  writeFileSync(
    path.join(dir, "package.json"),
    JSON.stringify({ name: "cjs-consumer", private: true, type: "commonjs" }),
  );
  writeFileSync(
    path.join(dir, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "node16",
        moduleResolution: "node16",
        target: "es2022",
        strict: true,
        noEmit: true,
        // The SDK's own entries are under test, not its dependencies' types.
        skipLibCheck: true,
        jsx: "react-jsx",
        types: [],
      },
      files: ["consumer.cts", "consumer.mts"],
    }),
  );
  const tsc = path.join(ROOT, "node_modules", "typescript", "bin", "tsc");
  const run = spawnSync("node", [tsc, "-p", dir], {
    cwd: dir,
    encoding: "utf8",
  });
  return { status: run.status, output: `${run.stdout}${run.stderr}` };
}

/** Load one entry in a fresh Node process and print its export names. */
function load(dir: string, specifier: string, how: "require" | "import") {
  const script =
    how === "require"
      ? `console.log(JSON.stringify(Object.keys(require(${JSON.stringify(specifier)})).sort()))`
      : `const m = await import(${JSON.stringify(specifier)}); console.log(JSON.stringify(Object.keys(m).sort()))`;
  const args =
    how === "require" ? ["-e", script] : ["--input-type=module", "-e", script];
  const run = spawnSync("node", args, { cwd: dir, encoding: "utf8" });
  const lastError = run.stderr
    .split("\n")
    .find((line) => /^\w*Error\b/.test(line));
  return {
    status: run.status,
    error: lastError ?? null,
    names: run.status === 0 ? (JSON.parse(run.stdout) as string[]) : [],
  };
}

describe.skipIf(!built && !required)("the packed sdk", () => {
  test("loads every entry through require() and import(), with the same exports", () => {
    if (!built) {
      throw new Error(
        "SDK_PACK_SMOKE=1 but packages/sdk/dist is missing: run `bun run build:sdk` first",
      );
    }
    const dir = mkdtempSync(path.join(tmpdir(), "sdk-pack-"));
    try {
      installPacked(dir);
      for (const key of ENTRIES) {
        const specifier = key === "." ? NAME : `${NAME}/${key.slice(2)}`;
        const cjs = load(dir, specifier, "require");
        const esm = load(dir, specifier, "import");
        expect({ specifier, status: cjs.status, error: cjs.error }).toEqual({
          specifier,
          status: 0,
          error: null,
        });
        expect({ specifier, status: esm.status, error: esm.error }).toEqual({
          specifier,
          status: 0,
          error: null,
        });
        expect(cjs.names.length).toBeGreaterThan(0);
        expect({ specifier, names: cjs.names }).toEqual({
          specifier,
          names: esm.names,
        });
      }
      // The deep import the ./client/* pattern serves: the ESM client
      // bundle, through import and through require (Node's require(esm)).
      const deep = `${NAME}/client/index.es`;
      const client = load(dir, `${NAME}/client`, "import").names;
      for (const how of ["import", "require"] as const) {
        const loaded = load(dir, deep, how);
        expect({
          deep,
          how,
          status: loaded.status,
          error: loaded.error,
        }).toEqual({
          deep,
          how,
          status: 0,
          error: null,
        });
        expect(loaded.names).toEqual(client);
      }
      // A CommonJS TypeScript consumer reads the .d.cts types, and an ESM
      // one the .d.ts: neither fails with TS1479.
      const compiled = compileConsumers(dir);
      expect(compiled.output).not.toContain("TS1479");
      expect(compiled).toEqual({ status: 0, output: "" });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, 300_000);
});
